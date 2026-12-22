#include "distributed/coordinator.hpp"

#include "distributed/message.hpp"
#include "distributed/tcp_transport.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <sys/socket.h>
#include <unistd.h>

namespace distributed {
namespace {

constexpr std::uint16_t MAX_WORKER_ID_LENGTH = 256;
constexpr std::size_t MAX_TASK_TYPE_LENGTH = 65535;
constexpr std::size_t MAX_JOB_PAYLOAD_SIZE = 1024 * 1024;
constexpr std::size_t MAX_ERROR_LENGTH = 1024;

void write_u16(std::vector<std::uint8_t>& out, std::uint16_t value) {
    out.push_back(static_cast<std::uint8_t>(value >> 8));
    out.push_back(static_cast<std::uint8_t>(value));
}

void write_u32(std::vector<std::uint8_t>& out, std::uint32_t value) {
    out.push_back(static_cast<std::uint8_t>(value >> 24));
    out.push_back(static_cast<std::uint8_t>(value >> 16));
    out.push_back(static_cast<std::uint8_t>(value >> 8));
    out.push_back(static_cast<std::uint8_t>(value));
}

void write_u64(std::vector<std::uint8_t>& out, std::uint64_t value) {
    for (int shift = 56; shift >= 0; shift -= 8) {
        out.push_back(static_cast<std::uint8_t>(value >> shift));
    }
}

std::uint16_t read_u16(const std::vector<std::uint8_t>& data, std::size_t& pos) {
    if (pos > data.size() || data.size() - pos < 2) {
        throw std::runtime_error("Incomplete uint16");
    }
    const auto value =
        (static_cast<std::uint16_t>(data[pos]) << 8) |
        static_cast<std::uint16_t>(data[pos + 1]);
    pos += 2;
    return value;
}

std::uint32_t read_u32(const std::vector<std::uint8_t>& data, std::size_t& pos) {
    if (pos > data.size() || data.size() - pos < 4) {
        throw std::runtime_error("Incomplete uint32");
    }
    std::uint32_t value = 0;
    for (int i = 0; i < 4; ++i) {
        value = (value << 8) | data[pos++];
    }
    return value;
}

std::uint64_t read_u64(const std::vector<std::uint8_t>& data, std::size_t& pos) {
    if (pos > data.size() || data.size() - pos < 8) {
        throw std::runtime_error("Incomplete uint64");
    }
    std::uint64_t value = 0;
    for (int i = 0; i < 8; ++i) {
        value = (value << 8) | data[pos++];
    }
    return value;
}

std::string read_string(
    const std::vector<std::uint8_t>& data,
    std::size_t& pos,
    std::size_t length
) {
    if (pos > data.size() || data.size() - pos < length) {
        throw std::runtime_error("Incomplete string field");
    }
    std::string result(
        data.begin() + static_cast<std::ptrdiff_t>(pos),
        data.begin() + static_cast<std::ptrdiff_t>(pos + length)
    );
    pos += length;
    return result;
}

} // namespace

Coordinator::~Coordinator() {
    stop();
}

void Coordinator::start(std::uint16_t port) {
    if (running_.load()) {
        throw std::runtime_error("Coordinator is already running");
    }
    if (port == 0) {
        throw std::invalid_argument("Coordinator port must be non-zero");
    }

    server_.start(port);
    port_ = port;
    running_.store(true);

    try {
        accept_thread_ = std::thread(&Coordinator::accept_loop, this);
    } catch (...) {
        running_.store(false);
        server_.stop();
        throw;
    }

    std::cout << "[Coordinator] Listening on port " << port_ << '\n';
}

void Coordinator::stop() {
    const bool was_running = running_.exchange(false);

    if (!was_running && !accept_thread_.joinable() &&
        client_threads_.empty()) {
        return;
    }

    // Stop accept() and wake all client receive loops. Do not close client
    // descriptors here: their owning handler threads close them in remove_worker().
    server_.stop();

    {
        std::lock_guard<std::mutex> lock(connections_mutex_);
        for (const auto& connection : client_connections_) {
            if (connection->socket_fd >= 0) {
                ::shutdown(connection->socket_fd, SHUT_RDWR);
            }
        }
    }

    if (accept_thread_.joinable() &&
        accept_thread_.get_id() != std::this_thread::get_id()) {
        accept_thread_.join();
    }

    // No more client threads can be appended after accept_thread_ has joined.
    for (auto& thread : client_threads_) {
        if (thread.joinable() &&
            thread.get_id() != std::this_thread::get_id()) {
            thread.join();
        }
    }
    client_threads_.clear();

    {
        std::lock_guard<std::mutex> lock(connections_mutex_);
        for (const auto& [worker_id, connection] : connections_) {
            (void)connection;
            registry_.unregister_worker(worker_id);
        }
        connections_.clear();
        client_connections_.clear();
    }

    {
        std::lock_guard<std::mutex> lock(jobs_mutex_);
        for (const auto& [job_id, assignment] : job_assignments_) {
            JobResult result;
            result.job_id = job_id;
            result.status = JobResultStatus::FAILED;
            result.error_message = "Coordinator stopped before job completed";
            completed_jobs_[job_id] = std::move(result);
            (void)assignment;
        }
        job_assignments_.clear();
    }

    std::cout << "[Coordinator] Stopped\n";
}

bool Coordinator::is_running() const noexcept {
    return running_.load();
}

std::size_t Coordinator::worker_count() const {
    return registry_.get_active_workers().size();
}

void Coordinator::accept_loop() {
    while (running_.load()) {
        int client_fd = -1;

        try {
            client_fd = server_.accept_connection();
        } catch (const std::exception& error) {
            if (running_.load()) {
                std::cerr << "[Coordinator] Accept error: "
                          << error.what() << '\n';
            }
            break;
        }

        if (!running_.load()) {
            if (client_fd >= 0) {
                ::close(client_fd);
            }
            break;
        }

        auto connection = std::make_shared<WorkerConnection>();
        connection->socket_fd = client_fd;

        {
            std::lock_guard<std::mutex> lock(connections_mutex_);
            client_connections_.push_back(connection);
        }

        try {
            // Only accept_loop_ appends to this vector. stop() joins the
            // accept thread before iterating it.
            client_threads_.emplace_back(
                &Coordinator::handle_client, this, connection
            );
        } catch (const std::exception& error) {
            std::cerr << "[Coordinator] Failed to create client thread: "
                      << error.what() << '\n';

            {
                std::lock_guard<std::mutex> lock(connections_mutex_);
                auto& tracked = client_connections_;
                tracked.erase(
                    std::remove(tracked.begin(), tracked.end(), connection),
                    tracked.end()
                );
                connection->socket_fd = -1;
            }
            ::shutdown(client_fd, SHUT_RDWR);
            ::close(client_fd);
        }
    }
}

void Coordinator::handle_client(
    const std::shared_ptr<WorkerConnection>& connection
) {
    const int socket_fd = connection->socket_fd;

    try {
        while (running_.load()) {
            const Message message = TcpTransport::receive_message(socket_fd);

            switch (message.type) {
                case MessageType::REGISTER: {
                    bool accepted = false;
                    std::string worker_id;
                    std::uint32_t capacity = 0;

                    try {
                        std::size_t pos = 0;
                        const auto id_length = read_u16(message.payload, pos);

                        if (id_length == 0 ||
                            id_length > MAX_WORKER_ID_LENGTH ||
                            pos > message.payload.size() ||
                            message.payload.size() - pos <
                                static_cast<std::size_t>(id_length) + 4) {
                            throw std::runtime_error("Invalid worker registration");
                        }

                        worker_id = read_string(message.payload, pos, id_length);
                        capacity = read_u32(message.payload, pos);

                        if (pos != message.payload.size() || capacity == 0 ||
                            !connection->worker_id.empty()) {
                            throw std::runtime_error(
                                "Invalid capacity, payload, or repeated registration"
                            );
                        }

                        std::lock_guard<std::mutex> lock(connections_mutex_);
                        if (connections_.find(worker_id) == connections_.end()) {
                            accepted = registry_.register_worker(worker_id, capacity);
                            if (accepted) {
                                connection->worker_id = worker_id;
                                connections_.emplace(worker_id, connection);
                            }
                        }
                    } catch (const std::exception& error) {
                        std::cerr << "[Coordinator] Registration rejected: "
                                  << error.what() << '\n';
                    }

                    Message response;
                    response.type = MessageType::REGISTER_ACK;
                    response.request_id = message.request_id;
                    response.payload.push_back(accepted ? 1 : 0);

                    {
                        std::lock_guard<std::mutex> lock(connection->send_mutex);
                        TcpTransport::send_message(socket_fd, response);
                    }

                    if (accepted) {
                        std::cout << "[Coordinator] Worker registered: "
                                  << worker_id << " (capacity "
                                  << capacity << ")\n";
                    }
                    break;
                }

                case MessageType::HEARTBEAT: {
                    if (connection->worker_id.empty() ||
                        !message.payload.empty() ||
                        !registry_.update_heartbeat(connection->worker_id)) {
                        throw std::runtime_error("Invalid heartbeat");
                    }

                    Message response;
                    response.type = MessageType::HEARTBEAT_ACK;
                    response.request_id = message.request_id;

                    std::lock_guard<std::mutex> lock(connection->send_mutex);
                    TcpTransport::send_message(socket_fd, response);
                    break;
                }

                case MessageType::JOB_ACK: {
                    if (connection->worker_id.empty()) {
                        throw std::runtime_error("JOB_ACK from unregistered worker");
                    }

                    std::size_t pos = 0;
                    const auto job_id = read_u64(message.payload, pos);

                    if (pos >= message.payload.size()) {
                        throw std::runtime_error("Invalid JOB_ACK accepted flag");
                    }
                    const auto accepted_flag = message.payload[pos++];
                    if (accepted_flag > 1) {
                        throw std::runtime_error("Invalid JOB_ACK accepted flag");
                    }

                    const auto error_length = read_u16(message.payload, pos);
                    const auto error = read_string(message.payload, pos, error_length);
                    if (pos != message.payload.size()) {
                        throw std::runtime_error("Trailing JOB_ACK bytes");
                    }

                    bool release_capacity = false;
                    {
                        std::lock_guard<std::mutex> lock(jobs_mutex_);
                        auto it = job_assignments_.find(job_id);
                        if (it == job_assignments_.end() ||
                            it->second.worker_id != connection->worker_id ||
                            it->second.acknowledged) {
                            throw std::runtime_error("Unknown or duplicate JOB_ACK");
                        }

                        it->second.acknowledged = (accepted_flag == 1);
                        if (accepted_flag == 0) {
                            JobResult result;
                            result.job_id = job_id;
                            result.status = JobResultStatus::FAILED;
                            result.error_message = error.empty()
                                ? "Worker rejected job" : error;
                            completed_jobs_[job_id] = std::move(result);
                            job_assignments_.erase(it);
                            release_capacity = true;
                        }
                    }

                    if (release_capacity) {
                        registry_.complete_job(connection->worker_id);
                    }
                    break;
                }

                case MessageType::JOB_RESULT: {
                    if (connection->worker_id.empty()) {
                        throw std::runtime_error("JOB_RESULT from unregistered worker");
                    }

                    std::size_t pos = 0;
                    const auto job_id = read_u64(message.payload, pos);

                    if (pos >= message.payload.size()) {
                        throw std::runtime_error("Missing JOB_RESULT status");
                    }
                    const auto raw_status = message.payload[pos++];
                    if (raw_status != static_cast<std::uint8_t>(JobResultStatus::COMPLETED) &&
                        raw_status != static_cast<std::uint8_t>(JobResultStatus::FAILED)) {
                        throw std::runtime_error("Invalid JOB_RESULT status");
                    }

                    const auto error_length = read_u16(message.payload, pos);
                    const auto error = read_string(message.payload, pos, error_length);
                    if (pos != message.payload.size()) {
                        throw std::runtime_error("Trailing JOB_RESULT bytes");
                    }

                    {
                        std::lock_guard<std::mutex> lock(jobs_mutex_);
                        auto it = job_assignments_.find(job_id);
                        if (it == job_assignments_.end() ||
                            it->second.worker_id != connection->worker_id ||
                            !it->second.acknowledged) {
                            throw std::runtime_error(
                                "Unknown job result or result before acceptance"
                            );
                        }

                        JobResult result;
                        result.job_id = job_id;
                        result.status = static_cast<JobResultStatus>(raw_status);
                        result.error_message = error;
                        completed_jobs_[job_id] = std::move(result);
                        job_assignments_.erase(it);
                    }

                    registry_.complete_job(connection->worker_id);
                    std::cout << "[Coordinator] Job " << job_id
                              << (raw_status ==
                                      static_cast<std::uint8_t>(JobResultStatus::COMPLETED)
                                      ? " completed" : " failed")
                              << " on " << connection->worker_id << '\n';
                    break;
                }

                default:
                    throw std::runtime_error("Unexpected message type from worker");
            }
        }
    } catch (const std::exception& error) {
        if (running_.load()) {
            std::cerr << "[Coordinator] Client connection ended: "
                      << error.what() << '\n';
        }
    }

    remove_worker(connection);
    std::cout << "[Coordinator] Client disconnected\n";
}

void Coordinator::remove_worker(
    const std::shared_ptr<WorkerConnection>& connection
) {
    const std::string worker_id = connection->worker_id;

    {
        std::lock_guard<std::mutex> lock(connections_mutex_);

        if (!worker_id.empty()) {
            auto it = connections_.find(worker_id);
            if (it != connections_.end() && it->second == connection) {
                connections_.erase(it);
                registry_.unregister_worker(worker_id);
            }
        }

        auto& tracked = client_connections_;
        tracked.erase(
            std::remove(tracked.begin(), tracked.end(), connection),
            tracked.end()
        );

        if (connection->socket_fd >= 0) {
            ::shutdown(connection->socket_fd, SHUT_RDWR);
            ::close(connection->socket_fd);
            connection->socket_fd = -1;
        }
    }

    // Mark jobs assigned to a disconnected worker as failed. Capacity no
    // longer matters because unregister_worker() removed that worker.
    if (!worker_id.empty()) {
        std::lock_guard<std::mutex> lock(jobs_mutex_);
        for (auto it = job_assignments_.begin(); it != job_assignments_.end();) {
            if (it->second.worker_id == worker_id) {
                JobResult result;
                result.job_id = it->first;
                result.status = JobResultStatus::FAILED;
                result.error_message = "Worker disconnected before job completed";
                completed_jobs_[it->first] = std::move(result);
                it = job_assignments_.erase(it);
            } else {
                ++it;
            }
        }

        std::cout << "[Coordinator] Worker removed: " << worker_id << '\n';
    }
}

bool Coordinator::submit_job(const JobMessage& job) {
    if (!running_.load() || job.job_id == 0 || job.task_type.empty() ||
        job.task_type.size() > MAX_TASK_TYPE_LENGTH ||
        job.payload.size() > MAX_JOB_PAYLOAD_SIZE ||
        static_cast<std::uint8_t>(job.priority) >
            static_cast<std::uint8_t>(JobPriority::CRITICAL)) {
        return false;
    }

    {
        std::lock_guard<std::mutex> lock(jobs_mutex_);
        if (job_assignments_.count(job.job_id) ||
            completed_jobs_.count(job.job_id)) {
            return false;
        }
    }

    std::shared_ptr<WorkerConnection> selected;
    std::string selected_id;

    {
        std::lock_guard<std::mutex> lock(connections_mutex_);
        const auto workers = registry_.get_active_workers();
        if (workers.empty()) {
            return false;
        }

        const std::size_t count = workers.size();
        for (std::size_t offset = 0; offset < count; ++offset) {
            const std::size_t index = (next_worker_index_ + offset) % count;
            const auto& worker = workers[index];

            auto it = connections_.find(worker.worker_id);
            if (it == connections_.end()) {
                continue;
            }

            if (registry_.assign_job(worker.worker_id)) {
                selected = it->second;
                selected_id = worker.worker_id;
                next_worker_index_ = (index + 1) % count;
                break;
            }
        }
    }

    if (!selected) {
        return false;
    }

    {
        std::lock_guard<std::mutex> lock(jobs_mutex_);
        if (job_assignments_.count(job.job_id) ||
            completed_jobs_.count(job.job_id)) {
            registry_.complete_job(selected_id);
            return false;
        }
        job_assignments_.emplace(
            job.job_id, JobAssignment{selected_id, false}
        );
    }

    Message message;
    message.type = MessageType::EXECUTE_JOB;
    message.request_id = job.job_id;

    write_u64(message.payload, job.job_id);
    message.payload.push_back(static_cast<std::uint8_t>(job.priority));
    write_u64(message.payload, job.deadline_unix_ms);
    write_u16(
        message.payload,
        static_cast<std::uint16_t>(job.task_type.size())
    );
    message.payload.insert(
        message.payload.end(), job.task_type.begin(), job.task_type.end()
    );
    write_u32(
        message.payload,
        static_cast<std::uint32_t>(job.payload.size())
    );
    message.payload.insert(
        message.payload.end(), job.payload.begin(), job.payload.end()
    );

    try {
        std::lock_guard<std::mutex> lock(selected->send_mutex);
        if (selected->socket_fd < 0) {
            throw std::runtime_error("Worker socket is closed");
        }
        TcpTransport::send_message(selected->socket_fd, message);

        std::cout << "[Coordinator] Dispatched job " << job.job_id
                  << " to " << selected_id << '\n';
        return true;
    } catch (const std::exception& error) {
        std::cerr << "[Coordinator] Dispatch failed: "
                  << error.what() << '\n';

        {
            std::lock_guard<std::mutex> lock(jobs_mutex_);
            job_assignments_.erase(job.job_id);
        }
        registry_.complete_job(selected_id);
        return false;
    }
}

std::optional<JobResult> Coordinator::get_job_result(
    std::uint64_t job_id
) const {
    std::lock_guard<std::mutex> lock(jobs_mutex_);
    auto it = completed_jobs_.find(job_id);
    if (it == completed_jobs_.end()) {
        return std::nullopt;
    }
    return it->second;
}

} // namespace distributed
