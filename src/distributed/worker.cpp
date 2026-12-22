#include "distributed/worker.hpp"

#include "core/job.hpp"
#include "core/job_priority.hpp"
#include "distributed/tcp_transport.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <future>
#include <iostream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <sys/socket.h>

namespace distributed {
namespace {

constexpr std::size_t MAX_ERROR_LENGTH = 1024;
constexpr std::size_t MAX_TASK_TYPE_LENGTH = 65535;
constexpr std::size_t MAX_JOB_PAYLOAD_SIZE = 1024 * 1024;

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

Message make_job_ack(
    std::uint64_t job_id,
    bool accepted,
    const std::string& error
) {
    Message message;
    message.type = MessageType::JOB_ACK;
    write_u64(message.payload, job_id);
    message.payload.push_back(accepted ? 1 : 0);

    const auto length = static_cast<std::uint16_t>(
        std::min<std::size_t>(error.size(), MAX_ERROR_LENGTH)
    );
    write_u16(message.payload, length);
    message.payload.insert(
        message.payload.end(), error.begin(), error.begin() + length
    );
    return message;
}

Message make_job_result(
    std::uint64_t job_id,
    JobResultStatus status,
    const std::string& error
) {
    Message message;
    message.type = MessageType::JOB_RESULT;
    write_u64(message.payload, job_id);
    message.payload.push_back(static_cast<std::uint8_t>(status));

    const auto length = static_cast<std::uint16_t>(
        std::min<std::size_t>(error.size(), MAX_ERROR_LENGTH)
    );
    write_u16(message.payload, length);
    message.payload.insert(
        message.payload.end(), error.begin(), error.begin() + length
    );
    return message;
}

} // namespace

Worker::Worker(std::string worker_id, std::uint32_t capacity)
    : worker_id_(std::move(worker_id)),
      capacity_(capacity),
      thread_pool_(capacity) {
    if (worker_id_.empty()) {
        throw std::invalid_argument("Worker ID cannot be empty");
    }
    if (worker_id_.size() > 256) {
        throw std::invalid_argument("Worker ID exceeds 256 bytes");
    }
    if (capacity_ == 0) {
        throw std::invalid_argument("Worker capacity must be greater than zero");
    }
}

Worker::~Worker() {
    stop();
}

void Worker::register_handler(
    const std::string& task_type,
    TaskHandler handler
) {
    if (task_type.empty() || task_type.size() > MAX_TASK_TYPE_LENGTH || !handler) {
        throw std::invalid_argument("Task type and handler must be valid");
    }

    std::lock_guard<std::mutex> lock(handlers_mutex_);
    if (!task_handlers_.emplace(task_type, std::move(handler)).second) {
        throw std::runtime_error("Task handler already registered: " + task_type);
    }
}

void Worker::connect(const std::string& host, std::uint16_t port) {
    if (running_.load() || client_.is_connected()) {
        throw std::runtime_error("Worker is already connected");
    }

    client_.connect_to(host, port);

    try {
        Message registration;
        registration.type = MessageType::REGISTER;
        registration.request_id = 1;

        write_u16(
            registration.payload,
            static_cast<std::uint16_t>(worker_id_.size())
        );
        registration.payload.insert(
            registration.payload.end(), worker_id_.begin(), worker_id_.end()
        );
        write_u32(registration.payload, capacity_);

        send_message(registration);

        const Message response =
            TcpTransport::receive_message(client_.socket_fd());

        if (response.type != MessageType::REGISTER_ACK ||
            response.request_id != registration.request_id ||
            response.payload.size() != 1 ||
            response.payload[0] != 1) {
            throw std::runtime_error("Coordinator rejected worker registration");
        }

        running_.store(true);

        try {
            receiver_thread_ = std::thread(&Worker::receive_loop, this);
            heartbeat_thread_ = std::thread(&Worker::heartbeat_loop, this);
        } catch (...) {
            stop();
            throw;
        }

        std::cout << "[Worker " << worker_id_
                  << "] Registered successfully\n";
    } catch (...) {
        if (client_.is_connected()) {
            client_.disconnect();
        }
        throw;
    }
}

void Worker::send_message(const Message& message) {
    std::lock_guard<std::mutex> lock(send_mutex_);
    if (!client_.is_connected()) {
        throw std::runtime_error("Worker is not connected");
    }
    TcpTransport::send_message(client_.socket_fd(), message);
}

void Worker::receive_loop() {
    while (running_.load()) {
        try {
            const Message message =
                TcpTransport::receive_message(client_.socket_fd());

            switch (message.type) {
                case MessageType::HEARTBEAT_ACK:
                    if (!message.payload.empty()) {
                        throw std::runtime_error("Invalid HEARTBEAT_ACK payload");
                    }
                    break;

                case MessageType::EXECUTE_JOB:
                    handle_job(message);
                    break;

                default:
                    throw std::runtime_error("Unexpected message from Coordinator");
            }
        } catch (const std::exception& error) {
            if (running_.load()) {
                std::cerr << "[Worker " << worker_id_
                          << "] Receive error: " << error.what() << '\n';
            }
            running_.store(false);
            break;
        }
    }
}

void Worker::heartbeat_loop() {
    std::uint64_t request_id = 2;

    while (running_.load()) {
        std::this_thread::sleep_for(heartbeat_interval_);
        if (!running_.load()) {
            break;
        }

        try {
            Message heartbeat;
            heartbeat.type = MessageType::HEARTBEAT;
            heartbeat.request_id = request_id++;
            send_message(heartbeat);
        } catch (const std::exception& error) {
            if (running_.load()) {
                std::cerr << "[Worker " << worker_id_
                          << "] Heartbeat error: " << error.what() << '\n';
            }
            running_.store(false);
            if (client_.is_connected()) {
                ::shutdown(client_.socket_fd(), SHUT_RDWR);
            }
            break;
        }
    }
}

void Worker::handle_job(const Message& message) {
    std::uint64_t job_id = 0;
    std::shared_ptr<std::promise<void>> execution_gate;
    bool submitted = false;

    try {
        // EXECUTE_JOB:
        // u64 job_id | u8 priority | u64 deadline_ms |
        // u16 task_type_length | task_type |
        // u32 payload_length | payload

        std::size_t pos = 0;
        job_id = read_u64(message.payload, pos);

        if (pos >= message.payload.size()) {
            throw std::runtime_error("Missing job priority");
        }
        const auto raw_priority = message.payload[pos++];
        if (raw_priority > static_cast<std::uint8_t>(JobPriority::CRITICAL)) {
            throw std::runtime_error("Invalid job priority");
        }

        const auto deadline_unix_ms = read_u64(message.payload, pos);
        (void)deadline_unix_ms; // Deadline enforcement is not implemented yet.

        const auto task_type_length = read_u16(message.payload, pos);
        if (task_type_length == 0 ||
            task_type_length > MAX_TASK_TYPE_LENGTH ||
            pos > message.payload.size() ||
            message.payload.size() - pos < task_type_length) {
            throw std::runtime_error("Invalid task type");
        }

        std::string task_type(
            message.payload.begin() + static_cast<std::ptrdiff_t>(pos),
            message.payload.begin() +
                static_cast<std::ptrdiff_t>(pos + task_type_length)
        );
        pos += task_type_length;

        const auto payload_length = read_u32(message.payload, pos);
        if (payload_length > MAX_JOB_PAYLOAD_SIZE ||
            pos > message.payload.size() ||
            message.payload.size() - pos != payload_length) {
            throw std::runtime_error("Invalid job payload length");
        }

        std::vector<std::uint8_t> payload(
            message.payload.begin() + static_cast<std::ptrdiff_t>(pos),
            message.payload.end()
        );

        TaskHandler handler;
        {
            std::lock_guard<std::mutex> lock(handlers_mutex_);
            auto it = task_handlers_.find(task_type);
            if (it == task_handlers_.end()) {
                throw std::runtime_error("Unknown task type: " + task_type);
            }
            handler = it->second;
        }

        execution_gate = std::make_shared<std::promise<void>>();
        auto execution_ready = execution_gate->get_future().share();

        const auto priority = static_cast<JobPriority>(raw_priority);

        auto job = std::make_shared<Job>(
            job_id,
            priority,
            Job::Clock::now(),
            [this, job_id, handler, payload, execution_ready]() {
                // Ensure JOB_ACK is sent before JOB_RESULT can be emitted.
                execution_ready.wait();

                try {
                    handler(payload);
                    send_message(
                        make_job_result(job_id, JobResultStatus::COMPLETED, "")
                    );
                    std::cout << "[Worker " << worker_id_
                              << "] Job " << job_id << " completed\n";
                } catch (const std::exception& error) {
                    try {
                        send_message(
                            make_job_result(
                                job_id, JobResultStatus::FAILED, error.what()
                            )
                        );
                    } catch (...) {
                        // The connection may already be closed.
                    }
                } catch (...) {
                    try {
                        send_message(
                            make_job_result(
                                job_id,
                                JobResultStatus::FAILED,
                                "Unknown task exception"
                            )
                        );
                    } catch (...) {
                        // The connection may already be closed.
                    }
                }
            }
        );

        // Transition the newly created job into the queue state.
        if (!job->transition(
                JobStatus::CREATED,
                JobStatus::QUEUED
            )) {
            throw std::runtime_error(
                "Failed to transition job from CREATED to QUEUED"
            );
        }

        if (!thread_pool_.submit(job)) {
            throw std::runtime_error(
                "Worker thread pool rejected job"
            );
        }
        submitted = true;

        // Send acceptance before releasing the task execution gate.
        send_message(make_job_ack(job_id, true, ""));
        execution_gate->set_value();
    } catch (const std::exception& error) {
        if (submitted) {
            // ACK send failed after queueing: release the task so it does not
            // permanently occupy a pool thread waiting on the gate.
            if (execution_gate) {
                try {
                    execution_gate->set_value();
                } catch (...) {
                }
            }
            running_.store(false);
            if (client_.is_connected()) {
                ::shutdown(client_.socket_fd(), SHUT_RDWR);
            }
            return;
        }

        try {
            send_message(make_job_ack(job_id, false, error.what()));
        } catch (...) {
            running_.store(false);
            if (client_.is_connected()) {
                ::shutdown(client_.socket_fd(), SHUT_RDWR);
            }
        }
    }
}

void Worker::stop() {
    const bool was_running = running_.exchange(false);

    // Wake a receiver blocked in recv(). The handler thread owns the eventual
    // close through TcpClient::disconnect() after the receive thread joins.
    if (client_.is_connected()) {
        ::shutdown(client_.socket_fd(), SHUT_RDWR);
    }

    if (receiver_thread_.joinable() &&
        receiver_thread_.get_id() != std::this_thread::get_id()) {
        receiver_thread_.join();
    }

    if (heartbeat_thread_.joinable() &&
        heartbeat_thread_.get_id() != std::this_thread::get_id()) {
        heartbeat_thread_.join();
    }

    if (client_.is_connected()) {
        client_.disconnect();
    }

    // Drain accepted jobs while this Worker and its send mutex still exist.
    thread_pool_.shutdown();

    if (was_running) {
        std::cout << "[Worker " << worker_id_ << "] Stopped\n";
    }
}

bool Worker::is_running() const noexcept {
    return running_.load();
}

const std::string& Worker::worker_id() const noexcept {
    return worker_id_;
}

} // namespace distributed
