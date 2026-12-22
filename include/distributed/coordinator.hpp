#pragma once

#include "distributed/tcp_server.hpp"
#include "distributed/worker_registry.hpp"
#include "distributed/message.hpp"
#include <atomic>
#include <cstdint>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>
#include <cstddef>
#include <memory>
#include <optional>

namespace distributed {

class Coordinator {
private:
    struct WorkerConnection {
        int socket_fd{-1};
        std::string worker_id;
        std::mutex send_mutex;
    };

    TcpServer server_;
    WorkerRegistry registry_;

    std::atomic<bool> running_{false};

    std::thread accept_thread_;

    std::mutex connections_mutex_;

    std::unordered_map<
        std::string,
        std::shared_ptr<WorkerConnection>
    > connections_;

    // Tracks every accepted socket, including unregistered workers.
    std::vector<std::shared_ptr<WorkerConnection>>
    client_connections_;

    std::mutex threads_mutex_;
    std::vector<std::thread> client_threads_;

    std::uint16_t port_{0};

    void accept_loop();

    void handle_client(
        const std::shared_ptr<WorkerConnection>& connection
    );

    void remove_worker(
        const std::shared_ptr<WorkerConnection>& connection
    );

    struct JobAssignment {
        std::string worker_id;
        bool acknowledged{false};
    };

    mutable std::mutex jobs_mutex_;

    std::unordered_map<std::uint64_t, JobAssignment>
        job_assignments_;

    std::unordered_map<std::uint64_t, JobResult>
        completed_jobs_;

    std::size_t next_worker_index_{0};

public:
    Coordinator() = default;

    Coordinator(const Coordinator&) = delete;
    Coordinator& operator=(const Coordinator&) = delete;

    ~Coordinator();

    void start(std::uint16_t port);

    void stop();

    bool is_running() const noexcept;

    std::size_t worker_count() const;

    bool submit_job(const JobMessage& job);

    std::optional<JobResult> get_job_result(
        std::uint64_t job_id
    ) const;
};

} // namespace distributed
