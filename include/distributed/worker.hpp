#pragma once

#include "distributed/tcp_client.hpp"
#include "distributed/message.hpp"
#include "worker/thread_pool.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace distributed {

using TaskHandler = std::function<void(
    const std::vector<std::uint8_t>&
)>;

class Worker {
private:
    TcpClient client_;

    std::string worker_id_;
    std::uint32_t capacity_{1};

    std::atomic<bool> running_{false};

    std::thread receiver_thread_;
    std::thread heartbeat_thread_;

    ThreadPool thread_pool_;

    std::mutex send_mutex_;
    std::mutex handlers_mutex_;

    std::unordered_map<std::string, TaskHandler>
        task_handlers_;

    std::chrono::milliseconds heartbeat_interval_{2000};

    void receive_loop();

    void heartbeat_loop();

    void handle_job(const Message& message);

    void send_message(const Message& message);

public:
    Worker(
        std::string worker_id,
        std::uint32_t capacity
    );

    Worker(const Worker&) = delete;
    Worker& operator=(const Worker&) = delete;

    ~Worker();

    void register_handler(
        const std::string& task_type,
        TaskHandler handler
    );

    void connect(
        const std::string& host,
        std::uint16_t port
    );

    void stop();

    bool is_running() const noexcept;

    const std::string& worker_id() const noexcept;
};

} // namespace distributed
