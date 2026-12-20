#pragma once

#include "core/job.hpp"

#include <condition_variable>
#include <cstddef>
#include <mutex>
#include <queue>
#include <thread>
#include <vector>
#include <memory>

class ThreadPool {

public:

    using JobPtr = std::shared_ptr<Job>;

private:

    std::vector<std::thread> workers_;

    std::queue<JobPtr> task_queue_;

    mutable std::mutex mutex_;

    std::condition_variable condition_;

    bool stopping_{false};

    // Worker thread execution loop.
    void worker_loop();

public:

    explicit ThreadPool(std::size_t thread_count);

    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;

    ~ThreadPool();

    // Submit a queued job.
    bool submit(const JobPtr& job);

    // Gracefully stop all workers.
    void shutdown();

    // Number of pending tasks.
    std::size_t pending_tasks() const;
};