#pragma once

#include "core/job.hpp"

#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <queue>
#include <thread>
#include <vector>
#include <memory>

class ThreadPool {

public:

    using JobPtr = std::shared_ptr<Job>;

private:

    // Each entry contains a job and its submission order.
    struct QueueEntry {

        JobPtr job;

        std::uint64_t sequence;
    };

    // Higher priority first.
    // FIFO when priorities are equal.
    struct JobComparator {

        bool operator()(
            const QueueEntry& lhs,
            const QueueEntry& rhs
        ) const noexcept {

            if (
                lhs.job->priority() !=
                rhs.job->priority()
            ) {
                return lhs.job->priority() <
                       rhs.job->priority();
            }

            return lhs.sequence > rhs.sequence;
        }
    };

    using TaskQueue = std::priority_queue<
        QueueEntry,
        std::vector<QueueEntry>,
        JobComparator
    >;

    std::vector<std::thread> workers_;

    TaskQueue task_queue_;

    mutable std::mutex mutex_;

    std::condition_variable condition_;

    bool stopping_{false};

    std::uint64_t next_sequence_{0};

    void worker_loop();

public:

    explicit ThreadPool(std::size_t thread_count);

    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;

    ~ThreadPool();

    bool submit(const JobPtr& job);

    void shutdown();

    std::size_t pending_tasks() const;
};