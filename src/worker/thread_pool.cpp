#include "worker/thread_pool.hpp"

#include <stdexcept>
#include <utility>

ThreadPool::ThreadPool(std::size_t thread_count) {

    if (thread_count == 0) {
        throw std::invalid_argument(
            "Thread count must be greater than zero"
        );
    }

    try {

        workers_.reserve(thread_count);

        for (std::size_t i = 0; i < thread_count; ++i) {

            workers_.emplace_back(
                &ThreadPool::worker_loop,
                this
            );
        }

    }
    catch (...) {

        shutdown();

        throw;
    }
}


ThreadPool::~ThreadPool() {
    shutdown();
}


// Submit a job to the worker queue.
bool ThreadPool::submit(const JobPtr& job) {

    if (!job) {
        return false;
    }

    if (job->status() != JobStatus::QUEUED) {
        return false;
    }

    {
        std::lock_guard<std::mutex> lock(mutex_);

        if (stopping_) {
            return false;
        }

        task_queue_.push(
            QueueEntry{
                job,
                next_sequence_++
            }
        );
    }

    condition_.notify_one();

    return true;
}


// Worker thread execution loop.
void ThreadPool::worker_loop() {

    while (true) {

        JobPtr job;

        {
            std::unique_lock<std::mutex> lock(mutex_);

            condition_.wait(
                lock,
                [this] {
                    return stopping_ || !task_queue_.empty();
                }
            );

            if (stopping_ && task_queue_.empty()) {
                return;
            }

            job = task_queue_.top().job;

            task_queue_.pop();
        }

        if (!job->transition(
                JobStatus::QUEUED,
                JobStatus::RUNNING
            )) {
            continue;
        }

        try {

            job->task()();

            job->transition(
                JobStatus::RUNNING,
                JobStatus::COMPLETED
            );

        }
        catch (...) {

            job->transition(
                JobStatus::RUNNING,
                JobStatus::FAILED
            );
        }
    }
}


// Graceful shutdown.
void ThreadPool::shutdown() {

    {
        std::lock_guard<std::mutex> lock(mutex_);

        if (stopping_) {
            return;
        }

        stopping_ = true;
    }

    condition_.notify_all();

    for (auto& worker : workers_) {

        if (worker.joinable()) {
            worker.join();
        }
    }

    workers_.clear();
}


// Number of queued tasks.
std::size_t ThreadPool::pending_tasks() const {

    std::lock_guard<std::mutex> lock(mutex_);

    return task_queue_.size();
}