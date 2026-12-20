#include "scheduler/min_heap_scheduler.hpp"

#include <stdexcept>

bool MinHeapScheduler::schedule(const JobPtr& job) {

    if (!job) {
        throw std::invalid_argument("Cannot schedule a null job");
    }

    std::lock_guard<std::mutex> lock(mutex_);

    // Only CREATED jobs can be scheduled.
    if (!job->transition(
            JobStatus::CREATED,
            JobStatus::SCHEDULED
        )) {
        return false;
    }

    heap_.push(job);

    return true;
}


MinHeapScheduler::JobPtr
MinHeapScheduler::get_next_due_job() {

    std::lock_guard<std::mutex> lock(mutex_);

    const auto now = Job::Clock::now();

    while (!heap_.empty()) {

        JobPtr job = heap_.top();

        // No job is ready yet.
        if (job->scheduled_at() > now) {
            return nullptr;
        }

        heap_.pop();

        // Skip cancelled or otherwise invalid jobs.
        if (!job->transition(
                JobStatus::SCHEDULED,
                JobStatus::QUEUED
            )) {
            continue;
        }

        return job;
    }

    return nullptr;
}


std::size_t MinHeapScheduler::size() const {

    std::lock_guard<std::mutex> lock(mutex_);

    return heap_.size();
}


bool MinHeapScheduler::empty() const {

    std::lock_guard<std::mutex> lock(mutex_);

    return heap_.empty();
}