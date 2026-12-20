#include "core/job.hpp"

Job::Job(
    JobId id,
    JobPriority priority,
    Clock::time_point scheduled_at,
    Task task
)
    : id_(id),
      priority_(priority),
      scheduled_at_(scheduled_at),
      task_(std::move(task)),
      status_(JobStatus::CREATED)
{
    if (id_ == 0) {
        throw std::invalid_argument("Job ID cannot be zero");
    }

    if (!task_) {
        throw std::invalid_argument("Job task cannot be empty");
    }
}

Job::JobId Job::id() const noexcept {
    return id_;
}

JobPriority Job::priority() const noexcept {
    return priority_;
}

Job::Clock::time_point Job::scheduled_at() const noexcept {
    return scheduled_at_;
}

JobStatus Job::status() const noexcept {
    return status_.load(std::memory_order_acquire);
}

const Job::Task& Job::task() const noexcept {
    return task_;
}

bool Job::transition(
    JobStatus expected,
    JobStatus desired
) noexcept {

    return status_.compare_exchange_strong(
        expected,
        desired,
        std::memory_order_acq_rel,
        std::memory_order_acquire
    );
}

bool Job::cancel() noexcept {

    JobStatus current = status();

    while (
        current == JobStatus::CREATED ||
        current == JobStatus::SCHEDULED ||
        current == JobStatus::QUEUED
    ) {

        if (
            status_.compare_exchange_weak(
                current,
                JobStatus::CANCELED,
                std::memory_order_acq_rel,
                std::memory_order_acquire
            )
        ) {
            return true;
        }
    }

    return false;
}