#pragma once

#include "core/job_status.hpp"
#include "core/job_priority.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <stdexcept>

class Job {
public:

    using JobId = std::uint64_t;
    using Clock = std::chrono::steady_clock;
    using Task = std::function<void()>;

private:

    JobId id_;

    JobPriority priority_;

    Clock::time_point scheduled_at_;

    Task task_;

    std::atomic<JobStatus> status_;

public:

    Job(
        JobId id,
        JobPriority priority,
        Clock::time_point scheduled_at,
        Task task
    );

    Job(const Job&) = delete;
    Job& operator=(const Job&) = delete;

    JobId id() const noexcept;

    JobPriority priority() const noexcept;

    Clock::time_point scheduled_at() const noexcept;

    JobStatus status() const noexcept;

    const Task& task() const noexcept;

    bool transition(
        JobStatus expected,
        JobStatus desired
    ) noexcept;

    bool cancel() noexcept;
};