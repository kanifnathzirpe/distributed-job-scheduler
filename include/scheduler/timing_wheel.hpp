#pragma once

#include "core/job.hpp"

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <list>
#include <memory>
#include <mutex>
#include <unordered_map>

class TimingWheel {

public:

    using JobPtr = std::shared_ptr<Job>;
    using Clock = Job::Clock;
    using Duration = std::chrono::milliseconds;

    static constexpr std::size_t LEVELS = 4;
    static constexpr std::size_t SLOTS = 256;

private:

    struct TimerEntry {
        JobPtr job;
        std::uint64_t deadline_tick;
    };

    using Bucket = std::list<TimerEntry>;

    using Wheel = std::array<Bucket, SLOTS>;

    struct Locator {
        std::size_t level;
        std::size_t slot;
        Bucket::iterator iterator;
    };

    std::array<Wheel, LEVELS> wheels_;

    std::unordered_map<Job::JobId, Locator> locations_;

    std::unordered_map<Job::JobId, JobPtr> jobs_;

    std::deque<JobPtr> ready_queue_;

    mutable std::mutex mutex_;

    Clock::time_point origin_;

    Duration tick_duration_;

    std::uint64_t current_tick_{0};

    // Convert a time point to an absolute wheel tick.
    std::uint64_t deadline_to_tick(
        Clock::time_point deadline
    ) const;

    // Insert a timer into the appropriate level.
    void insert_entry(TimerEntry entry);

    // Move timers from a higher level to lower levels.
    void cascade(std::size_t level);

    // Process the current level-0 bucket.
    void process_current_bucket();

    // Advance the wheel by one tick.
    void advance_one_tick();

public:

    explicit TimingWheel(
        Duration tick_duration = Duration{1}
    );

    TimingWheel(const TimingWheel&) = delete;
    TimingWheel& operator=(const TimingWheel&) = delete;

    // Schedule a job.
    bool schedule(const JobPtr& job);

    // Cancel a job by ID.
    bool cancel(Job::JobId id);

    // Advance according to the current clock.
    void advance();

    // Deterministic advancement, useful for testing.
    void advance_to(Clock::time_point now);

    // Retrieve the next ready job.
    JobPtr get_next_due_job();

    // Number of active jobs, including ready jobs.
    std::size_t size() const;

    bool empty() const;
};