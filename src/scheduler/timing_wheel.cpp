#include "scheduler/timing_wheel.hpp"

#include <stdexcept>
#include <utility>
#include <iterator>

TimingWheel::TimingWheel(Duration tick_duration)
    : origin_(Clock::now()),
      tick_duration_(tick_duration)
{
    if (tick_duration_.count() <= 0) {
        throw std::invalid_argument(
            "Tick duration must be positive"
        );
    }
}


// Convert a deadline into an absolute tick.
// Round upward so a timer is never released early.
std::uint64_t TimingWheel::deadline_to_tick(
    Clock::time_point deadline
) const {

    if (deadline <= origin_) {
        return 0;
    }

    const auto elapsed = deadline - origin_;

    auto ticks = std::chrono::duration_cast<Duration>(
        elapsed
    );

    if (ticks < elapsed) {
        ++ticks;
    }

    return static_cast<std::uint64_t>(ticks.count());
}


// Insert an entry into the appropriate wheel level.
void TimingWheel::insert_entry(TimerEntry entry) {

    const std::uint64_t delta =
        entry.deadline_tick > current_tick_
            ? entry.deadline_tick - current_tick_
            : 0;

    constexpr std::uint64_t RANGE_1 = 1ULL << 8;
    constexpr std::uint64_t RANGE_2 = 1ULL << 16;
    constexpr std::uint64_t RANGE_3 = 1ULL << 24;
    constexpr std::uint64_t RANGE_4 = 1ULL << 32;

    std::size_t level;

    if (delta < RANGE_1) {
        level = 0;
    }
    else if (delta < RANGE_2) {
        level = 1;
    }
    else if (delta < RANGE_3) {
        level = 2;
    }
    else if (delta < RANGE_4) {
        level = 3;
    }
    else {
        throw std::out_of_range(
            "Job exceeds timing wheel horizon"
        );
    }

    const std::size_t slot =
        (entry.deadline_tick >> (8 * level)) & 0xFF;

    auto& bucket = wheels_[level][slot];

    bucket.push_back(std::move(entry));

    auto iterator = std::prev(bucket.end());

    locations_[iterator->job->id()] = Locator{
        level,
        slot,
        iterator
    };
}


// Move timers from a higher level down.
void TimingWheel::cascade(std::size_t level) {

    const std::size_t slot =
        (current_tick_ >> (8 * level)) & 0xFF;

    auto& bucket = wheels_[level][slot];

    while (!bucket.empty()) {

        TimerEntry entry = std::move(bucket.front());

        bucket.pop_front();

        const auto id = entry.job->id();

        locations_.erase(id);

        if (entry.job->status() != JobStatus::SCHEDULED) {
            jobs_.erase(id);
            continue;
        }

        insert_entry(std::move(entry));
    }
}


// Process timers whose deadline is in the current tick.
void TimingWheel::process_current_bucket() {

    const std::size_t slot = current_tick_ & 0xFF;

    auto& bucket = wheels_[0][slot];

    while (!bucket.empty()) {

        TimerEntry entry = std::move(bucket.front());

        bucket.pop_front();

        const auto id = entry.job->id();

        locations_.erase(id);

        if (entry.deadline_tick > current_tick_) {
            insert_entry(std::move(entry));
            continue;
        }

        if (
            entry.job->transition(
                JobStatus::SCHEDULED,
                JobStatus::QUEUED
            )
        ) {
            ready_queue_.push_back(entry.job);
        }
        else {
            jobs_.erase(id);
        }
    }
}


// Advance exactly one tick.
void TimingWheel::advance_one_tick() {

    ++current_tick_;

    // Cascade from highest level to lowest.
    for (int level = 3; level >= 1; --level) {

        const std::uint64_t interval =
            1ULL << (8 * level);

        if (current_tick_ % interval == 0) {
            cascade(static_cast<std::size_t>(level));
        }
    }

    process_current_bucket();
}


// Schedule a new job.
bool TimingWheel::schedule(const JobPtr& job) {

    if (!job) {
        throw std::invalid_argument(
            "Cannot schedule null job"
        );
    }

    std::lock_guard<std::mutex> lock(mutex_);

    if (jobs_.contains(job->id())) {
        return false;
    }

    std::uint64_t deadline =
        deadline_to_tick(job->scheduled_at());

    // Past and immediately due jobs enter the next tick.
    if (deadline <= current_tick_) {
        deadline = current_tick_ + 1;
    }

    const std::uint64_t delta =
        deadline - current_tick_;

    if (delta >= (1ULL << 32)) {
        throw std::out_of_range(
            "Job exceeds timing wheel horizon"
        );
    }

    if (
        !job->transition(
            JobStatus::CREATED,
            JobStatus::SCHEDULED
        )
    ) {
        return false;
    }

    try {

        jobs_.emplace(job->id(), job);

        insert_entry(TimerEntry{
            job,
            deadline
        });

    }
    catch (...) {

        locations_.erase(job->id());
        jobs_.erase(job->id());

        job->transition(
            JobStatus::SCHEDULED,
            JobStatus::CREATED
        );

        throw;
    }

    return true;
}


// Cancel a job.
bool TimingWheel::cancel(Job::JobId id) {

    std::lock_guard<std::mutex> lock(mutex_);

    auto job_it = jobs_.find(id);

    if (job_it == jobs_.end()) {
        return false;
    }

    JobPtr job = job_it->second;

    if (!job->cancel()) {
        return false;
    }

    auto location_it = locations_.find(id);

    if (location_it != locations_.end()) {

        auto& bucket =
            wheels_[location_it->second.level]
                   [location_it->second.slot];

        bucket.erase(location_it->second.iterator);

        locations_.erase(location_it);
    }

    jobs_.erase(job_it);

    return true;
}


// Advance using real monotonic time.
void TimingWheel::advance() {

    advance_to(Clock::now());
}


// Advance to a specified time.
void TimingWheel::advance_to(Clock::time_point now) {

    std::lock_guard<std::mutex> lock(mutex_);

    if (now <= origin_) {
        return;
    }

    const auto elapsed = now - origin_;

    const auto target = std::chrono::duration_cast<Duration>(
        elapsed
    );

    const auto target_tick =
        static_cast<std::uint64_t>(target.count());

    while (current_tick_ < target_tick) {
        advance_one_tick();
    }
}


// Retrieve a ready job.
TimingWheel::JobPtr TimingWheel::get_next_due_job() {

    advance();

    std::lock_guard<std::mutex> lock(mutex_);

    while (!ready_queue_.empty()) {

        JobPtr job = ready_queue_.front();

        ready_queue_.pop_front();

        const auto id = job->id();

        jobs_.erase(id);

        if (job->status() == JobStatus::QUEUED) {
            return job;
        }
    }

    return nullptr;
}


std::size_t TimingWheel::size() const {

    std::lock_guard<std::mutex> lock(mutex_);

    return jobs_.size();
}


bool TimingWheel::empty() const {

    return size() == 0;
}