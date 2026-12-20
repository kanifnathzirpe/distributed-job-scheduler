#pragma once

#include "core/job.hpp"

#include <memory>
#include <mutex>
#include <queue>
#include <vector>

class MinHeapScheduler {

public:

    using JobPtr = std::shared_ptr<Job>;

private:

    struct JobComparator {

        bool operator()(
            const JobPtr& lhs,
            const JobPtr& rhs
        ) const noexcept {

            // Earlier execution time comes first.
            if (lhs->scheduled_at() != rhs->scheduled_at()) {
                return lhs->scheduled_at() > rhs->scheduled_at();
            }

            // Higher priority comes first.
            if (lhs->priority() != rhs->priority()) {
                return lhs->priority() < rhs->priority();
            }

            // Lower job ID comes first.
            return lhs->id() > rhs->id();
        }
    };

    std::priority_queue<
        JobPtr,
        std::vector<JobPtr>,
        JobComparator
    > heap_;

    mutable std::mutex mutex_;

public:

    MinHeapScheduler() = default;

    MinHeapScheduler(const MinHeapScheduler&) = delete;
    MinHeapScheduler& operator=(const MinHeapScheduler&) = delete;

    // Add a job to the scheduler.
    bool schedule(const JobPtr& job);

    // Return and remove the next eligible job.
    JobPtr get_next_due_job();

    // Number of pending heap entries, including cancelled entries.
    std::size_t size() const;

    bool empty() const;
};