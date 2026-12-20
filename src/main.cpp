#include "core/job.hpp"
#include "scheduler/min_heap_scheduler.hpp"

#include <cassert>
#include <chrono>
#include <iostream>
#include <memory>
#include <stdexcept>

void check(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

int main() {

    using namespace std::chrono;

    MinHeapScheduler scheduler;

    const auto now = Job::Clock::now();

    auto job1 = std::make_shared<Job>(
        1,
        JobPriority::NORMAL,
        now - seconds(3),
        [] { std::cout << "Job 1 executed\n"; }
    );

    const auto common_time = now - seconds(2);

    auto job2 = std::make_shared<Job>(
        2,
        JobPriority::NORMAL,
        common_time,
        [] { std::cout << "Job 2 executed\n"; }
    );

    auto job3 = std::make_shared<Job>(
        3,
        JobPriority::CRITICAL,
        common_time,
        [] { std::cout << "Job 3 executed\n"; }
    );

    auto job4 = std::make_shared<Job>(
        4,
        JobPriority::HIGH,
        now + seconds(10),
        [] { std::cout << "Job 4 executed\n"; }
    );

    // Execute operations outside assertions.
    check(scheduler.schedule(job1), "Failed to schedule job 1");
    check(scheduler.schedule(job2), "Failed to schedule job 2");
    check(scheduler.schedule(job3), "Failed to schedule job 3");
    check(scheduler.schedule(job4), "Failed to schedule job 4");

    check(job1->cancel(), "Failed to cancel job 1");

    std::cout << "Pending heap entries: "
              << scheduler.size() << '\n';

    auto first = scheduler.get_next_due_job();

    check(first != nullptr, "First job is null");
    check(first->id() == 3, "Incorrect first job");

    std::cout << "First due job: "
              << first->id() << '\n';

    auto second = scheduler.get_next_due_job();

    check(second != nullptr, "Second job is null");
    check(second->id() == 2, "Incorrect second job");

    std::cout << "Second due job: "
              << second->id() << '\n';

    auto third = scheduler.get_next_due_job();

    check(third == nullptr, "Future job executed too early");

    std::cout << "Future job correctly deferred.\n";

    std::cout << "Job 1 status: "
              << static_cast<int>(job1->status()) << '\n';

    std::cout << "All scheduler tests passed!\n";

    return 0;
}