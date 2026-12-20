#include "core/job.hpp"
#include "scheduler/timing_wheel.hpp"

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

    TimingWheel wheel(milliseconds(1));

    const auto base = Job::Clock::now();

    auto job1 = std::make_shared<Job>(
        1,
        JobPriority::NORMAL,
        base + milliseconds(5),
        [] { std::cout << "Job 1 executed\n"; }
    );

    auto job2 = std::make_shared<Job>(
        2,
        JobPriority::HIGH,
        base + milliseconds(300),
        [] { std::cout << "Job 2 executed\n"; }
    );

    auto job3 = std::make_shared<Job>(
        3,
        JobPriority::NORMAL,
        base + milliseconds(10),
        [] { std::cout << "Job 3 executed\n"; }
    );

    check(wheel.schedule(job1), "Job 1 scheduling failed");
    check(wheel.schedule(job2), "Job 2 scheduling failed");
    check(wheel.schedule(job3), "Job 3 scheduling failed");

    check(wheel.cancel(3), "Job 3 cancellation failed");

    std::cout << "Scheduled jobs: " << wheel.size() << '\n';

    // Advance before the first deadline.
    wheel.advance_to(base + milliseconds(4));

    check(
        wheel.get_next_due_job() == nullptr,
        "Job executed too early"
    );

    std::cout << "Early execution check passed\n";

    // Advance past the first deadline.
    wheel.advance_to(base + milliseconds(6));

    auto first = wheel.get_next_due_job();

    check(first != nullptr, "Job 1 was not dispatched");
    check(first->id() == 1, "Incorrect first job");

    std::cout << "First dispatched job: "
              << first->id() << '\n';

    // Advance beyond the second deadline.
    // This also exercises Level 1 cascading.
    wheel.advance_to(base + milliseconds(301));

    auto second = wheel.get_next_due_job();

    check(second != nullptr, "Job 2 was not dispatched");
    check(second->id() == 2, "Incorrect second job");

    std::cout << "Second dispatched job: "
              << second->id() << '\n';

    check(
        wheel.get_next_due_job() == nullptr,
        "Unexpected additional job"
    );

    std::cout << "Cancelled job status: "
              << static_cast<int>(job3->status()) << '\n';

    std::cout << "Timing wheel tests passed!\n";

    return 0;
}