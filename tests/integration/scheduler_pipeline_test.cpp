#include "core/job.hpp"
#include "scheduler/min_heap_scheduler.hpp"
#include "scheduler/timing_wheel.hpp"
#include "worker/thread_pool.hpp"

#include <chrono>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <atomic>
#include <stdexcept>
#include <vector>

void check(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

void test_min_heap_pipeline() {

    using namespace std::chrono;

    MinHeapScheduler scheduler;
    ThreadPool pool(1);

    std::promise<void> blocker_started;
    std::promise<void> release_blocker;

    auto release_signal = release_blocker.get_future().share();

    std::vector<int> results;
    std::mutex results_mutex;

    auto blocker = std::make_shared<Job>(
        100,
        JobPriority::LOW,
        Job::Clock::now(),
        [&]() {
            blocker_started.set_value();
            release_signal.wait();
        }
    );

    check(
        scheduler.schedule(blocker),
        "Blocker scheduling failed"
    );

    // Dispatch blocker.
    auto due_blocker = scheduler.get_next_due_job();

    check(due_blocker != nullptr, "Blocker not due");

    check(pool.submit(due_blocker), "Blocker submission failed");

    check(
        blocker_started.get_future().wait_for(seconds(5))
            == std::future_status::ready,
        "Worker did not start blocker"
    );

    const auto deadline = Job::Clock::now() - milliseconds(10);

    auto create_job = [&](int id, JobPriority priority) {

        auto job = std::make_shared<Job>(
            static_cast<Job::JobId>(id),
            priority,
            deadline,
            [&, id]() {
                std::lock_guard<std::mutex> lock(results_mutex);
                results.push_back(id);
            }
        );

        check(scheduler.schedule(job), "Scheduling failed");

        return job;
    };

    auto normal = create_job(1, JobPriority::NORMAL);
    auto critical = create_job(2, JobPriority::CRITICAL);
    auto high = create_job(3, JobPriority::HIGH);

    // Move due jobs into the worker pool.
    while (auto job = scheduler.get_next_due_job()) {
        check(pool.submit(job), "Worker submission failed");
    }

    release_blocker.set_value();

    pool.shutdown();

    const std::vector<int> expected = {2, 3, 1};

    check(
        results == expected,
        "Min-heap execution order incorrect"
    );

    check(
        normal->status() == JobStatus::COMPLETED &&
        critical->status() == JobStatus::COMPLETED &&
        high->status() == JobStatus::COMPLETED,
        "Min-heap pipeline job status incorrect"
    );

    std::cout << "Min-heap pipeline: passed\n";
}


void test_timing_wheel_pipeline() {

    using namespace std::chrono;

    TimingWheel scheduler(milliseconds(1));

    const auto base = Job::Clock::now();

    std::atomic<int> executed{0};

    auto job = std::make_shared<Job>(
        200,
        JobPriority::HIGH,
        base + milliseconds(5),
        [&]() {
            executed.fetch_add(1);
        }
    );

    check(
        scheduler.schedule(job),
        "Timing wheel scheduling failed"
    );

    scheduler.advance_to(base + milliseconds(6));

    auto due_job = scheduler.get_next_due_job();

    check(due_job != nullptr, "Timing wheel job not dispatched");

    ThreadPool pool(2);

    check(
        pool.submit(due_job),
        "Timing wheel worker submission failed"
    );

    pool.shutdown();

    check(
        executed.load() == 1,
        "Timing wheel job execution failed"
    );

    check(
        job->status() == JobStatus::COMPLETED,
        "Timing wheel job status incorrect"
    );

    std::cout << "Timing wheel pipeline: passed\n";
}


int main() {

    test_min_heap_pipeline();

    test_timing_wheel_pipeline();

    std::cout << "Complete integration tests passed!\n";

    return 0;
}