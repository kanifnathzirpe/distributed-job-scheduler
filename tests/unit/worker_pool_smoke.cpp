#include "worker/thread_pool.hpp"

#include <atomic>
#include <chrono>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <vector>

void check(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

int main() {

    using namespace std::chrono;

    constexpr int JOB_COUNT = 20;

    std::atomic<int> completed_count{0};

    ThreadPool pool(4);

    std::vector<std::shared_ptr<Job>> jobs;

    // Create and submit 20 jobs.
    for (int i = 1; i <= JOB_COUNT; ++i) {

        auto job = std::make_shared<Job>(
            static_cast<Job::JobId>(i),
            JobPriority::NORMAL,
            Job::Clock::now(),
            [&completed_count]() {
                completed_count.fetch_add(
                    1,
                    std::memory_order_relaxed
                );
            }
        );

        check(
            job->transition(
                JobStatus::CREATED,
                JobStatus::SCHEDULED
            ),
            "Failed to schedule job"
        );

        check(
            job->transition(
                JobStatus::SCHEDULED,
                JobStatus::QUEUED
            ),
            "Failed to queue job"
        );

        check(pool.submit(job), "Job submission failed");

        jobs.push_back(job);
    }

    // Test exception handling.
    auto failed_job = std::make_shared<Job>(
        100,
        JobPriority::HIGH,
        Job::Clock::now(),
        []() {
            throw std::runtime_error("Intentional test failure");
        }
    );

    check(
        failed_job->transition(
            JobStatus::CREATED,
            JobStatus::SCHEDULED
        ),
        "Failed to schedule failure test"
    );

    check(
        failed_job->transition(
            JobStatus::SCHEDULED,
            JobStatus::QUEUED
        ),
        "Failed to queue failure test"
    );

    check(pool.submit(failed_job), "Failure test submission failed");

    // Gracefully drain all pending tasks.
    pool.shutdown();

    check(
        completed_count.load() == JOB_COUNT,
        "Not all normal jobs completed"
    );

    for (const auto& job : jobs) {
        check(
            job->status() == JobStatus::COMPLETED,
            "Job did not complete successfully"
        );
    }

    check(
        failed_job->status() == JobStatus::FAILED,
        "Exception handling failed"
    );

    check(
        pool.pending_tasks() == 0,
        "Queue should be empty"
    );

    // Submission after shutdown must fail.
    check(
        !pool.submit(jobs.front()),
        "Submission after shutdown should fail"
    );

    std::cout << "Worker threads: 4\n";
    std::cout << "Normal jobs completed: "
              << completed_count.load() << '\n';
    std::cout << "Exception handling: passed\n";
    std::cout << "Graceful shutdown: passed\n";
    std::cout << "Worker pool tests passed!\n";

    return 0;
}