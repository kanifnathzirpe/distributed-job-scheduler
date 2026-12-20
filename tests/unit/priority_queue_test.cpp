#include "worker/thread_pool.hpp"

#include <atomic>
#include <chrono>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <vector>

void check(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

int main() {

    using namespace std::chrono;

    ThreadPool pool(1);

    std::promise<void> blocker_started;
    std::promise<void> release_blocker;

    auto release_signal = release_blocker.get_future().share();

    std::vector<int> execution_order;

    std::mutex result_mutex;

    // First job blocks the only worker.
    auto blocker = std::make_shared<Job>(
        1,
        JobPriority::LOW,
        Job::Clock::now(),
        [&]() {
            blocker_started.set_value();
            release_signal.wait();
        }
    );

    blocker->transition(
        JobStatus::CREATED,
        JobStatus::SCHEDULED
    );

    blocker->transition(
        JobStatus::SCHEDULED,
        JobStatus::QUEUED
    );

    check(pool.submit(blocker), "Blocker submission failed");

    // Ensure the worker is occupied.
    check(
        blocker_started.get_future().wait_for(seconds(5))
            == std::future_status::ready,
        "Worker did not start blocker"
    );

    auto create_job = [&](int id, JobPriority priority) {

        auto job = std::make_shared<Job>(
            static_cast<Job::JobId>(id),
            priority,
            Job::Clock::now(),
            [&, id]() {

                std::lock_guard<std::mutex> lock(result_mutex);

                execution_order.push_back(id);
            }
        );

        check(
            job->transition(
                JobStatus::CREATED,
                JobStatus::SCHEDULED
            ),
            "Scheduling transition failed"
        );

        check(
            job->transition(
                JobStatus::SCHEDULED,
                JobStatus::QUEUED
            ),
            "Queue transition failed"
        );

        check(pool.submit(job), "Job submission failed");

        return job;
    };

    // Submission order intentionally differs from priority order.
    auto low = create_job(2, JobPriority::LOW);
    auto normal = create_job(3, JobPriority::NORMAL);
    auto critical = create_job(4, JobPriority::CRITICAL);
    auto high1 = create_job(5, JobPriority::HIGH);
    auto high2 = create_job(6, JobPriority::HIGH);

    // Allow the worker to continue.
    release_blocker.set_value();

    pool.shutdown();

    const std::vector<int> expected = {
        4, 5, 6, 3, 2
    };

    check(
        execution_order == expected,
        "Priority ordering is incorrect"
    );

    check(
        blocker->status() == JobStatus::COMPLETED,
        "Blocker did not complete"
    );

    check(
        critical->status() == JobStatus::COMPLETED &&
        high1->status() == JobStatus::COMPLETED &&
        high2->status() == JobStatus::COMPLETED &&
        normal->status() == JobStatus::COMPLETED &&
        low->status() == JobStatus::COMPLETED,
        "Some jobs did not complete"
    );

    std::cout << "Execution order: ";

    for (int id : execution_order) {
        std::cout << id << " ";
    }

    std::cout << "\nPriority ordering: passed\n";
    std::cout << "FIFO tie-breaking: passed\n";
    std::cout << "Priority queue tests passed!\n";

    return 0;
} 