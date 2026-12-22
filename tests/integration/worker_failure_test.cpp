#include "distributed/coordinator.hpp"
#include "distributed/message.hpp"
#include "distributed/worker.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <stdexcept>
#include <thread>
#include <vector>

using namespace std::chrono_literals;

int main() {
    constexpr std::uint16_t PORT = 39125;
    constexpr std::uint64_t JOB_ID = 3001;

    distributed::Coordinator coordinator;
    distributed::Worker worker("failure-test-worker", 1);

    std::atomic<bool> task_started{false};
    std::atomic<bool> release_task{false};

    std::thread stop_thread;

    try {
        // Register a deliberately blocked task.
        worker.register_handler(
            "blocking_task",
            [&task_started, &release_task](
                const std::vector<std::uint8_t>&
            ) {
                task_started.store(true);

                while (!release_task.load()) {
                    std::this_thread::sleep_for(10ms);
                }
            }
        );

        coordinator.start(PORT);
        worker.connect("127.0.0.1", PORT);

        // Wait for registration.
        bool registered = false;

        for (int i = 0; i < 100; ++i) {
            if (coordinator.worker_count() == 1) {
                registered = true;
                break;
            }

            std::this_thread::sleep_for(50ms);
        }

        if (!registered) {
            throw std::runtime_error("Worker registration failed");
        }

        std::cout << "[PASS] Worker registered\n";

        // Submit a job.
        distributed::JobMessage job{};
        job.job_id = JOB_ID;
        job.task_type = "blocking_task";
        job.payload = {1};

        const auto deadline =
            std::chrono::system_clock::now() + 30s;

        job.deadline_unix_ms =
            static_cast<std::uint64_t>(
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    deadline.time_since_epoch()
                ).count()
            );

        if (!coordinator.submit_job(job)) {
            throw std::runtime_error("Job submission failed");
        }

        std::cout << "[PASS] Job submitted\n";

        // Wait until the worker starts executing the job.
        bool started = false;

        for (int i = 0; i < 100; ++i) {
            if (task_started.load()) {
                started = true;
                break;
            }

            std::this_thread::sleep_for(50ms);
        }

        if (!started) {
            throw std::runtime_error("Worker did not start the task");
        }

        std::cout << "[PASS] Worker started executing job\n";

        // Disconnect worker while its task is still running.
        stop_thread = std::thread([&worker]() {
            worker.stop();
        });

        // Wait for coordinator to detect disconnection.
        bool disconnected = false;

        for (int i = 0; i < 100; ++i) {
            if (coordinator.worker_count() == 0) {
                disconnected = true;
                break;
            }

            std::this_thread::sleep_for(50ms);
        }

        if (!disconnected) {
            throw std::runtime_error(
                "Coordinator did not detect worker disconnection"
            );
        }

        std::cout << "[PASS] Coordinator detected worker disconnection\n";

        // Verify the in-flight job was marked failed.
        std::optional<distributed::JobResult> result;

        for (int i = 0; i < 100; ++i) {
            result = coordinator.get_job_result(JOB_ID);

            if (result.has_value()) {
                break;
            }

            std::this_thread::sleep_for(50ms);
        }

        if (!result.has_value()) {
            throw std::runtime_error(
                "Coordinator did not record job failure"
            );
        }

        if (result->status != distributed::JobResultStatus::FAILED) {
            throw std::runtime_error(
                "Expected FAILED job status after worker disconnection"
            );
        }

        std::cout << "[PASS] In-flight job marked as FAILED\n";

        // Allow the blocked task to finish so shutdown can join.
        release_task.store(true);

        if (stop_thread.joinable()) {
            stop_thread.join();
        }

        coordinator.stop();

        std::cout << "\nAll worker failure checks passed.\n";
        return 0;
    }
    catch (const std::exception& exception) {
        std::cerr << "\n[FAIL] " << exception.what() << '\n';

        release_task.store(true);

        if (stop_thread.joinable()) {
            stop_thread.join();
        } else {
            worker.stop();
        }

        coordinator.stop();
        return 1;
    }
}
