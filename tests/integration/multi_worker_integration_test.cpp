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
    constexpr std::uint16_t PORT = 39124;
    constexpr int JOB_COUNT = 10;

    distributed::Coordinator coordinator;
    distributed::Worker worker1("worker-1", 2);
    distributed::Worker worker2("worker-2", 2);

    std::atomic<int> worker1_executions{0};
    std::atomic<int> worker2_executions{0};

    try {
        // Register handlers on both workers.
        worker1.register_handler(
            "multi_worker_task",
            [&worker1_executions](
                const std::vector<std::uint8_t>& payload
            ) {
                if (payload.empty()) {
                    throw std::runtime_error("Empty payload");
                }

                ++worker1_executions;
            }
        );

        worker2.register_handler(
            "multi_worker_task",
            [&worker2_executions](
                const std::vector<std::uint8_t>& payload
            ) {
                if (payload.empty()) {
                    throw std::runtime_error("Empty payload");
                }

                ++worker2_executions;
            }
        );

        // Start coordinator and workers.
        coordinator.start(PORT);

        worker1.connect("127.0.0.1", PORT);
        worker2.connect("127.0.0.1", PORT);

        // Wait for both workers to register.
        bool both_registered = false;

        for (int i = 0; i < 100; ++i) {
            if (coordinator.worker_count() == 2) {
                both_registered = true;
                break;
            }

            std::this_thread::sleep_for(50ms);
        }

        if (!both_registered) {
            throw std::runtime_error(
                "Both workers failed to register"
            );
        }

        std::cout << "[PASS] Both workers registered\n";

        // Submit jobs.
        const auto deadline =
            std::chrono::system_clock::now() + 30s;

        const auto deadline_ms =
            static_cast<std::uint64_t>(
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    deadline.time_since_epoch()
                ).count()
            );

        for (int i = 0; i < JOB_COUNT; ++i) {
            distributed::JobMessage job{};

            job.job_id = 2000 + i;
            job.task_type = "multi_worker_task";
            job.payload = {
                static_cast<std::uint8_t>(i + 1)
            };
            job.deadline_unix_ms = deadline_ms;

            bool submitted = false;

            // Retry while workers are at capacity.
            for (int attempt = 0; attempt < 200; ++attempt) {
                if (coordinator.submit_job(job)) {
                    submitted = true;
                    break;
                }

                std::this_thread::sleep_for(50ms);
            }

            if (!submitted) {
                throw std::runtime_error(
                    "Could not submit job " + std::to_string(job.job_id)
                );
            }
        }

        std::cout << "[PASS] Submitted " << JOB_COUNT << " jobs\n";

        // Wait for all results.
        int completed = 0;

        for (int attempt = 0; attempt < 200; ++attempt) {
            completed = 0;

            for (int i = 0; i < JOB_COUNT; ++i) {
                const auto result =
                    coordinator.get_job_result(2000 + i);

                if (result.has_value() &&
                    result->status ==
                        distributed::JobResultStatus::COMPLETED) {
                    ++completed;
                }
            }

            if (completed == JOB_COUNT) {
                break;
            }

            std::this_thread::sleep_for(50ms);
        }

        if (completed != JOB_COUNT) {
            throw std::runtime_error(
                "Not all jobs completed. Completed: " +
                std::to_string(completed)
            );
        }

        const int executed_by_worker1 = worker1_executions.load();
        const int executed_by_worker2 = worker2_executions.load();

        if (executed_by_worker1 + executed_by_worker2 != JOB_COUNT) {
            throw std::runtime_error(
                "Execution count does not match submitted jobs"
            );
        }

        if (executed_by_worker1 == 0 || executed_by_worker2 == 0) {
            throw std::runtime_error(
                "Jobs were not distributed across both workers"
            );
        }

        std::cout << "[PASS] All jobs completed\n";
        std::cout << "[PASS] Worker 1 executed: "
                  << executed_by_worker1 << '\n';
        std::cout << "[PASS] Worker 2 executed: "
                  << executed_by_worker2 << '\n';

        worker1.stop();
        worker2.stop();
        coordinator.stop();

        std::cout << "\nAll multi-worker checks passed.\n";
        return 0;
    }
    catch (const std::exception& exception) {
        std::cerr << "\n[FAIL] " << exception.what() << '\n';

        worker1.stop();
        worker2.stop();
        coordinator.stop();

        return 1;
    }
}
