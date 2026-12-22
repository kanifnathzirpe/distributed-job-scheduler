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
    constexpr std::uint16_t PORT = 39123;
    constexpr std::uint64_t JOB_ID = 1001;

    distributed::Coordinator coordinator;
    distributed::Worker worker("integration-worker-1", 2);

    std::atomic<bool> task_executed{false};

    try {
        // 1. Register a task handler on the worker.
        worker.register_handler(
            "integration_test",
            [&task_executed](const std::vector<std::uint8_t>& payload) {
                const std::vector<std::uint8_t> expected{10, 20, 30};

                if (payload != expected) {
                    throw std::runtime_error("Unexpected task payload");
                }

                task_executed.store(true);
            }
        );

        // 2. Start the coordinator.
        coordinator.start(PORT);

        // 3. Connect the worker to the coordinator.
        worker.connect("127.0.0.1", PORT);

        // 4. Wait until the coordinator registers the worker.
        bool worker_registered = false;

        for (int i = 0; i < 100; ++i) {
            if (coordinator.worker_count() > 0) {
                worker_registered = true;
                break;
            }

            std::this_thread::sleep_for(50ms);
        }

        if (!worker_registered) {
            throw std::runtime_error("Worker registration timed out");
        }

        std::cout << "[PASS] Worker registered with coordinator\n";

        // 5. Construct and submit a distributed job.
        distributed::JobMessage job{};
        job.job_id = JOB_ID;
        job.task_type = "integration_test";
        job.payload = {10, 20, 30};

        // Default-initialized priority value.
        // Set a specific priority here if your enum defines one.

        const auto deadline =
            std::chrono::system_clock::now() + 30s;

        job.deadline_unix_ms =
            static_cast<std::uint64_t>(
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    deadline.time_since_epoch()
                ).count()
            );

        if (!coordinator.submit_job(job)) {
            throw std::runtime_error("Coordinator rejected job submission");
        }

        std::cout << "[PASS] Job submitted to coordinator\n";

        // 6. Wait for the worker to execute the task and
        //    for the coordinator to receive the result.
        std::optional<distributed::JobResult> result;

        for (int i = 0; i < 200; ++i) {
            result = coordinator.get_job_result(JOB_ID);

            if (result.has_value()) {
                break;
            }

            std::this_thread::sleep_for(50ms);
        }

        if (!result.has_value()) {
            throw std::runtime_error("Timed out waiting for job result");
        }

        if (result->status != distributed::JobResultStatus::COMPLETED) {
            throw std::runtime_error(
                "Job execution failed: " + result->error_message
            );
        }

        if (!task_executed.load()) {
            throw std::runtime_error(
                "Job result received, but task handler was not executed"
            );
        }

        std::cout << "[PASS] Worker executed the task\n";
        std::cout << "[PASS] Coordinator received completed job result\n";

        // 7. Clean shutdown.
        worker.stop();
        coordinator.stop();

        std::cout << "\nAll distributed execution checks passed.\n";
        return 0;
    }
    catch (const std::exception& exception) {
        std::cerr << "\n[FAIL] " << exception.what() << '\n';

        worker.stop();
        coordinator.stop();

        return 1;
    }
}
