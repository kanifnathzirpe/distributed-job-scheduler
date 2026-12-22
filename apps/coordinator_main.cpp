#include "distributed/coordinator.hpp"
#include "distributed/message.hpp"

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <iostream>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

namespace {
volatile std::sig_atomic_t keep_running = 1;

void handle_signal(int) {
    keep_running = 0;
}

constexpr std::uint16_t DEFAULT_PORT = 39000;
}

int main(int argc, char* argv[]) {
    std::uint16_t port = DEFAULT_PORT;

    if (argc >= 2) {
        try {
            const unsigned long parsed = std::stoul(argv[1]);

            if (parsed == 0 || parsed > 65535) {
                throw std::out_of_range("Invalid port");
            }

            port = static_cast<std::uint16_t>(parsed);
        } catch (...) {
            std::cerr << "Usage: coordinator_node [port]\n";
            return 1;
        }
    }

    std::signal(SIGINT, handle_signal);
    std::signal(SIGTERM, handle_signal);

    distributed::Coordinator coordinator;

    try {
        coordinator.start(port);

        std::cout << "\nCoordinator running on port "
                  << port << '\n';
        std::cout << "Commands:\n";
        std::cout << "  submit <message>  Submit a job\n";
        std::cout << "  workers           Show active workers\n";
        std::cout << "  quit              Stop coordinator\n\n";

        std::uint64_t next_job_id = 5000;
        std::string line;

        while (keep_running) {
            std::cout << "coordinator> " << std::flush;

            if (!std::getline(std::cin, line)) {
                break;
            }

            std::istringstream input(line);
            std::string command;
            input >> command;

            if (command == "quit" || command == "exit") {
                break;
            }

            if (command == "workers") {
                std::cout << "Active workers: "
                          << coordinator.worker_count() << '\n';
                continue;
            }

            if (command != "submit") {
                std::cout << "Unknown command\n";
                continue;
            }

            std::string message;
            std::getline(input >> std::ws, message);

            if (message.empty()) {
                std::cout << "Usage: submit <message>\n";
                continue;
            }

            distributed::JobMessage job{};
            job.job_id = next_job_id++;
            job.priority = JobPriority::NORMAL;
            job.task_type = "print";
            job.payload.assign(message.begin(), message.end());

            const auto deadline =
                std::chrono::system_clock::now() +
                std::chrono::seconds(30);

            job.deadline_unix_ms =
                static_cast<std::uint64_t>(
                    std::chrono::duration_cast<
                        std::chrono::milliseconds
                    >(deadline.time_since_epoch()).count()
                );

            if (!coordinator.submit_job(job)) {
                std::cout << "Job submission failed: "
                          << "no available worker or dispatch error\n";
                continue;
            }

            std::cout << "Submitted job " << job.job_id << '\n';

            bool received = false;

            for (int attempt = 0; attempt < 200; ++attempt) {
                const auto result =
                    coordinator.get_job_result(job.job_id);

                if (result.has_value()) {
                    received = true;

                    if (result->status ==
                        distributed::JobResultStatus::COMPLETED) {
                        std::cout << "Job " << job.job_id
                                  << " completed successfully\n";
                    } else {
                        std::cout << "Job " << job.job_id
                                  << " failed: "
                                  << result->error_message << '\n';
                    }

                    break;
                }

                std::this_thread::sleep_for(
                    std::chrono::milliseconds(50)
                );
            }

            if (!received) {
                std::cout << "Timed out waiting for job result\n";
            }
        }

        coordinator.stop();
        std::cout << "\nCoordinator stopped.\n";
        return 0;
    }
    catch (const std::exception& exception) {
        std::cerr << "Coordinator error: "
                  << exception.what() << '\n';

        coordinator.stop();
        return 1;
    }
}
