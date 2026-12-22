#include "distributed/worker.hpp"

#include <chrono>
#include <csignal>
#include <cstdint>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include <limits>

namespace {
volatile std::sig_atomic_t keep_running = 1;

void handle_signal(int) {
    keep_running = 0;
}

constexpr std::uint16_t DEFAULT_PORT = 39000;
}

int main(int argc, char* argv[]) {
    if (argc < 2) {
        std::cerr
            << "Usage: worker_node <worker_id> [host] [port] [capacity]\n";
        return 1;
    }

    const std::string worker_id = argv[1];
    const std::string host = argc >= 3 ? argv[2] : "127.0.0.1";

    std::uint16_t port = DEFAULT_PORT;
    std::uint32_t capacity = 2;

    try {
        if (argc >= 4) {
            const unsigned long parsed = std::stoul(argv[3]);

            if (parsed == 0 || parsed > 65535) {
                throw std::out_of_range("Invalid port");
            }

            port = static_cast<std::uint16_t>(parsed);
        }

        if (argc >= 5) {
            const unsigned long parsed = std::stoul(argv[4]);

            if (parsed == 0 ||
                parsed > std::numeric_limits<std::uint32_t>::max()) {
                throw std::out_of_range("Invalid capacity");
            }

            capacity = static_cast<std::uint32_t>(parsed);
        }
    }
    catch (...) {
        std::cerr
            << "Usage: worker_node <worker_id> [host] [port] [capacity]\n";
        return 1;
    }

    std::signal(SIGINT, handle_signal);
    std::signal(SIGTERM, handle_signal);

    try {
        distributed::Worker worker(worker_id, capacity);

        // Register the task type supported by this worker.
        worker.register_handler(
            "print",
            [](const std::vector<std::uint8_t>& payload) {
                const std::string message(
                    payload.begin(),
                    payload.end()
                );

                std::cout << "[Task executed] "
                          << message << '\n';
            }
        );

        std::cout << "Starting worker: " << worker_id << '\n';
        std::cout << "Connecting to " << host
                  << ':' << port << '\n';

        worker.connect(host, port);

        std::cout << "Worker is running. Press Ctrl+C to stop.\n";

        while (keep_running) {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(200)
            );
        }

        worker.stop();

        std::cout << "Worker stopped: " << worker_id << '\n';
        return 0;
    }
    catch (const std::exception& exception) {
        std::cerr << "Worker error: "
                  << exception.what() << '\n';
        return 1;
    }
}
