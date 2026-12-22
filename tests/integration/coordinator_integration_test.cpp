#include "distributed/coordinator.hpp"
#include "distributed/tcp_client.hpp"
#include "distributed/tcp_transport.hpp"

#include <chrono>
#include <cstdint>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

using namespace distributed;

namespace {

void write_u16(std::vector<std::uint8_t>& out, std::uint16_t value) {
    out.push_back(static_cast<std::uint8_t>(value >> 8));
    out.push_back(static_cast<std::uint8_t>(value));
}

void write_u32(std::vector<std::uint8_t>& out, std::uint32_t value) {
    out.push_back(static_cast<std::uint8_t>(value >> 24));
    out.push_back(static_cast<std::uint8_t>(value >> 16));
    out.push_back(static_cast<std::uint8_t>(value >> 8));
    out.push_back(static_cast<std::uint8_t>(value));
}

Message registration_message(
    const std::string& worker_id,
    std::uint32_t capacity
) {
    Message message;
    message.type = MessageType::REGISTER;
    message.request_id = 1;

    write_u16(
        message.payload,
        static_cast<std::uint16_t>(worker_id.size())
    );

    message.payload.insert(
        message.payload.end(),
        worker_id.begin(),
        worker_id.end()
    );

    write_u32(message.payload, capacity);

    return message;
}

bool wait_for_worker_count(
    const Coordinator& coordinator,
    std::size_t expected
) {
    for (int i = 0; i < 100; ++i) {
        if (coordinator.worker_count() == expected) {
            return true;
        }

        std::this_thread::sleep_for(
            std::chrono::milliseconds(10)
        );
    }

    return coordinator.worker_count() == expected;
}

void check(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

} // namespace

int main() {
    constexpr std::uint16_t PORT = 39092;

    try {
        Coordinator coordinator;
        coordinator.start(PORT);

        TcpClient worker1;
        TcpClient worker2;

        worker1.connect_to("127.0.0.1", PORT);

        // Register first worker.
        TcpTransport::send_message(
            worker1.socket_fd(),
            registration_message("worker-1", 4)
        );

        Message response = TcpTransport::receive_message(
            worker1.socket_fd()
        );

        check(
            response.type == MessageType::REGISTER_ACK &&
            response.payload.size() == 1 &&
            response.payload[0] == 1,
            "Worker 1 registration failed"
        );

        check(
            wait_for_worker_count(coordinator, 1),
            "Worker count should be 1"
        );

        // Register a second worker using a duplicate ID.
        worker2.connect_to("127.0.0.1", PORT);

        TcpTransport::send_message(
            worker2.socket_fd(),
            registration_message("worker-1", 2)
        );

        response = TcpTransport::receive_message(
            worker2.socket_fd()
        );

        check(
            response.type == MessageType::REGISTER_ACK &&
            response.payload.size() == 1 &&
            response.payload[0] == 0,
            "Duplicate registration was not rejected"
        );

        check(
            coordinator.worker_count() == 1,
            "Duplicate worker changed registry count"
        );

        // Send heartbeat from registered worker.
        Message heartbeat;
        heartbeat.type = MessageType::HEARTBEAT;
        heartbeat.request_id = 2;

        TcpTransport::send_message(
            worker1.socket_fd(),
            heartbeat
        );

        response = TcpTransport::receive_message(
            worker1.socket_fd()
        );

        check(
            response.type == MessageType::HEARTBEAT_ACK &&
            response.request_id == 2,
            "Heartbeat acknowledgement failed"
        );

        // Disconnect the registered worker.
        worker1.disconnect();

        check(
            wait_for_worker_count(coordinator, 0),
            "Disconnected worker was not removed"
        );

        worker2.disconnect();

        coordinator.stop();

        check(
            !coordinator.is_running(),
            "Coordinator did not stop"
        );

        std::cout
            << "All Coordinator integration tests passed!\n";

        return 0;

    } catch (const std::exception& error) {
        std::cerr
            << "Coordinator integration test failed: "
            << error.what() << '\n';

        return 1;
    }
}
