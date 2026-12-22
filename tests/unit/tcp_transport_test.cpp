#include "distributed/tcp_transport.hpp"

#include <sys/socket.h>
#include <unistd.h>

#include <exception>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

int main() {
    using namespace distributed;

    int sockets[2];

    if (::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets) < 0) {
        std::cerr << "socketpair failed\n";
        return 1;
    }

    int failures = 0;
    std::exception_ptr sender_error;

    std::thread sender([&] {
        try {
            Message first;
            first.type = MessageType::HEARTBEAT;
            first.request_id = 101;
            first.payload = {1, 2, 3};

            Message second;
            second.type = MessageType::EXECUTE_JOB;
            second.request_id = 102;
            second.payload = {10, 20, 30, 40};

            TcpTransport::send_message(sockets[0], first);
            TcpTransport::send_message(sockets[0], second);
        } catch (...) {
            sender_error = std::current_exception();
        }

        ::shutdown(sockets[0], SHUT_WR);
    });

    try {
        const Message first =
            TcpTransport::receive_message(sockets[1]);

        const Message second =
            TcpTransport::receive_message(sockets[1]);

        if (
            first.type != MessageType::HEARTBEAT ||
            first.request_id != 101 ||
            first.payload != std::vector<std::uint8_t>{1, 2, 3}
        ) {
            std::cerr << "[FAIL] First message\n";
            ++failures;
        } else {
            std::cout << "[PASS] First message received\n";
        }

        if (
            second.type != MessageType::EXECUTE_JOB ||
            second.request_id != 102 ||
            second.payload !=
                std::vector<std::uint8_t>{10, 20, 30, 40}
        ) {
            std::cerr << "[FAIL] Second message\n";
            ++failures;
        } else {
            std::cout << "[PASS] Second message received\n";
        }

    } catch (const std::exception& error) {
        std::cerr << "[FAIL] Receive: " << error.what() << '\n';
        ++failures;
    }

    sender.join();

    if (sender_error) {
        try {
            std::rethrow_exception(sender_error);
        } catch (const std::exception& error) {
            std::cerr << "[FAIL] Send: " << error.what() << '\n';
            ++failures;
        }
    }

    ::close(sockets[0]);
    ::close(sockets[1]);

    std::cout << "\nFailures: " << failures << '\n';

    return failures == 0 ? 0 : 1;
}
