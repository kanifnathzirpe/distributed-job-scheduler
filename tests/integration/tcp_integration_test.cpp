#include "distributed/tcp_server.hpp"
#include "distributed/tcp_client.hpp"
#include "distributed/tcp_transport.hpp"

#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <exception>
#include <iostream>
#include <thread>
#include <vector>

int main() {
    using namespace distributed;

    constexpr std::uint16_t PORT = 39091;

    TcpServer server;

    try {
        server.start(PORT);
    } catch (const std::exception& e) {
        std::cerr << "Server startup failed: "
                  << e.what() << '\n';
        return 1;
    }

    int failures = 0;
    std::exception_ptr server_error;

    std::thread server_thread([&] {
        int client_fd = -1;

        try {
            client_fd = server.accept_connection();

            Message first =
                TcpTransport::receive_message(client_fd);

            Message second =
                TcpTransport::receive_message(client_fd);

            if (
                first.type != MessageType::REGISTER ||
                first.request_id != 101 ||
                first.payload !=
                    std::vector<std::uint8_t>{1, 2, 3}
            ) {
                throw std::runtime_error(
                    "First message mismatch"
                );
            }

            if (
                second.type != MessageType::HEARTBEAT ||
                second.request_id != 102
            ) {
                throw std::runtime_error(
                    "Second message mismatch"
                );
            }

            Message response;
            response.type = MessageType::REGISTER_ACK;
            response.request_id = 101;
            response.payload = {9, 8, 7};

            TcpTransport::send_message(client_fd, response);

            ::shutdown(client_fd, SHUT_RDWR);
            ::close(client_fd);
        } catch (...) {
            if (client_fd >= 0) {
                ::close(client_fd);
            }

            server_error = std::current_exception();
        }
    });

    try {
        // Retry connection briefly while server thread starts.
        TcpClient client;
        bool connected = false;

        for (int attempt = 0; attempt < 50; ++attempt) {
            try {
                client.connect_to("127.0.0.1", PORT);
                connected = true;
                break;
            } catch (const std::exception&) {
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(20)
                );
            }
        }

        if (!connected) {
            throw std::runtime_error(
                "Could not connect to TCP server"
            );
        }

        Message first;
        first.type = MessageType::REGISTER;
        first.request_id = 101;
        first.payload = {1, 2, 3};

        Message second;
        second.type = MessageType::HEARTBEAT;
        second.request_id = 102;

        TcpTransport::send_message(client.socket_fd(), first);
        TcpTransport::send_message(client.socket_fd(), second);

        Message response =
            TcpTransport::receive_message(client.socket_fd());

        if (
            response.type != MessageType::REGISTER_ACK ||
            response.request_id != 101 ||
            response.payload !=
                std::vector<std::uint8_t>{9, 8, 7}
        ) {
            throw std::runtime_error(
                "Server response mismatch"
            );
        }

        std::cout << "[PASS] TCP connection established\n";
        std::cout << "[PASS] Two messages sent successfully\n";
        std::cout << "[PASS] Server response received\n";

    } catch (const std::exception& e) {
        std::cerr << "[FAIL] " << e.what() << '\n';
        ++failures;
    }

    server_thread.join();

    if (server_error) {
        try {
            std::rethrow_exception(server_error);
        } catch (const std::exception& e) {
            std::cerr << "[FAIL] Server: "
                      << e.what() << '\n';
            ++failures;
        }
    }

    server.stop();

    std::cout << "\nFailures: " << failures << '\n';

    return failures == 0 ? 0 : 1;
}
