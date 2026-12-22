#include "distributed/tcp_transport.hpp"
#include "distributed/protocol.hpp"

#include <cerrno>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <vector>
#include <cstring> 
#include <cstddef>

namespace distributed {

void TcpTransport::send_all(
    int socket_fd,
    const std::uint8_t* data,
    std::size_t size
) {
    std::size_t total_sent = 0;

    while (total_sent < size) {
        const ssize_t sent = ::send(
            socket_fd,
            data + total_sent,
            size - total_sent,
            MSG_NOSIGNAL
        );

        if (sent < 0) {
            if (errno == EINTR) {
                continue;
            }

            throw std::runtime_error(
                "TCP send failed: " +
                std::string(std::strerror(errno))
            );
        }

        if (sent == 0) {
            throw std::runtime_error(
                "TCP connection closed during send"
            );
        }

        total_sent += static_cast<std::size_t>(sent);
    }
}

void TcpTransport::receive_all(
    int socket_fd,
    std::uint8_t* data,
    std::size_t size
) {
    std::size_t total_received = 0;

    while (total_received < size) {
        const ssize_t received = ::recv(
            socket_fd,
            data + total_received,
            size - total_received,
            0
        );

        if (received < 0) {
            if (errno == EINTR) {
                continue;
            }

            throw std::runtime_error(
                "TCP receive failed: " +
                std::string(std::strerror(errno))
            );
        }

        if (received == 0) {
            throw std::runtime_error(
                total_received == 0
                    ? "TCP connection closed"
                    : "TCP connection closed mid-frame"
            );
        }

        total_received +=
            static_cast<std::size_t>(received);
    }
}

void TcpTransport::send_message(
    int socket_fd,
    const Message& message
) {
    const auto frame = Protocol::encode(message);

    send_all(
        socket_fd,
        frame.data(),
        frame.size()
    );
}

Message TcpTransport::receive_message(int socket_fd) {
    // Read the 4-byte frame length first.
    std::uint8_t prefix[4];

    receive_all(socket_fd, prefix, sizeof(prefix));

    const std::uint32_t body_size =
        (static_cast<std::uint32_t>(prefix[0]) << 24) |
        (static_cast<std::uint32_t>(prefix[1]) << 16) |
        (static_cast<std::uint32_t>(prefix[2]) << 8) |
        static_cast<std::uint32_t>(prefix[3]);

    if (
        body_size < Protocol::HEADER_SIZE ||
        body_size > Protocol::MAX_FRAME_SIZE
    ) {
        throw std::runtime_error(
            "Invalid TCP frame size"
        );
    }

    // Read the remaining frame body.
    std::vector<std::uint8_t> frame(4 + body_size);

    for (std::size_t i = 0; i < 4; ++i) {
        frame[i] = prefix[i];
    }

    receive_all(
        socket_fd,
        frame.data() + 4,
        body_size
    );

    return Protocol::decode(frame);
}

} // namespace distributed
