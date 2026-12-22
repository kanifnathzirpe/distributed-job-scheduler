
#include "distributed/tcp_client.hpp"

#include <cerrno>
#include <cstring>
#include <stdexcept>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

namespace distributed {

TcpClient::~TcpClient() {
    disconnect();
}

void TcpClient::connect_to(
    const std::string& host,
    std::uint16_t port
) {
    if (socket_fd_ >= 0) {
        throw std::runtime_error("Client already connected");
    }

    socket_fd_ = ::socket(
        AF_INET,
        SOCK_STREAM | SOCK_CLOEXEC,
        0
    );

    if (socket_fd_ < 0) {
        throw std::runtime_error("Socket creation failed");
    }

    sockaddr_in address{};

    address.sin_family = AF_INET;
    address.sin_port = htons(port);

    if (::inet_pton(
            AF_INET,
            host.c_str(),
            &address.sin_addr
        ) != 1) {
        disconnect();
        throw std::runtime_error("Invalid IPv4 address");
    }

    if (::connect(
            socket_fd_,
            reinterpret_cast<sockaddr*>(&address),
            sizeof(address)
        ) < 0) {
        const std::string error = std::strerror(errno);
        disconnect();
        throw std::runtime_error("Connection failed: " + error);
    }
}

void TcpClient::disconnect() {
    if (socket_fd_ >= 0) {
        ::close(socket_fd_);
        socket_fd_ = -1;
    }
}

int TcpClient::socket_fd() const noexcept {
    return socket_fd_;
}

bool TcpClient::is_connected() const noexcept {
    return socket_fd_ >= 0;
}

} // namespace distributed
