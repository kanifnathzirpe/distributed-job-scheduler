
#include "distributed/tcp_server.hpp"

#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <unistd.h>

namespace distributed {

TcpServer::~TcpServer() {
    stop();
}

void TcpServer::start(std::uint16_t port) {
    if (server_fd_ != -1) {
        throw std::runtime_error("Server already started");
    }

    server_fd_ = ::socket(
        AF_INET,
        SOCK_STREAM | SOCK_CLOEXEC,
        0
    );

    if (server_fd_ < 0) {
        throw std::runtime_error(
            "Socket creation failed: " +
            std::string(std::strerror(errno))
        );
    }

    int reuse = 1;

    if (::setsockopt(
            server_fd_,
            SOL_SOCKET,
            SO_REUSEADDR,
            &reuse,
            sizeof(reuse)
        ) < 0) {
        stop();
        throw std::runtime_error("setsockopt failed");
    }

    sockaddr_in address{};

    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_ANY);
    address.sin_port = htons(port);

    if (::bind(
            server_fd_,
            reinterpret_cast<sockaddr*>(&address),
            sizeof(address)
        ) < 0) {
        const std::string error = std::strerror(errno);
        stop();
        throw std::runtime_error("Bind failed: " + error);
    }

    if (::listen(server_fd_, SOMAXCONN) < 0) {
        const std::string error = std::strerror(errno);
        stop();
        throw std::runtime_error("Listen failed: " + error);
    }
}

int TcpServer::accept_connection() {
    if (server_fd_ < 0) {
        throw std::runtime_error("Server is not running");
    }

    while (true) {
        const int client_fd = ::accept4(
            server_fd_,
            nullptr,
            nullptr,
            SOCK_CLOEXEC
        );

        if (client_fd >= 0) {
            return client_fd;
        }

        if (errno == EINTR) {
            continue;
        }

        throw std::runtime_error(
            "Accept failed: " +
            std::string(std::strerror(errno))
        );
    }
}

void TcpServer::stop() {
    if (server_fd_ >= 0) {
        ::shutdown(server_fd_, SHUT_RDWR);
        ::close(server_fd_);
        server_fd_ = -1;
    }
}

bool TcpServer::is_running() const noexcept {
    return server_fd_ >= 0;
}

} // namespace distributed
