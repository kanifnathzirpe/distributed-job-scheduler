
#pragma once

#include <cstdint>

namespace distributed {

class TcpServer {
private:
    int server_fd_{-1};

public:
    TcpServer() = default;

    TcpServer(const TcpServer&) = delete;
    TcpServer& operator=(const TcpServer&) = delete;

    ~TcpServer();

    void start(std::uint16_t port);

    // Blocks until a client connects.
    // Returns the connected socket descriptor.
    int accept_connection();

    void stop();

    bool is_running() const noexcept;
};

} // namespace distributed
