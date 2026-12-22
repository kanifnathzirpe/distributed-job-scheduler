
#pragma once

#include <cstdint>
#include <string>

namespace distributed {

class TcpClient {
private:
    int socket_fd_{-1};

public:
    TcpClient() = default;

    TcpClient(const TcpClient&) = delete;
    TcpClient& operator=(const TcpClient&) = delete;

    ~TcpClient();

    void connect_to(
        const std::string& host,
        std::uint16_t port
    );

    void disconnect();

    int socket_fd() const noexcept;

    bool is_connected() const noexcept;
};

} // namespace distributed
