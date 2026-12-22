#pragma once

#include "distributed/message.hpp"

#include <sys/types.h>

namespace distributed {

class TcpTransport {
public:
    // Send one complete framed message.
    static void send_message(
        int socket_fd,
        const Message& message
    );

    // Receive one complete framed message.
    static Message receive_message(int socket_fd);

private:
    static void send_all(
        int socket_fd,
        const std::uint8_t* data,
        std::size_t size
    );

    static void receive_all(
        int socket_fd,
        std::uint8_t* data,
        std::size_t size
    );
};

} // namespace distributed
