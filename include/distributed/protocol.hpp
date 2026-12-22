#pragma once

#include "distributed/message.hpp"

#include <cstddef>
#include <cstdint>
#include <vector>

namespace distributed {

class Protocol {
public:
    static constexpr std::size_t HEADER_SIZE = 10;
    static constexpr std::uint32_t MAX_FRAME_SIZE = 1024 * 1024;

    // Encode a Message into a complete TCP frame.
    static std::vector<std::uint8_t> encode(
        const Message& message
    );

    // Decode a complete frame into a Message.
    static Message decode(
        const std::vector<std::uint8_t>& frame
    );
};

} // namespace distributed
