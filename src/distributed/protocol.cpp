#include "distributed/protocol.hpp"

#include <limits>
#include <stdexcept>

namespace distributed {
namespace {

void write_u16(
    std::vector<std::uint8_t>& out,
    std::uint16_t value
) {
    out.push_back(static_cast<std::uint8_t>(value >> 8));
    out.push_back(static_cast<std::uint8_t>(value));
}

void write_u32(
    std::vector<std::uint8_t>& out,
    std::uint32_t value
) {
    for (int shift = 24; shift >= 0; shift -= 8) {
        out.push_back(
            static_cast<std::uint8_t>(value >> shift)
        );
    }
}

void write_u64(
    std::vector<std::uint8_t>& out,
    std::uint64_t value
) {
    for (int shift = 56; shift >= 0; shift -= 8) {
        out.push_back(
            static_cast<std::uint8_t>(value >> shift)
        );
    }
}

std::uint16_t read_u16(
    const std::vector<std::uint8_t>& data,
    std::size_t& pos
) {
    if (data.size() - pos < 2) {
        throw std::runtime_error("Incomplete uint16");
    }

    const auto value =
        (static_cast<std::uint16_t>(data[pos]) << 8) |
        static_cast<std::uint16_t>(data[pos + 1]);

    pos += 2;
    return value;
}

std::uint32_t read_u32(
    const std::vector<std::uint8_t>& data,
    std::size_t& pos
) {
    if (data.size() - pos < 4) {
        throw std::runtime_error("Incomplete uint32");
    }

    std::uint32_t value = 0;

    for (int i = 0; i < 4; ++i) {
        value = (value << 8) | data[pos++];
    }

    return value;
}

std::uint64_t read_u64(
    const std::vector<std::uint8_t>& data,
    std::size_t& pos
) {
    if (data.size() - pos < 8) {
        throw std::runtime_error("Incomplete uint64");
    }

    std::uint64_t value = 0;

    for (int i = 0; i < 8; ++i) {
        value = (value << 8) | data[pos++];
    }

    return value;
}

bool valid_message_type(std::uint16_t type) {
    return type >=
               static_cast<std::uint16_t>(MessageType::REGISTER) &&
           type <=
               static_cast<std::uint16_t>(MessageType::ERROR);
}

} // namespace

std::vector<std::uint8_t> Protocol::encode(
    const Message& message
) {
    const auto type =
        static_cast<std::uint16_t>(message.type);

    if (!valid_message_type(type)) {
        throw std::invalid_argument("Invalid message type");
    }

    constexpr std::size_t FIXED_SIZE = 10;

    if (message.payload.size() > MAX_FRAME_SIZE - FIXED_SIZE) {
        throw std::length_error("Message payload too large");
    }

    const auto body_size =
        FIXED_SIZE + message.payload.size();

    std::vector<std::uint8_t> frame;
    frame.reserve(4 + body_size);

    write_u32(
        frame,
        static_cast<std::uint32_t>(body_size)
    );

    write_u16(frame, type);
    write_u64(frame, message.request_id);

    frame.insert(
        frame.end(),
        message.payload.begin(),
        message.payload.end()
    );

    return frame;
}

Message Protocol::decode(
    const std::vector<std::uint8_t>& frame
) {
    if (frame.size() < 4 + HEADER_SIZE) {
        throw std::runtime_error("Frame too small");
    }

    std::size_t pos = 0;

    const auto body_size = read_u32(frame, pos);

    if (
        body_size < HEADER_SIZE ||
        body_size > MAX_FRAME_SIZE
    ) {
        throw std::runtime_error("Invalid frame length");
    }

    if (frame.size() != 4 + body_size) {
        throw std::runtime_error("Frame length mismatch");
    }

    const auto raw_type = read_u16(frame, pos);

    if (!valid_message_type(raw_type)) {
        throw std::runtime_error("Unknown message type");
    }

    Message message;

    message.type = static_cast<MessageType>(raw_type);
    message.request_id = read_u64(frame, pos);

    message.payload.assign(
        frame.begin() + static_cast<std::ptrdiff_t>(pos),
        frame.end()
    );

    return message;
}

} // namespace distributed
