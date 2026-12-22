
#include "distributed/protocol.hpp"

#include <cstdint>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

int failures = 0;

void check(bool condition, const std::string& name) {
    if (!condition) {
        std::cerr << "[FAIL] " << name << '\n';
        ++failures;
    } else {
        std::cout << "[PASS] " << name << '\n';
    }
}

template <typename Function>
void check_throws(
    Function&& function,
    const std::string& name
) {
    try {
        function();
        check(false, name);
    } catch (const std::exception&) {
        check(true, name);
    }
}

} // namespace

int main() {
    using namespace distributed;

    // Test 1: Normal round-trip.
    Message original;
    original.type = MessageType::EXECUTE_JOB;
    original.request_id = 123456;
    original.payload = {10, 20, 30, 40, 50};

    const auto encoded = Protocol::encode(original);
    const auto decoded = Protocol::decode(encoded);

    check(
        decoded.type == original.type &&
        decoded.request_id == original.request_id &&
        decoded.payload == original.payload,
        "Normal message round-trip"
    );

    // Test 2: Empty payload.
    Message empty_message;
    empty_message.type = MessageType::HEARTBEAT;
    empty_message.request_id = 99;

    const auto empty_encoded =
        Protocol::encode(empty_message);

    const auto empty_decoded =
        Protocol::decode(empty_encoded);

    check(
        empty_decoded.type == MessageType::HEARTBEAT &&
        empty_decoded.request_id == 99 &&
        empty_decoded.payload.empty(),
        "Empty payload round-trip"
    );

    // Test 3: Large payload.
    Message large_message;
    large_message.type = MessageType::SUBMIT_JOB;
    large_message.request_id = 500;

    large_message.payload.resize(100000, 42);

    const auto large_encoded =
        Protocol::encode(large_message);

    const auto large_decoded =
        Protocol::decode(large_encoded);

    check(
        large_decoded.payload == large_message.payload,
        "Large payload round-trip"
    );

    // Test 4: Invalid message type.
    Message invalid_message;
    invalid_message.type = static_cast<MessageType>(999);

    check_throws(
        [&] {
            Protocol::encode(invalid_message);
        },
        "Invalid message type rejected"
    );

    // Test 5: Frame too small.
    check_throws(
        [] {
            Protocol::decode({0, 0, 0, 1});
        },
        "Incomplete frame rejected"
    );

    // Test 6: Frame length mismatch.
    check_throws(
        [] {
            Protocol::decode({
                0, 0, 0, 10,
                0, 1, 0, 0, 0, 0, 0, 0, 0
            });
        },
        "Frame length mismatch rejected"
    );

    // Test 7: Unknown message type in frame.
    check_throws(
        [] {
            Protocol::decode({
                0, 0, 0, 10,
                0x03, 0xE7,
                0, 0, 0, 0, 0, 0, 0, 0
            });
        },
        "Unknown message type rejected"
    );

    // Test 8: Oversized payload.
    check_throws(
        [] {
            Message oversized;
            oversized.type = MessageType::SUBMIT_JOB;
            oversized.payload.resize(
                Protocol::MAX_FRAME_SIZE,
                1
            );

            Protocol::encode(oversized);
        },
        "Oversized message rejected"
    );

    std::cout << "\nFailures: " << failures << '\n';

    return failures == 0 ? 0 : 1;
}
