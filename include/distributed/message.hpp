#pragma once

#include "core/job_priority.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace distributed {

enum class MessageType : std::uint16_t {
    REGISTER = 1,
    REGISTER_ACK,
    HEARTBEAT,
    HEARTBEAT_ACK,
    SUBMIT_JOB,
    EXECUTE_JOB,
    JOB_ACK,
    JOB_RESULT,
    ERROR
};

enum class JobResultStatus : std::uint8_t {
    COMPLETED = 1,
    FAILED
};

struct JobMessage {
    std::uint64_t job_id{0};

    JobPriority priority{JobPriority::NORMAL};

    // Unix timestamp in milliseconds.
    std::uint64_t deadline_unix_ms{0};

    // Identifies a task handler registered on the worker.
    std::string task_type;

    // Application-specific serialized input.
    std::vector<std::uint8_t> payload;
};

struct Message {
    MessageType type{MessageType::ERROR};

    std::uint64_t request_id{0};

    std::vector<std::uint8_t> payload;
};

struct WorkerRegistration {
    std::string worker_id;

    std::uint32_t capacity{1};
};

struct JobAcknowledgement {
    std::uint64_t job_id{0};

    bool accepted{false};

    std::string error_message;
};

struct JobResult {
    std::uint64_t job_id{0};

    JobResultStatus status{JobResultStatus::FAILED};

    std::string error_message;
};

} // namespace distributed
