#pragma once

#include <cstdint>

enum class JobStatus : std::uint8_t {
    CREATED,
    SCHEDULED,
    QUEUED,
    RUNNING,
    COMPLETED,
    FAILED,
    CANCELED
};