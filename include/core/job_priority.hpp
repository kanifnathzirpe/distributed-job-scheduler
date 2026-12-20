#pragma once

#include <cstdint>

enum class JobPriority : std::uint8_t {
    LOW = 0,
    NORMAL = 1,
    HIGH = 2,
    CRITICAL = 3
};