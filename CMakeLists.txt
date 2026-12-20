cmake_minimum_required(VERSION 3.20)

project(
    DistributedJobScheduler
    VERSION 0.1.0
    LANGUAGES CXX
)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# Export compile commands for tooling
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Compiler warnings
add_compile_options(
    -Wall
    -Wextra
    -Wpedantic
)

# Core library
add_library(scheduler_core
    src/core/job.cpp
    src/scheduler/min_heap_scheduler.cpp
    src/scheduler/timing_wheel.cpp
)

target_include_directories(scheduler_core
    PUBLIC
    ${PROJECT_SOURCE_DIR}/include
)

# Main executable
add_executable(scheduler
    src/main.cpp
)

target_link_libraries(scheduler
    PRIVATE scheduler_core
)