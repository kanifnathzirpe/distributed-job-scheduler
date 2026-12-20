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

find_package(Threads REQUIRED)

# Core library
add_library(scheduler_core
    src/core/job.cpp
    src/scheduler/min_heap_scheduler.cpp
    src/scheduler/timing_wheel.cpp
    src/worker/thread_pool.cpp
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

target_link_libraries(scheduler_core
    PUBLIC Threads::Threads
)

enable_testing()

add_executable(worker_pool_smoke
    tests/unit/worker_pool_smoke.cpp
)

target_link_libraries(worker_pool_smoke
    PRIVATE scheduler_core
)

add_test(
    NAME worker_pool_smoke
    COMMAND worker_pool_smoke
)

add_executable(priority_queue_test
    tests/unit/priority_queue_test.cpp
)

target_link_libraries(priority_queue_test
    PRIVATE scheduler_core
)

add_test(
    NAME priority_queue_test
    COMMAND priority_queue_test
)

add_executable(scheduler_pipeline_test
    tests/integration/scheduler_pipeline_test.cpp
)

target_link_libraries(scheduler_pipeline_test
    PRIVATE scheduler_core
)

add_test(
    NAME scheduler_pipeline_test
    COMMAND scheduler_pipeline_test
)

find_package(benchmark REQUIRED)

add_executable(scheduler_benchmark
    benchmarks/scheduler_benchmark.cpp
)

target_link_libraries(scheduler_benchmark
    PRIVATE
    scheduler_core
    benchmark::benchmark
)