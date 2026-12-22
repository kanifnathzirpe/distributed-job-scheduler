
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

# Dependencies
find_package(Threads REQUIRED)
find_package(benchmark REQUIRED)

# ==================================================
# Core Library
# ==================================================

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

target_link_libraries(scheduler_core
    PUBLIC Threads::Threads
)

# ==================================================
# Main Executable
# ==================================================

add_executable(scheduler
    src/main.cpp
)

target_link_libraries(scheduler
    PRIVATE scheduler_core
)

# ==================================================
# Distributed Node Executables
# ==================================================

add_executable(coordinator_node
    apps/coordinator_main.cpp
)

target_link_libraries(coordinator_node
    PRIVATE scheduler_distributed
)

add_executable(worker_node
    apps/worker_main.cpp
)

target_link_libraries(worker_node
    PRIVATE scheduler_distributed
)

# ==================================================
# Distributed Communication Library
# ==================================================

add_library(scheduler_distributed
    src/distributed/protocol.cpp
    src/distributed/tcp_transport.cpp
    src/distributed/tcp_server.cpp
    src/distributed/tcp_client.cpp
    src/distributed/worker_registry.cpp
    src/distributed/coordinator.cpp
    src/distributed/worker.cpp
)

target_include_directories(scheduler_distributed
    PUBLIC
    ${PROJECT_SOURCE_DIR}/include
)

target_link_libraries(scheduler_distributed
    PUBLIC scheduler_core
)

# ==================================================
# Benchmark
# ==================================================

add_executable(scheduler_benchmark
    benchmarks/scheduler_benchmark.cpp
)

target_link_libraries(scheduler_benchmark
    PRIVATE
    scheduler_core
    benchmark::benchmark
)

# ==================================================
# Testing
# ==================================================

enable_testing()

# Worker Pool Smoke Test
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

# Priority Queue Test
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

# Scheduler Pipeline Integration Test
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

# Protocol Unit Test
add_executable(protocol_test
    tests/unit/protocol_test.cpp
)

target_link_libraries(protocol_test
    PRIVATE scheduler_distributed
)

add_test(
    NAME protocol_test
    COMMAND protocol_test
)

# TCP Transport Unit Test
add_executable(tcp_transport_test
    tests/unit/tcp_transport_test.cpp
)

target_link_libraries(tcp_transport_test
    PRIVATE scheduler_distributed
)

add_test(
    NAME tcp_transport_test
    COMMAND tcp_transport_test
)

# TCP Integration Test
add_executable(tcp_integration_test
    tests/integration/tcp_integration_test.cpp
)

target_link_libraries(tcp_integration_test
    PRIVATE scheduler_distributed
)

add_test(
    NAME tcp_integration_test
    COMMAND tcp_integration_test
)

# Worker Registry Unit Test
add_executable(worker_registry_test
    tests/unit/worker_registry_test.cpp
)

target_link_libraries(worker_registry_test
    PRIVATE scheduler_distributed
)

add_test(
    NAME worker_registry_test
    COMMAND worker_registry_test
)


add_executable(coordinator_integration_test
    tests/integration/coordinator_integration_test.cpp
)

target_link_libraries(coordinator_integration_test
    PRIVATE scheduler_distributed
)

add_test(
    NAME coordinator_integration_test
    COMMAND coordinator_integration_test
)

add_executable(distributed_execution_test
    tests/integration/distributed_execution_test.cpp
)

target_link_libraries(distributed_execution_test
    PRIVATE scheduler_distributed scheduler_core
)

add_test(
    NAME distributed_execution_test
    COMMAND distributed_execution_test
)

add_executable(multi_worker_integration_test
    tests/integration/multi_worker_integration_test.cpp
)

target_link_libraries(multi_worker_integration_test
    PRIVATE scheduler_distributed scheduler_core
)

add_test(
    NAME multi_worker_integration_test
    COMMAND multi_worker_integration_test
)

add_executable(worker_failure_test
    tests/integration/worker_failure_test.cpp
)

target_link_libraries(worker_failure_test
    PRIVATE scheduler_distributed scheduler_core
)

add_test(
    NAME worker_failure_test
    COMMAND worker_failure_test
)