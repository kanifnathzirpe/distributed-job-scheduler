# Distributed Job Scheduler

A high-performance job scheduling system built with **C++20**, focusing on concurrent execution, efficient task scheduling, priority-based dispatch, and performance benchmarking.

The project explores core systems-programming concepts used in distributed infrastructure and latency-sensitive backend systems.

---

## Overview

The scheduler provides multiple scheduling strategies and a multithreaded execution engine.

Its current implementation includes:

- **MinHeap Scheduler** — schedules jobs according to execution deadlines.
- **Hierarchical Timing Wheel** — uses a multi-level timing wheel for time-based scheduling.
- **Thread Pool** — executes jobs concurrently using a fixed number of worker threads.
- **Priority-Based Execution** — prioritizes queued jobs according to their priority.
- **Job Lifecycle Management** — tracks job states and supports cancellation.
- **Performance Benchmarking** — compares scheduling throughput across different workloads.

The project is being developed incrementally, starting with a reliable scheduling core before introducing distributed coordination and worker-node communication.

## Architecture

```text
                  Job Submission
                        |
                        v
                +----------------+
                |    Job Model   |
                |----------------|
                | Job ID         |
                | Priority       |
                | Deadline       |
                | Status         |
                +----------------+
                        |
             +----------+----------+
             |                     |
             v                     v
     +---------------+    +-------------------+
     | MinHeap       |    | Hierarchical      |
     | Scheduler     |    | Timing Wheel      |
     +---------------+    +-------------------+
             |                     |
             +----------+----------+
                        |
                        v
                +----------------+
                |  Ready Jobs    |
                +----------------+
                        |
                        v
                +----------------+
                |  Thread Pool   |
                |----------------|
                | Worker Threads |
                | Task Queue     |
                | Priority       |
                +----------------+
                        |
                        v
                +----------------+
                | Job Execution  |
                +----------------+
                        |
                        v
             COMPLETED / FAILED
```

## Core Components

### 1. Job Model

Each job contains:

- Unique job identifier
- Execution priority
- Scheduled execution time
- Callable task
- Atomic lifecycle status

Supported job states:

```text
CREATED
   |
   v
SCHEDULED
   |
   v
QUEUED
   |
   v
RUNNING
  /   \
 v     v
COMPLETED  FAILED

Cancellation is supported before execution.
```

The job model uses atomic state management to support concurrent lifecycle operations.

### 2. MinHeap Scheduler

A thread-safe scheduler implemented using `std::priority_queue`.

Scheduling order:

1. Earlier execution deadline first.
2. Higher priority first when deadlines are equal.
3. Lower job ID first when both deadline and priority are equal.

**Complexity:**

| Operation | Complexity |
|---|---|
| Insert job | O(log N) |
| Retrieve next job | O(log N) |
| Peek next job | O(1) |

### 3. Hierarchical Timing Wheel

A multi-level timing wheel designed for efficient time-based job scheduling.

Implementation characteristics:

- Four hierarchical levels.
- 256 slots per level.
- 1 ms tick resolution.
- Cascading between wheel levels.
- Job-location tracking.
- Lazy handling of cancelled jobs.

Theoretical configured horizon: approximately 49.7 days at 1 ms tick resolution.

The current implementation is a prototype; large clock jumps and boundary conditions require further validation and optimization.

### 4. Worker Thread Pool

A fixed-size worker pool built using C++ standard concurrency primitives.

Technologies:

- `std::thread`
- `std::mutex`
- `std::condition_variable`
- `std::priority_queue`

Features:

- Concurrent task execution.
- Thread-safe task submission.
- Priority-based queued execution.
- Graceful shutdown.
- Exception handling.
- Job completion and failure status updates.

**Priority behavior:** Higher-priority jobs are selected before lower-priority jobs waiting in the queue. Running tasks are not preempted.

### 5. Priority-Based Execution

Supported priority levels:

| Priority | Value |
|---|---:|
| LOW | 0 |
| NORMAL | 1 |
| HIGH | 2 |
| CRITICAL | 3 |

Jobs with equal priority are executed in FIFO submission order.

Priority scheduling currently applies to queued jobs, not to tasks that are already running.

---

## Technology Stack

| Category | Technologies |
|---|---|
| Language | C++20 |
| Build System | CMake |
| Build Tool | Ninja |
| Concurrency | STL Threads, Mutexes, Condition Variables, Atomics |
| Data Structures | Priority Queue, Heap, Arrays, Lists, Hash Maps |
| Testing | CTest |
| Benchmarking | Google Benchmark |
| Debugging | GDB |
| Version Control | Git, GitHub |

---

## Project Structure

```text
Distributed Job Scheduler/
│
├── benchmarks/
│   ├── scheduler_benchmark.cpp
│   └── results.json
│
├── docs/
│   └── benchmarks.md
│
├── include/
│   ├── core/
│   │   ├── job.hpp
│   │   ├── job_priority.hpp
│   │   └── job_status.hpp
│   │
│   ├── scheduler/
│   │   ├── min_heap_scheduler.hpp
│   │   └── timing_wheel.hpp
│   │
│   └── worker/
│       └── thread_pool.hpp
│
├── src/
│   ├── core/
│   │   └── job.cpp
│   │
│   ├── scheduler/
│   │   ├── min_heap_scheduler.cpp
│   │   └── timing_wheel.cpp
│   │
│   └── worker/
│       └── thread_pool.cpp
│
├── tests/
│   ├── unit/
│   │   ├── worker_pool_smoke.cpp
│   │   └── priority_queue_test.cpp
│   │
│   └── integration/
│       └── scheduler_pipeline_test.cpp
│
├── CMakeLists.txt
├── .gitignore
└── README.md
```

---

## Getting Started

### Prerequisites

- Linux (Ubuntu recommended)
- C++20-compatible compiler
- CMake
- Ninja
- Git

For benchmarking, Google Benchmark is also required.

Install dependencies on Ubuntu:

```bash
sudo apt update

sudo apt install -y \
    build-essential \
    cmake \
    ninja-build \
    git \
    libbenchmark-dev
```

### Clone the Repository

```bash
git clone https://github.com/kanifnathzirpe/distributed-job-scheduler.git

cd distributed-job-scheduler
```

### Build the Project

Configure a Release build:

```bash
cmake -S . -B build -G Ninja \
    -DCMAKE_BUILD_TYPE=Release
```

Compile:

```bash
cmake --build build
```

### Run Tests

```bash
ctest --test-dir build --output-on-failure
```

The test suite currently covers:

- Worker pool execution and shutdown.
- Exception handling.
- Priority-based execution ordering.
- MinHeap scheduler and worker pool integration.
- Timing Wheel and worker pool integration.

---

## Performance Benchmarks

The project includes Google Benchmark tests comparing the MinHeap Scheduler and Hierarchical Timing Wheel.

### Run Benchmarks

```bash
./build/scheduler_benchmark \
    --benchmark_repetitions=3 \
    --benchmark_report_aggregates_only=true
```

Export benchmark results:

```bash
./build/scheduler_benchmark \
    --benchmark_repetitions=3 \
    --benchmark_out=benchmarks/results.json \
    --benchmark_out_format=json
```

### Initial Results

The following are preliminary measurements from an Intel Core i5-1340P system, using three benchmark repetitions.

| Jobs | MinHeap | Timing Wheel |
|---:|---:|---:|
| 1,000 | 112.143 µs | 133.548 µs |
| 10,000 | 1.561 ms | 1.811 ms |
| 50,000 | 9.519 ms | 11.750 ms |

These measurements represent the complete job creation, insertion, and draining cycle.

**Important:** These are preliminary results, not production performance claims. CPU frequency scaling was enabled, and Google Benchmark reported that its library was built as DEBUG. Controlled Release benchmarking is still required.

Detailed methodology and results:

[Benchmark Documentation](docs/benchmarks.md)

---

## Engineering Concepts Demonstrated

This project explores practical systems-programming concepts:

- Concurrent programming in modern C++.
- Thread-safe data structures.
- Atomic state transitions.
- Scheduling algorithms.
- Priority queues and hierarchical timing wheels.
- Producer-consumer patterns.
- Graceful thread-pool shutdown.
- Exception-safe task execution.
- Integration testing.
- Performance measurement and profiling.

---

## Development Roadmap

The project is being developed in incremental milestones.

### Phase 1 — Core Scheduling Engine

- [x] C++20 project setup
- [x] Job model and lifecycle
- [x] Thread-safe MinHeap scheduler
- [x] Hierarchical Timing Wheel
- [x] Worker thread pool
- [x] Priority-based execution
- [x] Unit and integration tests
- [x] Initial performance benchmarks

### Phase 2 — Distributed Architecture

- [ ] Coordinator node
- [ ] Worker node abstraction
- [ ] TCP-based communication
- [ ] Job serialization and deserialization
- [ ] Worker registration
- [ ] Heartbeat mechanism
- [ ] Job dispatch and acknowledgement

### Phase 3 — Reliability and Fault Tolerance

- [ ] Worker failure detection
- [ ] Job retry mechanism
- [ ] Job recovery
- [ ] Timeout handling
- [ ] Duplicate execution protection
- [ ] Persistent job metadata

### Phase 4 — Performance and Observability

- [ ] Concurrent scheduling benchmarks
- [ ] Scheduling latency measurement
- [ ] Throughput optimization
- [ ] Memory profiling
- [ ] CPU profiling
- [ ] Metrics and monitoring
- [ ] Stress testing

---

## Design Goals

The long-term goals are to build a scheduler that demonstrates:

1. Efficient time-based scheduling.
2. Concurrent job execution.
3. Predictable priority-based dispatch.
4. Distributed worker coordination.
5. Fault tolerance and recovery.
6. Measurable performance under different workloads.

The current repository represents the scheduling-core milestone. Distributed execution and production-grade reliability are planned extensions, not completed features.

---

## Contributing

Contributions, suggestions, and discussions are welcome.

For significant changes:

1. Open an issue describing the proposed improvement.
2. Keep implementations modular.
3. Add tests for new functionality.
4. Include benchmark evidence for performance-related changes.

---

## Author

**Kanifnath Zirpe**

B.Tech Information Technology

GitHub: [@kanifnathzirpe](https://github.com/kanifnathzirpe)

---

*Built with C++20, with a focus on concurrency, scheduling algorithms, and high-performance systems engineering.*