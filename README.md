# Distributed Job Scheduler

A C++20 distributed job scheduling system designed around concurrent execution, efficient time-based scheduling, priority-based dispatch, TCP-based worker coordination, and performance benchmarking.

The project explores systems programming concepts relevant to distributed infrastructure, low-latency backend systems, and high-performance computing.

---

## Overview

The Distributed Job Scheduler combines a scheduling engine with a distributed coordinator-worker architecture.

The implementation includes:

- **MinHeap Scheduler** — schedules jobs according to execution deadlines.
- **Hierarchical Timing Wheel** — multi-level timing wheel for time-based scheduling.
- **Thread Pool** — concurrent job execution using a fixed number of worker threads.
- **Priority-Based Execution** — prioritizes queued jobs according to their priority.
- **Job Lifecycle Management** — atomic job-state transitions and cancellation.
- **Distributed Coordinator** — registers workers and dispatches jobs over TCP.
- **Worker Nodes** — independently running processes that execute distributed jobs.
- **Worker Registry** — tracks worker registration, capacity, and heartbeat information.
- **Message Protocol** — framed binary messages with explicit serialization.
- **Failure Handling** — detects worker disconnections and marks affected in-flight jobs as failed.
- **Performance Benchmarking** — compares scheduling performance across different workloads.

The project is developed incrementally, with an emphasis on correctness, concurrency, and measurable performance.

---

## Architecture

### Distributed Architecture

```text
                    Job Submission
                          |
                          v
                +---------------------+
                |     Coordinator     |
                |---------------------|
                | Worker Registry     |
                | Job Dispatch        |
                | Result Collection   |
                | Worker Connections  |
                +---------------------+
                          |
                          |
                  TCP Communication
                          |
             +------------+------------+
             |                         |
             v                         v
      +-------------+           +-------------+
      |  Worker 1   |           |  Worker 2   |
      |-------------|           |-------------|
      | Registration|           | Registration|
      | Heartbeat   |           | Heartbeat   |
      | Job Handler |           | Job Handler |
      +-------------+           +-------------+
             |                         |
             v                         v
      +-------------+           +-------------+
      | Thread Pool |           | Thread Pool |
      |-------------|           |-------------|
      | Priority    |           | Priority    |
      | Task Queue  |           | Task Queue  |
      +-------------+           +-------------+
             |                         |
             v                         v
        Job Execution             Job Execution
             |                         |
             +------------+------------+
                          |
                          v
                  Job Result / Status
                          |
                          v
                    Coordinator
```

### Internal Scheduling Architecture

```text
                  Job Submission
                        |
                        v
                 +--------------+
                 |   Job Model  |
                 +--------------+
                        |
             +----------+----------+
             |                     |
             v                     v
       +-----------+       +----------------+
       |  MinHeap  |       | Hierarchical   |
       | Scheduler |       | Timing Wheel   |
       +-----------+       +----------------+
             |                     |
             +----------+----------+
                        |
                        v
                  +-----------+
                  | Ready Jobs|
                  +-----------+
                        |
                        v
                  +-----------+
                  | ThreadPool|
                  +-----------+
                        |
                        v
                   Execution
                        |
                        v
               COMPLETED / FAILED
```

---

## Core Components

### 1. Job Model

Each job contains:

- Unique job identifier.
- Execution priority.
- Scheduled execution time.
- Callable task.
- Atomic lifecycle status.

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
```

Cancellation is supported before execution.

The job model uses atomic state transitions to support concurrent lifecycle operations.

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

The current implementation remains a prototype; large clock jumps and boundary conditions require further validation and optimization.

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

Higher-priority jobs are selected before lower-priority jobs waiting in the queue. Running tasks are not preempted.

### 5. Distributed Coordinator

The coordinator manages communication and job distribution between worker nodes.

Responsibilities:

- Accept worker TCP connections.
- Register workers.
- Maintain worker registry information.
- Process worker heartbeats.
- Track worker capacity and active jobs.
- Dispatch jobs to available workers.
- Process job acknowledgements.
- Collect job execution results.
- Handle worker disconnections.

The current implementation uses capacity-aware worker selection and round-robin selection among eligible workers.

### 6. Distributed Worker

Workers operate as independent processes and connect to the coordinator using TCP.

Features:

- Worker registration.
- Periodic heartbeat messages.
- Task-handler registration.
- Job reception and acknowledgement.
- Local thread-pool execution.
- Job-result reporting.
- Graceful shutdown.

Workers register task handlers by task type. The coordinator transmits job metadata and payload rather than attempting to serialize C++ callable objects.

### 7. TCP Communication and Message Protocol

The distributed system uses a custom framed binary protocol over TCP.

Message types include:

| Message | Purpose |
|---|---|
| REGISTER | Worker registration |
| REGISTER_ACK | Registration response |
| HEARTBEAT | Worker liveness update |
| HEARTBEAT_ACK | Heartbeat response |
| SUBMIT_JOB | Job submission message |
| EXECUTE_JOB | Job dispatch to worker |
| JOB_ACK | Job acceptance or rejection |
| JOB_RESULT | Execution result |
| ERROR | Protocol or processing error |

Frame structure:

```text
+-------------------------+
| Frame Length (4 bytes)  |
+-------------------------+
| Message Type (2 bytes)  |
+-------------------------+
| Request ID (8 bytes)    |
+-------------------------+
| Payload (variable)      |
+-------------------------+
```

Integer fields use big-endian encoding.

The protocol validates message types and frame sizes, with a maximum frame size of 1 MiB.

### 8. Worker Failure Handling

The coordinator handles worker disconnections and marks associated in-flight jobs as failed.

Current behavior:

- Detect disconnected worker connections.
- Remove disconnected workers from the active registry.
- Release tracked worker assignments.
- Mark affected in-flight jobs as failed.

Automatic job retry, durable recovery, and duplicate-execution protection are not yet implemented.

---

## Technology Stack

| Category | Technologies |
|---|---|
| Language | C++20 |
| Build System | CMake |
| Build Tool | Ninja |
| Networking | TCP, POSIX Sockets |
| Concurrency | STL Threads, Mutexes, Condition Variables, Atomics |
| Data Structures | Priority Queue, Heap, Timing Wheel, Hash Maps |
| Testing | CTest |
| Benchmarking | Google Benchmark |
| Operating System | Linux / Ubuntu |
| Debugging | GDB |
| Version Control | Git, GitHub |

---

## Project Structure

```text
Distributed Job Scheduler/
│
├── apps/
│   ├── coordinator_main.cpp
│   └── worker_main.cpp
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
│   ├── distributed/
│   │   ├── coordinator.hpp
│   │   ├── message.hpp
│   │   ├── protocol.hpp
│   │   ├── tcp_client.hpp
│   │   ├── tcp_server.hpp
│   │   ├── tcp_transport.hpp
│   │   ├── worker.hpp
│   │   └── worker_registry.hpp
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
│   ├── distributed/
│   │   ├── coordinator.cpp
│   │   ├── protocol.cpp
│   │   ├── tcp_client.cpp
│   │   ├── tcp_server.cpp
│   │   ├── tcp_transport.cpp
│   │   ├── worker.cpp
│   │   └── worker_registry.cpp
│   │
│   ├── scheduler/
│   │   ├── min_heap_scheduler.cpp
│   │   └── timing_wheel.cpp
│   │
│   ├── worker/
│   │   └── thread_pool.cpp
│   │
│   └── main.cpp
│
├── tests/
│   ├── unit/
│   │   ├── priority_queue_test.cpp
│   │   ├── protocol_test.cpp
│   │   ├── tcp_transport_test.cpp
│   │   ├── worker_pool_smoke.cpp
│   │   └── worker_registry_test.cpp
│   │
│   └── integration/
│       ├── coordinator_integration_test.cpp
│       ├── distributed_execution_test.cpp
│       ├── multi_worker_integration_test.cpp
│       ├── scheduler_pipeline_test.cpp
│       ├── tcp_integration_test.cpp
│       └── worker_failure_test.cpp
│
├── CMakeLists.txt
├── .gitignore
└── README.md
```

---

## Getting Started

### Prerequisites

- Linux (Ubuntu recommended).
- C++20-compatible compiler.
- CMake 3.20 or later.
- Ninja.
- Git.
- Google Benchmark.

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

This builds the scheduling engine, distributed communication library, coordinator executable, worker executable, benchmarks, and tests.

---

## Running the Distributed System

The project supports independently running coordinator and worker processes.

### 1. Start the Coordinator

Open the first terminal:

```bash
./build/coordinator_node 39000
```

The coordinator listens on port `39000`.

Available commands:

```text
workers
submit <message>
quit
```

### 2. Start Worker Node 1

Open a second terminal:

```bash
./build/worker_node worker-1 127.0.0.1 39000 2
```

### 3. Start Worker Node 2

Open a third terminal:

```bash
./build/worker_node worker-2 127.0.0.1 39000 2
```

The coordinator should register both workers.

### 4. Submit Jobs

In the coordinator terminal:

```text
workers
submit Hello from distributed worker
submit Testing multi-process execution
submit Distributed scheduler is working
```

Workers execute the registered `print` task handler and report job results to the coordinator.

Example worker output:

```text
[Task executed] Hello from distributed worker
```

Example coordinator output:

```text
Submitted job 5000
Job 5000 completed successfully
```

The actual worker selected depends on worker availability and dispatch order.

### Command-Line Arguments

Coordinator:

```bash
./build/coordinator_node [port]
```

Worker:

```bash
./build/worker_node <worker_id> [host] [port] [capacity]
```

Default values:

| Parameter | Default |
|---|---|
| Coordinator port | 39000 |
| Worker host | 127.0.0.1 |
| Worker port | 39000 |
| Worker capacity | 2 |

For remote workers, use a reachable coordinator IP address instead of `127.0.0.1`.

---

## Testing

Run the complete test suite:

```bash
ctest --test-dir build --output-on-failure
```

### Current Test Coverage

The project currently contains 11 automated unit and integration tests.

| Test | Coverage |
|---|---|
| worker_pool_smoke | Thread-pool execution and shutdown |
| priority_queue_test | Priority-based execution ordering |
| scheduler_pipeline_test | Scheduling and worker-pool integration |
| protocol_test | Message serialization and validation |
| tcp_transport_test | TCP message transport |
| tcp_integration_test | TCP client-server communication |
| worker_registry_test | Worker registration and capacity |
| coordinator_integration_test | Coordinator behavior |
| distributed_execution_test | End-to-end distributed job execution |
| multi_worker_integration_test | Multi-worker job distribution |
| worker_failure_test | Worker disconnection and in-flight job failure |

**Latest validation: 11/11 tests passing.**

Separate-process execution has also been manually verified using one coordinator process and two worker processes on localhost.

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

Preliminary measurements from an Intel Core i5-1340P system:

| Jobs | MinHeap | Timing Wheel |
|---:|---:|---:|
| 1,000 | 112.143 µs | 133.548 µs |
| 10,000 | 1.561 ms | 1.811 ms |
| 50,000 | 9.519 ms | 11.750 ms |

These measurements represent the complete job creation, insertion, and draining cycle.

**Benchmark limitations:**

- CPU frequency scaling was enabled.
- Google Benchmark reported that its library was built as DEBUG.
- These measurements are preliminary and are not production performance claims.
- Controlled Release benchmarking and distributed throughput/latency benchmarks remain future work.

Detailed methodology and results:

[Benchmark Documentation](docs/benchmarks.md)

---

## Engineering Concepts Demonstrated

This project explores practical systems-programming concepts:

- Concurrent programming in modern C++.
- Thread-safe data structures.
- Atomic state transitions.
- MinHeap scheduling algorithms.
- Hierarchical timing wheels.
- Priority-based task dispatch.
- Producer-consumer patterns.
- TCP socket programming.
- Binary message serialization.
- Client-server communication.
- Distributed worker coordination.
- Heartbeat-based worker communication.
- Capacity-aware job dispatch.
- Worker disconnection handling.
- Graceful thread-pool shutdown.
- Exception-safe task execution.
- Unit and integration testing.
- Performance measurement and profiling.

---

## Development Roadmap

### Phase 1 — Core Scheduling Engine

- [x] C++20 project setup.
- [x] Job model and lifecycle.
- [x] Thread-safe MinHeap scheduler.
- [x] Hierarchical Timing Wheel.
- [x] Worker thread pool.
- [x] Priority-based execution.
- [x] Unit and integration tests.
- [x] Initial performance benchmarks.

### Phase 2 — Distributed Architecture

- [x] Coordinator node.
- [x] Worker node abstraction.
- [x] TCP-based communication.
- [x] Message serialization and deserialization.
- [x] Worker registration.
- [x] Heartbeat mechanism.
- [x] Job dispatch and acknowledgement.
- [x] End-to-end distributed execution.
- [x] Multi-worker execution.
- [x] Separate-process execution verification.
- [x] Basic worker disconnection handling.

### Phase 3 — Reliability and Fault Tolerance

- [x] Basic worker disconnection handling.
- [ ] Heartbeat timeout-based failure detection.
- [ ] Automatic job retry mechanism.
- [ ] Job recovery.
- [ ] Timeout enforcement.
- [ ] Duplicate execution protection.
- [ ] Persistent job metadata.
- [ ] Durable job state.

### Phase 4 — Performance and Observability

- [ ] Concurrent distributed scheduling benchmarks.
- [ ] Scheduling latency measurement.
- [ ] End-to-end job latency measurement.
- [ ] Throughput optimization.
- [ ] Memory profiling.
- [ ] CPU profiling.
- [ ] Metrics and monitoring.
- [ ] Stress testing.
- [ ] Sanitizer-based concurrency testing.

---

## Current Limitations

The current implementation is an engineering prototype, not a production-ready distributed scheduler.

Known limitations include:

- No persistent job storage.
- No automatic job retry or recovery.
- No exactly-once execution guarantee.
- No durable coordinator state.
- No TLS or authenticated worker connections.
- No enforced execution deadlines.
- No automatic heartbeat-timeout failure detection.
- No distributed throughput or latency benchmarks.
- Worker task handlers must be registered locally before execution.

These limitations provide clear directions for future development.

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

*Built with C++20, focusing on concurrency, scheduling algorithms, distributed systems, and high-performance systems engineering.*