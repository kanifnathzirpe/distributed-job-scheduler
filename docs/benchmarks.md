# Scheduler Performance Benchmarks

## 1. Overview

This document records the initial performance comparison between the MinHeap Scheduler and the Hierarchical Timing Wheel Scheduler.

Both implementations were benchmarked using Google Benchmark with workloads of 1,000, 10,000, and 50,000 jobs.

The benchmark measures the complete scheduling cycle:

- Job creation
- Job insertion into the scheduler
- Retrieval and draining of due jobs

These results represent the current implementation and should not be interpreted as a universal comparison of the two data structures.

## 2. Benchmark Environment

| Parameter | Value |
|---|---|
| Operating System | Ubuntu Linux |
| CPU | Intel Core i5-1340P |
| Logical CPUs | 16 |
| C++ Standard | C++20 |
| Compiler | GCC 15.2.0 |
| Build Configuration | Release |
| Build System | CMake + Ninja |
| Benchmark Framework | Google Benchmark 1.9.1 |

**Environment limitations:**

- CPU frequency scaling was enabled during benchmarking.
- Google Benchmark reported that its library was built as DEBUG.
- The scheduler executable itself was configured with `CMAKE_BUILD_TYPE=Release`.

These factors may affect the accuracy and reproducibility of measurements.

## 3. Benchmark Results

The following results use the mean measurements from the second benchmark run, with three repetitions.

### MinHeap Scheduler

| Jobs | Mean Execution Time | Throughput |
|---:|---:|---:|
| 1,000 | 112.143 µs | 8.92M jobs/sec |
| 10,000 | 1.561 ms | 6.41M jobs/sec |
| 50,000 | 9.519 ms | 5.25M jobs/sec |

### Hierarchical Timing Wheel Scheduler

| Jobs | Mean Execution Time | Throughput |
|---:|---:|---:|
| 1,000 | 133.548 µs | 7.49M jobs/sec |
| 10,000 | 1.811 ms | 5.52M jobs/sec |
| 50,000 | 11.750 ms | 4.27M jobs/sec |

## 4. Performance Comparison

| Jobs | MinHeap | Timing Wheel | Faster Implementation |
|---:|---:|---:|---|
| 1,000 | 112.143 µs | 133.548 µs | MinHeap |
| 10,000 | 1.561 ms | 1.811 ms | MinHeap |
| 50,000 | 9.519 ms | 11.750 ms | MinHeap |

In these initial measurements, the MinHeap implementation was approximately:

- 16.0% faster at 1,000 jobs.
- 13.8% faster at 10,000 jobs.
- 19.0% faster at 50,000 jobs.

The current Timing Wheel implementation has additional bookkeeping, including bucket lists, job-location tracking, hash maps, and synchronization.

This overhead may explain why it does not outperform the MinHeap in the current workload.

## 5. Observations

1. The MinHeap implementation currently provides better throughput across all three tested workloads.
2. Throughput decreases as the workload size increases for both implementations.
3. The Timing Wheel has additional bookkeeping overhead in its current implementation.
4. The 50,000-job Timing Wheel benchmark showed higher variability than the other measurements.
5. More controlled benchmarking is required before drawing final performance conclusions.

## 6. Benchmark Methodology

Each benchmark creates a scheduler, creates the requested number of jobs, schedules them, and drains all due jobs.

The benchmark measures the complete insert-and-drain operation rather than isolated insertion or retrieval operations.

The measurements are therefore useful for comparing the current end-to-end scheduling paths, but they do not isolate the theoretical complexity of either data structure.

## 7. Limitations and Future Improvements

Future benchmark improvements:

- Build Google Benchmark in Release mode.
- Disable or control CPU frequency scaling where possible.
- Increase benchmark repetitions.
- Separate insertion and retrieval benchmarks.
- Benchmark different deadline distributions.
- Measure memory consumption.
- Measure scheduling latency percentiles.
- Test concurrent scheduling workloads.
- Profile synchronization and allocation overhead.

## 8. Conclusion

The initial benchmark indicates that the MinHeap scheduler currently outperforms the Hierarchical Timing Wheel in the tested workloads.

This is an implementation-specific result, not proof that MinHeap is inherently faster than a Timing Wheel.

Further optimization and controlled benchmarking are required before making production-performance claims.

---

**Benchmark status:** Preliminary  
**Benchmark date:** 20 December 2026  
**Benchmark framework:** Google Benchmark 1.9.1