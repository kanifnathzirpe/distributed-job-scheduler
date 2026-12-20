#include "core/job.hpp"
#include "scheduler/min_heap_scheduler.hpp"
#include "scheduler/timing_wheel.hpp"

#include <benchmark/benchmark.h>

#include <chrono>
#include <cstdint>
#include <memory>
#include <vector>

using namespace std::chrono;

static void BM_MinHeap_InsertDrain(benchmark::State& state) {

    const auto count = state.range(0);

    for (auto _ : state) {

        MinHeapScheduler scheduler;

        std::vector<std::shared_ptr<Job>> jobs;
        jobs.reserve(count);

        const auto deadline = Job::Clock::now() - milliseconds(1);

        for (std::int64_t i = 0; i < count; ++i) {

            auto job = std::make_shared<Job>(
                static_cast<Job::JobId>(i + 1),
                JobPriority::NORMAL,
                deadline,
                [] {}
            );

            scheduler.schedule(job);
            jobs.push_back(std::move(job));
        }

        while (auto job = scheduler.get_next_due_job()) {
            benchmark::DoNotOptimize(job);
        }

        benchmark::ClobberMemory();
    }

    state.SetItemsProcessed(
        state.iterations() * count
    );
}


static void BM_TimingWheel_InsertDrain(benchmark::State& state) {

    const auto count = state.range(0);

    for (auto _ : state) {

        TimingWheel scheduler(milliseconds(1));

        std::vector<std::shared_ptr<Job>> jobs;
        jobs.reserve(count);

        const auto base = Job::Clock::now();

        for (std::int64_t i = 0; i < count; ++i) {

            auto job = std::make_shared<Job>(
                static_cast<Job::JobId>(i + 1),
                JobPriority::NORMAL,
                base - milliseconds(1),
                [] {}
            );

            scheduler.schedule(job);
            jobs.push_back(std::move(job));
        }

        scheduler.advance_to(base + milliseconds(2));

        while (auto job = scheduler.get_next_due_job()) {
            benchmark::DoNotOptimize(job);
        }

        benchmark::ClobberMemory();
    }

    state.SetItemsProcessed(
        state.iterations() * count
    );
}


BENCHMARK(BM_MinHeap_InsertDrain)
    ->Arg(1000)
    ->Arg(10000)
    ->Arg(50000);

BENCHMARK(BM_TimingWheel_InsertDrain)
    ->Arg(1000)
    ->Arg(10000)
    ->Arg(50000);

BENCHMARK_MAIN();