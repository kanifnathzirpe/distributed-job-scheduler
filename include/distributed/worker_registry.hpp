#pragma once

#include <chrono>
#include <cstdint>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

namespace distributed {

enum class WorkerStatus {
    ACTIVE,
    SUSPECTED,
    DEAD
};

struct WorkerInfo {
    std::string worker_id;

    std::uint32_t capacity{1};

    std::uint32_t active_jobs{0};

    WorkerStatus status{WorkerStatus::ACTIVE};

    std::chrono::steady_clock::time_point last_heartbeat;
};

class WorkerRegistry {
private:
    mutable std::mutex mutex_;

    std::unordered_map<std::string, WorkerInfo> workers_;

public:
    bool register_worker(
        const std::string& worker_id,
        std::uint32_t capacity
    );

    bool unregister_worker(
        const std::string& worker_id
    );

    bool update_heartbeat(
        const std::string& worker_id
    );

    bool update_status(
        const std::string& worker_id,
        WorkerStatus status
    );

    bool assign_job(
        const std::string& worker_id
    );

    bool complete_job(
        const std::string& worker_id
    );

    std::optional<WorkerInfo> get_worker(
        const std::string& worker_id
    ) const;

    std::vector<WorkerInfo> get_active_workers() const;

    std::size_t size() const;
};

} // namespace distributed
