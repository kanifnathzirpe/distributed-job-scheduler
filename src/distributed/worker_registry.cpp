#include "distributed/worker_registry.hpp"

namespace distributed {

bool WorkerRegistry::register_worker(
    const std::string& worker_id,
    std::uint32_t capacity
) {
    if (worker_id.empty() || capacity == 0) {
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex_);

    WorkerInfo info;
    info.worker_id = worker_id;
    info.capacity = capacity;
    info.active_jobs = 0;
    info.status = WorkerStatus::ACTIVE;
    info.last_heartbeat = std::chrono::steady_clock::now();

    return workers_.emplace(worker_id, std::move(info)).second;
}

bool WorkerRegistry::unregister_worker(
    const std::string& worker_id
) {
    std::lock_guard<std::mutex> lock(mutex_);

    return workers_.erase(worker_id) > 0;
}

bool WorkerRegistry::update_heartbeat(
    const std::string& worker_id
) {
    std::lock_guard<std::mutex> lock(mutex_);

    auto it = workers_.find(worker_id);

    if (it == workers_.end()) {
        return false;
    }

    it->second.last_heartbeat =
        std::chrono::steady_clock::now();

    if (it->second.status != WorkerStatus::DEAD) {
        it->second.status = WorkerStatus::ACTIVE;
    }

    return true;
}

bool WorkerRegistry::update_status(
    const std::string& worker_id,
    WorkerStatus status
) {
    std::lock_guard<std::mutex> lock(mutex_);

    auto it = workers_.find(worker_id);

    if (it == workers_.end()) {
        return false;
    }

    it->second.status = status;
    return true;
}

bool WorkerRegistry::assign_job(
    const std::string& worker_id
) {
    std::lock_guard<std::mutex> lock(mutex_);

    auto it = workers_.find(worker_id);

    if (it == workers_.end()) {
        return false;
    }

    auto& worker = it->second;

    if (
        worker.status != WorkerStatus::ACTIVE ||
        worker.active_jobs >= worker.capacity
    ) {
        return false;
    }

    ++worker.active_jobs;
    return true;
}

bool WorkerRegistry::complete_job(
    const std::string& worker_id
) {
    std::lock_guard<std::mutex> lock(mutex_);

    auto it = workers_.find(worker_id);

    if (
        it == workers_.end() ||
        it->second.active_jobs == 0
    ) {
        return false;
    }

    --it->second.active_jobs;
    return true;
}

std::optional<WorkerInfo> WorkerRegistry::get_worker(
    const std::string& worker_id
) const {
    std::lock_guard<std::mutex> lock(mutex_);

    auto it = workers_.find(worker_id);

    if (it == workers_.end()) {
        return std::nullopt;
    }

    return it->second;
}

std::vector<WorkerInfo> WorkerRegistry::get_active_workers() const {
    std::lock_guard<std::mutex> lock(mutex_);

    std::vector<WorkerInfo> result;

    for (const auto& [id, worker] : workers_) {
        (void)id;

        if (worker.status == WorkerStatus::ACTIVE) {
            result.push_back(worker);
        }
    }

    return result;
}

std::size_t WorkerRegistry::size() const {
    std::lock_guard<std::mutex> lock(mutex_);

    return workers_.size();
}

} // namespace distributed
