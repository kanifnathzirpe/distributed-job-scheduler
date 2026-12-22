#include "distributed/worker_registry.hpp"

#include <iostream>
#include <string>

using namespace distributed;

int main() {
    WorkerRegistry registry;

    // 1. Register a valid worker
    if (!registry.register_worker("worker-1", 4)) {
        std::cerr << "FAIL: worker registration\n";
        return 1;
    }

    // 2. Reject duplicate registration
    if (registry.register_worker("worker-1", 4)) {
        std::cerr << "FAIL: duplicate registration accepted\n";
        return 1;
    }

    // 3. Reject invalid registration
    if (registry.register_worker("", 4) ||
        registry.register_worker("worker-invalid", 0)) {
        std::cerr << "FAIL: invalid registration accepted\n";
        return 1;
    }

    // 4. Verify worker information
    auto worker = registry.get_worker("worker-1");

    if (!worker || worker->capacity != 4 ||
        worker->active_jobs != 0 ||
        worker->status != WorkerStatus::ACTIVE) {
        std::cerr << "FAIL: worker information\n";
        return 1;
    }

    // 5. Assign jobs up to worker capacity
    for (int i = 0; i < 4; ++i) {
        if (!registry.assign_job("worker-1")) {
            std::cerr << "FAIL: job assignment\n";
            return 1;
        }
    }

    // 6. Reject jobs beyond capacity
    if (registry.assign_job("worker-1")) {
        std::cerr << "FAIL: worker capacity exceeded\n";
        return 1;
    }

    // 7. Complete a job and verify capacity is available
    if (!registry.complete_job("worker-1") ||
        !registry.assign_job("worker-1")) {
        std::cerr << "FAIL: job completion / capacity recovery\n";
        return 1;
    }

    // 8. Reject completion for an unknown worker
    if (registry.complete_job("unknown-worker")) {
        std::cerr << "FAIL: unknown worker completion\n";
        return 1;
    }

    // 9. Suspect a worker, then recover it through heartbeat
    if (!registry.update_status("worker-1", WorkerStatus::SUSPECTED) ||
        !registry.update_heartbeat("worker-1")) {
        std::cerr << "FAIL: heartbeat update\n";
        return 1;
    }

    worker = registry.get_worker("worker-1");

    if (!worker || worker->status != WorkerStatus::ACTIVE) {
        std::cerr << "FAIL: heartbeat recovery\n";
        return 1;
    }

    // 10. Dead workers must not be revived by heartbeat
    if (!registry.update_status("worker-1", WorkerStatus::DEAD) ||
        !registry.update_heartbeat("worker-1")) {
        std::cerr << "FAIL: dead worker status update\n";
        return 1;
    }

    worker = registry.get_worker("worker-1");

    if (!worker || worker->status != WorkerStatus::DEAD) {
        std::cerr << "FAIL: dead worker incorrectly revived\n";
        return 1;
    }

    // 11. Active worker filtering
    if (!registry.get_active_workers().empty()) {
        std::cerr << "FAIL: dead worker listed as active\n";
        return 1;
    }

    // 12. Unregister worker
    if (!registry.unregister_worker("worker-1") ||
        registry.get_worker("worker-1").has_value()) {
        std::cerr << "FAIL: worker unregistration\n";
        return 1;
    }

    std::cout << "All WorkerRegistry tests passed!\n";
    return 0;
}
