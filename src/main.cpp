#include "core/job.hpp"

#include <iostream>
#include <memory>
#include <chrono>

int main() {

    using namespace std::chrono;

    auto job = std::make_shared<Job>(
        1,
        JobPriority::HIGH,
        Job::Clock::now() + seconds(5),
        []() {
            std::cout << "Executing job!\n";
        }
    );

    std::cout << "Job ID: "
              << job->id() << '\n';

    std::cout << "Initial status: "
              << static_cast<int>(job->status())
              << '\n';

    bool scheduled = job->transition(
        JobStatus::CREATED,
        JobStatus::SCHEDULED
    );

    std::cout << "Scheduled: "
              << std::boolalpha << scheduled << '\n';

    bool cancelled = job->cancel();

    std::cout << "Cancelled: "
              << cancelled << '\n';

    std::cout << "Final status: "
              << static_cast<int>(job->status())
              << '\n';

    return 0;
}