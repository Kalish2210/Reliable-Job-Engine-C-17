#include "job_engine.hpp"

#include <iomanip>
#include <iostream>
#include <random>
#include <string>

using namespace std::chrono_literals;
using reliable::JobEngine;
using reliable::RetryPolicy;

int main(int argc, char** argv) {
    try {
        const auto count = argc > 1 ? std::stoul(argv[1]) : 1000UL;
        const auto workers = argc > 2 ? std::stoul(argv[2]) : 4UL;
        if (count == 0 || count > 1000000 || workers == 0 || workers > 64) {
            throw std::invalid_argument("Jobs: 1..1000000; workers: 1..64");
        }
        JobEngine engine(workers, 128);
        std::vector<std::future<int>> futures;
        futures.reserve(count);
        const auto start = JobEngine::Clock::now();
        for (unsigned long i = 0; i < count; ++i) {
            auto task = [i, attempt = 0]() mutable {
                ++attempt;
                // Simulate occasional transient errors and 1 ms work.
                if (i % 20 == 0 && attempt == 1)
                    throw std::runtime_error("Transient synthetic failure");
                std::this_thread::sleep_for(1ms);
                return 1;
            };
            futures.push_back(engine.submit(std::move(task), RetryPolicy{1, 1ms}, 30s));
        }
        int completed = 0;
        for (auto& future : futures) completed += future.get();
        engine.shutdown();
        const auto elapsed = std::chrono::duration<double>(JobEngine::Clock::now() - start).count();
        const auto m = engine.metrics();
        std::cout << std::fixed << std::setprecision(3)
                  << "{\n  \"workers\": " << workers
                  << ",\n  \"jobs\": " << count
                  << ",\n  \"completed\": " << completed
                  << ",\n  \"failed\": " << m.failed
                  << ",\n  \"retries\": " << m.retries
                  << ",\n  \"peak_queue\": " << m.peak_queued
                  << ",\n  \"mean_queue_wait_ms\": "
                  << double(m.total_queue_wait_us) / m.accepted / 1000
                  << ",\n  \"elapsed_seconds\": " << elapsed
                  << ",\n  \"throughput_jobs_per_second\": " << count / elapsed << "\n}\n";
    } catch (const std::exception& ex) {
        std::cerr << "Error: " << ex.what() << '\n';
        return 1;
    }
}
