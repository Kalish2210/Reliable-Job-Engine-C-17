#pragma once

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

namespace reliable {

class QueueFull : public std::runtime_error {
public:
    QueueFull() : std::runtime_error("Job queue is full") {}
};
class EngineClosed : public std::runtime_error {
public:
    EngineClosed() : std::runtime_error("Job engine is closed") {}
};

struct Metrics {
    std::uint64_t accepted = 0;
    std::uint64_t rejected = 0;
    std::uint64_t succeeded = 0;
    std::uint64_t failed = 0;
    std::uint64_t retries = 0;
    std::uint64_t total_queue_wait_us = 0;
    std::size_t queued = 0;
    std::size_t running = 0;
    std::size_t peak_queued = 0;
};

struct RetryPolicy {
    unsigned max_retries = 0;
    std::chrono::milliseconds delay{0};
};

// Jobs should be independent and idempotent if retries are enabled.
// A job must not submit work to this same pool or call shutdown().
class JobEngine {
public:
    using Job = std::function<int()>;
    using Clock = std::chrono::steady_clock;

    JobEngine(std::size_t worker_count, std::size_t capacity)
        : capacity_(capacity) {
        if (worker_count == 0 || worker_count > 256 || capacity == 0) {
            throw std::invalid_argument("Invalid worker count or queue capacity");
        }
        try {
            workers_.reserve(worker_count);
            for (std::size_t i = 0; i < worker_count; ++i) {
                workers_.emplace_back([this] { worker_loop(); });
            }
        } catch (...) {
            stop_and_join();
            throw;
        }
    }

    JobEngine(const JobEngine&) = delete;
    JobEngine& operator=(const JobEngine&) = delete;

    ~JobEngine() { stop_and_join(); }

    std::future<int> submit(
        Job job, RetryPolicy retry = {},
        std::chrono::milliseconds timeout = std::chrono::milliseconds{1000}) {
        if (!job || retry.max_retries > 20 || timeout.count() < 0 ||
            retry.delay.count() < 0 || retry.delay > std::chrono::seconds{30}) {
            throw std::invalid_argument("Invalid job, retry policy, or timeout");
        }
        auto task = std::make_unique<Task>();
        task->job = std::move(job);
        task->retry = retry;
        auto result = task->promise.get_future();
        std::unique_lock<std::mutex> lock(mutex_);
        if (!space_.wait_for(lock, timeout, [this] {
                return closed_ || queue_.size() < capacity_;
            })) {
            ++metrics_.rejected;
            throw QueueFull();
        }
        if (closed_) {
            ++metrics_.rejected;
            throw EngineClosed();
        }
        task->enqueued = Clock::now();
        queue_.push_back(std::move(task));
        ++metrics_.accepted;
        metrics_.peak_queued = std::max(metrics_.peak_queued, queue_.size());
        work_.notify_one();
        return result;
    }

    Metrics metrics() const {
        std::lock_guard<std::mutex> lock(mutex_);
        auto snapshot = metrics_;
        snapshot.queued = queue_.size();
        return snapshot;
    }

    // Stop accepting work and wait until every accepted job settles.
    // The separate mutex permits concurrent external shutdown calls.
    void shutdown() {
        std::lock_guard<std::mutex> guard(join_mutex_);
        stop_and_join();
    }

private:
    struct Task {
        Job job;
        RetryPolicy retry;
        Clock::time_point enqueued;
        std::promise<int> promise;
    };

    void stop_and_join() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            closed_ = true;
        }
        work_.notify_all();
        space_.notify_all();
        for (auto& worker : workers_) {
            if (worker.joinable()) worker.join();
        }
    }

    void worker_loop() {
        for (;;) {
            std::unique_ptr<Task> task;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                work_.wait(lock, [this] { return closed_ || !queue_.empty(); });
                if (queue_.empty()) return;
                task = std::move(queue_.front());
                queue_.pop_front();
                ++metrics_.running;
                metrics_.total_queue_wait_us += static_cast<std::uint64_t>(
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        Clock::now() - task->enqueued).count());
                space_.notify_one();
            }
            bool success = false;
            int value = 0;
            std::exception_ptr failure;
            for (unsigned attempt = 0; ; ++attempt) {
                try {
                    value = task->job();
                    success = true;
                    break;
                } catch (const std::exception&) {
                    failure = std::current_exception();
                    if (attempt >= task->retry.max_retries) break;
                    {
                        std::lock_guard<std::mutex> lock(mutex_);
                        ++metrics_.retries;
                    }
                    if (task->retry.delay.count() > 0) {
                        std::this_thread::sleep_for(task->retry.delay);
                    }
                } catch (...) {
                    // Unknown exceptions are terminal rather than retried.
                    failure = std::current_exception();
                    break;
                }
            }
            {
                std::lock_guard<std::mutex> lock(mutex_);
                --metrics_.running;
                if (success) ++metrics_.succeeded;
                else ++metrics_.failed;
            }
            if (success) task->promise.set_value(value);
            else task->promise.set_exception(failure);
        }
    }

    const std::size_t capacity_;
    mutable std::mutex mutex_;
    std::mutex join_mutex_;
    std::condition_variable work_;
    std::condition_variable space_;
    std::deque<std::unique_ptr<Task>> queue_;
    std::vector<std::thread> workers_;
    Metrics metrics_;
    bool closed_ = false;
};

} // namespace reliable
