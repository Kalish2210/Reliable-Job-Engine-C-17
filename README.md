# Reliable Job Engine (C++17)

A bounded concurrent job-processing engine for background work such as backup jobs, metadata processing and health checks. An independently created, AI-assisted portfolio implementation focused on systems engineering and service reliability.

## Features

- Configurable worker pool and thread-safe bounded FIFO queue.
- Producer backpressure with a configurable submission timeout.
- Futures for result delivery and exception propagation.
- Bounded retries with a configurable fixed delay.
- Graceful shutdown: stop accepting submissions, drain accepted work and join workers.
- Metrics for accepted/rejected work, success/failure, retry count, queue depth and mean queue wait.
- Reproducible synthetic throughput benchmark and six automated test scenarios.

## Architecture

```mermaid
flowchart LR
  A[Concurrent producers] --> B[Timed submission]
  B --> C[Bounded FIFO]
  B --> D[Reject or timeout]
  C --> E[Worker pool]
  E --> F[Job execution]
  F --> G[Bounded retry]
  G --> F
  F --> H[Future result or exception]
  C --> I[Queue metrics]
  H --> I
```

The queue and metrics are protected by a mutex; condition variables wake workers and blocked producers. Jobs execute outside the lock. The worker resolves each accepted job's promise once. Shutdown closes the queue and wakes waiting producers before joining workers.

## Build and run

Requirements: C++17 compiler, POSIX threads, Make. Tested locally with GCC 14.2 on Linux. On Windows, use WSL or a compatible MinGW environment.

```sh
make
./build/reliable-jobs 1000 4
make test
make benchmark
```

The CLI accepts the number of synthetic jobs and workers, respectively. Each job simulates 1 ms of work; every twentieth job fails once and is retried. Results are printed as JSON.

### Use as a library

```cpp
#include "job_engine.hpp"
using namespace std::chrono_literals;

reliable::JobEngine engine(4, 128);
auto result = engine.submit(
    [] { return 42; },
    reliable::RetryPolicy{2, 10ms},
    100ms
);
int value = result.get();
engine.shutdown();
```

## Local benchmark

Observed on this development environment, using 1,000 synthetic jobs, queue capacity 128, and identical retry settings:

| Metric | 1 worker | 4 workers |
|---|---:|---:|
| Completed jobs | 1,000 | 1,000 |
| Failed jobs | 0 | 0 |
| Retries | 50 | 50 |
| Elapsed | 1.148 s | 0.287 s |
| Throughput | 871 jobs/s | 3,488 jobs/s |
| Mean queue wait | 137.502 ms | 34.191 ms |

Approximately 4.0× throughput on this sleep-based synthetic workload. This is not a CPU-bound benchmark or production performance guarantee. Rerun on your own machine to compare against the baseline.

## Testing

`make test` exercises concurrent execution, success and failure propagation, retries, overload rejection, graceful shutdown, input validation, and concurrent producers. All six scenarios passed locally. The GitHub Actions workflow runs the same tests and benchmark.

## Limitations and next steps

- In-memory queue only: no persistence, distributed coordination or crash recovery.
- Retries catch standard exceptions, so users must enable them only for safely repeatable jobs. Nonstandard exceptions are terminal.
- Fixed retry delays occupy a worker; a delayed retry scheduler could reduce contention.
- Submission timeout bounds queue waiting, not job execution. Jobs must finish cooperatively; shutdown waits for accepted jobs. Jobs must not call back into the same engine to submit or shut down.
- Futures are integer-valued in this prototype; typed generic jobs, cancellation, priority scheduling, persistence and percentile latency tracking are future enhancements.

Use synthetic or authorized test workloads only; this is not a proprietary Rubrik product or deployed production system.
