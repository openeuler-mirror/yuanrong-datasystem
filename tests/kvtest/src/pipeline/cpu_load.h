#pragma once

#include <atomic>
#include <cstdint>
#include <thread>
#include <vector>

namespace kvtest {

// Closed-loop CPU load generator for background noise on a node.
//
// Keeps threadCount dedicated worker threads burning CPU while a controller
// thread measures the workers' actual CPU time (CLOCK_THREAD_CPUTIME_ID) and
// trims a shared busy fraction (duty cycle) so the process consumes roughly
// cpuPercent percent of the CPU capacity available to it (the smaller of the
// affinity mask and the cgroup CPU quota, falling back to online cores).
// 100% = every available core busy. With T threads on C cores the reachable
// ceiling is min(T/C, 1)*100%; Start() logs a warning when the configured
// target exceeds it.
//
// Workers are std::thread, not bthreads: the load must consume wall-clock CPU
// in parallel with the main workload regardless of the brpc M:N scheduler.
// Stop() is idempotent and joins promptly: workers finish their current
// ~20ms period, the controller wakes every ~25ms. The destructor calls it.
class DynamicCpuLoader {
public:
    // threadCount / cpuPercent map to config bg_cpu_load.bg_thread_count and
    // bg_cpu_percent. threadCount <= 0 or cpuPercent <= 0 disables the loader:
    // Start() then only logs and Running() stays false.
    DynamicCpuLoader(int threadCount, double cpuPercent);

    // Calls Stop(): joins any running threads, so a loader that was never
    // started or already stopped is destroyed without delay.
    ~DynamicCpuLoader();

    DynamicCpuLoader(const DynamicCpuLoader &) = delete;
    DynamicCpuLoader &operator=(const DynamicCpuLoader &) = delete;

    // Resolves the available core count, seeds the feedforward duty, and
    // spawns threadCount workers + 1 controller. Log-only no-op when disabled,
    // silent no-op when already running; warns if the target exceeds the
    // reachable ceiling min(threadCount/coreCount, 1)*100%.
    void Start();

    // Signals every thread and joins them: workers exit at the current period
    // boundary (<= ~20ms), the controller within its <= 25ms sleep chunk.
    // Idempotent; safe before Start() and from the destructor.
    void Stop();

    // True only between a successful (enabled) Start() and Stop().
    bool Running() const { return running_.load(std::memory_order_acquire); }
    // Last controller sample (% of available CPU capacity), for logging or
    // metrics wiring. 0.0 before the first control interval elapses.
    double MeasuredCpuPercent() const { return measuredPercent_.load(std::memory_order_relaxed); }

private:
    // Worker body: repeats [burn CPU for duty x kWorkerPeriodMs, sleep the
    // remainder] until stopRequested_, publishing per-period CPU time into
    // workerCpuNs_. Reads duty_ once per period; only the controller writes it.
    void WorkerLoop();

    // Controller body: every kControlIntervalMs, converts the workerCpuNs_
    // delta into a measured % and trims duty_ toward targetPercent_ with a
    // damped proportional step (see the control-law note in cpu_load.cpp).
    void ControlLoop();
    // Fraction of each worker period that should be busy to hit the target:
    // measured ≈ duty * threadCount / coreCount * 100.
    double FeedforwardDuty() const;

    const int threadCount_;
    const double targetPercent_;
    double coreCount_ = 1;  // Resolved by Start() via sched_getaffinity and cgroup CPU quota.

    std::atomic<bool> running_{false};
    std::atomic<bool> stopRequested_{false};
    // Shared busy fraction [0,1]: controller-owned, worker-read.
    std::atomic<double> duty_{0.0};
    // Cumulative worker CPU nanoseconds; monotonic, the controller deltas it.
    std::atomic<uint64_t> workerCpuNs_{0};
    std::atomic<double> measuredPercent_{0.0};

    std::vector<std::thread> workers_;
    std::thread controller_;
};

}  // namespace kvtest
