#include "cpu_load.h"

#include "common/cgroup_cpu.h"
#include "common/simple_log.h"

#include <sched.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <ctime>

namespace kvtest {
namespace {

constexpr int64_t kWorkerPeriodMs = 20;      // Busy+idle cycle per worker period.
constexpr int64_t kControlIntervalMs = 200;  // Controller sampling period.
constexpr int64_t kControlSleepChunkMs = 25; // Bounds Stop() join latency.
constexpr int kBurnBatch = 4096;             // ALU iterations per deadline check.

// CPU seconds consumed by the calling thread; CLOCK_THREAD_CPUTIME_ID counts
// only on-core time, so sleeps and preemption are excluded.
double ThreadCpuSeconds() {
    timespec ts {};
    clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts);
    return static_cast<double>(ts.tv_sec) + ts.tv_nsec / 1e9;
}

// CPU capacity usable by this process: the smaller of the affinity mask
// kvtest may be pinned to via cpu_affinity and the cgroup CPU quota (k8s
// limits.cpu throttles via CFS bandwidth, which sched_getaffinity cannot
// see), falling back to online cores when neither is set. Same idiom as
// common/cpu_affinity.h.
double AvailableCoreCount() {
    double maskCores = 0.0;
    cpu_set_t mask;
    CPU_ZERO(&mask);
    if (sched_getaffinity(0, sizeof(mask), &mask) == 0) {
        // CPU_COUNT is a glibc GNU extension and kvtest compiles with a
        // strict -std=c++17 (CMAKE_CXX_EXTENSIONS OFF, no _GNU_SOURCE),
        // so count the mask with CPU_ISSET exactly like common/cpu_affinity.h.
        int count = 0;
        for (int i = 0; i < CPU_SETSIZE; i++) {
            if (CPU_ISSET(i, &mask)) count++;
        }
        maskCores = count;
    }
    if (maskCores <= 0) {
        long online = sysconf(_SC_NPROCESSORS_ONLN);
        maskCores = online > 0 ? static_cast<double>(online) : 1.0;
    }
    double quotaCores = CgroupCpuQuotaCores();
    if (quotaCores > 0.0 && quotaCores < maskCores) {
        SLOG_INFO("CPU capacity bound by cgroup quota: affinity=" << maskCores << " cores, quota="
                  << quotaCores << " cores");
        return quotaCores;
    }
    return maskCores;
}

// Pure-ALU burn until `deadline`; the dependency chain and the volatile sink
// keep the compiler from eliminating the arithmetic.
void BurnUntil(std::chrono::steady_clock::time_point deadline) {
    volatile double sink = 0;
    double x = 1.0;
    while (std::chrono::steady_clock::now() < deadline) {
        for (int i = 0; i < kBurnBatch; i++) {
            x = x * 1.0000001 + 0.5;
        }
        sink = x;
    }
}

}  // namespace

// Stores the two knobs only; no thread exists until Start() succeeds.
DynamicCpuLoader::DynamicCpuLoader(int threadCount, double cpuPercent)
    : threadCount_(threadCount), targetPercent_(cpuPercent) {}

// Stop() is idempotent, so destruction is safe whether or not Start() ran and
// whether or not the caller already stopped the loader.
DynamicCpuLoader::~DynamicCpuLoader() { Stop(); }

// Open-loop duty that should hit targetPercent_: inverts
// measured ≈ duty * threadCount / coreCount * 100. Capping at 1.0 makes an
// unreachable target (too few threads for the cores) saturate the workers
// instead of requesting a duty above 100%.
double DynamicCpuLoader::FeedforwardDuty() const {
    // Defensive: Start() resolves coreCount_ first, but never divide by a
    // non-positive count.
    if (coreCount_ <= 0 || threadCount_ <= 0) {
        return 0.0;
    }
    return std::min(1.0, targetPercent_ / 100.0 * coreCount_ / threadCount_);
}

// Enables the loader: resolves the core count, seeds the feedforward duty and
// spawns threadCount workers plus one controller. Idempotent.
void DynamicCpuLoader::Start() {
    // Disabled configuration: log and stay inert; Running() stays false so
    // Stop() and the destructor remain no-ops.
    if (threadCount_ <= 0 || targetPercent_ <= 0.0) {
        SLOG_INFO("DynamicCpuLoader disabled: threads=" << threadCount_
                  << " cpuPercent=" << targetPercent_);
        return;
    }
    // Claim the running state; a second or racing Start() loses the CAS and
    // returns without touching the threads of the first run.
    bool expected = false;
    if (!running_.compare_exchange_strong(expected, true)) {
        return;
    }
    // Clear a previous Stop()'s flag before spawning, or every worker would
    // exit on its first loop check.
    stopRequested_.store(false, std::memory_order_relaxed);
    // Denominator for measured%: the capacity this process may actually use
    // (the smaller of the affinity mask and the cgroup CPU quota).
    coreCount_ = AvailableCoreCount();
    // Fresh counters so a restart does not inherit the previous run's CPU
    // time or measured value.
    workerCpuNs_.store(0, std::memory_order_relaxed);
    measuredPercent_.store(0.0, std::memory_order_relaxed);
    // Seed the duty so workers start near the target instead of ramping up
    // over the first few control intervals.
    duty_.store(FeedforwardDuty(), std::memory_order_relaxed);
    workers_.reserve(threadCount_);
    for (int i = 0; i < threadCount_; i++) {
        workers_.emplace_back([this]() { WorkerLoop(); });
    }
    controller_ = std::thread([this]() { ControlLoop(); });
    // Reachable ceiling: threadCount threads can never exceed threadCount /
    // coreCount of the capacity, whatever the duty.
    double ceiling = std::min(1.0, static_cast<double>(threadCount_) / coreCount_) * 100.0;
    SLOG_INFO("DynamicCpuLoader started: threads=" << threadCount_ << " target=" << targetPercent_
              << "% available CPU (" << coreCount_ << " cores, ceiling " << ceiling
              << "%, initial duty=" << duty_.load(std::memory_order_relaxed) << ")");
    if (targetPercent_ > ceiling) {
        SLOG_WARN("DynamicCpuLoader target " << targetPercent_ << "% is unreachable with "
                         << threadCount_ << " thread(s) on " << coreCount_
                         << " core(s); workers will saturate at 100% duty");
    }
}

// Worker body: every kWorkerPeriodMs period, burns duty * period of
// wall-clock CPU and idles out the remainder. The fixed period is what keeps
// the duty-to-measured% mapping stable.
void DynamicCpuLoader::WorkerLoop() {
    const auto period = std::chrono::milliseconds(kWorkerPeriodMs);
    while (!stopRequested_.load(std::memory_order_relaxed)) {
        auto periodStart = std::chrono::steady_clock::now();
        double cpuStart = ThreadCpuSeconds();
        // Re-read the duty every period so a controller update takes effect
        // within one period instead of being stuck at the spawn-time value.
        double duty = duty_.load(std::memory_order_relaxed);
        // Nanoseconds, not milliseconds: a low-duty burn (e.g. 0.5ms) must not
        // truncate to zero and silently drop the load.
        auto busy = std::chrono::duration_cast<std::chrono::nanoseconds>(period * duty);
        BurnUntil(periodStart + busy);
        // Publish this period's on-core CPU time into the cumulative counter
        // the controller deltas every kControlIntervalMs.
        workerCpuNs_.fetch_add(static_cast<uint64_t>((ThreadCpuSeconds() - cpuStart) * 1e9),
                               std::memory_order_relaxed);
        // Idle out the remainder so the period lasts exactly kWorkerPeriodMs;
        // a drifting period would skew measured% against the duty.
        auto periodEnd = periodStart + period;
        auto now = std::chrono::steady_clock::now();
        if (now < periodEnd) {
            std::this_thread::sleep_for(periodEnd - now);
        }
    }
}

// Controller body: every kControlIntervalMs, converts the workerCpuNs_ delta
// into a measured % of available capacity and trims duty_ toward the target.
void DynamicCpuLoader::ControlLoop() {
    auto lastSample = std::chrono::steady_clock::now();
    uint64_t lastCpuNs = workerCpuNs_.load(std::memory_order_relaxed);
    while (!stopRequested_.load(std::memory_order_relaxed)) {
        // Sleep in chunks of at most kControlSleepChunkMs so Stop() joins the
        // controller within one chunk instead of waiting out the interval.
        auto intervalEnd = std::chrono::steady_clock::now() + std::chrono::milliseconds(kControlIntervalMs);
        const auto chunk = std::chrono::milliseconds(kControlSleepChunkMs);
        while (!stopRequested_.load(std::memory_order_relaxed)) {
            auto now = std::chrono::steady_clock::now();
            if (now >= intervalEnd) {
                break;
            }
            auto remaining = intervalEnd - now;
            if (remaining > chunk) {
                remaining = chunk;
            }
            std::this_thread::sleep_for(remaining);
        }
        auto now = std::chrono::steady_clock::now();
        double wallSeconds = std::chrono::duration<double>(now - lastSample).count();
        // Unsigned difference of a monotonic counter: lock-free, and even a
        // wrapped value yields the correct delta (mod 2^64).
        uint64_t cpuNs = workerCpuNs_.load(std::memory_order_relaxed);
        uint64_t deltaNs = cpuNs - lastCpuNs;
        lastSample = now;
        lastCpuNs = cpuNs;
        // Defensive: a zero wall interval or degenerate counts would divide
        // by zero; skip the sample instead.
        if (wallSeconds <= 0.0 || coreCount_ <= 0 || threadCount_ <= 0) {
            continue;
        }
        // Measured % = on-core CPU seconds / (wall seconds * core count).
        double measured = deltaNs / 1e9 / (wallSeconds * coreCount_) * 100.0;
        measuredPercent_.store(measured, std::memory_order_relaxed);
        // measured ≈ duty * threadCount / coreCount * 100, so the duty step
        // closing an error% gap in one shot is error * coreCount /
        // (threadCount * 100); halved for damping. Error is clamped so a
        // post-stop gap or a huge miss cannot slam duty to a rail.
        double error = std::clamp(targetPercent_ - measured, -50.0, 50.0);
        double duty = duty_.load(std::memory_order_relaxed);
        duty = std::clamp(duty + error * 0.5 * coreCount_ / (threadCount_ * 100.0), 0.0, 1.0);
        duty_.store(duty, std::memory_order_relaxed);
    }
}

// Idempotent teardown: the CAS admits exactly one caller, which flags the
// threads and joins them before returning.
void DynamicCpuLoader::Stop() {
    // Never started or already stopped: the CAS fails and this is a no-op.
    bool expected = true;
    if (!running_.compare_exchange_strong(expected, false)) {
        return;
    }
    // Flag before joining: the loops only observe stopRequested_ between
    // iterations, so joining first would block forever.
    stopRequested_.store(true, std::memory_order_relaxed);
    for (auto &w : workers_) {
        if (w.joinable()) {
            w.join();
        }
    }
    workers_.clear();
    if (controller_.joinable()) {
        controller_.join();
    }
    SLOG_INFO("DynamicCpuLoader stopped (last measured "
              << measuredPercent_.load(std::memory_order_relaxed) << "%)");
}

}  // namespace kvtest
