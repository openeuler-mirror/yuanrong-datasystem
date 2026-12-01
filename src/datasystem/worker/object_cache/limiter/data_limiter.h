/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/**
 * Description: Migrate data limiter.
 */
#ifndef DATASYSTEM_MIGRATE_DATA_MIGRATE_LIMITER_H
#define DATASYSTEM_MIGRATE_DATA_MIGRATE_LIMITER_H

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <ctime>
#include <deque>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>

#include <tbb/concurrent_hash_map.h>

namespace datasystem {
namespace object_cache {
class DataLimiter {
public:
    DataLimiter(uint64_t rate, uint64_t maxTokenSize = UINT64_MAX);

    ~DataLimiter() = default;

    /**
     * @brief Wait util tokens match the require size.
     * @param[in] requiredSize Required size.
     */
    void WaitAllow(uint64_t requiredSize);

    /**
     * @brief Wait for tokens while allowing a caller-owned operation to cancel and a wait budget.
     * @param[in] requiredSize Required size.
     * @param[in] cancelled Optional cancellation flag that outlives this call.
     * @param[in] maxWaitMs Give up once this many milliseconds have been waited; UINT64_MAX waits
     *                      unbounded. A zero advertised rate still elapses the budget.
     * @return False if cancelled or the budget is exhausted before tokens are consumed; true otherwise.
     */
    bool WaitAllow(uint64_t requiredSize, const std::atomic<bool> *cancelled,
                   uint64_t maxWaitMs = UINT64_MAX);

    /**
     * @brief Estimate how long the required tokens need to become available.
     * @param[in] requiredSize Required size.
     * @return Estimated wait time in milliseconds, or UINT64_MAX when tokens are insufficient at zero rate.
     */
    uint64_t EstimateWaitMilliseconds(uint64_t requiredSize);

    /**
     * @brief Update rate.
     * @param[in] rate Limit rate from response.
     */
    void UpdateRate(uint64_t rate);

    /**
     * @brief Check if remote is busy.
     * @return True if remote is busy, false otherwise.
     */
    bool IsRemoteBusyNode() const;

private:
    /**
     * @brief Refill tokens.
     */
    void Refill();

    /**
     * @brief Calculate need wait milliseconds via required size.
     * @param[in] requiredSize Required size.
     * @return Need wait milliseconds.
     */
    uint64_t WaitMilliseconds(uint64_t requiredSize) const;

    uint64_t rate_;

    uint64_t tokens_;

    std::time_t timestamp_;

    mutable std::mutex mtx_;

    std::condition_variable cond_;

    uint64_t maxTokenSize_ = UINT64_MAX;
};

class MigrateDataRateLimiter {
public:
    MigrateDataRateLimiter(uint64_t maxBandwidthBytes)
        : maxBandwidth(maxBandwidthBytes), currentBandwidth(0)
    {
    }

    ~MigrateDataRateLimiter() = default;

    /**
     * @brief Update current bandwidth by sliiding window.
     * @param[in] bytesReceived Bytes received of this reqeust.
     */
    void SlidingWindowUpdateRate(const uint64_t &bytesReceived);

    /**
     * @brief Get available bandwidth.
     * Lazily prunes sliding-window entries older than 1 second before reading, so the window
     * drains even when no new writes arrive (e.g. during self-heal probes with bytes_send==0).
     * @return Available bandwidth of this node.
     */
    uint64_t GetAvailableBandwidth()
    {
        std::lock_guard<std::shared_timed_mutex> l(mutex_);
        PruneExpiredLocked(std::chrono::steady_clock::now());
        if (currentBandwidth >= maxBandwidth) {
            return 0;
        }
        return maxBandwidth - currentBandwidth;
    }

    /**
     * @brief Get max bandwidth.
     * @return Max bandwidth of this node.
     */
    uint64_t GetMaxBandwidth() const
    {
        return maxBandwidth;
    }

private:
    struct TimestampedData {
        std::chrono::time_point<std::chrono::steady_clock> timestamp;
        uint64_t bytes;
    };

    /**
     * @brief Pop sliding-window entries older than 1 second and decrement currentBandwidth.
     *        Caller must hold mutex_.
     * @param[in] now Current steady-clock timestamp.
     */
    void PruneExpiredLocked(const std::chrono::time_point<std::chrono::steady_clock> &now)
    {
        while (!window.empty() && window.front().timestamp + std::chrono::seconds(1) < now) {
            currentBandwidth -= window.front().bytes;
            window.pop_front();
        }
    }

    std::shared_timed_mutex mutex_;
    std::deque<TimestampedData> window;
    const uint64_t maxBandwidth;
    uint64_t currentBandwidth;
};

class MigrateDataRateController : public std::enable_shared_from_this<MigrateDataRateController> {
public:
    explicit MigrateDataRateController(uint64_t maxBandwidthBytes);

    ~MigrateDataRateController() = default;

    /**
     * @brief Update current bandwidth by sliding window.
     * @param[in] bytesReceived Bytes received of this request.
     */
    void SlidingWindowUpdateRate(uint64_t bytesReceived);

    /**
     * @brief Calculate the next rate for a worker according to available bandwidth and historical rate.
     * @param[in] workerAddr Worker address.
     * @return New rate in bytes per second.
     */
    uint64_t CalculateNewRate(const std::string &workerAddr);

    /**
     * @brief Probe-only availability lookup for requests without a source worker address (probe path).
     *
     * Returns the node's current available migration bandwidth: maxBandwidth when idle, 0 when
     * saturated. Unlike CalculateNewRate, this does not read or write rateMap_, does not register
     * the 60s expiry timer, and does not call SlidingWindowUpdateRate. It lazily prunes
     * sliding-window entries older than 1 second via GetAvailableBandwidth, so the read reflects
     * the current 1-second window state. Probe answers must not be smoothed with the per-worker
     * send-rate history (or the max/2 cold-start): a fabricated 0.75x rate fails the source's
     * steady-state scale-down admission and deadlocks the rate bootstrap (issue 1372).
     * @return Available rate in bytes per second (0 if saturated).
     */
    uint64_t PeekAvailableRate();

    /**
     * @brief Smooth rate changes. Rate drops immediately under pressure and rises gradually when bandwidth recovers.
     * @param[in] lastRate Last rate sent to the worker.
     * @param[in] availableBandwidth Current available migration bandwidth.
     * @return Smoothed rate in bytes per second.
     */
    static uint64_t CalculateSmoothedRate(uint64_t lastRate, uint64_t availableBandwidth);

private:
    void ClearExpiredRate(const std::string &workerAddr, uint64_t expireMs, uint64_t lastUpdateTimeMs);

    struct RateRecord {
        uint64_t rate{ 0 };
        uint64_t timestampMs{ 0 };
    };
    using RateTable = tbb::concurrent_hash_map<std::string, RateRecord>;

    static constexpr uint32_t RATE_RECORD_EXPIRE_MS = 60'000;
    RateTable rateTable_;
    MigrateDataRateLimiter rateLimiter_;
};

}  // namespace object_cache
}  // namespace datasystem

#endif
