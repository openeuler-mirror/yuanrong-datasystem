/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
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
 * Description: In-memory KV store with CAS, range query, and watch support.
 */
#ifndef DATASYSTEM_COMMON_COORDINATOR_MEMORY_KV_STORE_H
#define DATASYSTEM_COMMON_COORDINATOR_MEMORY_KV_STORE_H

#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>

#include <shared_mutex>
#include <string>
#include <vector>

#include "datasystem/common/coordinator/key_value_entry.h"
#include "datasystem/common/coordinator/watch_event.h"
#include "datasystem/common/util/locks.h"
#include "datasystem/utils/status.h"

namespace datasystem {
class MemoryKvStore {
public:
    MemoryKvStore() = default;
    ~MemoryKvStore() = default;

    /**
     * @brief Put a key-value pair with optional TTL metadata.
     * @param[in] key The key.
     * @param[in] value The value.
     * @param[in] ttlMs TTL in milliseconds. 0 means no expiration.
     * @param[in] expectedVersion Expected version for CAS. COORDINATOR_NO_VERSION_CHECK means no check.
     * COORDINATOR_KEY_NOT_EXISTS_VERSION means the key must not exist.
     * @param[out] version The new version after put.
     * @param[out] revision The new global revision after put.
     * @param[out] ttlGeneration TTL generation after this mutation.
     * @param[in] expectedModRevision Expected modification revision. Zero disables the incarnation fence.
     * @param[in] expectedGlobalRevision Expected Store revision. Zero disables the snapshot fence.
     * @return Status of the operation. K_INVALID for version mismatch; K_TRY_AGAIN for a stale revision.
     */
    Status Put(const std::string &key, const std::string &value, int64_t ttlMs, int64_t expectedVersion,
               int64_t &version, int64_t &revision, uint64_t &ttlGeneration,
               int64_t expectedModRevision = COORDINATOR_NO_MOD_REVISION_CHECK,
               int64_t expectedGlobalRevision = COORDINATOR_NO_GLOBAL_REVISION_CHECK);

    bool HasKeyInRange(const std::string &key, const std::string &rangeEnd) const;

    /**
     * @brief Range query over [key, rangeEnd).
     * @param[in] key Start key (inclusive).
     * @param[in] rangeEnd End key (exclusive). Empty for single key lookup.
     * @param[out] kvs Output key-value entries.
     * @param[out] revision Snapshot revision corresponding to the returned entries.
     * @param[in] knownModRevision Exact-key revision already held by the caller. Zero disables conditional read.
     * @param[out] unchanged Whether the exact key still has knownModRevision.
     */
    void Range(const std::string &key, const std::string &rangeEnd, std::vector<KeyValueEntry> &kvs, int64_t &revision,
               int64_t knownModRevision = 0, bool *unchanged = nullptr);

    /**
     * @brief Delete keys in range [key, rangeEnd).
     * @param[in] key Start key (inclusive).
     * @param[in] rangeEnd End key (exclusive). Empty for single key delete.
     * @param[out] deleted Number of deleted keys.
     * @param[out] revision The new global revision.
     * @param[out] deletedEntries The deleted entries for watch notification.
     * @param[in] expectedModRevision Expected exact-key modification revision. Zero disables the fence.
     * @return Status of the operation. K_TRY_AGAIN if the exact-key modification revision is stale.
     */
    Status Delete(const std::string &key, const std::string &rangeEnd, int64_t &deleted, int64_t &revision,
                  std::vector<KeyValueEntry> &deletedEntries,
                  int64_t expectedModRevision = COORDINATOR_NO_MOD_REVISION_CHECK);

    /**
     * @brief Delete a key only when its current modification revision and TTL generation match.
     */
    bool DeleteIfTtlExpired(const std::string &key, int64_t revision, uint64_t ttlGeneration);

    /**
     * @brief Renew TTL for a key when the optional incarnation fence still matches.
     * @param[in] key The key.
     * @param[out] ttlMs Original TTL.
     * @param[out] remainingTtlMs Remaining TTL.
     * @param[out] revision Current modification revision.
     * @param[out] ttlGeneration TTL generation after renewal.
     * @param[in] expectedModRevision Expected modification revision. Zero disables the incarnation fence.
     * @param[out] acceptedValue Optional copy of the renewed key's current value, captured under the
     *            store lock so callers can bind follow-up work to the incarnation the renewal accepted.
     * @return Status of the operation. K_TRY_AGAIN if the modification revision is stale.
     */
    Status KeepAlive(const std::string &key, int64_t &ttlMs, int64_t &remainingTtlMs, int64_t &revision,
                     uint64_t &ttlGeneration,
                     int64_t expectedModRevision = COORDINATOR_NO_MOD_REVISION_CHECK,
                     std::string *acceptedValue = nullptr);

    /**
     * @brief Get current global revision.
     */
    int64_t CurrentRevision() const;

    /**
     * @brief Set mutation callback invoked after each Put/Delete. Only configured during coordinator startup.
     * @param[in] callback Function receiving the watch event.
     */
    void SetMutationCallback(std::function<void(std::shared_ptr<WatchEvent>)> callback);

private:
    struct ValueEntry {
        std::string value;
        int64_t version = 0;
        int64_t createRevision = 0;
        int64_t modRevision = 0;
        int64_t ttlMs = 0;
        uint64_t ttlGeneration = 0;
    };

    mutable SharedMutex mutex_;
    std::map<std::string, ValueEntry> data_;
    std::function<void(std::shared_ptr<WatchEvent>)> mutationCallback_;
    std::atomic<int64_t> revision_{ 1 };
};
}  // namespace datasystem
#endif  // DATASYSTEM_COMMON_COORDINATOR_MEMORY_KV_STORE_H
