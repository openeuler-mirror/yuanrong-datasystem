/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2022. All rights reserved.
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
 * Description: Manager the expired state cache object.
 */

#ifndef DATASYSTEM_MASTER_OBJECT_CACHE_EXPIRED_OBJECT_MANAGER_H
#define DATASYSTEM_MASTER_OBJECT_CACHE_EXPIRED_OBJECT_MANAGER_H

#include <atomic>
#include <array>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <shared_mutex>
#include <sstream>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <tbb/concurrent_hash_map.h>
#include <bthread/mutex.h>

#include "datasystem/common/immutable_string/immutable_string.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/strings_util.h"
#include "datasystem/common/util/thread_pool.h"
#include "datasystem/common/util/wait_post.h"

namespace datasystem {
namespace master {
class OCMetadataManager;
class DeleteObjectMediator;
class ExpiredStatisticsInfo {
public:
    /**
     * @brief The ExpiredStatisticsInfo is used to record statistics info of expired objects.
     */
    ExpiredStatisticsInfo() = default;
    ~ExpiredStatisticsInfo() = default;

    /**
     * @brief Used to record the total expired object num.
     */
    void IncreaseObj();

    /**
     * @brief Used to record how many seconds the object is deleted later than expected.
     * @param[in] delaySecond  Number of seconds later than expected to delete the object.
     */
    void IncreaseDelayDeleteObj(uint64_t delaySecond);

    /**
     * @brief Used to record how many seconds the object is start to delete later than expected.
     * @param[in] delaySecond  Number of seconds later than expected to start delete the object.
     */
    void IncreaseDelayGetObj(uint64_t delaySecond);

    /**
     * @brief Used to record the failed delete object num.
     * @param[in] failedNum The failed object num
     */
    void IncreaseFailedDelObj(uint64_t failedNum);

    /**
     * @brief Get the statistics info.
     */
    std::string ToString() const;

private:
    std::atomic<uint64_t> totalNum_{ 0 };
    std::atomic<uint64_t> delNum_{ 0 };
    std::atomic<uint64_t> failedNum_{ 0 };
    mutable std::shared_timed_mutex mutex_;  // protect the following map.
    tbb::concurrent_hash_map<uint64_t, uint64_t> delayMap_;
    tbb::concurrent_hash_map<uint64_t, uint64_t> delayGetMap_;
};

class ExpiredObjectManager {
public:
    /**
     * The object is in readyExpiredObjects (background asynchronous deletion in progress)
     */
    static constexpr const char *kBeingDeletedMark = "is being deleted, please try again.";

    /**
     * @brief The ExpiredObjectManager is used to delete expired object.
     * @param[in] masterAddress The master ip address.
     */
    explicit ExpiredObjectManager(const std::string &masterAddress, OCMetadataManager *ocMetadataManager)
        : masterAddress_(masterAddress), ocMetadataManager_(ocMetadataManager)
    {
    }

    ~ExpiredObjectManager();

    /**
     * @brief Do some init work for ExpiredObjectManager.
     */
    void Init();

    /**
     * @brief Shutdown the ExpiredObjectManager.
     */
    void Shutdown();

    /**
     * @brief When master restart, need reload expired object
     * @param[in] objects The expired object info
     */
    void ReloadExpireObjects(const std::vector<std::tuple<std::string, uint64_t, uint32_t>> &objects);

    /**
     * @brief Insert object that will be expired after ttl seconds. Don't insert object if ttlSecond is 0.
     * @param[in] objectKey The object key.
     * @param[in] version The version of the object.
     * @param[in] ttlSecond The expired ttl second.
     * @param[in] accpetZero Whether insert object if ttlSecond is 0.
     */
    Status InsertObject(const std::string &objectKey, uint64_t version, uint32_t ttlSecond, bool acceptZero = false);

    /** @brief Check the live expiry task and replace its deadline when a new TTL is supplied. */
    Status CheckAppendExpiry(const std::string &key, bool hasTtl, std::optional<uint32_t> ttlSecond);

    /**
     * @brief Remove the expiry task and report its absolute deadline.
     * @param[in] objectKey The object key.
     * @param[out] hadTask True if a task was registered and removed.
     * @param[out] deadline The removed task's absolute expire time in us, valid when hadTask is true.
     * @return K_TRY_AGAIN when an async ttl delete is in flight for the key.
     */
    Status RemoveObjectIfExistAndGetDeadline(const std::string &objectKey, bool &hadTask, uint64_t &deadline);

    /**
     * @brief Restore an expiry task at the given absolute deadline, only when no task is registered.
     * @param[in] objectKey The object key.
     * @param[in] deadline Absolute expire time in us previously captured by the caller.
     */
    void RestoreExpiryTaskIfAbsent(const std::string &objectKey, uint64_t deadline);

    /**
     * @brief Locking and remove object that will be expired.
     * @param[in] objectKey The object key.
     */
    Status RemoveObjectIfExist(const std::string &objectKey);

    /**
     * @brief After succeed delete the expired objects, will use this function do some clean and statistics work.
     * @param[in] objectKeys The expired object keys.
     */
    void AddSucceedObject(const std::unordered_map<std::string, uint64_t> &objectKeys);

    /**
     * @brief If master failed to delete the object, update the ttl second and retry again.
     * @param[in] objectKeys The expired object keys and their original expiration times.
     */
    void AddFailedObject(const std::unordered_map<std::string, uint64_t> &objectKeys);

    /**
     * @brief Get the expired objects.
     * @return Return the expired objects.
     */
    std::unordered_map<std::string, uint64_t> GetExpiredObject();

    /**
     * @brief Scan the expired objects and submit the delete request to thread pool.
     */
    void Run();

    /**
     * @brief Delete the expired objects.
     * @param[in] expiredObjMap The expired object map.
     */
    Status AsyncDelete(std::unordered_map<std::string, uint64_t> expiredObjMap);

    /**
     * @brief check object is deleting
     * @param[in] objectKey object key
     * @return true object is deleting, false object is not deleting
     */
    bool CheckObjectInAsyncDeleteWithLock(const std::string &objectKey);

    /**
     * @brief Check whether the object's ttl has expired (still awaiting GC pickup) or its async
     *        delete is already in-flight. Superset of CheckObjectInAsyncDeleteWithLock: the latter
     *        only rejects while the delete is in-flight, while this also covers expired-but-not-
     *        yet-collected keys.
     * @param[in] objectKey The object key.
     * @return True if the object should be treated as deleted by existence checks.
     */
    bool IsExpiredOrDeleting(const std::string &objectKey);

    /**
     * @brief Get the remaining time of the object and deletes it.
     * @param[in] objectKey The expired object key.
     * @param[out] remainTimeSecond Remaining time of the object. The unit is second.
     * @return K_OK on success; the error code otherwise.
     */
    Status GetObjectRemainTimeAndRemove(const std::string &objectKey, uint32_t &remainTimeSecond);

private:
    // 64-way sharded lock + data: eliminates global mutex contention on CreateMeta hot path.
    static constexpr size_t kExpiredShardCount = 64;
    struct FailedObjectInfo {
        uint64_t retryCount{ 0 };
        uint64_t expireTime{ 0 };
    };
    struct ExpiredShard {
        bthread::Mutex mutex;
        std::multimap<uint64_t, ImmutableString> timedObj;
        std::unordered_map<ImmutableString, std::multimap<uint64_t, ImmutableString>::iterator> obj2Timed;
        std::unordered_map<ImmutableString, FailedObjectInfo> failedObjects;
        std::set<ImmutableString> readyExpiredObjects;
    };

    uint64_t CalcExpireTime(uint64_t version, uint64_t ttlSecond) const;
    Status InsertObjectUnlock(ExpiredShard &shard, const std::string &objectKey, uint64_t version,
                              uint32_t ttlSecond);
    void RemoveObjectIfExistUnlock(ExpiredShard &shard, const std::string &objectKey);
    Status CheckObjectInAsyncDelete(const ExpiredShard &shard, const std::string &objectKey, StatusCode code);

    std::unordered_map<std::string, uint64_t> CleanupShardsAfterDelete(
        const std::unordered_map<std::string, bool>& requestObjectKeyMap,
        const std::set<std::string>& failedIds,
        DeleteObjectMediator &mediator);

    void DiscardAsyncDeleteObjects(const std::vector<std::string> &objectKeys);

    size_t GetShardIndex(const std::string &key) const
    {
        return std::hash<std::string>{}(key) % kExpiredShardCount;
    }

    /**
     * @brief Delete the expired objects.
     * @param[in] objectKey The object key.
     * @return K_OK on success; the error code otherwise.
     */
    const std::string masterAddress_;
    std::atomic<bool> interruptFlag_{ false };
    WaitPost cvLock_;

    ExpiredStatisticsInfo statisticsInfo_;
    const uint64_t MAX_DEL_BATCH_NUM = 3000;
    const uint32_t MAX_DEL_THREAD_NUM = 5;
    const uint32_t TIME_UNIT_CONVERSION = 1000;
    const uint32_t SCAN_INTERVAL_MS = 100;

    std::array<ExpiredShard, kExpiredShardCount> shards_;

    std::unique_ptr<ThreadPool> threadPool_;
    OCMetadataManager *ocMetadataManager_;
};
}  // namespace master
}  // namespace datasystem
#endif  // DATASYSTEM_MASTER_OBJECT_CACHE_EXPIRED_OBJECT_MANAGER_H
