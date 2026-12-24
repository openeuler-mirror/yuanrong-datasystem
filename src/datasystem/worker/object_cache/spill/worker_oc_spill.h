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
 * Description: Object spilling declaration.
 */
#ifndef DATASYSTEM_WORKER_OBJECT_CACHE_WORKER_OC_SPILL_H
#define DATASYSTEM_WORKER_OBJECT_CACHE_WORKER_OC_SPILL_H

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <limits>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <optional>
#include <vector>

#include "datasystem/common/log/log.h"
#include "datasystem/common/util/locks.h"
#include "datasystem/common/perf/perf_manager.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/thread.h"
#include "datasystem/common/util/timer.h"
#include "datasystem/common/util/wait_post.h"
#include "datasystem/worker/object_cache/eviction_list.h"
#include "datasystem/worker/object_cache/obj_cache_shm_unit.h"
#include "datasystem/worker/object_cache/spill/spill_io_engine.h"
#include "datasystem/worker/object_cache/spill/spill_io_uring.h"
#include "datasystem/worker/object_cache/spill/spill_object_location.h"

namespace datasystem {
namespace object_cache {
extern std::atomic<uint64_t> totalSpillFileDiskSize;
extern std::atomic<int64_t> openFdCount;

enum class SpillIoMode { BUFFERED, DIRECT_IO_URING };

constexpr uint32_t DEFAULT_SPILL_DIRECT_ALIGNMENT = 4096;
constexpr uint32_t DEFAULT_SPILL_IO_QUEUE_DEPTH = 16;
constexpr uint32_t DEFAULT_SPILL_IO_QUEUE_CAPACITY = 128;
constexpr uint64_t DEFAULT_SPILL_IO_QUEUE_BYTES = 24 * 1024 * 1024;
constexpr uint64_t DEFAULT_SPILL_BOUNCE_POOL_BYTES = 64 * 1024 * 1024;
constexpr uint32_t DEFAULT_SPILL_WRITE_BATCH_OPS = 64;
constexpr uint64_t DEFAULT_SPILL_WRITE_BATCH_BYTES = 9 * 1024 * 1024;
constexpr uint64_t DEFAULT_SPILL_WRITE_BATCH_TIMEOUT_US = 1000;

struct SpillIoOptions {
    SpillIoMode mode = SpillIoMode::BUFFERED;
    uint32_t queueDepth = DEFAULT_SPILL_IO_QUEUE_DEPTH;
    uint32_t queueCapacity = DEFAULT_SPILL_IO_QUEUE_CAPACITY;
    uint64_t queueBytes = DEFAULT_SPILL_IO_QUEUE_BYTES;
    uint64_t bouncePoolBytes = DEFAULT_SPILL_BOUNCE_POOL_BYTES;
    uint32_t writeBatchOps = DEFAULT_SPILL_WRITE_BATCH_OPS;
    uint64_t writeBatchBytes = DEFAULT_SPILL_WRITE_BATCH_BYTES;
    uint64_t writeBatchTimeoutUs = DEFAULT_SPILL_WRITE_BATCH_TIMEOUT_US;
    uint32_t directAlignment = DEFAULT_SPILL_DIRECT_ALIGNMENT;
    uint32_t activeFileNum = 1;
    uint32_t standbyFileNum = 1;
    uint32_t readReservedDepth = 8;
    uint32_t readWeight = 4;
    uint32_t writeWeight = 1;
    uint32_t completionThreadNum = 1;
    uint64_t directReadMinSize = 64 * 1024;
    bool directRead = true;
};

class SpillBatchPolicy {
public:
    explicit SpillBatchPolicy(SpillIoOptions options) : options_(options)
    {
    }
    ~SpillBatchPolicy() = default;

    void Add(uint64_t bytes, std::chrono::steady_clock::time_point now)
    {
        if (ops_ == 0) {
            oldest_ = now;
        }
        ++ops_;
        bytes_ += bytes;
    }

    bool ShouldSeal(std::chrono::steady_clock::time_point now, bool force = false) const
    {
        if (ops_ == 0) {
            return false;
        }
        return force || ReachedCapacity() || now - oldest_ >= std::chrono::microseconds(options_.writeBatchTimeoutUs);
    }

    bool ReachedCapacity() const
    {
        return ops_ >= options_.writeBatchOps || bytes_ >= options_.writeBatchBytes;
    }

    void Reset()
    {
        ops_ = 0;
        bytes_ = 0;
    }

    uint32_t Ops() const
    {
        return ops_;
    }

    uint64_t Bytes() const
    {
        return bytes_;
    }

private:
    SpillIoOptions options_;
    uint32_t ops_ = 0;
    uint64_t bytes_ = 0;
    std::chrono::steady_clock::time_point oldest_{};
};

class SpillCompletion {
public:
    explicit SpillCompletion(std::future<Status> &future) : promise_(std::in_place)
    {
        future = promise_->get_future();
    }
    explicit SpillCompletion(std::function<void(Status)> onReady) : onReady_(std::move(onReady))
    {
    }
    ~SpillCompletion()
    {
        CompleteOnce(std::nullopt);
    }

    SpillCompletion(const SpillCompletion &) = delete;
    SpillCompletion &operator=(const SpillCompletion &) = delete;

    bool CompleteOnce(std::optional<Status> rc)
    {
        bool expected = false;
        if (!completed_.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
            return false;
        }
        auto status = rc ? std::move(*rc) : std::move(abandoned_);
        if (promise_) {
            promise_->set_value(std::move(status));
        } else {
            onReady_(std::move(status));
        }
        return true;
    }

private:
    std::optional<std::promise<Status>> promise_;
    std::function<void(Status)> onReady_;
    Status abandoned_{ K_RUNTIME_ERROR, "Spill read completion interrupted" };
    std::atomic<bool> completed_{ false };
};

const std::string SPILL_BUFFER = "SPILL_BUFFER";
const std::string SPILL_PATH_PREFIX = "/datasystem_spill_data";

// spill file type, large object or small object file
enum class SpillFileType { LARGE_OBJ_FILE, SMALL_OBJ_FILE, DIRECT_OBJ_FILE, ASYNC_BUFFERED_OBJ_FILE };

class ActiveSpillFile : public std::enable_shared_from_this<ActiveSpillFile> {
public:
    explicit ActiveSpillFile(int fd, bool directRead = false, SpillIoEngine *ioEngine = nullptr)
        : readFd_(fd), writeFd_(fd), directRead_(directRead), ioEngine_(ioEngine)
    {
        VLOG(1) << "New fd:" << fd;
    }
    ActiveSpillFile(int readFd, int writeFd, bool directRead = false, SpillIoEngine *ioEngine = nullptr)
        : readFd_(readFd), writeFd_(writeFd), directRead_(directRead), ioEngine_(ioEngine)
    {
        VLOG(1) << "New spill read fd:" << readFd << ", write fd:" << writeFd;
    }
    ActiveSpillFile(const ActiveSpillFile &) = delete;
    ActiveSpillFile &operator=(const ActiveSpillFile &) = delete;
    ~ActiveSpillFile();

    /**
     * @brief Reads from file into the buffer provided.
     * @param[out] buffer Pointer to the buffer to read in to.
     * @param[in] count The requested number of bytes to read.
     * @param[in] offset The offset in the file to read from.
     * @return Status of the call.
     */
    Status Read(void *buffer, size_t count, off_t offset, std::shared_ptr<SpillRecordState> record = nullptr);
    Status ReadAlignedAsync(SpillIoBuffer buffer, size_t count, off_t offset,
                            SpillIoEngine::CompletionCallback callback, bool allowInlineRead);

    /**
     * @brief Read data from file to RpcMessage.
     * @param[in] size The size of the data to be loaded from the file.
     * @param[in] offset The offset of the data int the the file.
     * @param[out] messages The rpc messages that load the object data.
     * @return Status of the call.
     */
    Status ReadToRpcMessage(const std::string &tenantId, size_t size, size_t offset,
                            std::vector<RpcMessage> &messages, std::shared_ptr<SpillRecordState> record = nullptr);

    /**
     * @brief Writes to file from the buffer provided.
     * @param[in] buffer Pointer to the buffer to write from.
     * @param[in] count The requested number of bytes to write.
     * @param[in] offset The offset in the file to write to.
     * @return Status of the call.
     */
    Status Write(const void *buffer, size_t count, off_t offset);
    Status Sync();

    /**
     * @brief Get fd.
     * @return Current fd.
     */
    int GetFd();

    int GetReadFd() const;

    bool IsDirectRead() const
    {
        return directRead_;
    }

    int GetWriteFd() const;

    void CloseWriteFd();

    void DisableIoEngine();

private:
    Status ReadDirect(void *buffer, size_t count, off_t offset, std::shared_ptr<uint8_t> owner,
                      std::shared_ptr<SpillRecordState> record) const;

    Status ValidateDirectRead(const void *buffer, size_t count, off_t offset) const;

    int readFd_;
    int writeFd_;
    bool directRead_;
    SpillIoEngine *const ioEngine_;
    mutable std::atomic<bool> bypassEngine_{ false };
};

struct FileInfo {
    std::shared_ptr<ActiveSpillFile> file;
    size_t size;
    size_t holesSize;
    uint32_t directoryId = 0;
    uint64_t deferredReclaimBytes = 0;
    uint64_t punchedBytes = 0;
    bool full = false;
    uint64_t asyncPending = 0;
    uint64_t asyncReservations = 0;
    SpillFileType spillFileType;
    std::string path;
    std::unordered_set<std::string> objectKeys{};

    void AddHole(size_t bytes)
    {
        holesSize += bytes;
        if (spillFileType == SpillFileType::SMALL_OBJ_FILE && objectKeys.empty() && holesSize == size) {
            full = true;
        }
    }
};

struct HoleFileInfo {
    float holeSizeRatio;
    std::string tenantId;
    std::string spillFilename;
    FileInfo *fileinfo;
};

// Worker-owned physical SSD spill IO counters shared with its file managers.
struct SpillIoCounters {
    std::atomic<uint64_t> spillInCount{ 0 };
    std::atomic<uint64_t> spillInBytes{ 0 };
    std::atomic<uint64_t> spillInFailCount{ 0 };
    std::atomic<uint64_t> spillOutCount{ 0 };
    std::atomic<uint64_t> spillOutBytes{ 0 };
    std::atomic<uint64_t> spillEvictCount{ 0 };
    std::atomic<uint64_t> spillEvictBytes{ 0 };
};

struct SpillAsyncIoStats {
    uint64_t completedOps = 0;
    uint64_t completedBytes = 0;
    uint64_t failedOps = 0;
    uint64_t failedBytes = 0;
    uint64_t batches = 0;
    uint64_t writeElapsedUs = 0;
    uint64_t pwriteOps = 0;
    uint64_t pwriteBytes = 0;
    uint64_t queueWaitUs = 0;
    uint64_t maxQueueWaitUs = 0;
};

struct SpillAsyncRuntimeSnapshot {
    uint64_t managerReservations = 0;
    uint64_t managerQueued = 0;
    uint64_t managerOutstandingBytes = 0;
    uint64_t managerBounceBytes = 0;
    SpillIoEngineSnapshot ioEngine;

    bool HasPendingWork() const
    {
        return managerReservations != 0 || managerQueued != 0 || managerOutstandingBytes != 0
               || managerBounceBytes != 0 || ioEngine.pendingRead != 0 || ioEngine.pendingWrite != 0
               || ioEngine.readInflight != 0 || ioEngine.writeInflight != 0 || ioEngine.completionPending != 0
               || ioEngine.outstandingBytes != 0 || ioEngine.bounceBufferBytes != 0;
    }
};

// Snapshot of spill IO counters, used for delta calculation in GetSpillIoStats.
struct SpillIoSnapshot {
    uint64_t spillInCount = 0;
    uint64_t spillInBytes = 0;
    uint64_t spillInFailCount = 0;
    uint64_t spillOutCount = 0;
    uint64_t spillOutBytes = 0;
    uint64_t spillEvictCount = 0;
    uint64_t spillEvictBytes = 0;
};

class Throttle {
public:
    explicit Throttle(uint64_t desiredRatePerSec = 100 * 1024 * 1024, uint64_t checkIntervalMs = 50);

    ~Throttle() = default;

    /**
     * @brief limit the io rate.
     * @param[in] dataSize the data size that input/read or output/write.
     */
    void LimitIORate(size_t dataSize);

    /**
     * @brief Reset the IO rate calculation startTime and the totalBytes.
     */
    void Reset();

    /**
     * @brief Update the desired IO rate PerSecond.
     * @param[in] desiredRatePerSec The rate we want to limit in bytes/sec, it must be greater than 0.
     * @return Status of the call.
     */
    Status UpdateDesiredRatePerSec(uint64_t desiredRatePerSec);

private:
    const uint32_t TIME_UNIT_CONVERSION = 1000;

    // The rate we want to limit in bytes/sec
    uint64_t desiredRatePerSec_;
    // The rate we want to limit in bytes/ms
    float desiredRatePerMs_;
    // The interval that check rate
    uint64_t checkIntervalMs_;
    // total byte in the interval
    size_t totalBytes_;
    // the timer that record the start time and calculate interval
    Timer timer_;
};

class SpillBuffer {
public:
    SpillBuffer();

    ~SpillBuffer() = default;

    /**
     * @brief Append object to spill buffer.
     * @param[in] objectKey The ID of the object to be appended.
     * @param[in] input The pointer to the buffer stores the object data.
     * @param[in] size The size of the buffer need to be appended.
     */
    void Append(const std::string &objectKey, const char *input, size_t size);

    /**
     * @brief Remote object from spill buffer.
     * @param[in] objectKey The ID of the object to be remove.
     */
    void Remove(const std::string &objectKey);

    size_t LiveBytes() const
    {
        return liveBytes_;
    }

    /**
     * @brief Copy object from spill buffer to shared memory.
     * @param[in] objectKey The ID of the object to be copied.
     * @param[out] output The destination buffer that save the object data.
     * @param[in] size The size of the data need to be copied.
     * @param[in] offset The offset of the object data need to be copied.
     * @return Status of the call.
     */
    Status CopyTo(const std::string &objectKey, const char *output, size_t size, size_t offset = 0);

    /**
     * @brief Copy object from spill buffer to the rpc messages.
     * @param[in] objectKey The ID of the object to be copied.
     * @param[out] messages The rpc messages that save the object data.
     * @param[in] size The size of the data need to be copied.
     * @param[in] offset The offset of the object data need to be copied.
     * @return Status of the call.
     */
    Status CopyTo(const std::string &objectKey, std::vector<RpcMessage> &messages, size_t size, size_t offset = 0);

    /**
     * @brief Check whether an object are in spill buffer.
     * @param[in] objectKey The ID of the object to be checked.
     * @param[out] size The object size.
     * @return True if object are in spill buffer.
     */
    bool Exist(const std::string &objectKey, uint64_t &size);

    /**
     * @brief Check whether an object are uniq object in spill buffer.
     * @param[in] objectKey The ID of the object to be checked.
     * @return True if object are uniq object in spill buffer.
     */
    bool UniqObject(const std::string &objectKey);

    /**
     * @brief Get the byte-size of spill buffer.
     * @return The byte-size of spill buffer.
     */
    size_t Size();

    /**
     * @brief Get the spill buffer data pointer.
     * @return The pointer to the buffer data.
     */
    const char *GetData();

    /**
     * @brief Get the spill buffer index.
     * @return The spill buffer index.
     */
    const std::unordered_map<std::string, std::pair<size_t, size_t>> &GetIndex();

    /**
     * @brief Reset spill buffer, clear internal data structure.
     */
    void Reset();

    /**
     * @brief Copy SpillBuffer instance.
     * @param[out] buffer Buffer instance copied to.
     */
    void CloneTo(SpillBuffer &buffer);

private:
    size_t liveBytes_ = 0;
    std::string data_;
    std::unordered_map<std::string, std::pair<size_t, size_t>> index_;
};

class SpillFileManager {
public:
    // large object size threshold 1 MB
    static const size_t LARGE_OBJ_SIZE_THRESHOLD = 1024 * 1024;

    SpillFileManager(uint32_t id, SpillIoCounters &spillIoCounters, SpillIoOptions asyncOptions = {},
                     uint64_t automaticSpillLimit = std::numeric_limits<uint64_t>::max())
        : spillIoCounters_(spillIoCounters), id_(id), automaticSpillLimit_(automaticSpillLimit),
          asyncOptions_(std::move(asyncOptions))
    {
    }

    ~SpillFileManager();

    /**
     * @brief Init the Spill File Manager.
     * @param[in] directory Directory to store the spill file.
     */
    Status Init(const std::string &directory);
    Status Init(const std::vector<std::string> &directories);

    /**
     * @brief Spill the object to local disk.
     * @param[in] objectKey The Id of the object to be spilled.
     * @param[in] payloads The pointer to the buffer stores the object data.
     * @param[in] size The size of the buffer to be spilled.
     * @return Status of the call.
     */
    Status Spill(const std::string &objectKey, const std::vector<std::pair<const uint8_t *, uint64_t>> &payloads,
                 uint64_t size);

    /**
     * @brief Spill the object to local disk.
     * @param[in] objectKey The Id of the object to be spilled.
     * @param[in] buffer The pointer to the buffer stores the object data.
     * @param[in] size The size of the buffer to be spilled.
     * @return Status of the call.
     */
    Status Spill(const std::string &objectKey, void *buffer, uint64_t size);

    using AsyncWriteCallback = std::function<void(const Status &, std::shared_ptr<const ObjectLocation>)>;

    /**
     * @brief Reserve and enqueue an object for asynchronous spill writing.
     */
    Status SubmitAsync(const std::string &objectKey, const void *buffer, uint64_t size, AsyncWriteCallback callback,
                       uint64_t objectVersion = 0);

    /**
     * @brief Publish or discard a completed write after the caller validates the object version.
     */
    Status FinishAsync(const std::string &objectKey, const ObjectLocation &location, bool publish,
                       uint64_t *replacedSize = nullptr);

    /**
     * @brief Stop accepting requests, seal partial batches and drain the manager event loop.
     */
    void ShutdownAsync();

    std::string GetAsyncBackend() const;
    bool HasAsyncReadBackend() const;

    SpillAsyncIoStats GetAsyncIoStats() const;

    SpillIoEngineSnapshot GetIoEngineSnapshot() const;

    SpillAsyncRuntimeSnapshot GetAsyncRuntimeSnapshot() const;

    size_t GetAsyncRequestCapacity() const
    {
        return asyncOptions_.mode == SpillIoMode::DIRECT_IO_URING ? asyncOptions_.queueCapacity : 0;
    }

    uint64_t GetAsyncRequestByteCapacity() const
    {
        if (asyncOptions_.mode != SpillIoMode::DIRECT_IO_URING || asyncOptions_.directAlignment == 0) {
            return 0;
        }
        const uint64_t byteBudget = asyncOptions_.queueBytes;
        const uint64_t alignment = asyncOptions_.directAlignment;
        // PrepareAsyncWriteLayout pads only nonempty requests at or above directReadMinSize.
        const uint64_t minPaddedSize = std::max<uint64_t>(1, asyncOptions_.directReadMinSize);
        const uint64_t paddedRequests = std::min<uint64_t>(asyncOptions_.queueCapacity, byteBudget / minPaddedSize);
        const uint64_t maxPadding = paddedRequests * (alignment - 1);
        return std::max(byteBudget - std::min(byteBudget, maxPadding), byteBudget / alignment);
    }

    /**
     * @brief Spill the small object.
     * @param[in] objectKey The Id of the object to be spilled.
     * @param[in] buffer The pointer to the buffer stores the object data.
     * @param[in] size The size of the buffer to be spilled.
     * @return Status of the call.
     */
    Status SpillSmallObject(const std::string &objectKey, const void *buffer, size_t size);

    /**
     * @brief Load the data from the file to the buffer.
     * @param[in] objectKey The Id of the object to be loaded.
     * @param[out] buffer The pointer of the buffer that load the object data.
     * @param[in] size The size of the data to be loaded from the file.
     * @param[in] offset The offset of the data to be loaded.
     * @return Status of the call.
     */
    Status LoadFromDisk(const std::string &objectKey, void *buffer, size_t size, size_t offset = 0,
                        ObjectLocation *corruptLocation = nullptr);
    // An empty result delivers a verification exception using the caller's preallocated failure status.
    using ReadCallback = std::function<void(std::optional<Status>)>;
    Status LoadFromDiskAsync(const std::string &objectKey, void *buffer, size_t size, size_t offset,
                             ReadCallback callback, ObjectLocation *corruptLocation = nullptr, bool allowInlineRead = true);

    /**
     * @brief Load the data from the file to the rpc messages.
     * @param[in] objectKey The Id of the object to be loaded.
     * @param[out] messages The rpc messages that load the object data.
     * @param[in] size The size of the data to be loaded from the file.
     * @param[in] offset The offset of the data to be loaded.
     * @return Status of the call.
     */
    Status LoadFromDisk(const std::string &objectKey, std::vector<RpcMessage> &messages, size_t size,
                        size_t offset = 0, ObjectLocation *corruptLocation = nullptr);

    /**
     * @brief Remove the spilled data from the file.
     * @param[in] objectKey The ID of the object that data to be deleted.
     * @param[out] decSize Bytes removed, or zero on success if the record was already absent.
     * @param[in] isEviction Whether the deletion is triggered by spill eviction.
     * @return Status of the call.
     */
    Status DeleteFromDisk(const std::string &objectKey, uint64_t &decSize, bool isEviction = false);

    uint64_t InvalidateObjectLocation(const std::string &objectKey, const ObjectLocation *expected = nullptr);

    /**
     * @brief Get object location, for testing.
     * @param[in] objectKey The ID of the object that need to query.
     * @return Return SPILL_BUFFER if object exist in spill buffer or file path if object exist in file.
     */
    std::string GetObjectLocation(const std::string &objectKey);

    bool IsCorrupt(const std::string &objectKey, uint64_t version);

    bool HasSynchronousRecord(const std::string &objectKey);

    bool ClearCorruptLocation(const std::string &objectKey, uint64_t version);

    /**
     * @brief Check the hole size ratio and compact the hole files that holes size ratio more than threshold.
     * @param[in] holeSizeRatioThreshold The holes size ratio threshold.
     * @return Status of the call.
     */
    Status CompactFiles(float holeSizeRatioThreshold);

#ifdef WITH_TESTS
    size_t GetFileCountForTest(const std::string &tenantId)
    {
        std::shared_lock<SharedMutex> lock(fileInfoMutex_);
        return tenant2FileInfo_.at(tenantId).size();
    }
#endif

    /**
     * file holes size ratio threshold 50%.
     * @brief Lower the threshold, the more disk space will be released by compaction in time,
     * but the disk IO will be increased and occupy the IO of the disk.
     * Increase the threshold, the more disk space is wasted and can't be reclaimed by compaction in time,
     * but it will reduce the amount of disk IO.
     */
    constexpr static const float HOLE_SIZE_RATIO_THRESHOLD_50 = 0.5;
    // file holes size ratio threshold 30%
    constexpr static const float HOLE_SIZE_RATIO_THRESHOLD_30 = 0.3;

private:
    struct SpillFileContext {
        std::string objectKey;
        std::string tenantId;
        ObjectLocation location;
        std::shared_ptr<ActiveSpillFile> file;
        uint64_t size = 0;
        uint64_t waitLockElapsed = 0;
        uint64_t writeElapsed = 0;
    };

    class DiskReservation {
    public:
        DiskReservation() = default;
        DiskReservation(const DiskReservation &) = delete;
        DiskReservation &operator=(const DiskReservation &) = delete;
        ~DiskReservation();
        Status Reserve(uint64_t bytes, uint64_t automaticLimit);
        void Refund(uint64_t bytes);
        void Commit();

    private:
        uint64_t bytes_ = 0;
    };

    struct AsyncWriteRequest {
        DiskReservation diskReservation;
        std::string objectKey;
        std::string tenantId;
        const uint8_t *buffer = nullptr;
        uint64_t size = 0;
        uint64_t physicalSize = 0;
        uint64_t bounceBytes = 0;
        uint64_t objectVersion = 0;
        uint32_t checksum = 0;
        std::shared_ptr<uint8_t> bounceBuffer;
        ObjectLocation location;
        std::shared_ptr<ActiveSpillFile> file;
        AsyncWriteCallback callback;
        std::shared_ptr<AsyncWriteRequest> nextAborted;
        std::chrono::steady_clock::time_point enqueueTime;
        bool writeCompleted = false;
        bool ioFinished = false;
        bool callbackCompleted = false;
        bool direct = false;
    };

    using AsyncWriteBatch = std::vector<std::shared_ptr<AsyncWriteRequest>>;
    struct AsyncBatchIoMetrics {
        uint64_t successfulWrites = 0;
        uint64_t pwriteOps = 0;
        uint64_t pwriteBytes = 0;
        uint64_t queueWaitUs = 0;
        uint64_t maxQueueWaitUs = 0;
    };

    Status InitAsyncBackend();
    SpillIoEngineOptions MakeEngineOptions() const;
    Status CopyVerifiedReadSnapshot(ObjectLocation &location, ActiveSpillFile &file, const uint8_t *data,
                                    void *buffer, size_t size, size_t offset, Status result,
                                    ObjectLocation *corruptLocation);
    Status CreateBufferedWriteLocation(const std::string &tenantId, size_t size, SpillFileType spillFileType,
                                       ObjectLocation &outLocation, std::shared_ptr<ActiveSpillFile> &file);
    void RemoveEmptySpillFile(const std::string &objectKey, const ObjectLocation &loc, FileInfo &fileInfo,
                              std::unordered_map<std::string, FileInfo> &fileInfoMap);
    void PunchRetiredExtent(const std::string &tenantId, const std::string &objectKey, const ObjectLocation &location);
    void SealSpillFile(const std::string &tenantId, FileInfo &info);
    std::unique_lock<SharedMutex> LockForWriteSelection();
    Status SelectWriteDirectory(size_t bytes, uint32_t &id);
    struct AsyncWriteFiles {
        std::vector<FileInfo *> active;
        std::vector<FileInfo *> standby;
    };
    Status AddAsyncWriteFile(const std::string &tenantId, size_t bytes, bool direct, std::vector<FileInfo *> &index,
                             bool standby = false);
    Status SelectAsyncWriteFile(const std::string &tenantId, size_t bytes, bool direct, size_t keyHash,
                                FileInfo *&selected);
    Status ProbeDirectIo(const std::string &directory);
    void AsyncIoLoop();
    bool IsAsyncDrained() const;

    AsyncWriteBatch TakeAsyncBatch();
    std::shared_ptr<AsyncWriteRequest> BuildAsyncWriteRequest(const std::string &objectKey, const void *buffer,
                                                              uint64_t size, AsyncWriteCallback callback,
                                                              uint64_t objectVersion) const;
    Status ReserveAsyncCapacity(const std::shared_ptr<AsyncWriteRequest> &request);
    Status CreateWriteSnapshot(const std::shared_ptr<AsyncWriteRequest> &request);
    Status PrepareAsyncWriteLayout(const std::shared_ptr<AsyncWriteRequest> &request);
    Status PinReadFile(const std::string &objectKey, std::shared_lock<SharedMutex> &lock,
                       ObjectLocation &location, std::shared_ptr<ActiveSpillFile> &file,
                       std::shared_ptr<SpillReadLease> &lease, bool allowReopen);
    Status ReopenReadFile(const std::string &objectKey, ObjectLocation &location,
                          std::shared_ptr<ActiveSpillFile> &file, std::shared_ptr<SpillReadLease> &lease);
    void RollbackUnsubmittedWrite(const std::shared_ptr<AsyncWriteRequest> &request);
    Status EnqueueReservedWrite(const std::shared_ptr<AsyncWriteRequest> &request);
    Status ReserveAsyncLocation(const std::shared_ptr<AsyncWriteRequest> &request);
    Status PublishAsyncLocation(const AsyncWriteRequest &request, uint64_t *replacedSize);
    void RollbackAsyncCapacity(const std::shared_ptr<AsyncWriteRequest> &request);
    Status WriteBatchBuffered(const AsyncWriteBatch &batch, double &writeUs, AsyncBatchIoMetrics &metrics);
    void ProcessAsyncBatch(const AsyncWriteBatch &batch);
    template <typename Batch>
    void CompleteAsyncBatch(const Batch &batch, const Status &rc, double writeUs,
                            const AsyncBatchIoMetrics &metrics);
    template <typename Batch>
    void UpdateAsyncBatchStats(const Batch &batch, const Status &rc, double writeUs, uint64_t bytes,
                               const AsyncBatchIoMetrics &metrics);
    template <typename Batch>
    void FinalizeAsyncBatchFile(const Batch &batch);
    template <typename Batch>
    void InvokeAsyncCallbacks(const Batch &batch, const Status &rc);
    static void DeliverAsyncCallback(const std::shared_ptr<AsyncWriteRequest> &request, const Status &rc);
    void CompleteEngineWrite(const std::shared_ptr<AsyncWriteRequest> &request, const Status &rc);
    bool SwitchToDirectPwrite();
    void LogAsyncIoStats(bool force);
    Status CreateAsyncSpillFile(const std::string &directory, bool direct, std::string &path,
                                std::shared_ptr<ActiveSpillFile> &file);
    Status FindBestAsyncWriteFile(const std::string &objectKey, const std::string &tenantId, size_t logicalSize,
                                  size_t physicalSize, bool direct, ObjectLocation &location,
                                  std::shared_ptr<ActiveSpillFile> &file);
    void FinalizeAsyncFileIfIdle(FileInfo &info, uint64_t requiredFds = 0);
    bool IsAsyncStopping() const;

    Status FlushSpillBuffer(const std::string &failedObjectKey);
    Status SpillBufferFailure(const std::string &objectKey, const Status &rc);
    Status FlushedSpillBufferFailure(const std::string &objectKey, const std::string &path, size_t size,
                                     const Status &rc);
    Status SpillToFile(const std::string &objectKey, const std::string &tenantId,
                       const std::vector<std::pair<const uint8_t *, uint64_t>> &payloads, uint64_t size);
    Status WriteSpillObject(const std::vector<std::pair<const uint8_t *, uint64_t>> &payloads,
                            SpillFileContext &context);
    Status SyncSpillObject(SpillFileContext &context);

    /**
     * @brief Find the place to write data of requested size.
     * @param[in] tenantId Tenant ID corresponding to spilled data.
     * @param[in] size Size requested for the written data.
     * @param[out] outLocation The location of the file to write.
     * @return Status of the call.
     */
    Status FindBestWriteFile(const std::string &tenantId, size_t size, SpillFileType spillFileType,
                             ObjectLocation &outLocation, std::shared_ptr<ActiveSpillFile> &file);

    /**
     * @brief Write file to spill dir.
     * @param[in] file File handler.
     * @param[in] payloads Data need to be write.
     * @param[in] offset Offset of the file.
     * @return Status of the call.
     */
    Status WriteFile(const std::shared_ptr<ActiveSpillFile> &file,
                     const std::vector<std::pair<const uint8_t *, uint64_t>> &payloads, uint64_t offset);

    /**
     * @brief Get the object location in file.
     * @param[in] objectKey The ID of the object requested.
     * @param[out] loc The ObjectLocation Object.
     * @return Status of the call.
     */
    Status GetObjectFileLocation(const std::string &objectKey, ObjectLocation &loc);
    /**
     * @brief Get a FileInfo in FileInfoMap, just return a pointer, no memory copy.
     * @param[in] objectKey The ID of the object need get.
     * @param[in] path The path of spill file.
     * @param[out] fileInfo The returned file info.
     * @return Status of the call.
     */
    Status GetFileInfoPtr(const std::string &objectKey, const std::string &path, FileInfo *&outFileInfo);

    // Called under the exclusive file info lock. Only cache a newly opened handle below the FD limit.
    Status GetOrOpenReadFile(const std::string &objectKey, const std::string &path,
                             std::shared_ptr<ActiveSpillFile> &file);

    /**
     * @brief Close the spill file if the number of open files is greater than the threshold.
     * @param[in] fileInfo The FileInfo struct need to check and close.
     */
    void CloseFileIfExceedLimit(FileInfo *fileInfo);

    static bool FdCountExceedLimit();

    /**
     * @brief Update the spilled object and file info to the map recorded info for future restore.
     * @param[in] tenantId Tenant ID corresponding to spilled data.
     * @param[in] objectKey The ID of the object that spilled to the file.
     * @param[in] location The location of the file in the file system that contains the spilled object.
     */
    void UpdateSpillInfo(const std::string &tenantId, const std::string &objectKey, const ObjectLocation &location);

    /**
     * @brief Create a Spill File.
     * @param[in] directory The dir the file to be created.
     * @param[in] spillFileType The spill file type.
     * @param[out] outFileURL The URL of the created file.
     * @param[out] outFd The Fd associated with the created file.
     * @return Status of the file creation.
     */
    Status CreateSpillFile(const std::string &directory, SpillFileType spillFileType, std::string &outFileURL,
                           int *outFd);

    /**
     * @brief Get the files that hole size ratio more than threshold.
     * @param[in] holeSizeRatioThreshold The holes size ratio threshold.
     * @param[out] holeFileArray The hole file array {holeSizeRatio, spillFilename, FileInfo*} that will be compacted.
     */
    struct RetiredFile {
        std::string path;
        uint64_t bytes;
        std::weak_ptr<ActiveSpillFile> file;
    };
    // Owned by the compaction thread after the old path is no longer selectable.
    std::vector<RetiredFile> retiredFiles_;
    void RetryRetiredFiles();
    void GetHoleFiles(float holeSizeRatioThreshold, std::vector<HoleFileInfo> &holeFileArray);

    /**
     * @brief Compact the hole file.
     * @param[in] tenantId Tenant ID corresponding to spilled data.
     * @param[in] filename The hole spill file path.
     * @param[in] fileInfo The hole spill file that will be compacted.
     * @return Status of the call.
     */
    Status CompactFile(const std::string &tenantId, const std::string &filename, FileInfo &fileinfo);

    /**
     * @brief Copy the objects from hole file to new file.
     * @param[in] fileinfo The old hole spill file .
     * @param[in] newFilePath The new spill file path.
     * @param[out] newFileinfo The new hole spill file.
     * @param[out] newObjectLocationsMap The map record the new location of each object.
     * @return Status of the call.
     */
    Status CopyObjects(const FileInfo &fileinfo, const std::string &newFilePath, FileInfo &newFileinfo,
                       std::unordered_map<std::string, ObjectLocation> &newObjectLocationsMap);

    /**
     * @brief Process the fallocate task in queue, it will exec fallocate function or delete file.
     */
    void ProcessFallocateQueue();

    /**
     * @brief Process one fallocate task.
     * @param[in] objectKey The object key.
     * @param[in] loc The location object.
     */
    void ProcessFallocateOneTask(const std::string &objectKey, const ObjectLocation &loc);

    /**
     * @brief Call fallocate on spill file.
     * @param[in] loc The file location of a object.
     * @return Status of the call.
     */
    Status FallocateInplace(const ObjectLocation &loc);

    /**
     * @brief Delete Large object on spill file.
     * @param[in] objectKey objectKey The object key.
     * @param[in] loc The location of a object.
     * @param[out] fileInfoMap The fileInfo map.
     */
    void DeleteLargeObj(const std::string &objectKey, const ObjectLocation &loc,
                        std::unordered_map<std::string, FileInfo> &fileInfoMap);

    /**
     * @brief Load the data from file.
     * @tparam F1 The read spill buffer function type.
     * @tparam F2 The ready file function type.
     * @param[in] objectKey The Id of the object to be loaded.
     * @param[in] readBufferFunc The read spill buffer function
     * @param[in] readFileFunc The ready file function
     * @return Status
     */
    template <typename F1, typename F2, typename F3>
    Status LoadFromDiskImpl(const std::string &objectKey, size_t readSize, F1 &&readBufferFunc, F2 &&readFileFunc,
                            F3 &&verifyChecksumFunc, ObjectLocation *corruptLocation)
    {
        std::shared_lock<SharedMutex> rLock(fileInfoMutex_);
        uint64_t size = 0;
        if (buffer_.Exist(objectKey, size)) {
            return readBufferFunc(buffer_);
        }

        ObjectLocation loc;
        RETURN_IF_NOT_OK(GetObjectFileLocation(objectKey, loc));
        PerfPoint p(PerfKey::WORKER_SPILL_READ_FILE);
        FileInfo *fileInfo;
        std::shared_ptr<ActiveSpillFile> file;
        std::optional<SpillReadLease> lease;
        RETURN_IF_NOT_OK(GetFileInfoPtr(objectKey, loc.path, fileInfo));
        if (fileInfo->file != nullptr) {
            file = fileInfo->file;
            lease.emplace(loc.record);
            rLock.unlock();
        } else {
            rLock.unlock();
            std::lock_guard<SharedMutex> wLock(fileInfoMutex_);
            RETURN_IF_NOT_OK(GetObjectFileLocation(objectKey, loc));
            RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
                GetOrOpenReadFile(objectKey, loc.path, file),
                FormatString("Get fileInfo failed, objectKey: %s, path: %s", objectKey, loc.path));
            lease.emplace(loc.record);
        }
        constexpr double microsecondsPerMillisecond = 1000.0;
        const auto readStartUs = FLAGS_v >= 1 ? GetSteadyClockTimeStampUs() : 0;
        Status rc = readFileFunc(file, loc);
        if (rc.IsOk() && loc.checksumValid) {
            rc = verifyChecksumFunc(loc);
            if (rc.IsError()) {
                if (corruptLocation != nullptr) {
                    *corruptLocation = loc;
                }
                DiagnoseChecksumFailure(loc, *file);
            }
        }
        if (rc.IsOk()) {
            spillIoCounters_.spillOutCount.fetch_add(1, std::memory_order_relaxed);
            spillIoCounters_.spillOutBytes.fetch_add(readSize, std::memory_order_relaxed);
        }
        VLOG(1) << FormatString("Id: %d, Read object [%s], fd: %d, path: %s, offset: %ld, size: %ld, cost: %fms", id_,
                                objectKey, file->GetFd(), loc.path, loc.offset, loc.size,
                                (GetSteadyClockTimeStampUs() - readStartUs) / microsecondsPerMillisecond);
        return rc;
    }

    /**
     * @brief Disable readahead to relove the read amplification problem for offset read.
     * @param fd The fd.
     */
    void DisableReadAheadIfNeed(int fd);

    void DiagnoseChecksumFailure(const ObjectLocation &location, const ActiveSpillFile &file) noexcept;
    Status AllocateReadSnapshot(uint64_t size, std::shared_ptr<uint8_t> &snapshot, SpillReadAdmission admission);

    std::atomic<bool> checksumDiagnosticReported_{ false };
    SpillReadBufferPool readSnapshots_;

    // Worker-owned counters. The WorkerOcSpill owner outlives all file managers.
    SpillIoCounters &spillIoCounters_;

    // I/O rate limit Throttle
    Throttle throttle_;

    // fallocate task queue, {objectKey, Location}
    std::vector<std::pair<std::string, ObjectLocation>> fallocateQueue_;
    std::shared_ptr<AsyncWriteRequest> abortedRequests_;
    // Protects both retirement queues.
    SharedMutex fallocateQueueMutex_;

    // Directories that to save the spilled file.
    // [<fileURL/prefix>, ...]
    // Each string is under the format <fileURL>/<prefix> followed by a UUID
    // E.g. "/tmp/file/path/spill" which generate a series files as the following:
    // "/tmp/file/path/spill758b73e5-e3a7-4fd6-9044-77651bf79962"
    std::vector<uint64_t> directoryFreeBytes_;  // Per-selection snapshot protected by fileInfoMutex_.
    size_t nextDirectory_ = 0;
    bool dedicatedLargeFiles_ = false;
    std::vector<std::string> spillDirs_;

    SharedMutex fileInfoMutex_;

    // tenant ID -> file info map
    std::unordered_map<std::string, std::unordered_map<std::string, FileInfo>> tenant2FileInfo_;

    // Protected by fileInfoMutex_. Map elements survive rehash and leave the active index before file retirement.
    std::unordered_map<std::string, AsyncWriteFiles> directWriteFiles_;
    std::unordered_map<std::string, AsyncWriteFiles> bufferedWriteFiles_;

    // Record the spilled location of each object.
    std::unordered_map<std::string, ObjectLocation> objLocations_;  // {objectKey: spilledLocation}

    SpillBuffer buffer_;
    size_t sizeThreshold_ = 10 * 1024;
    uint32_t id_;
    const uint64_t automaticSpillLimit_;

    SpillIoOptions asyncOptions_;
    std::unique_ptr<SpillIoEngine> ioEngine_;
    std::atomic<bool> asyncReadBackendReady_{ false };
    std::string asyncBackend_ = "buffered";
    std::thread asyncIoThread_;
    mutable std::mutex asyncMutex_;
    std::condition_variable asyncCv_;
    std::deque<std::shared_ptr<AsyncWriteRequest>> asyncQueue_;
    std::unordered_map<std::string, std::shared_ptr<AsyncWriteRequest>> asyncReservations_;
    uint64_t asyncOutstandingBytes_ = 0;
    uint64_t asyncBounceBytes_ = 0;
    SpillAsyncIoStats asyncIoStats_;
    std::chrono::steady_clock::time_point asyncLastReportTime_;
    uint64_t asyncLastReportedOps_ = 0;
    uint64_t asyncLastReportedBytes_ = 0;
    uint64_t asyncLastReportedBatches_ = 0;
    bool asyncAccepting_ = false;
    bool asyncStopping_ = false;
};

class WorkerOcSpill {
public:
    /**
     * @brief Obtain the instance of this singleton class.
     * @return The pointer of WorkerOcSpill.
     */
    static WorkerOcSpill *Instance();

    ~WorkerOcSpill();

    /**
     * @brief Spill the object to the external storage.
     * @param[in] objectKey The Id of the object to be spilled.
     * @param[in] buffer The pointer to the buffer stores the object data.
     * @param[in] size The size of the buffer to be spilled.
     * @param[in] evictable The object is evictable or not.
     * @return Status of the call.
     */
    Status Spill(const std::string &objectKey, const void *buffer, size_t size, bool evictable = false);

    Status Spill(const std::string &objectKey, const std::vector<std::pair<const uint8_t *, uint64_t>> &payloads,
                 bool evictable = false);

    Status SubmitAsync(const std::string &objectKey, const void *buffer, size_t size,
                       SpillFileManager::AsyncWriteCallback callback, uint64_t objectVersion = 0);

    Status FinishAsync(const std::string &objectKey, const ObjectLocation &location, bool publish,
                       bool evictable = false);

    void ShutdownAsync();

    /**
     * @brief Delete the object that has already spilled to the external storage.
     * @param[in] objectKey The Id of the object to be deleted.
     * @param[in] isEviction Whether the deletion is triggered by spill eviction.
     * @return Status of the call.
     */
    Status Delete(const std::string &objectKey, bool isEviction = false);

    /**
     * @brief Get the object spilled data from external storage.
     * @param[in] objectKey The Id of the object to be loaded.
     * @param[out] buffer The pointer to the buffer that the object data will be loaded.
     * @param[in] size The size of the data to be loaded.
     * @param[in] offset The offset of the data to be loaded.
     * @return Status of the call.
     */
    Status Get(const std::string &objectKey, void *buffer, size_t size, size_t offset = 0);
    // Pin the destination until onReady receives the final status, including an inline submission rejection.
    void GetAsync(const std::string &objectKey, void *buffer, size_t size, size_t offset,
                  std::function<void(Status)> onReady);

    /**
     * @brief Get the object spilled data from external storage.
     * @param[in] objectKey The Id of the object to be loaded.
     * @param[out] messages The rpc messages that the object data will be loaded.
     * @param[in] size The size of the data to be loaded.
     * @param[in] offset The offset of the data to be loaded.
     * @return Status of the call.
     */
    Status Get(const std::string &objectKey, std::vector<RpcMessage> &messages, size_t size, size_t offset = 0);

    /**
     * @brief Init procedure of this request handler.
     * @return Status of the call.
     */
    Status Init();

#ifdef WITH_TESTS
    /**
     * @brief Stop and clear the process-wide spill state between test fixtures.
     * @warning Call only after all users and spill operations from the current fixture have stopped.
     */
    void ResetForTest();
#endif

    /**
     * @brief Check whether spill is enabled.
     * @return True if spill is enabled.
     */
    bool IsEnabled() const;

    /**
     * @brief Get object location, for testing.
     * @param[in] objectKey The ID of the object that need to query.
     * @return Return SPILL_BUFFER if object exist in spill buffer or file path if object exist in file.
     */
    std::string GetObjectLocation(const std::string &objectKey);

    bool IsCorrupt(const std::string &objectKey, uint64_t version);

    // Caller holds the current table entry's write lock through replacement.
    Status RetireForReplacement(const std::string &objectKey, uint64_t version);

    bool ClearCorruptLocation(const std::string &objectKey, uint64_t version);

    /**
     * @brief Parse spill directories from gflag string.
     * @return std::vector<std::string>.
     */
    static std::vector<std::string> ParseGFlagDirectories();

    /**
     * @brief Get all spilled file name by path.
     * @param[in] The path of spilled.
     * @return The files of spilled.
     */
    static std::vector<std::string> GetSpilledFileName(const std::string &path);

    /**
     * @brief Get active size of spilled.
     * @return The size of spilled.
     */
    uint64_t GetSpilledSize();

    /**
     * @brief Check whether the spill space is full.
     * @param[in] size The size of object need to spill.
     * @return True if spill space is full.
     */
    bool IsSpaceFull(size_t size);

    /**
     * @brief Check whether the spill space exceed lower watermark.
     * @param[in] size The size of object need to spill.
     * @return True if spill space is exceed lower watermark.
     */
    bool IsSpaceExceedLWM(size_t size = 0);

    /**
     * @brief Check whether the spill space exceed high watermark.
     * @param[in] size The size of object need to spill.
     * @return True if spill space is exceed high watermark.
     */
    bool IsSpaceExceedHWM(size_t size = 0);

    /**
     * @brief Check whether the spill space exceed the specified ratio.
     * @param[in] ratio The specified ratio.
     * @param[in] size The size of object need to spill.
     * @return True if spill space is exceed the specified ratio.
     */
    bool IsSpaceExceed(double ratio, size_t size, const std::atomic<size_t> *queued = nullptr);

    /**
     * @brief Check whether the spill space exceed lower watermark.
     * @param[in] size The size of object need to spill.
     * @return True if spill space is exceed lower watermark.
     */
    bool IsActiveSpillSizeExceedLWM(size_t size = 0);

    /**
     * @brief Check whether the spill space exceed high watermark.
     * @param[in] size The size of object need to spill.
     * @return True if spill space is exceed high watermark.
     */
    bool IsActiveSpillSizeExceedHWM(size_t size = 0);

    /**
     * @brief Check whether the spill space exceed the specified ratio.
     * @param[in] ratio The specified ratio.
     * @param[in] size The size of object need to spill.
     * @return True if spill space is exceed the specified ratio.
     */
    bool IsActiveSpillSizeExceed(double ratio, size_t size);

    /**
     * @brief Get remain active spill size.
     * @return Remain active spill size.
     */
    uint64_t GetRemainActiveSpillSize();

    /**
     * @brief Get low water factor.
     * @return Low water factor.
     */
    double LowWaterFactor() const;

    /**
     * @brief Get high water factor.
     * @return High water factor.
     */
    double HighWaterFactor() const;

    /**
     * @brief Get the total spill space usage.
     * @return Usage: "spaceUsage/physicalSpaceUsage/totalLimit/workerSpillHardDiskUsage"
     */
    std::string GetSpillUsage();

    /**
     * @brief Get spill IO statistics: 7 cumulative counters + 7 rolling one-hour deltas.
     *        current_hour fields are hour-to-date values in a rolling window anchored at the first reset,
     *        not calendar-hour values.
     *        Thread-safe; concurrent calls are serialized for delta state consistency.
     * @return "cumul.../cumul.../.../currentHour.../currentHour..."
     */
    std::string GetSpillIoStats();

    /**
     * @brief Get the process-wide bound for prepared direct spill requests.
     * @return Zero for buffered mode; otherwise the sum of all manager queue capacities.
     */
    size_t GetAsyncRequestCapacity() const;
    bool HasAsyncReadBackend() const;

    uint64_t GetAsyncRequestByteCapacity() const;

    SpillAsyncRuntimeSnapshot GetAsyncRuntimeSnapshot() const;

    /**
     * @brief Get the size of the spill limit.
     * @note   FlagS_spill_size_limit=0 means spill_size_limit is 95% of the initial disk space
     * @return  uint64_t - The size of the spill limit.
     */
    uint64_t GetSpillLimitSize();

    /**
     * @brief Wake up compact thread to GC.
     */
    void ForceCompact()
    {
        waitPost_.Set();
    }

    /**
     * @brief Get eviction list.
     * @return Eviction list.
     */
    EvictionList &GetEvictionList()
    {
        return spillEvictionList_;
    }

private:
    friend std::unique_ptr<WorkerOcSpill> std::make_unique<WorkerOcSpill>();

    WorkerOcSpill() = default;

    /**
     * @brief Calculate a index of fileMgr_ according to objectKey.
     * @param[in] objectKey The Id of the object need to be calculated.
     * @return Index of fileMgr_.
     */
    size_t GetMgrIndex(const std::string &objectKey);
    Status DeleteLocked(const std::string &objectKey, bool isEviction);
    void InvalidateFailedRead(const std::string &objectKey, size_t mgrIndex, const ObjectLocation &location);

    /**
     * @brief Compact the spill file.
     */
    void Compact();

    Status PrepareSpillDirectories(const std::vector<std::string> &configuredDirectories,
                                   std::vector<std::string> &realSpillDirectories);

    // The flag whether to stop compaction
    std::atomic<bool> stopCompaction_{ false };
    WaitPost waitPost_;
    // compaction thread
    Thread spillCompactionThread_;

    // WorkerOcSpill is process-wide while more than one service/test fixture may request initialization.
    // Serialize those requests and make initialization idempotent without rebuilding live spill state.
    std::mutex initMutex_;
    bool initialized_ = false;

    SpillIoCounters spillIoCounters_;

    // Pointer to the SpillFileManager instance.
    std::vector<std::unique_ptr<SpillFileManager>> fileMgr_;
    static constexpr size_t LOCATION_MUTATION_SHARDS = 256;
    struct MutationShard {
        std::unique_lock<std::mutex> LockKey(const std::string &key);
        std::mutex mutex;
        std::condition_variable cv;
        std::unordered_set<std::string> writing;
    };
    MutationShard &MutationShardFor(const std::string &key);
    std::array<MutationShard, LOCATION_MUTATION_SHARDS> mutationShards_;
    // The size of all active spilled object data that has not been deleted from file and is still in use
    std::atomic<uint64_t> totalActiveSpilledSize_{ 0 };

    // Protects the previous snapshot and rolling-window reset timestamp used by GetSpillIoStats().
    std::mutex spillIoStatsMutex_;

    // Previous snapshot for the rolling one-hour delta. Reset after one hour elapses.
    SpillIoSnapshot prevSnapshot_;

    // Timestamp (ms) of the last rolling-window snapshot reset. 0 means not yet reset.
    uint64_t lastHourlyResetTimeMs_ = 0;

    // The  95% of the disk free space when the worker is started.
    uint64_t initial95SpillFreeSpace_ = 0;
    // The free space of disk in real time
    uint64_t freeSpaceInRealTime_ = 0;

    EvictionList spillEvictionList_;
};

}  // namespace object_cache
}  // namespace datasystem

#endif  // DATASYSTEM_WORKER_OBJECT_CACHE_WORKER_OC_SPILL_H
