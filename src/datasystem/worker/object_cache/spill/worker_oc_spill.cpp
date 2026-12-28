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
 * Description: Object spilling implementation.
 */
#include "datasystem/worker/object_cache/spill/worker_oc_spill.h"

#include <iterator>
#include <exception>
#include <cstdlib>
#include <cstdio>
#include <new>
#include <limits>
#include <shared_mutex>
#include <string>
#include <utility>

#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>

#include <linux/falloc.h>

#include "datasystem/common/flags/flags.h"
#include "datasystem/common/log/log.h"
#include "datasystem/common/iam/tenant_auth_manager.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/perf/perf_manager.h"
#include "datasystem/common/constants.h"
#include "datasystem/common/util/file_util.h"
#include "datasystem/common/util/format.h"
#include "datasystem/common/util/hash_algorithm.h"
#include "datasystem/common/util/math_util.h"
#include "datasystem/common/util/memory.h"
#include "datasystem/common/util/net_util.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/strings_util.h"
#include "datasystem/common/util/request_context.h"
#include "datasystem/common/util/thread_local.h"
#include "datasystem/common/util/uuid_generator.h"
#include "datasystem/common/flags/eviction_watermark.h"
#include "datasystem/common/util/validator.h"
#include "datasystem/common/log/trace.h"
#include "datasystem/utils/status.h"

DS_DEFINE_string(spill_directory, "",
                 "One spill directory or a comma-separated list of directories. Empty disables spilling.");
DS_DEFINE_validator(spill_directory, [](const char *, const std::string &value) {
    if (value.empty()) {
        return true;
    }
    auto directories = datasystem::Split(value, ",");
    return !directories.empty()
           && std::all_of(directories.begin(), directories.end(), [](const std::string &directory) {
                  return !directory.empty() && Validator::ValidatePathString("spill_directory", directory);
              });
});
DS_DEFINE_uint64_dynamic(
    spill_size_limit, 0,
    "Maximum amount of spilled data that can be stored in the spill directory. If spill is enable and "
    "spill_size_limit is 0, spill_size_limit will be set to 95% of the spill directory.");
DS_DEFINE_uint64_dynamic(
    spill_file_max_size_mb, 200,
    "The size limit of single spill file, spilling objects which lager than that value with one object per "
    "file. If there are some big objects, you can increase this value to avoid run out of inodes quickly. "
    "The valid range is 200-10240.");
DS_DEFINE_validator(spill_file_max_size_mb, &Validator::ValidateSpillFileMaxSize);
DS_DEFINE_uint32(spill_thread_num, 8, "Number of spill preparation threads.");
DS_DEFINE_validator(spill_thread_num, &Validator::ValidateThreadNum);
DS_DEFINE_uint64_dynamic(
    spill_file_open_limit, 512,
    "The maximum number of open file descriptors about spill. If opened file exceed this value, some files "
    "will be temporarily closed to prevent exceeding the maximum system limit. You need reduce this value if "
    "your system resources are limited. The valid range is greater than or equal to 8.");
DS_DEFINE_validator(spill_file_open_limit, &Validator::ValidateSpillOpenFileLimit);
DS_DEFINE_bool(spill_enable_readahead, true,
               "Disable readahead can mitigate the read amplification problem for offset read, default is true");
DS_DEFINE_string(spill_io_mode, "buffered",
                 "Spill write backend. Supported values: buffered and direct_io_uring. The value is fixed for the "
                 "worker lifetime.");
DS_DEFINE_validator(spill_io_mode, [](const char *, const std::string &value) {
    return value == "buffered" || value == "direct_io_uring";
});

namespace datasystem {
namespace object_cache {
constexpr int SPILL_FILE_MODE = 0600;
constexpr size_t MB = 1024 * 1024;
constexpr int MAX_OPEN_RETRY = 10;
constexpr int BACKOFF_TIME_MS = 200;
constexpr int INVALID_FD = -1;
constexpr int PERMISSION = 0700;
constexpr uint64_t DIRECT_SPILL_FILE_FD_COUNT = 2;
constexpr uint64_t BUFFERED_SPILL_FILE_FD_COUNT = 1;
constexpr uint64_t ASYNC_STATS_REPORT_BATCH_INTERVAL = 100;
constexpr uint32_t SPILL_IO_ENGINE_COUNT = 4;
constexpr SpillIoEngineOptions SPILL_IO_ENGINE_DEFAULTS{};

Status GetUniqueSpillFreeSpace(const std::vector<std::string> &directories, uint64_t &freeBytes)
{
    std::unordered_set<dev_t> devices;
    uint64_t total = 0;
    for (const auto &directory : directories) {
        const std::string path = directory + SPILL_PATH_PREFIX;
        struct stat pathStat {};
        CHECK_FAIL_RETURN_STATUS(stat(path.c_str(), &pathStat) == 0, K_IO_ERROR,
                                 FormatString("stat spill directory %s failed: %s", path, StrErr(errno)));
        if (devices.insert(pathStat.st_dev).second) {
            total += GetFreeSpaceBytes(path);
        }
    }
    freeBytes = total;
    return Status::OK();
}


uint32_t ComputeSpillChecksum(const uint8_t *data, size_t size)
{
    MurmurHash3Stream32 checksum;
    checksum.Update(data, size);
    return checksum.Finish();
}

Status VerifySpillChecksum(uint32_t expected, const MurmurHash3Stream32 &checksum)
{
    uint32_t actual = checksum.Finish();
    INJECT_POINT_NO_RETURN("worker.Spill.ChecksumResult",
                           [&actual](int64_t result) { actual = static_cast<uint32_t>(result); });
    CHECK_FAIL_RETURN_STATUS(actual == expected, K_IO_ERROR,
                             FormatString("Spill object checksum mismatch, expected=%u actual=%u", expected, actual));
    return Status::OK();
}

// Total spill file disk size
std::atomic<uint64_t> totalSpillFileDiskSize{ 0 };
// Includes committed extents and in-flight physical reservations across all managers.
static std::atomic<uint64_t> spillBytesInUse{ 0 };
std::atomic<int64_t> openFdCount{ 0 };

// Managers own standby paths. Only this cache owns their idle descriptors, so an active open can evict them
// without taking another manager's fileInfoMutex_.
static std::mutex standbyFdMutex;
static std::unordered_map<std::string, std::shared_ptr<ActiveSpillFile>> standbyFds;

static bool HasSpillFdCapacity(uint64_t required)
{
    const auto used = static_cast<uint64_t>(openFdCount.load());
    const uint64_t limit = FLAGS_spill_file_open_limit;
    return used <= limit && required <= limit - used;
}

static std::shared_ptr<ActiveSpillFile> TakeStandbyFds(const std::string &path)
{
    std::lock_guard<std::mutex> lock(standbyFdMutex);
    auto entry = standbyFds.extract(path);
    return entry.empty() ? nullptr : std::move(entry.mapped());
}

static void ReclaimStandbyFds()
{
    std::lock_guard<std::mutex> lock(standbyFdMutex);
    while (!standbyFds.empty() && !HasSpillFdCapacity(0)) {
        standbyFds.erase(standbyFds.begin());
    }
}

class SpillFdReservation {
public:
    SpillFdReservation() = default;
    SpillFdReservation(const SpillFdReservation &) = delete;
    SpillFdReservation &operator=(const SpillFdReservation &) = delete;
    ~SpillFdReservation()
    {
        if (count_ != 0) {
            openFdCount -= count_;
        }
    }

    // A standby caller holds standbyFdMutex until it publishes or abandons its new descriptors.
    bool Reserve(uint64_t count, bool standby = false)
    {
        count_ = count;
        const auto used = static_cast<uint64_t>(openFdCount.fetch_add(count));
        const uint64_t limit = FLAGS_spill_file_open_limit;
        if (used <= limit && count <= limit - used) {
            return true;
        }
        if (standby) {
            return false;
        }
        ReclaimStandbyFds();
        return true;
    }

    void Commit()
    {
        count_ = 0;
    }

private:
    uint64_t count_ = 0;
};

SpillFileManager::DiskReservation::~DiskReservation()
{
    if (bytes_ != 0) {
        Refund(bytes_);
    }
}

Status SpillFileManager::DiskReservation::Reserve(uint64_t bytes, uint64_t automaticLimit)
{
    const uint64_t configuredLimit = FLAGS_spill_size_limit;
    const uint64_t limit = configuredLimit == 0 ? automaticLimit : configuredLimit;
    uint64_t used = spillBytesInUse.load(std::memory_order_relaxed);
    do {
        CHECK_FAIL_RETURN_STATUS(used < limit && bytes < limit - used, K_NO_SPACE, "No space for spill write extent");
    } while (!spillBytesInUse.compare_exchange_weak(used, used + bytes, std::memory_order_relaxed));
    bytes_ = bytes;
    return Status::OK();
}

void SpillFileManager::DiskReservation::Refund(uint64_t bytes)
{
    spillBytesInUse.fetch_sub(bytes, std::memory_order_relaxed);
    bytes_ -= bytes;
}

void SpillFileManager::DiskReservation::Commit()
{
    totalSpillFileDiskSize.fetch_add(bytes_, std::memory_order_relaxed);
    bytes_ = 0;
}

static uint64_t TakeReclaimableBytes(const ObjectLocation &location)
{
    if (location.record != nullptr) {
        if (location.record->reclaimed.exchange(true, std::memory_order_acq_rel)
            || !location.record->diskBytesAccounted.exchange(false, std::memory_order_acq_rel)) {
            return 0;
        }
    }
    return location.physicalSize == 0 ? location.size : location.physicalSize;
}

static void ReclaimDiskBytes(uint64_t bytes)
{
    uint64_t current = totalSpillFileDiskSize.load(std::memory_order_relaxed);
    while (!totalSpillFileDiskSize.compare_exchange_weak(current, current - std::min(current, bytes),
                                                         std::memory_order_relaxed)) {
    }
    spillBytesInUse.fetch_sub(std::min(current, bytes), std::memory_order_relaxed);
}

static void ReclaimDiskBytes(const ObjectLocation &location, uint64_t deferredBytes = 0)
{
    ReclaimDiskBytes(TakeReclaimableBytes(location) + deferredBytes);
}

SpillBuffer::SpillBuffer()
{
    data_.reserve(SpillFileManager::LARGE_OBJ_SIZE_THRESHOLD);
}

void SpillBuffer::Append(const std::string &objectKey, const char *input, size_t size)
{
    PerfPoint point(PerfKey::WORKER_SPILL_APPEND_BUFFER);
    size_t offset = data_.size();
    auto inserted = index_.try_emplace(objectKey, offset, size);
    if (!inserted.second) {
        return;
    }
    try {
        data_.append(input, size);
    } catch (...) {
        index_.erase(inserted.first);
        throw;
    }
    liveBytes_ += size;
    VLOG(1) << "Append buffer " << objectKey << ", offset " << offset << ", size " << size;
}

void SpillBuffer::Remove(const std::string &objectKey)
{
    auto it = index_.find(objectKey);
    if (it == index_.end()) {
        return;
    }
    const auto [offset, size] = it->second;
    if (offset + size == data_.size()) {
        data_.resize(offset);
    }
    liveBytes_ -= size;
    index_.erase(it);
}

Status SpillBuffer::CopyTo(const std::string &objectKey, const char *output, size_t size, size_t offset)
{
    PerfPoint point(PerfKey::WORKER_SPILL_COPY_FROM_BUFFER);
    const auto &offSize = index_[objectKey];
    size_t offsetInBuffer = offSize.first;
    size_t sz = offSize.second;
    // 1. check read range in object is valid.
    // 2. check object range in Buffer is valid.
    CHECK_FAIL_RETURN_STATUS(
        size + offset <= sz && size > 0 && offsetInBuffer + sz <= data_.size(), StatusCode::K_RUNTIME_ERROR,
        FormatString(
            "Invalid size, objectKey=%s, need size=%ld, real size=%ld, offset=%ld, offsetInBuffer=%ld, bufferSize=%ld",
            objectKey, size, sz, offset, offsetInBuffer, data_.size()));
    VLOG(1) << FormatString(
        "Copy data from spill buffer, objectKey=%s, need size=%ld, real size=%ld, offset=%ld, offsetInBuffer=%ld, "
        "bufferSize=%ld",
        objectKey, size, sz, offset, offsetInBuffer, data_.size());
    int ret = memcpy_s((void *)output, size, data_.data() + offset + offsetInBuffer, size);
    CHECK_FAIL_RETURN_STATUS(ret == EOK, StatusCode::K_RUNTIME_ERROR,
                             FormatString("Copy data failed, memcpy_s return %d, oobjectKey=%s, need size=%ld, real "
                                          "size=%ld, offset=%ld, offsetInBuffer=%ld, "
                                          "bufferSize=%ld",
                                          objectKey, size, sz, offset, offsetInBuffer, data_.size()));
    return Status::OK();
}

Status SpillBuffer::CopyTo(const std::string &objectKey, std::vector<RpcMessage> &messages, size_t size, size_t offset)
{
    PerfPoint point(PerfKey::WORKER_SPILL_COPY_BUFFER_TO_MESSAGE);
    const auto &offSize = index_[objectKey];
    size_t offsetInBuffer = offSize.first;
    size_t sz = offSize.second;
    CHECK_FAIL_RETURN_STATUS(
        size + offset <= sz && size > 0 && offsetInBuffer + sz <= data_.size(), StatusCode::K_RUNTIME_ERROR,
        FormatString(
            "Invalid size, objectKey=%s, need size=%ld, real size=%ld, offset=%ld, offsetInBuffer=%ld, bufferSize=%ld",
            objectKey, size, sz, offset, offsetInBuffer, data_.size()));
    VLOG(1) << FormatString(
        "Copy data from spill buffer, objectKey=%s, need size=%ld, real size=%ld, offset=%ld, offsetInBuffer=%ld, "
        "bufferSize=%ld",
        objectKey, size, sz, offset, offsetInBuffer, data_.size());
    return CopyAndSplitBuffer(TenantAuthManager::ExtractTenantId(objectKey), data_.data() + offset + offsetInBuffer,
                              size, messages);
}

bool SpillBuffer::Exist(const std::string &objectKey, uint64_t &size)
{
    auto iter = index_.find(objectKey);
    if (iter == index_.end()) {
        return false;
    }
    size = iter->second.second;
    return true;
}

bool SpillBuffer::UniqObject(const std::string &objectKey)
{
    return index_.count(objectKey) > 0 && index_.size() == 1;
}

size_t SpillBuffer::Size()
{
    return data_.size();
}

const char *SpillBuffer::GetData()
{
    return data_.data();
}

const std::unordered_map<std::string, std::pair<size_t, size_t>> &SpillBuffer::GetIndex()
{
    return index_;
}

void SpillBuffer::Reset()
{
    liveBytes_ = 0;
    data_.clear();
    index_.clear();
}

void SpillBuffer::CloneTo(SpillBuffer &buffer)
{
    for (const auto &kv : index_) {
        const auto &objectKey = kv.first;
        auto offset = kv.second.first;
        auto size = kv.second.second;
        buffer.Append(objectKey, data_.data() + offset, size);
    }
}

static Status AlignedSpillRange(uint64_t offset, uint64_t size, uint64_t alignment, uint64_t &begin, uint64_t &length)
{
    const auto limit = static_cast<uint64_t>(std::numeric_limits<off_t>::max());
    CHECK_FAIL_RETURN_STATUS(size > 0 && offset <= limit && size <= limit - offset
                                 && offset + size <= limit - (alignment - 1),
                             K_INVALID, "Invalid aligned spill read range");
    begin = offset / alignment * alignment;
    length = (offset + size + alignment - 1) / alignment * alignment - begin;
    return Status::OK();
}

Status ActiveSpillFile::Read(void *buffer, size_t count, off_t offset, std::shared_ptr<SpillRecordState> record)
{
    if (!directRead_) {
        return ReadFile(readFd_, buffer, count, offset);
    }
    const uint64_t alignment = DEFAULT_SPILL_DIRECT_ALIGNMENT;
    if (offset >= 0 && static_cast<uint64_t>(offset) % alignment == 0 && count % alignment == 0
        && reinterpret_cast<uintptr_t>(buffer) % alignment == 0) {
        return ReadDirect(buffer, count, offset, nullptr, std::move(record));
    }
    CHECK_FAIL_RETURN_STATUS(offset >= 0 && count > 0, K_INVALID, "Invalid direct spill read range");
    uint64_t begin, alignedSize;
    RETURN_IF_NOT_OK(AlignedSpillRange(offset, count, alignment, begin, alignedSize));
    std::shared_ptr<uint8_t> bounce;
    auto *ioEngine = ioEngine_;
    if (ioEngine != nullptr) {
        RETURN_IF_NOT_OK(ioEngine->AllocateBounceBuffer(alignedSize, bounce));
    } else {
        void *raw = nullptr;
        RETURN_IF_NOT_OK(AllocateAlignedSpillMemory(alignment, alignedSize, raw));
        bounce = std::shared_ptr<uint8_t>(static_cast<uint8_t *>(raw), free);
    }
    RETURN_IF_NOT_OK(ReadDirect(bounce.get(), alignedSize, begin, bounce, std::move(record)));
    const auto source = bounce.get() + (static_cast<uint64_t>(offset) - begin);
    CHECK_FAIL_RETURN_STATUS(memcpy_s(buffer, count, source, count) == EOK, K_RUNTIME_ERROR,
                             "Copy direct spill bounce buffer failed");
    return Status::OK();
}

Status ActiveSpillFile::ReadAlignedAsync(SpillIoBuffer buffer, size_t count, off_t offset,
                                         SpillIoEngine::CompletionCallback callback, bool allowInlineRead)
{
    RETURN_IF_NOT_OK(ValidateDirectRead(buffer.data.get(), count, offset));
    if (!directRead_ || ioEngine_ == nullptr || bypassEngine_.load() || !ioEngine_->IsHealthy()) {
        CHECK_FAIL_RETURN_STATUS(allowInlineRead, K_NOT_SUPPORTED, "Spill read requires synchronous I/O");
        callback(Read(buffer.data.get(), count, offset, std::move(buffer.record)));
        return Status::OK();
    }
    const auto admission = allowInlineRead ? SpillReadAdmission::WAIT : SpillReadAdmission::TRY;
    return ioEngine_->EnqueueRead(readFd_, std::move(buffer), count, offset, std::move(callback), admission);
}

static Status AllocateDirectReadMessage(size_t size, RpcMessage &message)
{
    void *raw = nullptr;
    RETURN_IF_NOT_OK(AllocateAlignedSpillMemory(DEFAULT_SPILL_DIRECT_ALIGNMENT, size, raw));
    std::unique_ptr<void, decltype(&free)> buffer(raw, free);
    RETURN_IF_NOT_OK(message.TransferOwnership(buffer.get(), size, [](void *data, void *) {
        free(data);
    }));
    (void)buffer.release();
    return Status::OK();
}

Status ActiveSpillFile::ReadToRpcMessage(const std::string &tenantId, size_t size, size_t offset,
                                         std::vector<RpcMessage> &messages, std::shared_ptr<SpillRecordState> record)
{
    if (directRead_ && (size % DEFAULT_SPILL_DIRECT_ALIGNMENT != 0
                        || offset % DEFAULT_SPILL_DIRECT_ALIGNMENT != 0)) {
        const uint64_t alignment = DEFAULT_SPILL_DIRECT_ALIGNMENT;
        uint64_t begin, alignedSize;
        RETURN_IF_NOT_OK(AlignedSpillRange(offset, size, alignment, begin, alignedSize));
        std::shared_ptr<uint8_t> bounce;
        auto *ioEngine = ioEngine_;
        if (ioEngine != nullptr) {
            RETURN_IF_NOT_OK(ioEngine->AllocateBounceBuffer(alignedSize, bounce));
        } else {
            void *raw = nullptr;
            RETURN_IF_NOT_OK(AllocateAlignedSpillMemory(alignment, alignedSize, raw));
            bounce = std::shared_ptr<uint8_t>(static_cast<uint8_t *>(raw), free);
        }
        RETURN_IF_NOT_OK(ReadDirect(bounce.get(), alignedSize, begin, bounce, std::move(record)));
        return CopyAndSplitBuffer(tenantId, bounce.get() + (offset - begin), size, messages);
    }
    const size_t maxInt = std::numeric_limits<int32_t>::max();
    RETURN_IF_NOT_OK(ValidateDirectRead(nullptr, size, static_cast<off_t>(offset)));
    while (size > 0) {
        size_t bufSize = directRead_ ? SpillIoUring::WriteChunkSize(size, DEFAULT_SPILL_DIRECT_ALIGNMENT)
                                     : std::min(size, maxInt);
        PerfPoint p(PerfKey::WORKER_SPILL_READ_FILE);
        if (directRead_) {
            auto message = std::make_shared<RpcMessage>();
            RETURN_IF_NOT_OK(AllocateDirectReadMessage(bufSize, *message));
            auto *data = static_cast<uint8_t *>(message->Data());
            RETURN_IF_NOT_OK(ReadDirect(data, bufSize, offset, std::shared_ptr<uint8_t>(message, data), record));
            messages.emplace_back(std::move(*message));
        } else {
            messages.emplace_back();
            RETURN_IF_NOT_OK(messages.back().Resize(bufSize));
            RETURN_IF_NOT_OK(ReadFile(readFd_, messages.back().Data(), bufSize, offset));
        }
        p.Record();
        size -= bufSize;
        offset += bufSize;
    }
    return Status::OK();
}

Status ActiveSpillFile::ReadDirect(void *buffer, size_t count, off_t offset, std::shared_ptr<uint8_t> owner,
                                   std::shared_ptr<SpillRecordState> record) const
{
    auto *ioEngine = ioEngine_;
    if (ioEngine != nullptr) {
        CHECK_FAIL_RETURN_STATUS(!ioEngine->IsShutdownRequested(), K_INTERRUPTED, "Spill IO engine shut down");
        CHECK_FAIL_RETURN_STATUS(!ioEngine->IsQuarantined(), K_IO_ERROR, "Spill IO engine quarantined");
    }
    if (ioEngine != nullptr && !bypassEngine_.load(std::memory_order_acquire) && ioEngine->IsHealthy()) {
        Status rc = ioEngine->Read(readFd_, buffer, count, offset, std::move(owner), weak_from_this().lock(), std::move(record));
        if (rc.IsOk() || ioEngine->IsHealthy() || ioEngine->IsShutdownRequested() || ioEngine->IsQuarantined()) {
            return rc;
        }
        bypassEngine_.store(true, std::memory_order_release);
    }
    ssize_t bytesRead;
    do {
        bytesRead = pread(readFd_, buffer, count, offset);
    } while (bytesRead < 0 && errno == EINTR);
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        bytesRead >= 0, K_IO_ERROR,
        FormatString("O_DIRECT pread failed for fd %d, errno=%d, errmsg=%s", readFd_, errno, StrErr(errno)));
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        static_cast<size_t>(bytesRead) == count, K_IO_ERROR,
        FormatString("O_DIRECT pread expected %zu bytes but returned %zd", count, bytesRead));
    return Status::OK();
}

Status ActiveSpillFile::ValidateDirectRead(const void *buffer, size_t count, off_t offset) const
{
    if (!directRead_) {
        return Status::OK();
    }
    const auto alignment = static_cast<uintptr_t>(DEFAULT_SPILL_DIRECT_ALIGNMENT);
    CHECK_FAIL_RETURN_STATUS(offset >= 0 && static_cast<uint64_t>(offset) % alignment == 0, K_INVALID,
                             FormatString("O_DIRECT read offset %ld is not %u-byte aligned", offset,
                                          DEFAULT_SPILL_DIRECT_ALIGNMENT));
    CHECK_FAIL_RETURN_STATUS(count > 0 && count % alignment == 0, K_INVALID,
                             FormatString("O_DIRECT read size %zu is not %u-byte aligned", count,
                                          DEFAULT_SPILL_DIRECT_ALIGNMENT));
    CHECK_FAIL_RETURN_STATUS(buffer == nullptr || reinterpret_cast<uintptr_t>(buffer) % alignment == 0, K_INVALID,
                             FormatString("O_DIRECT read buffer %p is not %u-byte aligned", buffer,
                                          DEFAULT_SPILL_DIRECT_ALIGNMENT));
    return Status::OK();
}

Status ActiveSpillFile::Write(const void *buffer, size_t count, off_t offset)
{
    INJECT_POINT("worker.Spill.Write");
    return WriteFile(writeFd_, buffer, count, offset);
}

Status ActiveSpillFile::Sync()
{
    INJECT_POINT("worker.Spill.SyncError", []() { return Status(K_IO_ERROR, "Injected sync failure"); });
    INJECT_POINT("worker.Spill.Sync", []() { return Status::OK(); });
    int result;
    do {
        result = fdatasync(writeFd_);
    } while (result < 0 && errno == EINTR);
    CHECK_FAIL_RETURN_STATUS(result == 0, K_IO_ERROR, FormatString("fdatasync failed: %s", StrErr(errno)));
    return Status::OK();
}

int ActiveSpillFile::GetFd()
{
    return writeFd_ == INVALID_FD ? readFd_ : writeFd_;
}

int ActiveSpillFile::GetReadFd() const
{
    return readFd_;
}

int ActiveSpillFile::GetWriteFd() const
{
    return writeFd_;
}

static Status CloseSpillFd(int fd)
{
    // Linux releases the fd number even when close reports EINTR.
    const int result = close(fd);
    int error = result == 0 ? 0 : errno;
    INJECT_POINT_NO_RETURN("worker.Spill.CloseErrno", [&](int value) { error = value; });
    CHECK_FAIL_RETURN_STATUS(error == 0, K_IO_ERROR, FormatString("close spill file failed: %s", StrErr(error)));
    return Status::OK();
}

void ActiveSpillFile::CloseWriteFd()
{
    if (writeFd_ == INVALID_FD || writeFd_ == readFd_) {
        return;
    }
    LOG_IF_ERROR(CloseSpillFd(writeFd_), "Close spill file");
    openFdCount--;
    writeFd_ = INVALID_FD;
}

void ActiveSpillFile::DisableIoEngine()
{
    bypassEngine_.store(true, std::memory_order_release);
}

ActiveSpillFile::~ActiveSpillFile()
{
    if (writeFd_ != INVALID_FD) {
        LOG_IF_ERROR(CloseSpillFd(writeFd_), "Close spill file");
        openFdCount--;
    }
    if (readFd_ != INVALID_FD && readFd_ != writeFd_) {
        LOG_IF_ERROR(CloseSpillFd(readFd_), "Close spill file");
        openFdCount--;
    }
    if (openFdCount < 0) {
        openFdCount = 0;
    }
    readFd_ = INVALID_FD;
    writeFd_ = INVALID_FD;
}

SpillFileManager::~SpillFileManager()
{
    ShutdownAsync();
    {
        std::lock_guard<std::mutex> lock(standbyFdMutex);
        for (const auto &tenant : directWriteFiles_) {
            for (const auto *info : tenant.second.standby) {
                standbyFds.erase(info->path);
            }
        }
    }
    // Close all Fd and delete file
    for (auto &tenantInfo : tenant2FileInfo_) {
        for (auto &fileInfo : tenantInfo.second) {
            if (fileInfo.second.file != nullptr) {
                fileInfo.second.file = nullptr;
            }
            VLOG(1) << "Delete file in deconstruct: " << fileInfo.first << ", id:" << id_;
            auto status = DeleteFile(fileInfo.first);
            if (status.IsError()) {
                LOG(ERROR) << "Delete file " << fileInfo.first << " failed, status: " << status.ToString();
            }
        }
    }
}

Status SpillFileManager::Init(const std::string &directory)
{
    return Init(std::vector<std::string>{ directory });
}

Status SpillFileManager::Init(const std::vector<std::string> &directories)
{
    CHECK_FAIL_RETURN_STATUS(!directories.empty(), K_INVALID, "Spill IO engine requires at least one directory");
    spillDirs_ = directories;
    for (const auto &directory : spillDirs_) {
        RETURN_IF_NOT_OK(CreateDir(directory, true, PERMISSION));
    }
    tenant2FileInfo_.try_emplace(DEFAULT_TENANT_ID);
    return InitAsyncBackend();
}

Status SpillFileManager::InitAsyncBackend()
{
    if (asyncOptions_.mode == SpillIoMode::BUFFERED) {
        asyncBackend_ = "buffered";
        LOG(INFO) << FormatString("[SpillAsync] manager=%u backend=%s", id_, asyncBackend_);
        return Status::OK();
    }
    if (!IsValidSpillAlignment(asyncOptions_.directAlignment)) {
        RETURN_STATUS(K_INVALID, FormatString("Invalid internal O_DIRECT alignment %u, expected a power of two >= 4096",
                                              asyncOptions_.directAlignment));
    }

    ioEngine_ = std::make_unique<SpillIoEngine>(id_, MakeEngineOptions());
    Status ringRc = ioEngine_->Init();
    if (ringRc.IsOk()) {
        for (const auto &directory : spillDirs_) {
            ringRc = ProbeDirectIo(directory);
            if (ringRc.IsError()) {
                break;
            }
        }
    }
    if (ringRc.IsOk()) {
        ioEngine_->ResetStatistics();
        asyncBackend_ = "direct_io_uring";
    } else {
        ioEngine_->ShutdownAndDrain();
        ioEngine_.reset();
        asyncBackend_ = "buffered_async_pwrite";
        LOG(WARNING) << FormatString("[SpillAsync] manager=%u io_uring unavailable, fallback backend=%s, reason=%s",
                                     id_, asyncBackend_, ringRc.ToString());
    }
    asyncAccepting_ = true;
    asyncStopping_ = false;
    asyncReadBackendReady_.store(asyncOptions_.directRead && ioEngine_ != nullptr, std::memory_order_release);
    asyncLastReportTime_ = std::chrono::steady_clock::now();
    if (ioEngine_ == nullptr) {
        asyncIoThread_ = std::thread(&SpillFileManager::AsyncIoLoop, this);
    }
    LOG(INFO) << FormatString(
        "[SpillAsync] manager=%u backend=%s ring_depth=%u queue_capacity=%u queue_bytes=%llu write_batch_ops=%u "
        "write_batch_bytes=%llu write_batch_timeout_us=%llu direct_alignment=%u",
        id_, asyncBackend_, ioEngine_ == nullptr ? 0 : asyncOptions_.queueDepth, asyncOptions_.queueCapacity,
        asyncOptions_.queueBytes, asyncOptions_.writeBatchOps, asyncOptions_.writeBatchBytes,
        asyncOptions_.writeBatchTimeoutUs, asyncOptions_.directAlignment);
    return Status::OK();
}

SpillIoEngineOptions SpillFileManager::MakeEngineOptions() const
{
    SpillIoEngineOptions options;
    options.queueDepth = asyncOptions_.queueDepth;
    options.queueCapacity = asyncOptions_.queueCapacity;
    options.queueBytes = asyncOptions_.queueBytes;
    options.readReservedDepth = asyncOptions_.readReservedDepth;
    options.readWeight = asyncOptions_.readWeight;
    options.writeWeight = asyncOptions_.writeWeight;
    options.completionThreadNum = asyncOptions_.completionThreadNum;
    options.directAlignment = asyncOptions_.directAlignment;
    options.bouncePoolBytes = asyncOptions_.bouncePoolBytes;
    return options;
}

Status SpillFileManager::ProbeDirectIo(const std::string &directory)
{
    RETURN_IF_NOT_OK(CreateDir(directory, true, PERMISSION));
    std::string suffix = GetStringUuid();
    INJECT_POINT_NO_RETURN("worker.Spill.ProbeName", [&suffix] { suffix = "sentinel"; });
    const std::string path = directory + "/.spill-direct-probe-" + suffix;
    int writeFd = INVALID_FD;
    int readFd = INVALID_FD;
    Raii cleanup([&path, &writeFd, &readFd] {
        if (writeFd == INVALID_FD) {
            return;
        }
        LOG_IF_ERROR(CloseSpillFd(writeFd), "Close spill probe write file");
        if (readFd != INVALID_FD) {
            LOG_IF_ERROR(CloseSpillFd(readFd), "Close spill probe read file");
        }
        LOG_IF_ERROR(DeleteFile(path), "Delete spill direct IO probe file");
    });
    RETURN_IF_NOT_OK(OpenFile(path, O_WRONLY | O_CREAT | O_EXCL | O_DIRECT, SPILL_FILE_MODE, &writeFd));
    INJECT_POINT("worker.Spill.ProbeReadOpen");
    RETURN_IF_NOT_OK(OpenFile(path, O_RDONLY | O_DIRECT, SPILL_FILE_MODE, &readFd));
    void *writeRaw = nullptr;
    void *readRaw = nullptr;
    RETURN_IF_NOT_OK(AllocateAlignedSpillMemory(asyncOptions_.directAlignment, asyncOptions_.directAlignment, writeRaw));
    auto writeBuffer = std::shared_ptr<uint8_t>(static_cast<uint8_t *>(writeRaw), free);
    RETURN_IF_NOT_OK(AllocateAlignedSpillMemory(asyncOptions_.directAlignment, asyncOptions_.directAlignment, readRaw));
    Raii freeRead([readRaw] { free(readRaw); });
    std::memset(writeRaw, 0x5a, asyncOptions_.directAlignment);
    std::memset(readRaw, 0, asyncOptions_.directAlignment);
    auto completion = std::make_shared<std::promise<Status>>();
    auto future = completion->get_future();
    RETURN_IF_NOT_OK(ioEngine_->EnqueueWrite(writeFd, { writeBuffer, nullptr, nullptr }, asyncOptions_.directAlignment, 0,
                                             [completion](const Status &rc) { completion->set_value(rc); }));
    RETURN_IF_NOT_OK(future.get());
    RETURN_IF_NOT_OK(ioEngine_->Read(readFd, readRaw, asyncOptions_.directAlignment, 0));
    INJECT_POINT_NO_RETURN("worker.Spill.CorruptProbeRead", [readRaw] { *static_cast<uint8_t *>(readRaw) ^= 1; });
    CHECK_FAIL_RETURN_STATUS(std::memcmp(writeRaw, readRaw, asyncOptions_.directAlignment) == 0, K_IO_ERROR,
                             "Spill direct IO probe read data mismatch");
    LOG(INFO) << FormatString("[SpillIoProbe] directory=%s engine=%u direct_io=true io_uring=true", directory, id_);
    return Status::OK();
}

std::string SpillFileManager::GetAsyncBackend() const
{
    std::lock_guard<std::mutex> lock(asyncMutex_);
    return asyncBackend_;
}

bool SpillFileManager::HasAsyncReadBackend() const
{
    return asyncReadBackendReady_.load(std::memory_order_acquire) && ioEngine_->IsHealthy();
}

SpillAsyncIoStats SpillFileManager::GetAsyncIoStats() const
{
    std::lock_guard<std::mutex> lock(asyncMutex_);
    return asyncIoStats_;
}

SpillIoEngineSnapshot SpillFileManager::GetIoEngineSnapshot() const
{
    if (ioEngine_ == nullptr) {
        return {};
    }
    return ioEngine_->GetSnapshot();
}

SpillAsyncRuntimeSnapshot SpillFileManager::GetAsyncRuntimeSnapshot() const
{
    SpillAsyncRuntimeSnapshot snapshot;
    {
        std::lock_guard<std::mutex> lock(asyncMutex_);
        snapshot.managerReservations = asyncReservations_.size();
        snapshot.managerQueued = asyncQueue_.size();
        snapshot.managerOutstandingBytes = asyncOutstandingBytes_;
        snapshot.managerBounceBytes = asyncBounceBytes_;
    }
    snapshot.ioEngine = GetIoEngineSnapshot();
    return snapshot;
}

Status SpillFileManager::CreateAsyncSpillFile(const std::string &directory, bool direct, std::string &path,
                                              std::shared_ptr<ActiveSpillFile> &file)
{
    do {
        path = directory + "/" + GetStringUuid();
    } while (FileExist(path));
    RETURN_IF_NOT_OK(CreateDir(directory, true, PERMISSION));

    int writeFd = INVALID_FD;
    int readFd = INVALID_FD;
    Raii cleanup([&] {
        if (file || writeFd == INVALID_FD) {
            return;
        }
        LOG_IF_ERROR(CloseSpillFd(writeFd), "Close unregistered spill write fd");
        if (readFd != INVALID_FD) {
            LOG_IF_ERROR(CloseSpillFd(readFd), "Close unregistered spill read fd");
        }
        LOG_IF_ERROR(DeleteFile(path), "Delete unregistered spill file");
    });
    const int writeFlags = O_CREAT | O_EXCL | (direct ? O_WRONLY | O_DIRECT : O_RDWR);
    RETURN_IF_NOT_OK(OpenFile(path, writeFlags, SPILL_FILE_MODE, &writeFd));
    if (direct) {
        const int readFlags = asyncOptions_.directRead ? O_RDONLY | O_DIRECT : O_RDONLY;
        INJECT_POINT("worker.Spill.OpenAsyncReadFd");
        RETURN_IF_NOT_OK(OpenFile(path, readFlags, SPILL_FILE_MODE, &readFd));
        DisableReadAheadIfNeed(readFd);
        file = std::make_shared<ActiveSpillFile>(readFd, writeFd, asyncOptions_.directRead,
                                                 asyncOptions_.directRead ? ioEngine_.get() : nullptr);
    } else {
        DisableReadAheadIfNeed(writeFd);
        file = std::make_shared<ActiveSpillFile>(writeFd);
    }
    return Status::OK();
}

std::unique_lock<SharedMutex> SpillFileManager::LockForWriteSelection()
{
    if (spillDirs_.size() == 1) {
        return std::unique_lock<SharedMutex>(fileInfoMutex_);
    }
    std::vector<uint64_t> freeBytes;
    freeBytes.reserve(spillDirs_.size());
    for (const auto &directory : spillDirs_) {
        INJECT_POINT_NO_RETURN("SpillFileManager.beforeQueryDirectorySpace");
        freeBytes.emplace_back(GetFreeSpaceBytes(directory));
    }
    std::unique_lock<SharedMutex> lock(fileInfoMutex_);
    directoryFreeBytes_.swap(freeBytes);
    return lock;
}

Status SpillFileManager::SelectWriteDirectory(size_t bytes, uint32_t &id)
{
    CHECK_FAIL_RETURN_STATUS(!spillDirs_.empty(), K_RUNTIME_ERROR, "No spill directory configured");
    for (size_t i = 0; i < spillDirs_.size(); ++i) {
        id = nextDirectory_;
        nextDirectory_ = (nextDirectory_ + 1) % spillDirs_.size();
        if (spillDirs_.size() == 1 || directoryFreeBytes_[id] >= bytes) {
            return Status::OK();
        }
    }
    RETURN_STATUS(K_NO_SPACE, "Insufficient free space in this spill manager's directories");
}

Status SpillFileManager::AddAsyncWriteFile(const std::string &tenantId, size_t bytes, bool direct,
                                           std::vector<FileInfo *> &index, bool standby)
try {
    std::unique_lock<std::mutex> lock(standbyFdMutex, std::defer_lock);
    if (standby) {
        lock.lock();
    }
    SpillFdReservation reservation;
    if (!reservation.Reserve(direct ? DIRECT_SPILL_FILE_FD_COUNT : BUFFERED_SPILL_FILE_FD_COUNT, standby)) {
        return Status(K_TRY_AGAIN, "Spill FD budget is in use");
    }
    uint32_t directoryId;
    RETURN_IF_NOT_OK(SelectWriteDirectory(bytes, directoryId));
    auto &files = tenant2FileInfo_[tenantId];
    index.reserve(index.size() + 1);
    std::string path;
    std::shared_ptr<ActiveSpillFile> file;
    Raii cleanup([&] {
        if (file != nullptr) {
            if (standby) {
                standbyFds.erase(path);
            }
            LOG_IF_ERROR(DeleteFile(path), "Delete unregistered spill file");
        }
    });
    RETURN_IF_NOT_OK(CreateAsyncSpillFile(spillDirs_[directoryId] + "/" + tenantId, direct, path, file));
    reservation.Commit();
    if (standby) {
        standbyFds.emplace(path, file);
    }
    const auto type = direct ? SpillFileType::DIRECT_OBJ_FILE : SpillFileType::ASYNC_BUFFERED_OBJ_FILE;
    auto inserted = files.emplace(path, FileInfo{ .file = standby ? nullptr : file, .size = 0, .holesSize = 0,
                                                  .directoryId = directoryId, .spillFileType = type, .path = path });
    CHECK_FAIL_RETURN_STATUS(inserted.second, K_RUNTIME_ERROR, "Spill file path already registered");
    index.push_back(&inserted.first->second);
    file.reset();
    return Status::OK();
} catch (const std::bad_alloc &) {
    return Status(K_OUT_OF_MEMORY, "Allocate async spill file index failed");
}

Status SpillFileManager::SelectAsyncWriteFile(const std::string &tenantId, size_t bytes, bool direct, size_t keyHash,
                                              FileInfo *&selected)
{
    auto &pool = (direct ? directWriteFiles_ : bufferedWriteFiles_)[tenantId];
    auto hasSpace = [&](const FileInfo *info) {
        return spillDirs_.size() == 1 || directoryFreeBytes_[info->directoryId] >= bytes;
    };
    const uint64_t requiredFds = direct ? DIRECT_SPILL_FILE_FD_COUNT : BUFFERED_SPILL_FILE_FD_COUNT;
    const uint64_t limit = FLAGS_spill_file_max_size_mb * MB;
    auto retire = [&](FileInfo *info) {
        if (!hasSpace(info) || (info->size <= limit && bytes <= limit - info->size)) {
            return false;
        }
        info->full = true;
        FinalizeAsyncFileIfIdle(*info, requiredFds);
        return true;
    };
    pool.active.erase(std::remove_if(pool.active.begin(), pool.active.end(), retire), pool.active.end());
    const auto firstAvailable = std::partition(pool.active.begin(), pool.active.end(),
                                               [&](FileInfo *info) { return !hasSpace(info); });
    const size_t unavailable = firstAvailable - pool.active.begin();
    const size_t targetActive = direct ? std::max(1u, asyncOptions_.activeFileNum) : 1;
    bool promoted = false;
    while (pool.active.size() - unavailable < targetActive) {
        auto standby = std::find_if(pool.standby.begin(), pool.standby.end(), hasSpace);
        if (standby == pool.standby.end()) {
            RETURN_IF_NOT_OK(AddAsyncWriteFile(tenantId, bytes, direct, pool.active));
        } else {
            auto *info = *standby;
            auto cached = TakeStandbyFds(info->path);
            if (cached == nullptr) {
                if (unlink(info->path.c_str()) == 0 || errno == ENOENT) {
                    tenant2FileInfo_.at(tenantId).erase(info->path);
                } else {
                    info->full = true;
                    LOG(WARNING) << "Cannot remove unused standby file " << info->path << ": " << StrErr(errno);
                }
            } else {
                pool.active.push_back(info);
                info->file = std::move(cached);
                promoted = true;
            }
            pool.standby.erase(standby);
        }
    }
    selected = pool.active[unavailable + keyHash % (pool.active.size() - unavailable)];
    if (!HasSpillFdCapacity(0)) {
        ReclaimStandbyFds();
    }
    if (direct && !promoted) {
        auto available = static_cast<size_t>(std::count_if(pool.standby.begin(), pool.standby.end(), hasSpace));
        while (available < asyncOptions_.standbyFileNum && HasSpillFdCapacity(requiredFds)) {
            Status rc = AddAsyncWriteFile(tenantId, bytes, true, pool.standby, true);
            if (rc.GetCode() == K_TRY_AGAIN) {
                break;
            }
            if (rc.IsError()) {
                LOG_EVERY_N(WARNING, ASYNC_STATS_REPORT_BATCH_INTERVAL)
                    << "Cannot precreate standby spill file for manager " << id_ << ": " << rc.ToString();
                break;
            }
            ++available;
        }
    }
    return Status::OK();
}

void SpillFileManager::SealSpillFile(const std::string &tenantId, FileInfo &info)
{
    if (info.full) {
        return;
    }
    info.full = true;
    const bool direct = info.spillFileType == SpillFileType::DIRECT_OBJ_FILE;
    if (direct || info.spillFileType == SpillFileType::ASYNC_BUFFERED_OBJ_FILE) {
        auto &active = (direct ? directWriteFiles_ : bufferedWriteFiles_).at(tenantId).active;
        active.erase(std::remove(active.begin(), active.end(), &info), active.end());
        FinalizeAsyncFileIfIdle(info);
    }
}

Status SpillFileManager::FindBestAsyncWriteFile(const std::string &objectKey, const std::string &tenantId,
                                                size_t logicalSize, size_t physicalSize, bool direct,
                                                ObjectLocation &location, std::shared_ptr<ActiveSpillFile> &file)
{
    FileInfo *selected;
    RETURN_IF_NOT_OK(SelectAsyncWriteFile(tenantId, physicalSize, direct, std::hash<std::string>{}(objectKey),
                                          selected));
    auto &info = *selected;
    const auto &path = info.path;
    location = ObjectLocation{ .path = path,
                               .offset = info.size,
                               .size = logicalSize,
                               .physicalOffset = info.size,
                               .physicalSize = physicalSize,
                               .directoryId = info.directoryId,
                               .engineId = id_,
                               .fileId = std::hash<std::string>{}(path),
                               .logicalLength = logicalSize,
                               .physicalLength = physicalSize };
    info.objectKeys.insert(objectKey);
    ++info.asyncReservations;
    info.size += physicalSize;
    ++info.asyncPending;
    if (dedicatedLargeFiles_ || info.size >= FLAGS_spill_file_max_size_mb * MB) {
        SealSpillFile(tenantId, info);
    }
    file = info.file;
    return Status::OK();
}

void SpillFileManager::FinalizeAsyncFileIfIdle(FileInfo &info, uint64_t requiredFds)
{
    if (!info.full || info.asyncPending != 0 || info.file == nullptr) {
        return;
    }
    if (info.spillFileType == SpillFileType::DIRECT_OBJ_FILE) {
        info.file->CloseWriteFd();
    }
    const bool lacksRequiredFds =
        requiredFds > 0 && static_cast<uint64_t>(openFdCount) + requiredFds > FLAGS_spill_file_open_limit;
    if (FdCountExceedLimit() || lacksRequiredFds) {
        info.file.reset();
    }
}

bool SpillFileManager::IsAsyncStopping() const
{
    std::lock_guard<std::mutex> lock(asyncMutex_);
    return asyncStopping_;
}

Status SpillFileManager::SubmitAsync(const std::string &objectKey, const void *buffer, uint64_t size,
                                     AsyncWriteCallback callback, uint64_t objectVersion)
try {
    CHECK_FAIL_RETURN_STATUS(asyncOptions_.mode == SpillIoMode::DIRECT_IO_URING, K_RUNTIME_ERROR,
                             "Asynchronous spill backend is disabled");
    CHECK_FAIL_RETURN_STATUS(size > 0, K_INVALID, "Spill size must be greater than zero");

    auto request = BuildAsyncWriteRequest(objectKey, buffer, size, std::move(callback), objectVersion);
    RETURN_IF_NOT_OK(ReserveAsyncCapacity(request));
    Raii rollback([this, &request] {
        if (request != nullptr) {
            if (request->file != nullptr) {
                RollbackUnsubmittedWrite(request);
            } else {
                RollbackAsyncCapacity(request);
            }
        }
    });
    if (request->bounceBytes == 0) {
        request->checksum = ComputeSpillChecksum(request->buffer, request->size);
    } else {
        RETURN_IF_NOT_OK(CreateWriteSnapshot(request));
    }
    RETURN_IF_NOT_OK(ReserveAsyncLocation(request));
    CHECK_FAIL_RETURN_STATUS(!request->direct || request->location.physicalOffset % asyncOptions_.directAlignment == 0,
                             K_INVALID, "Direct spill file offset is not 4 KiB aligned");
    RETURN_IF_NOT_OK(EnqueueReservedWrite(request));
    request.reset();
    return Status::OK();
} catch (const std::bad_alloc &) {
    return Status(K_OUT_OF_MEMORY, "Allocate asynchronous spill request failed");
}

Status SpillFileManager::EnqueueReservedWrite(const std::shared_ptr<AsyncWriteRequest> &request)
{
    if (request->direct && ioEngine_ != nullptr && !ioEngine_->IsHealthy()) {
        (void)SwitchToDirectPwrite();
    }
    bool useIoUring = false;
    Status submitRc;
    {
        std::lock_guard<std::mutex> lock(asyncMutex_);
        useIoUring = request->direct && ioEngine_ != nullptr && asyncBackend_ == "direct_io_uring";
        if (asyncStopping_) {
            submitRc = Status(K_INTERRUPTED, "Spill manager stopped before submission");
        } else if (!useIoUring) {
            if (!asyncIoThread_.joinable()) {
                RETURN_IF_EXCEPTION_OCCURS(asyncIoThread_ = std::thread(&SpillFileManager::AsyncIoLoop, this));
            }
            asyncQueue_.push_back(request);
        }
    }
    if (!useIoUring && submitRc.IsOk()) {
        asyncCv_.notify_all();
        if (request->bounceBytes == 0) {
            // The oversized buffered write borrows the caller's input until pwrite completes.
            std::unique_lock<std::mutex> lock(asyncMutex_);
            asyncCv_.wait(lock, [&request] { return request->ioFinished; });
        }
        return Status::OK();
    }
    if (submitRc.IsOk()) {
        submitRc = ioEngine_->EnqueueWrite(
            request->file->GetWriteFd(), { request->bounceBuffer, request->file, request->location.record },
            request->physicalSize, request->location.physicalOffset,
            [this, request](const Status &rc) { CompleteEngineWrite(request, rc); });
    }
    return submitRc;
}

void SpillFileManager::RollbackUnsubmittedWrite(const std::shared_ptr<AsyncWriteRequest> &request)
{
    {
        std::lock_guard<std::mutex> lock(asyncMutex_);
        request->ioFinished = true;
        request->callbackCompleted = true;
    }
    request->bounceBuffer.reset();
    request->callback = nullptr;
    request->diskReservation.Refund(request->physicalSize);
    {
        std::lock_guard<SharedMutex> lock(fileInfoMutex_);
        auto &info = tenant2FileInfo_[request->tenantId][request->location.path];
        info.asyncPending -= std::min<uint64_t>(info.asyncPending, 1);
        FinalizeAsyncFileIfIdle(info);
    }
    request->file.reset();
    LOG_IF_ERROR(FinishAsync(request->objectKey, request->location, false), "Rollback failed engine submission");
}

std::shared_ptr<SpillFileManager::AsyncWriteRequest> SpillFileManager::BuildAsyncWriteRequest(
    const std::string &objectKey, const void *buffer, uint64_t size, AsyncWriteCallback callback,
    uint64_t objectVersion) const
{
    auto request = std::make_shared<AsyncWriteRequest>();
    request->objectKey = objectKey;
    request->tenantId = TenantAuthManager::ExtractTenantId(objectKey);
    std::replace(request->tenantId.begin(), request->tenantId.end(), '/', '_');
    request->buffer = static_cast<const uint8_t *>(buffer);
    request->size = size;
    request->objectVersion = objectVersion;
    request->callback = std::move(callback);
    request->enqueueTime = std::chrono::steady_clock::now();
    return request;
}

Status SpillFileManager::PrepareAsyncWriteLayout(const std::shared_ptr<AsyncWriteRequest> &request)
{
    const uint64_t directAlignment = asyncOptions_.directAlignment;
    {
        std::lock_guard<std::mutex> lock(asyncMutex_);
        request->direct = (asyncBackend_ == "direct_io_uring" || asyncBackend_ == "direct_pwrite")
                          && request->size >= asyncOptions_.directReadMinSize;
    }
    request->physicalSize = request->size;
    if (request->direct) {
        CHECK_FAIL_RETURN_STATUS(request->size <= std::numeric_limits<uint64_t>::max() - directAlignment + 1,
                                 K_INVALID, "Spill object is too large to align for direct IO");
        request->physicalSize = (request->size + directAlignment - 1) / directAlignment * directAlignment;
    }
    if (request->physicalSize > asyncOptions_.bouncePoolBytes) {
        request->direct = false;
        request->physicalSize = request->size;
    } else {
        request->bounceBytes = request->physicalSize;
    }
    return Status::OK();
}

Status SpillFileManager::ReserveAsyncCapacity(const std::shared_ptr<AsyncWriteRequest> &request)
{
    CHECK_FAIL_RETURN_STATUS(ioEngine_ == nullptr || !ioEngine_->IsQuarantined(), K_IO_ERROR,
                             "Spill engine quarantined");
    RETURN_IF_NOT_OK(PrepareAsyncWriteLayout(request));
    {
        std::lock_guard<std::mutex> lock(asyncMutex_);
        CHECK_FAIL_RETURN_STATUS(asyncAccepting_ && !asyncStopping_, K_INTERRUPTED,
                                 "Spill manager is stopping async I/O");
        CHECK_FAIL_RETURN_STATUS(asyncReservations_.count(request->objectKey) == 0, K_TRY_AGAIN,
                                 "An async spill reservation already exists for this object");
        CHECK_FAIL_RETURN_STATUS(asyncReservations_.size() < asyncOptions_.queueCapacity, K_TRY_AGAIN,
                                 "Spill async request capacity reached");
        CHECK_FAIL_RETURN_STATUS(
            asyncReservations_.empty()
                || request->physicalSize
                       <= asyncOptions_.queueBytes - std::min(asyncOptions_.queueBytes, asyncOutstandingBytes_),
            K_TRY_AGAIN, "Spill async byte capacity reached");
        CHECK_FAIL_RETURN_STATUS(
            request->bounceBytes
                <= asyncOptions_.bouncePoolBytes - std::min(asyncOptions_.bouncePoolBytes, asyncBounceBytes_),
            K_TRY_AGAIN, "Spill direct IO bounce buffer pool reached");
        RETURN_IF_NOT_OK(request->diskReservation.Reserve(request->physicalSize, automaticSpillLimit_));
        INJECT_POINT_NO_RETURN("SpillFileManager.ReserveAsyncCapacity.beforeInsert", [] { throw std::bad_alloc(); });
        asyncReservations_.emplace(request->objectKey, request);
        asyncOutstandingBytes_ += request->physicalSize;
        asyncBounceBytes_ += request->bounceBytes;
    }
    return Status::OK();
}

Status SpillFileManager::CreateWriteSnapshot(const std::shared_ptr<AsyncWriteRequest> &request)
{
    const uint64_t directAlignment = asyncOptions_.directAlignment;
    void *bounce = nullptr;
    RETURN_IF_NOT_OK(AllocateAlignedSpillMemory(directAlignment, request->physicalSize, bounce));
    request->bounceBuffer = std::shared_ptr<uint8_t>(static_cast<uint8_t *>(bounce), free);
    if (memcpy_s(request->bounceBuffer.get(), request->physicalSize, request->buffer, request->size) != EOK) {
        RETURN_STATUS(K_RUNTIME_ERROR, "Copy spill write snapshot buffer failed");
    }
    std::memset(request->bounceBuffer.get() + request->size, 0, request->physicalSize - request->size);
    request->buffer = request->bounceBuffer.get();
    request->checksum = ComputeSpillChecksum(request->buffer, request->size);
    return Status::OK();
}

Status SpillFileManager::ReserveAsyncLocation(const std::shared_ptr<AsyncWriteRequest> &request)
{
    auto record = std::make_shared<SpillRecordState>();
    Status reserveRc;
    {
        auto lock = LockForWriteSelection();
        reserveRc =
            FindBestAsyncWriteFile(request->objectKey, request->tenantId, request->size, request->physicalSize,
                                   request->direct, request->location, request->file);
        if (reserveRc.IsError() && request->direct) {
            LOG(WARNING) << FormatString(
                "[SpillAsync] manager=%u cannot create direct spill file, use isolated buffered file: %s", id_,
                reserveRc.ToString());
            request->direct = false;
            {
                std::lock_guard<std::mutex> asyncLock(asyncMutex_);
                const uint64_t padding = request->physicalSize - request->size;
                asyncOutstandingBytes_ -= padding;
                request->diskReservation.Refund(padding);
                request->physicalSize = request->size;
            }
            reserveRc =
                FindBestAsyncWriteFile(request->objectKey, request->tenantId, request->size, request->size, false,
                                       request->location, request->file);
        }
        if (reserveRc.IsOk()) {
            request->location.record = std::move(record);
            request->location.objectVersion = request->objectVersion;
            request->location.checksum = request->checksum;
            request->location.checksumValid = true;
        }
    }
    return reserveRc;
}

void SpillFileManager::RollbackAsyncCapacity(const std::shared_ptr<AsyncWriteRequest> &request)
{
    std::lock_guard<std::mutex> lock(asyncMutex_);
    asyncReservations_.erase(request->objectKey);
    asyncOutstandingBytes_ -= request->physicalSize;
    asyncBounceBytes_ -= request->bounceBytes;
    request->diskReservation.Refund(request->physicalSize);
    asyncCv_.notify_all();
}

std::vector<std::shared_ptr<SpillFileManager::AsyncWriteRequest>> SpillFileManager::TakeAsyncBatch()
{
    std::unique_lock<std::mutex> lock(asyncMutex_);
    asyncCv_.wait(lock, [this] { return asyncStopping_ || !asyncQueue_.empty(); });
    if (asyncQueue_.empty()) {
        return {};
    }
    const auto deadline =
        asyncQueue_.front()->enqueueTime + std::chrono::microseconds(asyncOptions_.writeBatchTimeoutUs);
    while (!asyncStopping_) {
        SpillBatchPolicy policy(asyncOptions_);
        const auto path = asyncQueue_.front()->location.path;
        bool reachedFileBoundary = false;
        for (const auto &request : asyncQueue_) {
            if (request->location.path != path) {
                reachedFileBoundary = true;
                break;
            }
            policy.Add(request->size, request->enqueueTime);
            if (policy.ShouldSeal(std::chrono::steady_clock::now())) {
                break;
            }
        }
        if (reachedFileBoundary || policy.ShouldSeal(std::chrono::steady_clock::now())) {
            break;
        }
        if (asyncCv_.wait_until(lock, deadline) == std::cv_status::timeout) {
            break;
        }
    }

    std::vector<std::shared_ptr<AsyncWriteRequest>> batch;
    SpillBatchPolicy policy(asyncOptions_);
    const auto path = asyncQueue_.front()->location.path;
    while (!asyncQueue_.empty() && asyncQueue_.front()->location.path == path) {
        auto request = asyncQueue_.front();
        asyncQueue_.pop_front();
        batch.emplace_back(std::move(request));
        policy.Add(batch.back()->size, batch.back()->enqueueTime);
        if (policy.ReachedCapacity()) {
            break;
        }
    }
    return batch;
}

Status SpillFileManager::WriteBatchBuffered(const AsyncWriteBatch &batch, double &writeUs, AsyncBatchIoMetrics &metrics)
{
    Timer timer;
    for (const auto &request : batch) {
        RETURN_IF_NOT_OK(request->file->Write(request->buffer, request->physicalSize,
                                              request->location.physicalOffset));
        ++metrics.successfulWrites;
        ++metrics.pwriteOps;
        metrics.pwriteBytes += request->physicalSize;
    }
    Status rc = batch.front()->direct ? Status::OK() : batch.front()->file->Sync();
    writeUs = timer.ElapsedMicroSecond();
    return rc;
}

template <typename Batch>
void SpillFileManager::CompleteAsyncBatch(const Batch &batch, const Status &rc, double writeUs,
                                          const AsyncBatchIoMetrics &metrics)
{
    uint64_t bytes = 0;
    // Writes finish in order. A failed write can leave a partial extent, and a failed sync leaves the full batch.
    uint64_t attemptedWrites = metrics.successfulWrites + (rc.IsError() ? 1 : 0);
    for (const auto &request : batch) {
        bytes += request->physicalSize;
        if (attemptedWrites != 0) {
            --attemptedWrites;
            request->diskReservation.Commit();
            request->location.record->diskBytesAccounted.store(true, std::memory_order_release);
        } else {
            request->diskReservation.Refund(request->physicalSize);
        }
    }
    UpdateAsyncBatchStats(batch, rc, writeUs, bytes, metrics);
    FinalizeAsyncBatchFile(batch);
    InvokeAsyncCallbacks(batch, rc);
}

template <typename Batch>
void SpillFileManager::UpdateAsyncBatchStats(const Batch &batch, const Status &rc, double writeUs,
                                             uint64_t bytes, const AsyncBatchIoMetrics &metrics)
{
    {
        std::lock_guard<std::mutex> lock(asyncMutex_);
        ++asyncIoStats_.batches;
        asyncIoStats_.writeElapsedUs += static_cast<uint64_t>(writeUs);
        asyncIoStats_.pwriteOps += metrics.pwriteOps;
        asyncIoStats_.pwriteBytes += metrics.pwriteBytes;
        asyncIoStats_.queueWaitUs += metrics.queueWaitUs;
        asyncIoStats_.maxQueueWaitUs = std::max(asyncIoStats_.maxQueueWaitUs, metrics.maxQueueWaitUs);
        for (const auto &request : batch) {
            request->ioFinished = true;
            if (request->bounceBytes == 0) {
                asyncCv_.notify_all();
            }
        }
        if (rc.IsOk()) {
            asyncIoStats_.completedOps += batch.size();
            asyncIoStats_.completedBytes += bytes;
            for (const auto &request : batch) {
                request->writeCompleted = true;
            }
        } else {
            asyncIoStats_.failedOps += batch.size();
            asyncIoStats_.failedBytes += bytes;
        }
    }
    if (rc.IsOk()) {
        spillIoCounters_.spillInCount.fetch_add(batch.size(), std::memory_order_relaxed);
        spillIoCounters_.spillInBytes.fetch_add(bytes, std::memory_order_relaxed);
    } else {
        spillIoCounters_.spillInFailCount.fetch_add(batch.size(), std::memory_order_relaxed);
    }
}

template <typename Batch>
void SpillFileManager::FinalizeAsyncBatchFile(const Batch &batch)
{
    {
        std::lock_guard<SharedMutex> lock(fileInfoMutex_);
        auto &files = tenant2FileInfo_[batch.front()->tenantId];
        auto iter = files.find(batch.front()->location.path);
        if (iter != files.end()) {
            auto &info = iter->second;
            info.asyncPending -= std::min<uint64_t>(info.asyncPending, batch.size());
            FinalizeAsyncFileIfIdle(info);
        }
    }
    for (const auto &request : batch) {
        request->file.reset();
        request->bounceBuffer.reset();
    }
}

template <typename Batch>
void SpillFileManager::InvokeAsyncCallbacks(const Batch &batch, const Status &rc)
{
    for (const auto &request : batch) {
        {
            std::lock_guard<std::mutex> lock(asyncMutex_);
            if (request->callbackCompleted) {
                continue;
            }
            request->callbackCompleted = true;
        }
        DeliverAsyncCallback(request, rc);
    }
}

void SpillFileManager::DeliverAsyncCallback(const std::shared_ptr<AsyncWriteRequest> &request, const Status &rc)
{
    try {
        auto callback = std::move(request->callback);
        callback(rc, std::shared_ptr<const ObjectLocation>(request, &request->location));
    } catch (const std::exception &e) {
        LOG(ERROR) << FormatString("Async spill completion callback failed for object %s: %s", request->objectKey,
                                   e.what());
    } catch (...) {
        LOG(ERROR) << FormatString("Async spill completion callback failed for object %s", request->objectKey);
    }
}

void SpillFileManager::CompleteEngineWrite(const std::shared_ptr<AsyncWriteRequest> &request, const Status &rc)
{
    const bool switched = rc.IsError() && SwitchToDirectPwrite();
    AsyncBatchIoMetrics metrics;
    metrics.successfulWrites = rc.IsOk() ? 1 : 0;
    CompleteAsyncBatch(std::array<std::shared_ptr<AsyncWriteRequest>, 1>{ request }, rc, 0, metrics);
    if (switched) {
        LOG(WARNING) << FormatString(
            "[SpillAsync] manager=%u runtime io_uring failure, fallback backend=direct_pwrite, reason=%s", id_,
            rc.ToString());
    }
}

bool SpillFileManager::SwitchToDirectPwrite()
{
    bool switchedBackend = false;
    {
        std::lock_guard<std::mutex> lock(asyncMutex_);
        if (asyncBackend_ == "direct_io_uring" && !asyncStopping_) {
            asyncReadBackendReady_.store(false, std::memory_order_release);
            asyncBackend_ = "direct_pwrite";
            switchedBackend = true;
        }
    }
    if (switchedBackend) {
        INJECT_POINT_NO_RETURN("SpillFileManager.SwitchToDirectPwrite.beforeStart");
        {
            std::lock_guard<SharedMutex> lock(fileInfoMutex_);
            for (auto &tenant : tenant2FileInfo_) {
                for (auto &file : tenant.second) {
                    if (file.second.file != nullptr) {
                        file.second.file->DisableIoEngine();
                    }
                }
            }
        }
    }
    return switchedBackend;
}

void SpillFileManager::LogAsyncIoStats(bool force)
{
    SpillAsyncIoStats stats;
    std::string backend;
    {
        std::lock_guard<std::mutex> lock(asyncMutex_);
        stats = asyncIoStats_;
        backend = asyncBackend_;
    }
    if (!force && stats.batches - asyncLastReportedBatches_ < ASYNC_STATS_REPORT_BATCH_INTERVAL) {
        return;
    }
    if (force && stats.batches == asyncLastReportedBatches_) {
        return;
    }

    const auto now = std::chrono::steady_clock::now();
    const auto intervalUs =
        std::max<int64_t>(1, std::chrono::duration_cast<std::chrono::microseconds>(now - asyncLastReportTime_).count());
    const uint64_t deltaOps = stats.completedOps - asyncLastReportedOps_;
    const uint64_t deltaBytes = stats.completedBytes - asyncLastReportedBytes_;
    const double bandwidthMiBPerSec = static_cast<double>(deltaBytes) * 1000000.0 / intervalUs / MB;
    LOG(INFO) << FormatString(
        "[SpillAsyncStats] manager=%u backend=%s interval_us=%lld delta_ops=%llu delta_bytes=%llu "
        "bandwidth_mib_s=%.2f cumul_ops=%llu cumul_bytes=%llu failed_ops=%llu failed_bytes=%llu batches=%llu "
        "pwrite_ops=%llu pwrite_bytes=%llu queue_wait_us=%llu final=%s",
        id_, backend, static_cast<long long>(intervalUs), deltaOps, deltaBytes, bandwidthMiBPerSec, stats.completedOps,
        stats.completedBytes, stats.failedOps, stats.failedBytes, stats.batches, stats.pwriteOps, stats.pwriteBytes,
        stats.queueWaitUs, force ? "true" : "false");
    asyncLastReportTime_ = now;
    asyncLastReportedOps_ = stats.completedOps;
    asyncLastReportedBytes_ = stats.completedBytes;
    asyncLastReportedBatches_ = stats.batches;
}

void SpillFileManager::AsyncIoLoop()
{
    while (!IsAsyncDrained()) {
        auto batch = TakeAsyncBatch();
        if (batch.empty()) {
            continue;
        }
        ProcessAsyncBatch(batch);
    }
    LogAsyncIoStats(true);
}

bool SpillFileManager::IsAsyncDrained() const
{
    std::lock_guard<std::mutex> lock(asyncMutex_);
    return asyncStopping_ && asyncQueue_.empty();
}

void SpillFileManager::ProcessAsyncBatch(const AsyncWriteBatch &batch)
{
    double writeUs = 0;
    AsyncBatchIoMetrics metrics;
    const auto batchStart = std::chrono::steady_clock::now();
    for (const auto &request : batch) {
        const auto queueWaitUs = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::microseconds>(batchStart - request->enqueueTime).count());
        metrics.queueWaitUs += queueWaitUs;
        metrics.maxQueueWaitUs = std::max(metrics.maxQueueWaitUs, queueWaitUs);
    }
    Status rc = WriteBatchBuffered(batch, writeUs, metrics);
    std::string backend;
    {
        std::lock_guard<std::mutex> lock(asyncMutex_);
        backend = asyncBackend_;
        if (rc.IsError() && batch.front()->direct && asyncBackend_ == "direct_pwrite" && !asyncStopping_) {
            asyncBackend_ = "buffered_async_pwrite";
        }
    }
    if (rc.IsError() && batch.front()->direct && backend == "direct_pwrite") {
        LOG(WARNING) << FormatString(
            "[SpillAsync] manager=%u O_DIRECT pwrite failed, fallback backend=buffered_async_pwrite, reason=%s", id_,
            rc.ToString());
    }
    uint64_t bytes = 0;
    for (const auto &request : batch) {
        bytes += request->physicalSize;
    }
    size_t queued = 0;
    uint64_t outstandingBytes = 0;
    {
        std::lock_guard<std::mutex> lock(asyncMutex_);
        queued = asyncQueue_.size();
        outstandingBytes = asyncOutstandingBytes_;
    }
    CompleteAsyncBatch(batch, rc, writeUs, metrics);
    LOG_EVERY_N(INFO, ASYNC_STATS_REPORT_BATCH_INTERVAL) << FormatString(
        "[SpillAsyncBatch] manager=%u backend=%s ops=%zu bytes=%llu write_us=%.0f "
        "queued=%zu outstanding_bytes=%llu "
        "status=%s",
        id_, backend, batch.size(), bytes, writeUs,
        queued, outstandingBytes, rc.ToString());
    LogAsyncIoStats(false);
}

Status SpillFileManager::FinishAsync(const std::string &objectKey, const ObjectLocation &location, bool publish,
                                     uint64_t *replacedSize)
{
    if (replacedSize != nullptr) {
        *replacedSize = 0;
    }
    std::shared_ptr<AsyncWriteRequest> request;
    Status rc;
    {
        // Location selection also takes fileInfoMutex_ before asyncMutex_.
        std::lock_guard<SharedMutex> fileLock(fileInfoMutex_);
        std::lock_guard<std::mutex> lock(asyncMutex_);
        auto iter = asyncReservations_.find(objectKey);
        CHECK_FAIL_RETURN_STATUS(iter != asyncReservations_.end(), K_NOT_FOUND, "Async spill reservation not found");
        request = iter->second;
        CHECK_FAIL_RETURN_STATUS(
            request->location.path == location.path && request->location.physicalOffset == location.physicalOffset
                && request->location.record == location.record
                && request->location.objectVersion == location.objectVersion,
            K_RUNTIME_ERROR, "Async spill reservation location mismatch");
        CHECK_FAIL_RETURN_STATUS(!publish || request->writeCompleted, K_NOT_READY,
                                 "Cannot publish an async spill request before write completion");
        CHECK_FAIL_RETURN_STATUS(request->ioFinished, K_NOT_READY,
                                 "Cannot reclaim an async spill reservation before I/O completion");
        auto &info = tenant2FileInfo_.at(request->tenantId).at(request->location.path);
        if (publish) {
            rc = PublishAsyncLocation(*request, replacedSize);
        }
        if (!publish || rc.IsError()) {
            const auto existing = objLocations_.find(objectKey);
            if (existing == objLocations_.end() || existing->second.path != request->location.path) {
                info.objectKeys.erase(objectKey);
            }
            info.holesSize += request->location.physicalSize;
            std::lock_guard<SharedMutex> queueLock(fallocateQueueMutex_);
            request->nextAborted = std::move(abortedRequests_);
            abortedRequests_ = request;
        }
        --info.asyncReservations;
        asyncOutstandingBytes_ -= request->physicalSize;
        asyncBounceBytes_ -= request->bounceBytes;
        asyncReservations_.erase(iter);
    }
    asyncCv_.notify_all();
    return rc;
}

Status SpillFileManager::PublishAsyncLocation(const AsyncWriteRequest &request, uint64_t *replacedSize)
{
    const auto previous = objLocations_.find(request.objectKey);
    const uint64_t oldSize = previous == objLocations_.end() ? 0 : previous->second.size;
    try {
        UpdateSpillInfo(request.tenantId, request.objectKey, request.location);
    } catch (const std::bad_alloc &) {
        return Status(K_OUT_OF_MEMORY, "Allocate spill location index failed");
    }
    if (replacedSize != nullptr) {
        *replacedSize = oldSize;
    }
    return Status::OK();
}

void SpillFileManager::ShutdownAsync()
{
    readSnapshots_.Stop();
    std::thread fallbackThread;
    {
        std::lock_guard<std::mutex> lock(asyncMutex_);
        asyncReadBackendReady_.store(false, std::memory_order_release);
        asyncAccepting_ = false;
        asyncStopping_ = true;
        fallbackThread = std::move(asyncIoThread_);
    }
    asyncCv_.notify_all();
    if (ioEngine_ != nullptr) {
        ioEngine_->ShutdownAndDrain();
        const auto io = ioEngine_->GetSnapshot();
        LOG(INFO) << FormatString("[SpillEngineStats] manager=%u read_ops=%llu write_ops=%llu read_cqes=%llu "
                                  "write_cqes=%llu read_cqe_bytes=%llu write_cqe_bytes=%llu",
                                  id_, io.readOps, io.writeOps, io.readCqes, io.writeCqes, io.readCqeBytes,
                                  io.writeCqeBytes);
    }
    if (fallbackThread.joinable()) {
        fallbackThread.join();
    }
    std::vector<std::shared_ptr<AsyncWriteRequest>> abandoned;
    {
        std::lock_guard<std::mutex> lock(asyncMutex_);
        for (auto &item : asyncReservations_) {
            if (item.second->ioFinished && !item.second->callbackCompleted) {
                item.second->ioFinished = true;
                abandoned.emplace_back(item.second);
                item.second->callbackCompleted = true;
            }
        }
    }
    const Status shutdownRc(K_INTERRUPTED, "Spill manager shut down before request completion");
    for (const auto &request : abandoned) {
        DeliverAsyncCallback(request, shutdownRc);
    }
}

Status SpillFileManager::SpillSmallObject(const std::string &objectKey, const void *buffer, size_t size)
{
    PerfPoint p(PerfKey::WORKER_SPILL_TO_BUFFER);
    std::unique_lock<SharedMutex> lock(fileInfoMutex_);
    if (spillDirs_.size() > 1 && (buffer_.Size() >= LARGE_OBJ_SIZE_THRESHOLD
                                  || size >= LARGE_OBJ_SIZE_THRESHOLD - buffer_.Size())) {
        lock.unlock();
        lock = LockForWriteSelection();
    }
    buffer_.Append(objectKey, static_cast<const char *>(buffer), size);
    if (buffer_.Size() < SpillFileManager::LARGE_OBJ_SIZE_THRESHOLD) {
        return Status::OK();
    }

    PerfPoint point(PerfKey::WORKER_SPILL_FLUSH_BUFFER);
    return FlushSpillBuffer(objectKey);
}

Status SpillFileManager::SpillBufferFailure(const std::string &objectKey, const Status &rc)
{
    spillIoCounters_.spillInFailCount.fetch_add(1, std::memory_order_relaxed);
    buffer_.Remove(objectKey);
    return rc;
}

Status SpillFileManager::FlushedSpillBufferFailure(const std::string &objectKey, const std::string &path, size_t size,
                                                   const Status &rc)
{
    auto status = SpillBufferFailure(objectKey, rc);
    auto fileInfoIter = tenant2FileInfo_[DEFAULT_TENANT_ID].find(path);
    if (fileInfoIter != tenant2FileInfo_[DEFAULT_TENANT_ID].end()) {
        auto &info = fileInfoIter->second;
        info.AddHole(size);
    }
    return status;
}

Status SpillFileManager::FlushSpillBuffer(const std::string &failedObjectKey)
{
    ObjectLocation flushLoc;
    std::shared_ptr<ActiveSpillFile> file;
    DiskReservation reservation;
    Status rc = reservation.Reserve(buffer_.LiveBytes(), automaticSpillLimit_);
    if (rc.IsError()) {
        return SpillBufferFailure(failedObjectKey, rc);
    }
    SpillBuffer spillBuffer;
    // Copy SpillBuffer will ignore the deleted object data.
    buffer_.CloneTo(spillBuffer);
    const auto &index = spillBuffer.GetIndex();
    rc = FindBestWriteFile(DEFAULT_TENANT_ID, spillBuffer.Size(), SpillFileType::SMALL_OBJ_FILE, flushLoc, file);
    if (rc.IsError()) {
        return SpillBufferFailure(failedObjectKey, rc);
    }
    // Write to file.
    Timer timer;
    rc = file->Write(spillBuffer.GetData(), flushLoc.size, flushLoc.offset);
    // A failed pwrite may be partial. Compaction reclaims the entire allocated extent.
    reservation.Commit();
    if (rc.IsError()) {
        return FlushedSpillBufferFailure(failedObjectKey, flushLoc.path, spillBuffer.Size(), rc);
    }
    auto writeElapsed = timer.ElapsedMilliSecond();

    rc = file->Sync();
    if (rc.IsError()) {
        return FlushedSpillBufferFailure(failedObjectKey, flushLoc.path, spillBuffer.Size(), rc);
    }

    for (const auto &kv : index) {
        const auto &bufferedObjectKey = kv.first;
        const auto &offset = kv.second.first;
        const auto &size = kv.second.second;
        ObjectLocation loc;
        loc.path = flushLoc.path;
        loc.offset = flushLoc.offset + offset;
        loc.size = size;
        loc.physicalOffset = loc.offset;
        loc.physicalSize = size;
        loc.directoryId = flushLoc.directoryId;
        loc.engineId = id_;
        loc.fileId = flushLoc.fileId;
        loc.logicalLength = size;
        loc.physicalLength = size;
        UpdateSpillInfo(DEFAULT_TENANT_ID, bufferedObjectKey, loc);
    }
    buffer_.Reset();
    LOG(INFO) << FormatString(
        "Id: %d, Flush %d objects and %d bytes from buffer to file, fd: %d, write: %fms.", id_, index.size(),
        spillBuffer.Size(), file->GetFd(), writeElapsed);

    // Count physical SSD write from buffer flush (one write op covers multiple buffered objects).
    spillIoCounters_.spillInCount.fetch_add(1, std::memory_order_relaxed);
    spillIoCounters_.spillInBytes.fetch_add(spillBuffer.Size(), std::memory_order_relaxed);
    return Status::OK();
}

Status SpillFileManager::Spill(const std::string &objectKey,
                               const std::vector<std::pair<const uint8_t *, uint64_t>> &payloads, uint64_t size)
{
    PerfPoint point(PerfKey::WORKER_SPILL);
    auto tenantId = TenantAuthManager::ExtractTenantId(objectKey);
    std::replace(tenantId.begin(), tenantId.end(), '/', '_');
    if (size <= sizeThreshold_ && tenantId == DEFAULT_TENANT_ID) {
        CHECK_FAIL_RETURN_STATUS(
            payloads.size() == 1, StatusCode::K_RUNTIME_ERROR,
            FormatString("Spill small object %s[size: %ld] but payload size is %ld", objectKey, size, payloads.size()));
        return SpillSmallObject(objectKey, payloads[0].first, payloads[0].second);
    }
    return SpillToFile(objectKey, tenantId, payloads, size);
}

Status SpillFileManager::WriteSpillObject(const std::vector<std::pair<const uint8_t *, uint64_t>> &payloads,
                                          SpillFileContext &context)
{
    Timer timer;
    auto lock = LockForWriteSelection();
    context.waitLockElapsed = timer.ElapsedMilliSecond();

    const auto type = context.size >= LARGE_OBJ_SIZE_THRESHOLD ? SpillFileType::LARGE_OBJ_FILE
                                                              : SpillFileType::SMALL_OBJ_FILE;
    DiskReservation reservation;
    Status rc = reservation.Reserve(context.size, automaticSpillLimit_);
    if (rc.IsOk()) {
        rc = FindBestWriteFile(context.tenantId, context.size, type, context.location, context.file);
    }
    if (rc.IsError()) {
        spillIoCounters_.spillInFailCount.fetch_add(1, std::memory_order_relaxed);
        return rc;
    }
    // Pin this file until publication or rollback.
    auto &keys = tenant2FileInfo_[context.tenantId][context.location.path].objectKeys;
    const auto inserted = keys.insert(context.objectKey);
    lock.unlock();

    // Write to file.
    timer.Reset();
    rc = WriteFile(context.file, payloads, context.location.offset);
    reservation.Commit();
    if (rc.IsOk()) {
        rc = context.file->Sync();
    }
    if (rc.IsError()) {
        spillIoCounters_.spillInFailCount.fetch_add(1, std::memory_order_relaxed);
        std::unique_lock<SharedMutex> lock(fileInfoMutex_);
        auto &info = tenant2FileInfo_[context.tenantId][context.location.path];
        if (inserted.second) {
            info.objectKeys.erase(context.objectKey);
        }
        info.AddHole(context.size);
        if (type == SpillFileType::LARGE_OBJ_FILE) {
            std::lock_guard<SharedMutex> queueLock(fallocateQueueMutex_);
            fallocateQueue_.emplace_back(context.objectKey, context.location);
        }
        return rc;
    }
    context.writeElapsed = timer.ElapsedMilliSecond();
    return Status::OK();
}

Status SpillFileManager::SyncSpillObject(SpillFileContext &context)
{
    spillIoCounters_.spillInCount.fetch_add(1, std::memory_order_relaxed);
    spillIoCounters_.spillInBytes.fetch_add(context.size, std::memory_order_relaxed);

    // update after spill to file.
    {
        std::unique_lock<SharedMutex> lock(fileInfoMutex_);
        objLocations_[context.objectKey] = context.location;
    }
    return Status::OK();
}

Status SpillFileManager::SpillToFile(const std::string &objectKey, const std::string &tenantId,
                                     const std::vector<std::pair<const uint8_t *, uint64_t>> &payloads, uint64_t size)
{
    SpillFileContext context;
    context.objectKey = objectKey;
    context.tenantId = tenantId;
    context.size = size;
    INJECT_POINT("worker.Spill", [](int waitTimeMs) {
        std::this_thread::sleep_for(std::chrono::milliseconds(waitTimeMs));
        return Status::OK();
    });

    PerfPoint point(PerfKey::WORKER_SPILL_WRITE_FILE);
    Status rc = WriteSpillObject(payloads, context);
    if (rc.IsError()) {
        return rc;
    }
    rc = SyncSpillObject(context);
    point.Record();
    if (rc.IsError()) {
        return rc;
    }
    VLOG(1) << FormatString(
        "Id: %d, Spill object [%s], fd: %d, path: %s, offset: %ld, size: %ld, wait: %fms, write: %fms",
        id_, context.objectKey, context.file->GetFd(), context.location.path, context.location.offset,
        context.location.size, context.waitLockElapsed, context.writeElapsed);
    return Status::OK();
}

Status SpillFileManager::Spill(const std::string &objectKey, void *buffer, uint64_t size)
{
    std::vector<std::pair<const uint8_t *, uint64_t>> payloads{ { static_cast<const uint8_t *>(buffer), size } };
    return Spill(objectKey, payloads, size);
}

Status SpillFileManager::GetObjectFileLocation(const std::string &objectKey, ObjectLocation &loc)
{
    auto it = objLocations_.find(objectKey);
    if (it != objLocations_.end()) {
        loc = it->second;
        CHECK_FAIL_RETURN_STATUS(!loc.checksumFailed, K_IO_ERROR, "Spill record failed checksum verification");
    } else {
        RETURN_STATUS_LOG_ERROR(StatusCode::K_NOT_FOUND, "Object " + objectKey + " is not found in the spilled file");
    }
    return Status::OK();
}

uint64_t SpillFileManager::InvalidateObjectLocation(const std::string &objectKey, const ObjectLocation *expected)
{
    ObjectLocation location;
    {
        std::lock_guard<SharedMutex> lock(fileInfoMutex_);
        auto locationIter = objLocations_.find(objectKey);
        if (locationIter == objLocations_.end() || locationIter->second.checksumFailed) {
            return 0;
        }
        location = locationIter->second;
        if (expected != nullptr
            && (expected->path != location.path || expected->physicalOffset != location.physicalOffset
                || expected->offset != location.offset || expected->size != location.size
                || expected->objectVersion != location.objectVersion || expected->record != location.record
                || expected->checksum != location.checksum)) {
            return 0;
        }
        // Keep only the version after a verified mismatch. The queued record owns physical reclamation.
        if (expected != nullptr) {
            locationIter->second = {};
            locationIter->second.objectVersion = location.objectVersion;
            locationIter->second.checksumFailed = true;
        } else {
            objLocations_.erase(locationIter);
        }
        auto tenantId = TenantAuthManager::ExtractTenantId(objectKey);
        std::replace(tenantId.begin(), tenantId.end(), '/', '_');
        auto tenantIter = tenant2FileInfo_.find(tenantId);
        if (tenantIter != tenant2FileInfo_.end()) {
            auto fileIter = tenantIter->second.find(location.path);
            if (fileIter != tenantIter->second.end()) {
                fileIter->second.objectKeys.erase(objectKey);
                fileIter->second.holesSize +=
                    location.physicalSize == 0 ? location.size : location.physicalSize;
            }
        }
    }
    {
        std::lock_guard<SharedMutex> lock(fallocateQueueMutex_);
        fallocateQueue_.emplace_back(objectKey, location);
    }
    return location.size;
}

Status SpillFileManager::GetFileInfoPtr(const std::string &objectKey, const std::string &path, FileInfo *&outFileInfo)
{
    auto tenantId = TenantAuthManager::ExtractTenantId(objectKey);
    std::replace(tenantId.begin(), tenantId.end(), '/', '_');
    CHECK_FAIL_RETURN_STATUS(tenant2FileInfo_.count(tenantId) > 0, StatusCode::K_NOT_FOUND,
                             FormatString("Cannot find tenant %s in the tenantInfoMap", tenantId));
    auto &fileInfoMap = tenant2FileInfo_[tenantId];
    CHECK_FAIL_RETURN_STATUS(fileInfoMap.count(path) > 0, StatusCode::K_NOT_FOUND,
                             FormatString("Cannot find the file %s in the fileInfoMap", path));
    outFileInfo = &fileInfoMap[path];
    return Status::OK();
}

Status SpillFileManager::GetOrOpenReadFile(const std::string &objectKey, const std::string &path,
                                           std::shared_ptr<ActiveSpillFile> &file)
{
    FileInfo *fileInfo = nullptr;
    RETURN_IF_NOT_OK(GetFileInfoPtr(objectKey, path, fileInfo));
    file = fileInfo->file;
    if (file != nullptr) {
        return Status::OK();
    }
    int fd = INVALID_FD;
    Raii cleanup([&fd] {
        if (fd != INVALID_FD) {
            LOG_IF_ERROR(CloseSpillFd(fd), "Close unregistered spill read fd");
        }
    });
    SpillFdReservation reservation;
    (void)reservation.Reserve(1);
    const bool directRead = fileInfo->spillFileType == SpillFileType::DIRECT_OBJ_FILE && asyncOptions_.directRead;
    const int openFlags = directRead ? O_RDONLY | O_DIRECT : O_RDONLY;
    RETURN_IF_NOT_OK(RetryFileOperation(MAX_OPEN_RETRY, BACKOFF_TIME_MS,
                                        [&path, &fd, openFlags]() {
                                            return OpenFile(path, openFlags, SPILL_FILE_MODE, &fd);
                                        }));
    DisableReadAheadIfNeed(fd);
    INJECT_POINT("worker.Spill.beforeReopenedFileOwner");
    file = std::make_shared<ActiveSpillFile>(fd, INVALID_FD, directRead, directRead ? ioEngine_.get() : nullptr);
    fd = INVALID_FD;
    reservation.Commit();
    if (!FdCountExceedLimit()) {
        fileInfo->file = file;
    }
    VLOG(1) << FormatString("Reopen file: %s, objectKey: %s, openFdCount: %ld", path, objectKey, openFdCount.load());
    return Status::OK();
}

void SpillFileManager::CloseFileIfExceedLimit(FileInfo *fileInfo)
{
    if (FdCountExceedLimit() && fileInfo->file != nullptr) {
        fileInfo->file = nullptr;
        VLOG(1) << "Close exceed file: " << fileInfo->path;
    }
}

bool SpillFileManager::FdCountExceedLimit()
{
    return static_cast<uint64_t>(openFdCount) >= FLAGS_spill_file_open_limit;
}

Status SpillFileManager::CreateSpillFile(const std::string &directory, SpillFileType spillFileType,
                                         std::string &outFileURL, int *outFd)
{
    SpillFdReservation reservation;
    (void)reservation.Reserve(1);
    std::string fileUrl;
    do {
        fileUrl = directory + "/" + GetStringUuid();
    } while (FileExist(fileUrl));
    RETURN_IF_NOT_OK(RetryFileOperation(MAX_OPEN_RETRY, BACKOFF_TIME_MS, [&fileUrl, &directory, outFd]() {
        RETURN_IF_NOT_OK(CreateDir(directory, true, PERMISSION));
        return OpenFile(fileUrl, O_RDWR | O_CREAT, SPILL_FILE_MODE, outFd);
    }));
    DisableReadAheadIfNeed(*outFd);
    outFileURL = fileUrl;
    reservation.Commit();
    // NO Space allocated at this stage. Allocate before the first obj write.
    LOG(INFO) << "[OCCreateSpillFile] FileType(0:large/1:small): " << static_cast<unsigned int>(spillFileType)
              << " path: " << outFileURL << ", openFdCount: " << openFdCount;
    return Status::OK();
}

Status SpillFileManager::FindBestWriteFile(const std::string &tenantId, size_t size, SpillFileType spillFileType,
                                           ObjectLocation &outLocation, std::shared_ptr<ActiveSpillFile> &file)
{
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(size < SIZE_MAX, K_RUNTIME_ERROR,
                                         FormatString("The size is overflow, size:%d > SIZE_MAX:%d", size, SIZE_MAX));
    auto &fileInfoMap = tenant2FileInfo_[tenantId];
    auto iter = fileInfoMap.begin();
    while (iter != fileInfoMap.end()) {
        if (iter->second.full || iter->second.file == nullptr) {
            CloseFileIfExceedLimit(&iter->second);
            ++iter;
            continue;
        }
        if (iter->second.spillFileType != spillFileType
            || (spillDirs_.size() > 1 && directoryFreeBytes_[iter->second.directoryId] < size)) {
            ++iter;
            continue;
        }
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
            std::numeric_limits<size_t>::max() - iter->second.size > size, K_RUNTIME_ERROR,
            FormatString("The size is overflow, size:%d + add:%d > SIZE_MAX:%d", iter->second.size, size, SIZE_MAX));
        if (iter->second.size + size > FLAGS_spill_file_max_size_mb * MB) {
            iter->second.full = true;
            if (iter->second.objectKeys.empty() && spillFileType == SpillFileType::LARGE_OBJ_FILE) {
                iter->second.file = nullptr;
                const auto rc = DeleteFile(iter->second.path);
                LOG_IF_ERROR(rc, "[Spill] Delete empty file failed");
                iter = rc.IsOk() ? fileInfoMap.erase(iter) : std::next(iter);
            } else {
                CloseFileIfExceedLimit(&iter->second);
                ++iter;
            }
            continue;
        }
        outLocation = ObjectLocation{ .path = iter->first,
                                      .offset = iter->second.size,
                                      .size = size,
                                      .physicalOffset = iter->second.size,
                                      .physicalSize = size,
                                      .directoryId = iter->second.directoryId,
                                      .engineId = id_,
                                      .fileId = std::hash<std::string>{}(iter->first),
                                      .logicalLength = size,
                                      .physicalLength = size };
        RETURN_RUNTIME_ERROR_IF_NULL(iter->second.file);
        file = iter->second.file;
        iter->second.size += size;
        return Status::OK();
    }
    return CreateBufferedWriteLocation(tenantId, size, spillFileType, outLocation, file);
}

Status SpillFileManager::CreateBufferedWriteLocation(const std::string &tenantId, size_t size,
                                                     SpillFileType spillFileType, ObjectLocation &outLocation,
                                                     std::shared_ptr<ActiveSpillFile> &file)
{
    auto &fileInfoMap = tenant2FileInfo_[tenantId];
    uint32_t directoryId;
    RETURN_IF_NOT_OK(SelectWriteDirectory(size, directoryId));
    auto dir = spillDirs_[directoryId] + "/" + tenantId;
    std::string newFilePath;
    int newFd;
    RETURN_IF_NOT_OK(CreateSpillFile(dir, spillFileType, newFilePath, &newFd));
    auto isFull = size >= FLAGS_spill_file_max_size_mb * MB
                  || (dedicatedLargeFiles_ && spillFileType == SpillFileType::LARGE_OBJ_FILE);
    file = std::make_shared<ActiveSpillFile>(newFd);
    fileInfoMap[newFilePath] = FileInfo{
        .file = file, .size = size, .holesSize = 0, .directoryId = directoryId, .full = isFull,
        .spillFileType = spillFileType, .path = newFilePath
    };
    outLocation = ObjectLocation{ .path = newFilePath,
                                  .offset = 0,
                                  .size = size,
                                  .physicalOffset = 0,
                                  .physicalSize = size,
                                  .directoryId = directoryId,
                                  .engineId = id_,
                                  .fileId = std::hash<std::string>{}(newFilePath),
                                  .logicalLength = size,
                                  .physicalLength = size };
    return Status::OK();
}

Status SpillFileManager::WriteFile(const std::shared_ptr<ActiveSpillFile> &file,
                                   const std::vector<std::pair<const uint8_t *, uint64_t>> &payloads, uint64_t offset)
{
    Status rc;
    CHECK_FAIL_RETURN_STATUS(file != nullptr, K_RUNTIME_ERROR, "file is null");
    for (const auto &payload : payloads) {
        rc = file->Write(payload.first, payload.second, offset);
        if (rc.IsOk()) {
            offset += payload.second;
        } else {
            break;
        }
    }
    return rc;
}

void SpillFileManager::UpdateSpillInfo(const std::string &tenantId, const std::string &objectKey,
                                       const ObjectLocation &location)
{
    auto &files = tenant2FileInfo_.at(tenantId);
    files.at(location.path).objectKeys.insert(objectKey);
    INJECT_POINT_NO_RETURN("SpillFileManager.beforeIndexInsert", [] { throw std::bad_alloc(); });
    auto insertion = objLocations_.try_emplace(objectKey, location);
    if (insertion.second) {
        return;
    }
    auto &old = insertion.first->second;
    auto replacement = location;
    if (old.record != nullptr && old.record != location.record) {
        auto &oldInfo = files.at(old.path);
        // Queue insertion is the last allocation before changing the published version.
        std::lock_guard<SharedMutex> lock(fallocateQueueMutex_);
        INJECT_POINT_NO_RETURN("SpillFileManager.beforeRetireReplacedLocation", [] { throw std::bad_alloc(); });
        fallocateQueue_.emplace_back(objectKey, old);
        if (old.path != location.path) {
            oldInfo.objectKeys.erase(objectKey);
        }
        oldInfo.holesSize += old.physicalSize;
    }
    old = std::move(replacement);
}

Status SpillFileManager::LoadFromDisk(const std::string &objectKey, void *buffer, size_t size, size_t offset,
                                      ObjectLocation *corruptLocation)
{
    PerfPoint point(PerfKey::WORKER_SPILL_GET);
    if (asyncOptions_.mode == SpillIoMode::DIRECT_IO_URING && size >= asyncOptions_.directReadMinSize) {
        auto ready = std::make_shared<SpillReadEvent>();
        auto completion = std::make_shared<SpillCompletion>(ready);
        RETURN_IF_NOT_OK(LoadFromDiskAsync(
            objectKey, buffer, size, offset,
            [completion = std::move(completion)](std::optional<Status> rc) { completion->CompleteOnce(std::move(rc)); },
            corruptLocation));
        // Yield the handler pthread, but keep both output pointers valid until the read callback finishes.
        return ready->Wait();
    }
    CHECK_FAIL_RETURN_STATUS(!IsAsyncStopping(), K_INTERRUPTED, "Spill manager is stopping");
    auto readBufferFunc = [&objectKey, buffer, offset, size](SpillBuffer &spillBuffer) {
        return spillBuffer.CopyTo(objectKey, static_cast<const char *>(buffer), size, offset);
    };
    auto readFileFunc = [buffer, offset, size](std::shared_ptr<ActiveSpillFile> &file, const ObjectLocation &loc) {
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(SIZE_MAX - size >= offset, K_RUNTIME_ERROR,
                                             FormatString("size: %zu + offset: %zu > SIZE_MAX", size, offset));
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
            size + offset <= loc.size && size > 0, K_RUNTIME_ERROR,
            FormatString("Invalid size: %zu, offset: %zu, objectSize: %zu", size, offset, loc.size));
        return file->Read(buffer, size, loc.offset + offset, loc.record);
    };
    auto verifyChecksumFunc = [buffer, offset, size](const ObjectLocation &location) {
        if (offset != 0 || size != location.logicalLength) {
            return Status::OK();
        }
        MurmurHash3Stream32 checksum;
        checksum.Update(static_cast<const uint8_t *>(buffer), size);
        return VerifySpillChecksum(location.checksum, checksum);
    };
    return LoadFromDiskImpl(objectKey, size, readBufferFunc, readFileFunc, verifyChecksumFunc, corruptLocation);
}

Status SpillFileManager::CopyVerifiedReadSnapshot(ObjectLocation &location, ActiveSpillFile &file,
                                                  const uint8_t *data, void *buffer, size_t size, size_t offset,
                                                  Status rc, ObjectLocation *corruptLocation)
{
    RETURN_IF_NOT_OK(rc);
    INJECT_POINT("SpillFileManager.beforeReadVerification");
    if (rc.IsOk() && location.checksumValid && offset == 0 && size == location.logicalLength) {
        MurmurHash3Stream32 checksum;
        checksum.Update(data, size);
        rc = VerifySpillChecksum(location.checksum, checksum);
        if (rc.IsError()) {
            DiagnoseChecksumFailure(location, file);
            if (corruptLocation != nullptr) {
                *corruptLocation = std::move(location);
            }
        }
    }
    if (rc.IsOk() && data != buffer && memcpy_s(buffer, size, data, size) != EOK) {
        rc = Status(K_RUNTIME_ERROR, "Copy verified spill read snapshot failed");
    }
    if (rc.IsOk()) {
        spillIoCounters_.spillOutCount.fetch_add(1, std::memory_order_relaxed);
        spillIoCounters_.spillOutBytes.fetch_add(size, std::memory_order_relaxed);
    }
    return rc;
}

Status SpillFileManager::ReopenReadFile(const std::string &objectKey, ObjectLocation &location,
                                        std::shared_ptr<ActiveSpillFile> &file, std::shared_ptr<SpillReadLease> &lease)
{
    std::lock_guard<SharedMutex> reopenLock(fileInfoMutex_);
    RETURN_IF_NOT_OK(GetObjectFileLocation(objectKey, location));
    RETURN_IF_NOT_OK(GetOrOpenReadFile(objectKey, location.path, file));
    INJECT_POINT("worker.Spill.beforeReopenedReadLease");
    lease = std::make_shared<SpillReadLease>(location.record);
    return Status::OK();
}

Status SpillFileManager::PinReadFile(const std::string &objectKey, std::shared_lock<SharedMutex> &lock,
                                     ObjectLocation &location, std::shared_ptr<ActiveSpillFile> &file,
                                     std::shared_ptr<SpillReadLease> &lease, bool allowReopen)
{
    RETURN_IF_NOT_OK(GetObjectFileLocation(objectKey, location));
    FileInfo *fileInfo = nullptr;
    RETURN_IF_NOT_OK(GetFileInfoPtr(objectKey, location.path, fileInfo));
    file = fileInfo->file;
    if (file == nullptr) {
        CHECK_FAIL_RETURN_STATUS(allowReopen, K_NOT_SUPPORTED, "Spill file requires synchronous reopen");
        lock.unlock();
        return ReopenReadFile(objectKey, location, file, lease);
    }
    lease = std::make_shared<SpillReadLease>(location.record);
    lock.unlock();
    return Status::OK();
}

static Status ValidateSpillReadRange(const ObjectLocation &location, size_t size, size_t offset, uint64_t alignment)
{
    CHECK_FAIL_RETURN_STATUS(size > 0 && offset <= location.size && size <= location.size - offset,
                             K_INVALID, "Invalid spill read range");
    const uint64_t readOffset = location.offset + offset;
    CHECK_FAIL_RETURN_STATUS(size <= std::numeric_limits<uint64_t>::max() - (alignment - 1)
                                 && readOffset >= location.offset
                                 && readOffset <= std::numeric_limits<uint64_t>::max() - size - (alignment - 1),
                             K_INVALID, "Spill read snapshot range overflow");
    return Status::OK();
}

Status SpillFileManager::LoadFromDiskAsync(const std::string &objectKey, void *buffer, size_t size, size_t offset,
                                           ReadCallback callback, ObjectLocation *corruptLocation, bool allowInlineRead)
{
    CHECK_FAIL_RETURN_STATUS(buffer != nullptr && callback != nullptr, K_INVALID, "Invalid spill read destination");
    CHECK_FAIL_RETURN_STATUS(!IsAsyncStopping(), K_INTERRUPTED, "Spill manager is stopping");
    std::shared_lock<SharedMutex> lock(fileInfoMutex_);
    uint64_t bufferedSize = 0;
    if (buffer_.Exist(objectKey, bufferedSize)) {
        CHECK_FAIL_RETURN_STATUS(allowInlineRead, K_NOT_SUPPORTED, "Spill read is buffered");
        Status rc = buffer_.CopyTo(objectKey, static_cast<const char *>(buffer), size, offset);
        lock.unlock();
        callback(std::move(rc));
        return Status::OK();
    }
    ObjectLocation location;
    std::shared_ptr<ActiveSpillFile> file;
    std::shared_ptr<SpillReadLease> lease;
    RETURN_IF_NOT_OK(PinReadFile(objectKey, lock, location, file, lease, allowInlineRead));
    const uint64_t alignment = asyncOptions_.directAlignment;
    RETURN_IF_NOT_OK(ValidateSpillReadRange(location, size, offset, alignment));
    const uint64_t readOffset = location.offset + offset;
    uint64_t begin = readOffset;
    uint64_t snapshotSize = size;
    if (file->IsDirectRead()) {
        RETURN_IF_NOT_OK(AlignedSpillRange(readOffset, size, alignment, begin, snapshotSize));
    } else {
        CHECK_FAIL_RETURN_STATUS(allowInlineRead, K_NOT_SUPPORTED, "Spill file requires synchronous I/O");
        auto rc = file->Read(buffer, size, readOffset);
        callback(CopyVerifiedReadSnapshot(location, *file, static_cast<const uint8_t *>(buffer), buffer, size, offset,
                                          std::move(rc), corruptLocation));
        return Status::OK();
    }
    std::shared_ptr<uint8_t> snapshot;
    const auto admission = allowInlineRead ? SpillReadAdmission::WAIT : SpillReadAdmission::TRY;
    RETURN_IF_NOT_OK(AllocateReadSnapshot(snapshotSize, snapshot, admission));
    INJECT_POINT_NO_RETURN("SpillFileManager.LoadFromDiskAsync.beforeSubmit");
    SpillIoBuffer ioBuffer{ snapshot, file, location.record };
    auto finish = [this, file, location = std::move(location), lease, snapshot, readOffset, begin, buffer,
                   size, offset, corruptLocation, callback = std::move(callback)](Status result) mutable {
        const auto *data = snapshot.get() + (readOffset - begin);
        callback(CopyVerifiedReadSnapshot(location, *file, data, buffer, size, offset, std::move(result),
                                          corruptLocation));
    };
    return file->ReadAlignedAsync(std::move(ioBuffer), snapshotSize, begin, std::move(finish), allowInlineRead);
}

Status SpillFileManager::AllocateReadSnapshot(uint64_t size, std::shared_ptr<uint8_t> &snapshot,
                                               SpillReadAdmission admission)
{
    CHECK_FAIL_RETURN_STATUS(size <= asyncOptions_.bouncePoolBytes, K_OUT_OF_MEMORY,
                             "Spill read snapshot exceeds buffer budget");
    return readSnapshots_.Allocate(size, asyncOptions_.directAlignment, asyncOptions_.bouncePoolBytes, snapshot,
                                   admission);
}

void SpillFileManager::DiagnoseChecksumFailure(const ObjectLocation &location, const ActiveSpillFile &file) noexcept
{
    constexpr uint64_t maxDiagnosticBytes = 1024 * 1024;
    if (!file.IsDirectRead() || location.physicalSize == 0 || location.physicalSize > maxDiagnosticBytes
        || checksumDiagnosticReported_.exchange(true, std::memory_order_relaxed)) {
        return;
    }
    void *raw = nullptr;
    if (AllocateAlignedSpillMemory(DEFAULT_SPILL_DIRECT_ALIGNMENT, location.physicalSize, raw).IsError()) {
        return;
    }
    std::unique_ptr<void, decltype(&free)> snapshot(raw, free);
    struct stat identity {};
    if (fstat(file.GetReadFd(), &identity) != 0) {
        return;
    }
    ssize_t count;
    do {
        count = pread(file.GetReadFd(), raw, location.physicalSize, location.physicalOffset);
    } while (count < 0 && errno == EINTR);
    const auto displacement = location.offset - location.physicalOffset;
    if (count != static_cast<ssize_t>(location.physicalSize) || displacement > location.physicalSize
        || location.logicalLength > location.physicalSize - displacement) {
        return;
    }
    const auto actual = ComputeSpillChecksum(static_cast<uint8_t *>(raw) + displacement, location.logicalLength);
    // The worker logger allocates. Keep this one-shot diagnostic safe while delivering the original error.
    (void)std::fprintf(stderr,
                       "[SpillIntegrity] manager=%u device=%ju inode=%ju file_id=%ju version=%ju offset=%ju "
                       "expected=%u reread_checksum=%u\n",
                       id_, static_cast<uintmax_t>(identity.st_dev), static_cast<uintmax_t>(identity.st_ino),
                       static_cast<uintmax_t>(location.fileId), static_cast<uintmax_t>(location.objectVersion),
                       static_cast<uintmax_t>(location.physicalOffset), location.checksum, actual);
}

Status SpillFileManager::LoadFromDisk(const std::string &objectKey, std::vector<RpcMessage> &messages, size_t size,
                                      size_t offset, ObjectLocation *corruptLocation)
{
    PerfPoint point(PerfKey::WORKER_SPILL_GET_TO_MESSAGE);
    std::vector<RpcMessage> objectMessages;
    auto readBufferFunc = [&objectKey, &objectMessages, size, offset](SpillBuffer &spillBuffer) {
        return spillBuffer.CopyTo(objectKey, objectMessages, size, offset);
    };
    auto readFileFunc = [&objectKey, &objectMessages, size, offset](std::shared_ptr<ActiveSpillFile> &file,
                                                                    const ObjectLocation &loc) {
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(SIZE_MAX - size >= offset, K_RUNTIME_ERROR,
                                             FormatString("size: %zu + offset: %zu > SIZE_MAX", size, offset));
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
            size + offset <= loc.size && size > 0, K_RUNTIME_ERROR,
            FormatString("Invalid size: %zu, offset: %zu, objectSize: %zu", size, offset, loc.size));
        return file->ReadToRpcMessage(TenantAuthManager::ExtractTenantId(objectKey), size, loc.offset + offset,
                                      objectMessages, loc.record);
    };
    auto verifyChecksumFunc = [&objectMessages, offset, size](const ObjectLocation &location) {
        if (offset != 0 || size != location.logicalLength) {
            return Status::OK();
        }
        MurmurHash3Stream32 checksum;
        for (const auto &message : objectMessages) {
            checksum.Update(static_cast<const uint8_t *>(message.Data()), message.Size());
        }
        return VerifySpillChecksum(location.checksum, checksum);
    };
    RETURN_IF_NOT_OK(
        LoadFromDiskImpl(objectKey, size, readBufferFunc, readFileFunc, verifyChecksumFunc, corruptLocation));
    if (messages.empty()) {
        messages.swap(objectMessages);
    } else {
        messages.insert(messages.end(), std::make_move_iterator(objectMessages.begin()),
                        std::make_move_iterator(objectMessages.end()));
    }
    return Status::OK();
}

Status SpillFileManager::DeleteFromDisk(const std::string &objectKey, uint64_t &decSize, bool isEviction)
{
    PerfPoint point(PerfKey::WORKER_SPILL_DELETE);
    Timer timer;
    std::lock_guard<SharedMutex> fileLock(fileInfoMutex_);
    auto waitElapsed = timer.ElapsedMilliSecond();
    GetWorkerTimeCost().Append("Delete From Disk Get lock", timer.ElapsedMilliSecond());
    // Delete from SpillBuffer.
    if (buffer_.Exist(objectKey, decSize)) {
        if (buffer_.UniqObject(objectKey)) {
            buffer_.Reset();
        } else {
            buffer_.Remove(objectKey);
        }
        return Status::OK();
    }

    // Delete object location info.
    auto location = objLocations_.find(objectKey);
    if (location == objLocations_.end()) {
        // A failed checksum may have already invalidated and accounted for this record.
        decSize = 0;
        return Status::OK();
    }
    const auto loc = location->second;
    if (loc.checksumFailed) {
        objLocations_.erase(location);
        decSize = 0;
        return Status::OK();
    }
    const auto &filename = loc.path;
    VLOG(1) << FormatString("Id: %d, Delete object [%s], path: %s, offset: %ld, size: %ld, wait lock: %fms", id_,
                            objectKey, filename, loc.offset, loc.size, waitElapsed);
    decSize = loc.size;

    auto tenantId = TenantAuthManager::ExtractTenantId(objectKey);
    std::replace(tenantId.begin(), tenantId.end(), '/', '_');
    CHECK_FAIL_RETURN_STATUS(tenant2FileInfo_.count(tenantId) > 0, StatusCode::K_NOT_FOUND,
                             FormatString("Cannot find tenant %s in the tenantInfoMap", tenantId));
    auto &fileInfoMap = tenant2FileInfo_[tenantId];
    CHECK_FAIL_RETURN_STATUS(fileInfoMap.count(filename) > 0, StatusCode::K_NOT_FOUND,
                             FormatString("Cannot find the file %s in the fileInfoMap", filename));
    auto &fileInfo = fileInfoMap[filename];
    CHECK_FAIL_RETURN_STATUS(fileInfo.objectKeys.erase(objectKey) == 1, StatusCode::K_RUNTIME_ERROR,
                             FormatString("Failed to erase object %s from fileInfoMap", objectKey));
    (void)objLocations_.erase(location);
    const uint64_t physicalSize = loc.physicalSize == 0 ? loc.size : loc.physicalSize;
    fileInfo.AddHole(physicalSize);
    DeleteLargeObj(objectKey, loc, fileInfoMap);

    // Count physical SSD eviction only when the deletion is eviction-triggered.
    if (isEviction) {
        spillIoCounters_.spillEvictCount.fetch_add(1, std::memory_order_relaxed);
        spillIoCounters_.spillEvictBytes.fetch_add(decSize, std::memory_order_relaxed);
    }
    return Status::OK();
}

void SpillFileManager::DeleteLargeObj(const std::string &objectKey, const ObjectLocation &loc,
                                      std::unordered_map<std::string, FileInfo> &fileInfoMap)
{
    auto &fileInfo = fileInfoMap[loc.path];
    const bool asyncFile = fileInfo.spillFileType == SpillFileType::DIRECT_OBJ_FILE
                           || fileInfo.spillFileType == SpillFileType::ASYNC_BUFFERED_OBJ_FILE;
    if (loc.record != nullptr || fileInfo.deferredReclaimBytes != 0) {
        std::lock_guard<SharedMutex> queueLock(fallocateQueueMutex_);
        fallocateQueue_.emplace_back(objectKey, loc);
        return;
    }
    if (loc.size >= LARGE_OBJ_SIZE_THRESHOLD || asyncFile) {
        if (fileInfo.objectKeys.empty() && fileInfo.full) {
            LOG(INFO) << FormatString("Delete empty spill file %s immediately", loc.path);
            if (fileInfo.file != nullptr) {
                fileInfo.file = nullptr;
            }
            Status rc = DeleteFile(loc.path);
            if (rc.IsError()) {
                LOG_IF_ERROR(rc, "failed to delete file");
                std::lock_guard<SharedMutex> queueLock(fallocateQueueMutex_);
                fallocateQueue_.emplace_back(objectKey, loc);
                return;
            }
            (void)fileInfoMap.erase(loc.path);
            ReclaimDiskBytes(loc);
        } else {
            std::lock_guard<SharedMutex> queueLock(fallocateQueueMutex_);
            fallocateQueue_.emplace_back(objectKey, loc);
        }
    }
}

Status SpillFileManager::FallocateInplace(const ObjectLocation &loc)
{
    int tmpFd;
    Status rc = RetryFileOperation(MAX_OPEN_RETRY, BACKOFF_TIME_MS, [&loc, &tmpFd]() {
        return OpenFile(loc.path, O_RDWR, SPILL_FILE_MODE, &tmpFd);
    });
    if (rc.IsError()) {
        LOG(ERROR) << FormatString("[ProcessFallocateQueue] Failed to open file %s with error:%d", loc.path, errno);
        return rc;
    }
    const uint64_t physicalOffset = loc.physicalSize == 0 ? loc.offset : loc.physicalOffset;
    const uint64_t physicalSize = loc.physicalSize == 0 ? loc.size : loc.physicalSize;
    int injectedError = 0;
    INJECT_POINT_NO_RETURN("worker.Spill.PunchHoleErrno", [&](int error) { injectedError = error; });
    int ret = injectedError == 0 ? fallocate(tmpFd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, physicalOffset,
                                             physicalSize) : -1;
    if (ret != 0) {
        const int error = injectedError == 0 ? errno : injectedError;
        LOG_IF_ERROR(CloseSpillFd(tmpFd), "Close spill file");
        RETURN_STATUS(error == EOPNOTSUPP || error == ENOSYS ? K_NOT_SUPPORTED : K_IO_ERROR,
                      FormatString("Punch spill extent failed: %s", StrErr(error)));
    }
    return CloseSpillFd(tmpFd);
}

void SpillFileManager::ProcessFallocateQueue()
{
    std::vector<std::pair<std::string, ObjectLocation>> fallocateQueueCopy;
    std::shared_ptr<AsyncWriteRequest> aborted;
    {
        std::lock_guard<SharedMutex> lock(fallocateQueueMutex_);
        fallocateQueueCopy.swap(fallocateQueue_);
        aborted.swap(abortedRequests_);
    }
    while (aborted != nullptr) {
        auto next = std::move(aborted->nextAborted);
        ProcessFallocateOneTask(aborted->objectKey, aborted->location);
        aborted = std::move(next);
    }
    for (const auto &objectLocationIter : fallocateQueueCopy) {
        const auto &objectKey = objectLocationIter.first;
        const auto &loc = objectLocationIter.second;
        VLOG(1) << "Process Fallocate task" << ", objectKey: " << objectKey << ", path: " << loc.path
                << ", offset: " << loc.offset << ", size: " << loc.size;
        ProcessFallocateOneTask(objectKey, loc);
    }
}

void SpillFileManager::ProcessFallocateOneTask(const std::string &objectKey, const ObjectLocation &loc)
{
    if (loc.record != nullptr) {
        if (loc.record->reclaimed.load(std::memory_order_acquire)) {
            return;
        }
        if (loc.record->readers.load(std::memory_order_acquire) != 0) {
            std::lock_guard<SharedMutex> lock(fallocateQueueMutex_);
            fallocateQueue_.emplace_back(objectKey, loc);
            return;
        }
    }
    auto tenantId = TenantAuthManager::ExtractTenantId(objectKey);
    std::replace(tenantId.begin(), tenantId.end(), '/', '_');
    {
        std::lock_guard<SharedMutex> lock(fileInfoMutex_);
        auto &fileInfoMap = tenant2FileInfo_[tenantId];
        auto iter = fileInfoMap.find(loc.path);
        if (iter == fileInfoMap.end()) {
            VLOG(1) << "file has been deleted, skip it.";
            ReclaimDiskBytes(loc);
            return;
        }
        auto &fileInfo = iter->second;
        // only delete large object file here, small object file will be deleted by CompactFile
        const bool independentlyReclaimable = fileInfo.spillFileType == SpillFileType::LARGE_OBJ_FILE
                                              || fileInfo.spillFileType == SpillFileType::DIRECT_OBJ_FILE
                                              || fileInfo.spillFileType == SpillFileType::ASYNC_BUFFERED_OBJ_FILE;
        if (dedicatedLargeFiles_ && independentlyReclaimable) {
            SealSpillFile(tenantId, fileInfo);
        }
        if (fileInfo.objectKeys.empty() && fileInfo.full && independentlyReclaimable
            && fileInfo.asyncReservations == 0 && fileInfo.asyncPending == 0) {
            RemoveEmptySpillFile(objectKey, loc, fileInfo, fileInfoMap);
            return;
        }
        if (dedicatedLargeFiles_ && independentlyReclaimable) {
            if (fileInfo.objectKeys.empty()) {
                std::lock_guard<SharedMutex> queueLock(fallocateQueueMutex_);
                fallocateQueue_.emplace_back(objectKey, loc);
                return;
            }
            fileInfo.deferredReclaimBytes += TakeReclaimableBytes(loc);
            return;
        }
    }
    PunchRetiredExtent(tenantId, objectKey, loc);
}

void SpillFileManager::RemoveEmptySpillFile(const std::string &objectKey, const ObjectLocation &loc, FileInfo &fileInfo,
                                            std::unordered_map<std::string, FileInfo> &fileInfoMap)
{
    if (fileInfo.file != nullptr) {
        fileInfo.file = nullptr;
    }
    Status rc = DeleteFile(loc.path);
    if (rc.IsError()) {
        LOG_IF_ERROR(rc, "[ProcessFallocateQueue] failed to delete file");
        std::lock_guard<SharedMutex> queueLock(fallocateQueueMutex_);
        fallocateQueue_.emplace_back(objectKey, loc);
        return;
    }
    LOG(INFO) << FormatString("Spill file %s has been removed as all objs expired.", loc.path);
    const auto deferredBytes = fileInfo.deferredReclaimBytes;
    if (fileInfoMap.erase(loc.path) != 1) {
        LOG(ERROR) << "[ProcessFallocateQueue] failed to erase file from fileInfoMap: " << loc.path;
    }
    ReclaimDiskBytes(loc, deferredBytes);
}

void SpillFileManager::PunchRetiredExtent(const std::string &tenantId, const std::string &objectKey,
                                          const ObjectLocation &loc)
{
    Status rc = FallocateInplace(loc);
    LOG_IF_ERROR(rc, FormatString("FallocateInplace failed, objectKey: %s", objectKey));
    if (rc.IsOk()) {
        if (loc.record != nullptr) {
            std::lock_guard<SharedMutex> lock(fileInfoMutex_);
            tenant2FileInfo_.at(tenantId).at(loc.path).punchedBytes += loc.physicalSize;
        }
        ReclaimDiskBytes(loc);
    } else {
        if (rc.GetCode() == K_NOT_SUPPORTED) {
            std::lock_guard<SharedMutex> lock(fileInfoMutex_);
            dedicatedLargeFiles_ = true;
            FileInfo *info = nullptr;
            if (GetFileInfoPtr(objectKey, loc.path, info).IsOk()) {
                SealSpillFile(tenantId, *info);
            }
        }
        std::lock_guard<SharedMutex> lock(fallocateQueueMutex_);
        fallocateQueue_.emplace_back(objectKey, loc);
    }
}

void SpillFileManager::RetryRetiredFiles()
{
    for (auto iter = retiredFiles_.begin(); iter != retiredFiles_.end();) {
        if (!iter->file.expired()) {
            ++iter;
            continue;
        }
        int error = 0;
        INJECT_POINT_NO_RETURN("worker.Spill.UnlinkRetiredFile", [&error](int value) { error = value; });
        if (error == 0 && unlink(iter->path.c_str()) != 0) {
            error = errno;
        }
        if (error != 0 && error != ENOENT) {
            LOG_EVERY_N(WARNING, 10) << "Retry spill file removal: " << StrErr(error);
            ++iter;
            continue;
        }
        ReclaimDiskBytes(iter->bytes);
        iter = retiredFiles_.erase(iter);
    }
}

Status SpillFileManager::CompactFiles(float holeSizeRatioThreshold)
{
    RetryRetiredFiles();
    ProcessFallocateQueue();
    std::vector<HoleFileInfo> holeFileArray;
    GetHoleFiles(holeSizeRatioThreshold, holeFileArray);
    throttle_.Reset();
    for (auto &iter : holeFileArray) {
        const std::string &tenantId = iter.tenantId;
        const std::string &oldSpillFilename = iter.spillFilename;
        FileInfo &fileinfo = *(iter.fileinfo);
        {
            std::lock_guard<SharedMutex> lock(fileInfoMutex_);
            if (fileinfo.objectKeys.empty() && fileinfo.holesSize == fileinfo.size) {
                retiredFiles_.push_back({ oldSpillFilename, fileinfo.size - fileinfo.punchedBytes, fileinfo.file });
                tenant2FileInfo_.at(tenantId).erase(oldSpillFilename);
                continue;
            }
        }
        Status rc = CompactFile(tenantId, oldSpillFilename, fileinfo);
        if (rc.IsError()) {
            RetryRetiredFiles();
            return rc;
        }
    }
    RetryRetiredFiles();
    return Status::OK();
}

void SpillFileManager::GetHoleFiles(float holeSizeRatioThreshold, std::vector<HoleFileInfo> &holeFileArray)
{
    std::shared_lock<SharedMutex> l(fileInfoMutex_);
    for (auto &tenantInfo : tenant2FileInfo_) {
        for (auto &[path, info] : tenantInfo.second) {
            if (!info.full) {
                continue;
            }
            if (info.spillFileType != SpillFileType::SMALL_OBJ_FILE) {
                const bool unusedStandby = info.spillFileType == SpillFileType::DIRECT_OBJ_FILE && info.size == 0;
                if ((unusedStandby || info.punchedBytes != 0) && info.punchedBytes == info.size
                    && info.objectKeys.empty() && info.asyncReservations == 0 && info.asyncPending == 0) {
                    holeFileArray.emplace_back(HoleFileInfo{ 1.0f, tenantInfo.first, path, &info });
                }
                continue;
            }
            if (info.size == 0) {
                LOG(WARNING) << FormatString("[Compact] File %s is empty.", path);
                continue;
            }
            const float holeSizeRatio = static_cast<float>(info.holesSize) / static_cast<float>(info.size);
            VLOG(1) << FormatString("[Compact] File %s hole ratio %d, threshold %d.", path, holeSizeRatio,
                                    holeSizeRatioThreshold);
            if (holeSizeRatio > holeSizeRatioThreshold) {
                holeFileArray.emplace_back(HoleFileInfo{ holeSizeRatio, tenantInfo.first, path, &info });
            }
        }
    }
    std::sort(holeFileArray.begin(), holeFileArray.end(),
              [](HoleFileInfo &a, HoleFileInfo &b) { return a.holeSizeRatio > b.holeSizeRatio; });
}

Status SpillFileManager::CompactFile(const std::string &tenantId, const std::string &oldSpillFilename,
                                     FileInfo &fileinfo)
{
    LOG(INFO) << FormatString("[Compact] start to Compact file %s, holesSize:%d, size:%d.", oldSpillFilename,
                              fileinfo.holesSize, fileinfo.size);
    std::string newFilePath;
    int newFd = -1;
    auto dir = spillDirs_[fileinfo.directoryId] + "/" + tenantId;
    RETURN_IF_NOT_OK(CreateSpillFile(dir, fileinfo.spillFileType, newFilePath, &newFd));
    FileInfo newFileInfo = { .file = std::make_shared<ActiveSpillFile>(newFd),
                             .size = 0,
                             .holesSize = 0,
                             .directoryId = fileinfo.directoryId,
                             .full = false,
                             .spillFileType = fileinfo.spillFileType,
                             .path = newFilePath };
    // copy objects
    std::unordered_map<std::string, ObjectLocation> newObjectLocationsMap;
    Status rc = CopyObjects(fileinfo, newFilePath, newFileInfo, newObjectLocationsMap);
    if (rc.IsError()) {
        LOG(ERROR) << "[Compact] failed to CopyObjects: " << rc.ToString();
        retiredFiles_.push_back({ newFilePath, newFileInfo.size, newFileInfo.file });
        return rc;
    }
    // update objects meta info, delete old spill file and the map fileInfo
    uint64_t usedSize = 0;
    std::lock_guard<SharedMutex> lock(fileInfoMutex_);
    auto &fileInfoMap = tenant2FileInfo_[tenantId];
    fileInfoMap[newFilePath] = newFileInfo;
    for (const auto &objectKey : fileinfo.objectKeys) {
        auto &loc = newObjectLocationsMap[objectKey];
        UpdateSpillInfo(tenantId, objectKey, loc);
        usedSize += loc.size;
        VLOG(1) << "[Compact] update object meta: " << objectKey;
    }
    FileInfo &newFileinfo = fileInfoMap[newFilePath];
    newFileinfo.holesSize = newFileinfo.size - usedSize;
    LOG(INFO) << FormatString("[Compact] update %d objects meta info, newFile holesize:%d", fileinfo.objectKeys.size(),
                              newFileinfo.holesSize);
    retiredFiles_.push_back({ oldSpillFilename, fileinfo.size, fileinfo.file });
    CHECK_FAIL_RETURN_STATUS(fileInfoMap.erase(oldSpillFilename) == 1, K_RUNTIME_ERROR,
                             FormatString("[Compact] Fail to erase file from fileInfoMap %s", oldSpillFilename));
    LOG(INFO) << FormatString("[Compact] old fileInfo remove from map, Compact file success %s -> %s.",
                              oldSpillFilename, newFilePath);
    return Status::OK();
}

Status SpillFileManager::CopyObjects(const FileInfo &fileinfo, const std::string &newFilePath, FileInfo &newFileinfo,
                                     std::unordered_map<std::string, ObjectLocation> &newObjectLocationsMap)
{
    // copy objects from old spill file to new file
    ObjectLocation oldLoc;
    std::unordered_map<std::string, ObjectLocation> oldObjectLocationsMap;
    {
        // copy old spill file obj meta info
        std::shared_lock<SharedMutex> lock(fileInfoMutex_);
        for (auto &objectKey : fileinfo.objectKeys) {
            RETURN_IF_NOT_OK(GetObjectFileLocation(objectKey, oldLoc));
            oldObjectLocationsMap[objectKey] = oldLoc;
        }
    }
    int tmpOldFileFd;
    RETURN_IF_NOT_OK(RetryFileOperation(MAX_OPEN_RETRY, BACKOFF_TIME_MS, [&fileinfo, &tmpOldFileFd]() {
        return OpenFile(fileinfo.path, O_RDWR | O_CREAT, SPILL_FILE_MODE, &tmpOldFileFd);
    }));
    Raii raii([&tmpOldFileFd]() { LOG_IF_ERROR(CloseSpillFd(tmpOldFileFd), "Close spill file"); });
    // copy objects
    ObjectLocation newLocation;
    auto compactionBuffer = std::make_unique<uint8_t[]>(LARGE_OBJ_SIZE_THRESHOLD);
    for (auto &objectLocation : oldObjectLocationsMap) {
        const auto &objectKey = objectLocation.first;
        oldLoc = objectLocation.second;
        RETURN_IF_NOT_OK(ReadFile(tmpOldFileFd, compactionBuffer.get(), oldLoc.size, oldLoc.offset));
        newLocation.directoryId = newFileinfo.directoryId;
        newLocation.path = newFilePath;
        newLocation.size = oldLoc.size;
        newLocation.offset = newFileinfo.size;
        newObjectLocationsMap[objectKey] = newLocation;
        newFileinfo.size += oldLoc.size;
        // Compaction needs temporary space even at the limit. Foreground admission must see those extents.
        spillBytesInUse.fetch_add(oldLoc.size, std::memory_order_relaxed);
        totalSpillFileDiskSize.fetch_add(oldLoc.size, std::memory_order_relaxed);
        RETURN_IF_NOT_OK(newFileinfo.file->Write(compactionBuffer.get(), newLocation.size, newLocation.offset));
        VLOG(1) << "[Compact] copy object: " << objectKey << ", path: " << newLocation.path
                << ", offset: " << newLocation.offset << ", size: " << newLocation.size;
        throttle_.LimitIORate(newLocation.size);
    }
    RETURN_IF_NOT_OK(newFileinfo.file->Sync());
    LOG(INFO) << FormatString("[Compact] copy %d objects from %s to new file %s success.", oldObjectLocationsMap.size(),
                              fileinfo.path, newFileinfo.path);
    return Status::OK();
}

bool SpillFileManager::IsCorrupt(const std::string &objectKey, uint64_t version)
{
    std::shared_lock<SharedMutex> lock(fileInfoMutex_);
    auto it = objLocations_.find(objectKey);
    return it != objLocations_.end() && it->second.checksumFailed && it->second.objectVersion == version;
}

bool SpillFileManager::HasSynchronousRecord(const std::string &objectKey)
{
    std::shared_lock<SharedMutex> lock(fileInfoMutex_);
    uint64_t size = 0;
    if (buffer_.Exist(objectKey, size)) {
        return true;
    }
    auto it = objLocations_.find(objectKey);
    return it != objLocations_.end() && !it->second.checksumFailed && it->second.record == nullptr;
}

bool SpillFileManager::ClearCorruptLocation(const std::string &objectKey, uint64_t version)
{
    std::lock_guard<SharedMutex> lock(fileInfoMutex_);
    auto it = objLocations_.find(objectKey);
    if (it == objLocations_.end() || !it->second.checksumFailed || it->second.objectVersion != version) {
        return false;
    }
    objLocations_.erase(it);
    return true;
}

std::string SpillFileManager::GetObjectLocation(const std::string &objectKey)
{
    std::shared_lock<SharedMutex> lock(fileInfoMutex_);
    uint64_t size = 0;
    if (buffer_.Exist(objectKey, size)) {
        return SPILL_BUFFER;
    }
    ObjectLocation loc;
    Status rc = GetObjectFileLocation(objectKey, loc);
    if (rc.IsError()) {
        return "";
    }
    return loc.path;
}

void SpillFileManager::DisableReadAheadIfNeed(int fd)
{
    if (!FLAGS_spill_enable_readahead) {
        int ret = posix_fadvise(fd, 0, 0, MADV_RANDOM);
        if (ret != 0) {
            // Ignore and write log.
            LOG(WARNING) << "posix_fadvise MADV_RANDOM failed: " << StrErr(errno);
        }
    }
}

WorkerOcSpill *WorkerOcSpill::Instance()
{
    static WorkerOcSpill instance;
    return &instance;
}

WorkerOcSpill::~WorkerOcSpill()
{
    LOG(INFO) << "WorkerOcSpill exit";
    stopCompaction_ = true;
    waitPost_.Set();
    if (spillCompactionThread_.joinable()) {
        spillCompactionThread_.join();
    }
    ShutdownAsync();
}

Status WorkerOcSpill::PrepareSpillDirectories(const std::vector<std::string> &configuredDirectories,
                                              std::vector<std::string> &realSpillDirectories)
{
    realSpillDirectories.reserve(configuredDirectories.size());
    initial95SpillFreeSpace_ = 0;
    freeSpaceInRealTime_ = 0;
    for (const auto &directory : configuredDirectories) {
        const std::string realSpillDirectory = directory + SPILL_PATH_PREFIX;
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(RemoveAll(realSpillDirectory), "[Spill] RemoveAll failed");
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(CreateDir(realSpillDirectory, true, PERMISSION),
                                         "create spill directory failed");
        realSpillDirectories.emplace_back(realSpillDirectory);
    }
    uint64_t freeBytes = 0;
    RETURN_IF_NOT_OK(GetUniqueSpillFreeSpace(configuredDirectories, freeBytes));
    freeSpaceInRealTime_ = freeBytes;
    constexpr uint64_t percentBase = 100;
    constexpr uint64_t automaticLimitPercent = 95;
    initial95SpillFreeSpace_ = freeBytes / percentBase * automaticLimitPercent;
    LOG(INFO) << FormatString("[Spill] spill_size_limit automatically set to %llu bytes.", initial95SpillFreeSpace_);
    return Status::OK();
}

Status WorkerOcSpill::Init()
{
    std::lock_guard<std::mutex> lock(initMutex_);
    if (initialized_) {
        VLOG(1) << "WorkerOcSpill has already been initialized, reuse the process-wide instance.";
        return Status::OK();
    }
    auto configuredDirectories = ParseGFlagDirectories();
    std::vector<std::string> realSpillDirectories;
    RETURN_IF_NOT_OK(PrepareSpillDirectories(configuredDirectories, realSpillDirectories));
    SpillIoOptions asyncOptions;
    asyncOptions.mode = FLAGS_spill_io_mode == "direct_io_uring" ? SpillIoMode::DIRECT_IO_URING : SpillIoMode::BUFFERED;
    asyncOptions.queueDepth = SPILL_IO_ENGINE_DEFAULTS.queueDepth;
    asyncOptions.queueCapacity = SPILL_IO_ENGINE_DEFAULTS.queueCapacity;
    const uint32_t engineNum = realSpillDirectories.empty() ? 0 : SPILL_IO_ENGINE_COUNT;
    for (uint32_t i = 0; i < engineNum; i++) {
        std::vector<std::string> engineDirectories;
        for (size_t dir = i % realSpillDirectories.size(); dir < realSpillDirectories.size(); dir += engineNum) {
            engineDirectories.emplace_back(realSpillDirectories[dir]);
        }
        auto tmpMgr = std::make_unique<SpillFileManager>(i, spillIoCounters_, asyncOptions, initial95SpillFreeSpace_);
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(tmpMgr->Init(engineDirectories),
                                         FormatString("Initialize SpillFileManager %u failed", i));
        fileMgr_.emplace_back(std::move(tmpMgr));
        for (const auto &engineDirectory : engineDirectories) {
            struct stat pathStat {};
            if (stat(engineDirectory.c_str(), &pathStat) != 0) {
                const int error = errno;
                LOG(WARNING) << FormatString("[SpillIoMapping] directory=%s engine=%u st_dev=unknown errno=%d: %s",
                                             engineDirectory, i, error, StrErr(error));
                continue;
            }
            LOG(INFO) << FormatString("[SpillIoMapping] directory=%s engine=%u st_dev=%llu active_files=%u",
                                      engineDirectory, i, static_cast<unsigned long long>(pathStat.st_dev),
                                      asyncOptions.activeFileNum);
        }
    }
    totalActiveSpilledSize_ = 0;
    stopCompaction_ = false;
    spillCompactionThread_ = Thread(&WorkerOcSpill::Compact, this);
    initialized_ = true;
    LOG(INFO) << "WorkerOcSpill init success, spill_directory_count: " << configuredDirectories.size()
              << ", spill_size_limit: " << GetSpillLimitSize() << ", prepare_threads: " << FLAGS_spill_thread_num
              << ", io_engines: " << engineNum;
    return Status::OK();
}

#ifdef WITH_TESTS
void WorkerOcSpill::ResetForTest()
{
    std::lock_guard<std::mutex> lock(initMutex_);
    if (initialized_) {
        stopCompaction_.store(true, std::memory_order_release);
        waitPost_.Set();
        if (spillCompactionThread_.joinable()) {
            spillCompactionThread_.join();
        }
        ShutdownAsync();
    }
    fileMgr_.clear();
    totalActiveSpilledSize_.store(0, std::memory_order_relaxed);
    totalSpillFileDiskSize.store(0, std::memory_order_relaxed);
    spillBytesInUse.store(0, std::memory_order_relaxed);
    initial95SpillFreeSpace_ = 0;
    freeSpaceInRealTime_ = 0;
    spillIoCounters_.spillInCount.store(0, std::memory_order_relaxed);
    spillIoCounters_.spillInBytes.store(0, std::memory_order_relaxed);
    spillIoCounters_.spillInFailCount.store(0, std::memory_order_relaxed);
    spillIoCounters_.spillOutCount.store(0, std::memory_order_relaxed);
    spillIoCounters_.spillOutBytes.store(0, std::memory_order_relaxed);
    spillIoCounters_.spillEvictCount.store(0, std::memory_order_relaxed);
    spillIoCounters_.spillEvictBytes.store(0, std::memory_order_relaxed);
    {
        std::lock_guard<std::mutex> statsLock(spillIoStatsMutex_);
        prevSnapshot_ = {};
        lastHourlyResetTimeMs_ = 0;
    }
    std::vector<EvictionList::Node> spillNodes;
    EvictionList::Node oldest;
    if (spillEvictionList_.GetAllObjectsInfo(spillNodes, oldest).IsOk()) {
        for (const auto &node : spillNodes) {
            (void)spillEvictionList_.Erase(node.objectKey);
        }
    }
    initialized_ = false;
}
#endif

void WorkerOcSpill::Compact()
{
    TraceGuard traceGuard = Trace::Instance().SetTraceUUID();
    LOG(INFO) << "[Compact] compact spill files thread start to run.";
    uint64_t compactIntervalMs = 10 * 1000;
    if (!IsEnabled()) {
        LOG(INFO) << "[Compact] spill is disabled, exit.";
        return;
    }
    uint64_t diskSpaceThreshold = GetSpillLimitSize() / 100u * 90u;
    LOG(INFO) << "[Compact] diskSpaceThreshold is: " << diskSpaceThreshold;
    while (!stopCompaction_) {
        // Flags_spill_size_limit may be dynamically modified during the while loop.
        auto diskSpaceThreshold = GetSpillLimitSize() / 100u * 90u;
        uint64_t freeBytes = 0;
        Status spaceRc = GetUniqueSpillFreeSpace(ParseGFlagDirectories(), freeBytes);
        if (spaceRc.IsOk()) {
            freeSpaceInRealTime_ = freeBytes;
        } else {
            LOG(WARNING) << "Refresh spill filesystem capacity failed: " << spaceRc.ToString();
        }
        LOG(INFO) << "[Spill] freeSpaceInRealTime: " << freeSpaceInRealTime_;
        waitPost_.WaitForAndClear(compactIntervalMs);
        for (uint32_t mgrIndex = 0; mgrIndex < fileMgr_.size() && !stopCompaction_; mgrIndex++) {
            Status rc = fileMgr_[mgrIndex]->CompactFiles(SpillFileManager::HOLE_SIZE_RATIO_THRESHOLD_50);
            LOG_IF_ERROR(rc, "failed to CompactFiles");
        }
        if (totalSpillFileDiskSize >= diskSpaceThreshold) {
            VLOG(1) << "[Compact] start to compact spill files as disk usage is:" << totalSpillFileDiskSize;
            for (uint32_t mgrIndex = 0; mgrIndex < fileMgr_.size() && !stopCompaction_; mgrIndex++) {
                Status rc = fileMgr_[mgrIndex]->CompactFiles(SpillFileManager::HOLE_SIZE_RATIO_THRESHOLD_30);
                LOG_IF_ERROR(rc, "failed to CompactFiles");
            }
        }
    }
    LOG(INFO) << "[Compact] compact spill files thread end.";
}

std::unique_lock<std::mutex> WorkerOcSpill::MutationShard::LockKey(const std::string &key)
{
    std::unique_lock<std::mutex> lock(mutex);
    cv.wait(lock, [&] { return writing.count(key) == 0; });
    return lock;
}

WorkerOcSpill::MutationShard &WorkerOcSpill::MutationShardFor(const std::string &key)
{
    return mutationShards_[std::hash<std::string>{}(key) % mutationShards_.size()];
}

Status WorkerOcSpill::Spill(const std::string &objectKey, const void *buffer, size_t size, bool evictable)
{
    std::vector<std::pair<const uint8_t *, uint64_t>> payloads{ { static_cast<const uint8_t *>(buffer), size } };
    return Spill(objectKey, payloads, evictable);
}

Status WorkerOcSpill::Spill(const std::string &objectKey,
                            const std::vector<std::pair<const uint8_t *, uint64_t>> &payloads, bool evictable)
{
    auto &shard = MutationShardFor(objectKey);
    auto lock = shard.LockKey(objectKey);
    bool registered = false;
    Raii releaseKey([&] {
        if (registered) {
            {
                std::lock_guard<std::mutex> guard(shard.mutex);
                shard.writing.erase(objectKey);
            }
            shard.cv.notify_all();
        }
    });
    shard.writing.insert(objectKey);
    registered = true;
    lock.unlock();
    uint64_t size = 0;
    for (const auto &payload : payloads) {
        size += payload.second;
    }

    if (IsSpaceFull(size)) {
        LOG(INFO) << FormatString("[ObjectKey %s] The spill space is full.", objectKey);
        spillIoCounters_.spillInFailCount.fetch_add(1, std::memory_order_relaxed);
        RETURN_STATUS(K_NO_SPACE, "No space when WorkerOcSpill::Spill");
    }
    size_t mgrIndex = GetMgrIndex(objectKey);
    VLOG(1) << FormatString("[ObjectKey %s] SpillFileManager: %d", objectKey, mgrIndex);
    RETURN_IF_NOT_OK(fileMgr_[mgrIndex]->Spill(objectKey, payloads, size));

    totalActiveSpilledSize_ += size;

    if (evictable) {
        spillEvictionList_.Add(objectKey, size >= SpillFileManager::LARGE_OBJ_SIZE_THRESHOLD ? Q2 : Q1);
    }
    return Status::OK();
}

Status WorkerOcSpill::SubmitAsync(const std::string &objectKey, const void *buffer, size_t size,
                                  SpillFileManager::AsyncWriteCallback callback, uint64_t objectVersion)
{
    CHECK_FAIL_RETURN_STATUS(!fileMgr_.empty(), K_NO_SPACE, "No spill directory configured");
    const size_t mgrIndex = GetMgrIndex(objectKey);
    VLOG(1) << FormatString("[SpillAsync] object=%s manager=%zu", objectKey, mgrIndex);
    auto rc = fileMgr_[mgrIndex]->SubmitAsync(objectKey, buffer, size, std::move(callback), objectVersion);
    if (rc.GetCode() == K_NO_SPACE) {
        spillIoCounters_.spillInFailCount.fetch_add(1, std::memory_order_relaxed);
    }
    return rc;
}

Status WorkerOcSpill::FinishAsync(const std::string &objectKey, const ObjectLocation &location, bool publish,
                                  bool evictable)
{
    auto mutationLock = MutationShardFor(objectKey).LockKey(objectKey);
    const size_t mgrIndex = location.engineId;
    CHECK_FAIL_RETURN_STATUS(mgrIndex < fileMgr_.size() && mgrIndex == GetMgrIndex(objectKey), K_RUNTIME_ERROR,
                             "Invalid spill IO engine in location");
    uint64_t replacedSize = 0;
    RETURN_IF_NOT_OK(fileMgr_[mgrIndex]->FinishAsync(objectKey, location, publish, &replacedSize));
    if (publish) {
        totalActiveSpilledSize_ += location.size;
        totalActiveSpilledSize_ -= replacedSize;
        if (evictable) {
            spillEvictionList_.Add(objectKey, location.size >= SpillFileManager::LARGE_OBJ_SIZE_THRESHOLD ? Q2 : Q1);
        }
    }
    return Status::OK();
}

void WorkerOcSpill::ShutdownAsync()
{
    for (auto &manager : fileMgr_) {
        manager->ShutdownAsync();
    }
}

Status WorkerOcSpill::Get(const std::string &objectKey, void *buffer, size_t size, size_t offset)
{
    size_t mgrIndex = GetMgrIndex(objectKey);
    ObjectLocation location;
    Status status = fileMgr_[mgrIndex]->LoadFromDisk(objectKey, buffer, size, offset, &location);
    if (!location.path.empty()) {
        InvalidateFailedRead(objectKey, mgrIndex, location);
    }
    if (status.IsOk() && spillEvictionList_.Exist(objectKey)) {
        spillEvictionList_.Add(objectKey, Q1);
    }
    return status;
}

void WorkerOcSpill::GetAsync(const std::string &objectKey, void *buffer, size_t size, size_t offset,
                             std::function<void(Status)> onReady)
{
    if (!onReady) {
        LOG(ERROR) << "Missing spill read completion";
        return;
    }
    auto completion = std::make_shared<SpillCompletion>(
        [start = std::chrono::steady_clock::now(), onReady = std::move(onReady)](Status rc) {
            if (rc.GetCode() != K_NOT_SUPPORTED) {
                const auto elapsed = std::chrono::steady_clock::now() - start;
                PerfPoint::RecordElapsed(PerfKey::WORKER_SPILL_GET,
                                         std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count());
            }
            onReady(std::move(rc));
        });
    if (fileMgr_.empty()) {
        completion->CompleteOnce(Status(K_NO_SPACE, "No spill directory configured"));
        return;
    }
    const size_t manager = GetMgrIndex(objectKey);
    auto location = std::make_shared<ObjectLocation>();
    auto finish = [this, objectKey, manager, completion, location](std::optional<Status> rc) {
        if (!location->path.empty()) {
            InvalidateFailedRead(objectKey, manager, *location);
        }
        if (rc && rc->IsOk() && spillEvictionList_.Exist(objectKey)) {
            spillEvictionList_.Add(objectKey, Q1);
        }
        completion->CompleteOnce(std::move(rc));
    };
    auto rc = fileMgr_[manager]->LoadFromDiskAsync(objectKey, buffer, size, offset, std::move(finish),
                                                   location.get(), false);
    if (rc.IsError()) {
        completion->CompleteOnce(std::move(rc));
    }
}

Status WorkerOcSpill::Get(const std::string &objectKey, std::vector<RpcMessage> &message, size_t size, size_t offset)
{
    size_t mgrIndex = GetMgrIndex(objectKey);
    ObjectLocation location;
    Status status = fileMgr_[mgrIndex]->LoadFromDisk(objectKey, message, size, offset, &location);
    if (!location.path.empty()) {
        InvalidateFailedRead(objectKey, mgrIndex, location);
    }
    if (status.IsOk() && spillEvictionList_.Exist(objectKey)) {
        spillEvictionList_.Add(objectKey, Q1);
    }
    return status;
}

Status WorkerOcSpill::Delete(const std::string &objectKey, bool isEviction)
{
    auto mutationLock = MutationShardFor(objectKey).LockKey(objectKey);
    return DeleteLocked(objectKey, isEviction);
}

Status WorkerOcSpill::RetireForReplacement(const std::string &objectKey, uint64_t version)
{
    RETURN_OK_IF_TRUE(fileMgr_.empty());
    auto mutationLock = MutationShardFor(objectKey).LockKey(objectKey);
    auto &manager = fileMgr_[GetMgrIndex(objectKey)];
    // Migration can write synchronously even with the async backend. Such records are keyed only by name.
    if (manager->HasSynchronousRecord(objectKey)) {
        return DeleteLocked(objectKey, false);
    }
    manager->ClearCorruptLocation(objectKey, version);
    return Status::OK();
}

Status WorkerOcSpill::DeleteLocked(const std::string &objectKey, bool isEviction)
{
    size_t mgrIndex = GetMgrIndex(objectKey);
    uint64_t decSize = 0;
    RETURN_IF_NOT_OK(fileMgr_[mgrIndex]->DeleteFromDisk(objectKey, decSize, isEviction));
    CHECK_FAIL_RETURN_STATUS(totalActiveSpilledSize_ >= decSize, K_RUNTIME_ERROR,
                             FormatString("Computation overflow: totalActiveSpilledSize_=%llu, decSize=%llu",
                                          totalActiveSpilledSize_.load(), decSize));
    totalActiveSpilledSize_ -= decSize;
    spillEvictionList_.Erase(objectKey);

    return Status::OK();
}

bool WorkerOcSpill::IsEnabled() const
{
    return !FLAGS_spill_directory.empty();
}

size_t WorkerOcSpill::GetMgrIndex(const std::string &objectKey)
{
    if (fileMgr_.empty()) {
        LOG(ERROR) << "No spill file manager has been initialized";
        return 0;
    }
    std::hash<std::string> hash;
    return hash(objectKey) % fileMgr_.size();
}

void WorkerOcSpill::InvalidateFailedRead(const std::string &objectKey, size_t mgrIndex, const ObjectLocation &location)
{
    auto mutationLock = MutationShardFor(objectKey).LockKey(objectKey);
    const uint64_t invalidatedSize = fileMgr_[mgrIndex]->InvalidateObjectLocation(objectKey, &location);
    if (invalidatedSize == 0) {
        return;
    }
    uint64_t current = totalActiveSpilledSize_.load(std::memory_order_relaxed);
    while (current >= invalidatedSize) {
        if (totalActiveSpilledSize_.compare_exchange_weak(current, current - invalidatedSize,
                                                          std::memory_order_relaxed)) {
            break;
        }
    }
    spillEvictionList_.Erase(objectKey);
}

bool WorkerOcSpill::IsCorrupt(const std::string &objectKey, uint64_t version)
{
    return !fileMgr_.empty() && fileMgr_[GetMgrIndex(objectKey)]->IsCorrupt(objectKey, version);
}

bool WorkerOcSpill::ClearCorruptLocation(const std::string &objectKey, uint64_t version)
{
    return !fileMgr_.empty() && fileMgr_[GetMgrIndex(objectKey)]->ClearCorruptLocation(objectKey, version);
}

std::string WorkerOcSpill::GetObjectLocation(const std::string &objectKey)
{
    size_t mgrIndex = GetMgrIndex(objectKey);
    return fileMgr_[mgrIndex]->GetObjectLocation(objectKey);
}

std::vector<std::string> WorkerOcSpill::ParseGFlagDirectories()
{
    if (FLAGS_spill_directory.empty()) {
        return {};
    }
    return Split(FLAGS_spill_directory, ",");
}

std::vector<std::string> WorkerOcSpill::GetSpilledFileName(const std::string &path)
{
    bool isDir;
    std::vector<std::string> files = {};
    if (!FileExist(path)) {
        return files;
    }
    DIR *dir = opendir(path.c_str());
    if (dir == nullptr) {
        LOG(ERROR) << "GetSpilledFileName open dir failed with " << path;
        return files;
    }
    Raii releaseDir([dir] { closedir(dir); });

    struct dirent *ent;
    std::string filePath;
    while ((ent = readdir(dir)) != nullptr) {
        if (!strcmp(ent->d_name, ".") || !strcmp(ent->d_name, "..")) {
            continue;
        }
        // full path of file
        filePath = path + "/" + ent->d_name;
        if (IsDirectory(filePath, isDir).IsOk() && isDir) {
            auto tmpFiles = GetSpilledFileName(filePath);
            files.insert(files.end(), tmpFiles.begin(), tmpFiles.end());
        }
        files.emplace_back(filePath);
    }
    return files;
}

uint64_t WorkerOcSpill::GetSpilledSize()
{
    return totalActiveSpilledSize_;
}

bool WorkerOcSpill::IsSpaceFull(size_t size)
{
    return IsSpaceExceed(1.0, size);
}

double WorkerOcSpill::LowWaterFactor() const
{
    return GetSpillLowWaterFactor();
}

double WorkerOcSpill::HighWaterFactor() const
{
    return GetSpillHighWaterFactor();
}

bool WorkerOcSpill::IsSpaceExceedLWM(size_t size)
{
    return IsSpaceExceed(LowWaterFactor(), size);
}

bool WorkerOcSpill::IsSpaceExceedHWM(size_t size)
{
    return IsSpaceExceed(HighWaterFactor(), size);
}

bool WorkerOcSpill::IsSpaceExceed(double ratio, size_t size, const std::atomic<size_t> *queued)
{
    auto spillSizeLimit = GetSpillLimitSize();
    const uint64_t used = spillBytesInUse.load(std::memory_order_relaxed);
    if (size > std::numeric_limits<uint64_t>::max() - used) {
        return true;
    }
    const size_t waiting = queued == nullptr ? 0 : queued->load();
    return waiting > std::numeric_limits<uint64_t>::max() - used - size
           || used + size + waiting >= spillSizeLimit * ratio;
}

bool WorkerOcSpill::IsActiveSpillSizeExceedLWM(size_t size)
{
    return IsActiveSpillSizeExceed(LowWaterFactor(), size);
}

bool WorkerOcSpill::IsActiveSpillSizeExceedHWM(size_t size)
{
    return IsActiveSpillSizeExceed(HighWaterFactor(), size);
}

bool WorkerOcSpill::IsActiveSpillSizeExceed(double ratio, size_t size)
{
    auto spillSizeLimit = GetSpillLimitSize();
    if (size > std::numeric_limits<size_t>::max() - totalActiveSpilledSize_) {
        return true;
    }
    return (totalActiveSpilledSize_ + size >= spillSizeLimit * ratio);
}

uint64_t WorkerOcSpill::GetRemainActiveSpillSize()
{
    return GetSpillLimitSize() - totalActiveSpilledSize_;
}

std::string WorkerOcSpill::GetSpillUsage()
{
    auto spillSizeLimit = GetSpillLimitSize();
    if (spillSizeLimit == 0) {
        return "0/0/0/0";
    }
    auto workerSpillHardDiskUsage = totalActiveSpilledSize_.load() / static_cast<float>(spillSizeLimit);
    return FormatString("%lu/%lu/%lu/%.3f", totalActiveSpilledSize_.load(), totalSpillFileDiskSize.load(),
                        spillSizeLimit, workerSpillHardDiskUsage);
}

std::string WorkerOcSpill::GetSpillIoStats()
{
    std::lock_guard<std::mutex> lock(spillIoStatsMutex_);

    // 1. Read current cumulative snapshot
    SpillIoSnapshot cur;
    cur.spillInCount = spillIoCounters_.spillInCount.load(std::memory_order_relaxed);
    cur.spillInBytes = spillIoCounters_.spillInBytes.load(std::memory_order_relaxed);
    cur.spillInFailCount = spillIoCounters_.spillInFailCount.load(std::memory_order_relaxed);
    cur.spillOutCount = spillIoCounters_.spillOutCount.load(std::memory_order_relaxed);
    cur.spillOutBytes = spillIoCounters_.spillOutBytes.load(std::memory_order_relaxed);
    cur.spillEvictCount = spillIoCounters_.spillEvictCount.load(std::memory_order_relaxed);
    cur.spillEvictBytes = spillIoCounters_.spillEvictBytes.load(std::memory_order_relaxed);

    // 2. Reset the rolling one-hour snapshot after one hour has elapsed, before computing the delta.
    constexpr uint64_t kOneHourMs = 3600UL * 1000;
    uint64_t nowMs = static_cast<uint64_t>(GetSteadyClockTimeStampMs());
    INJECT_POINT_NO_RETURN("worker.Spill.GetSpillIoStats.clockOffsetMs", [&nowMs](int64_t offsetMs) {
        if (offsetMs >= 0) {
            nowMs = SaturatingAdd(nowMs, static_cast<uint64_t>(offsetMs));
        }
    });
    if (lastHourlyResetTimeMs_ == 0 || (nowMs - lastHourlyResetTimeMs_) >= kOneHourMs) {
        prevSnapshot_ = cur;
        lastHourlyResetTimeMs_ = nowMs;
    }

    // 3. Compute rolling one-hour delta (hour-to-date within the rolling window)
    uint64_t dInCount = cur.spillInCount - prevSnapshot_.spillInCount;
    uint64_t dInBytes = cur.spillInBytes - prevSnapshot_.spillInBytes;
    uint64_t dInFail = cur.spillInFailCount - prevSnapshot_.spillInFailCount;
    uint64_t dOutCount = cur.spillOutCount - prevSnapshot_.spillOutCount;
    uint64_t dOutBytes = cur.spillOutBytes - prevSnapshot_.spillOutBytes;
    uint64_t dEvictCount = cur.spillEvictCount - prevSnapshot_.spillEvictCount;
    uint64_t dEvictBytes = cur.spillEvictBytes - prevSnapshot_.spillEvictBytes;

    // 4. Format: 7 cumulative / 7 current_hour
    return FormatString("%lu/%lu/%lu/%lu/%lu/%lu/%lu/%lu/%lu/%lu/%lu/%lu/%lu/%lu", cur.spillInCount, cur.spillInBytes,
                        cur.spillInFailCount, cur.spillOutCount, cur.spillOutBytes, cur.spillEvictCount,
                        cur.spillEvictBytes, dInCount, dInBytes, dInFail, dOutCount, dOutBytes, dEvictCount,
                        dEvictBytes);
}

bool WorkerOcSpill::HasAsyncReadBackend() const
{
    return std::any_of(fileMgr_.begin(), fileMgr_.end(), [](const auto &manager) {
        return manager->HasAsyncReadBackend();
    });
}

size_t WorkerOcSpill::GetAsyncRequestCapacity() const
{
    size_t capacity = 0;
    for (const auto &manager : fileMgr_) {
        capacity += manager->GetAsyncRequestCapacity();
    }
    return capacity;
}

uint64_t WorkerOcSpill::GetAsyncRequestByteCapacity() const
{
    uint64_t capacity = 0;
    for (const auto &manager : fileMgr_) {
        const auto managerCapacity = manager->GetAsyncRequestByteCapacity();
        capacity = managerCapacity > std::numeric_limits<uint64_t>::max() - capacity
                       ? std::numeric_limits<uint64_t>::max()
                       : capacity + managerCapacity;
    }
    return capacity;
}

SpillAsyncRuntimeSnapshot WorkerOcSpill::GetAsyncRuntimeSnapshot() const
{
    SpillAsyncRuntimeSnapshot aggregate;
    for (const auto &manager : fileMgr_) {
        const auto snapshot = manager->GetAsyncRuntimeSnapshot();
        aggregate.managerReservations += snapshot.managerReservations;
        aggregate.managerQueued += snapshot.managerQueued;
        aggregate.managerOutstandingBytes += snapshot.managerOutstandingBytes;
        aggregate.managerBounceBytes += snapshot.managerBounceBytes;
        aggregate.ioEngine.readOps += snapshot.ioEngine.readOps;
        aggregate.ioEngine.readAdmittedBytes += snapshot.ioEngine.readAdmittedBytes;
        aggregate.ioEngine.writeAdmittedBytes += snapshot.ioEngine.writeAdmittedBytes;
        aggregate.ioEngine.readCqeBytes += snapshot.ioEngine.readCqeBytes;
        aggregate.ioEngine.writeOps += snapshot.ioEngine.writeOps;
        aggregate.ioEngine.readCqes += snapshot.ioEngine.readCqes;
        aggregate.ioEngine.writeCqes += snapshot.ioEngine.writeCqes;
        aggregate.ioEngine.writeCqeBytes += snapshot.ioEngine.writeCqeBytes;
        aggregate.ioEngine.readErrors += snapshot.ioEngine.readErrors;
        aggregate.ioEngine.writeErrors += snapshot.ioEngine.writeErrors;
        aggregate.ioEngine.pendingRead += snapshot.ioEngine.pendingRead;
        aggregate.ioEngine.pendingWrite += snapshot.ioEngine.pendingWrite;
        aggregate.ioEngine.readInflight += snapshot.ioEngine.readInflight;
        aggregate.ioEngine.writeInflight += snapshot.ioEngine.writeInflight;
        aggregate.ioEngine.completionPending += snapshot.ioEngine.completionPending;
        aggregate.ioEngine.completionPendingBytes += snapshot.ioEngine.completionPendingBytes;
        aggregate.ioEngine.outstandingBytes += snapshot.ioEngine.outstandingBytes;
        aggregate.ioEngine.bounceBufferBytes += snapshot.ioEngine.bounceBufferBytes;
        aggregate.ioEngine.inflightAreaNs += snapshot.ioEngine.inflightAreaNs;
        aggregate.ioEngine.inflightObservedNs += snapshot.ioEngine.inflightObservedNs;
        aggregate.ioEngine.qdFullNs += snapshot.ioEngine.qdFullNs;
        aggregate.ioEngine.qdZeroNs += snapshot.ioEngine.qdZeroNs;
        aggregate.ioEngine.submittedInflight += snapshot.ioEngine.submittedInflight;
        aggregate.ioEngine.submittedAreaNs += snapshot.ioEngine.submittedAreaNs;
        aggregate.ioEngine.submittedFullNs += snapshot.ioEngine.submittedFullNs;
        aggregate.ioEngine.submittedZeroNs += snapshot.ioEngine.submittedZeroNs;
        aggregate.ioEngine.submittedReadBytes += snapshot.ioEngine.submittedReadBytes;
        aggregate.ioEngine.submittedWriteBytes += snapshot.ioEngine.submittedWriteBytes;
    }
    return aggregate;
}

uint64_t WorkerOcSpill::GetSpillLimitSize()
{
    return FLAGS_spill_size_limit == 0 ? initial95SpillFreeSpace_ : FLAGS_spill_size_limit;
}

Throttle::Throttle(uint64_t desiredRatePerSec, uint64_t checkIntervalMs)
    : desiredRatePerSec_(desiredRatePerSec), checkIntervalMs_(checkIntervalMs), totalBytes_(0)
{
    desiredRatePerMs_ = static_cast<float>(desiredRatePerSec_) / TIME_UNIT_CONVERSION;
}

void Throttle::LimitIORate(size_t dataSize)
{
    totalBytes_ += dataSize;
    uint64_t costTimeMs = static_cast<uint64_t>(timer_.ElapsedMilliSecond());
    if (costTimeMs < checkIntervalMs_) {
        return;
    }
    float currentRatePerSec = static_cast<float>(totalBytes_) * TIME_UNIT_CONVERSION / costTimeMs;
    VLOG(1) << FormatString("[Throttle] current rate:%f B/s, desired rate:%f B/s, cost:%d.", currentRatePerSec,
                            desiredRatePerSec_, costTimeMs);
    if (currentRatePerSec > desiredRatePerSec_) {
        if (desiredRatePerMs_ <= std::numeric_limits<float>::epsilon()) {
            LOG(INFO) << FormatString("[Throttle] desired rate(%f) is invalid.", desiredRatePerMs_);
        } else {
            int64_t sleepTime = static_cast<int64_t>(static_cast<float>(totalBytes_) / desiredRatePerMs_ - costTimeMs);
            if (sleepTime > 0) {
                LOG(INFO) << FormatString("[Throttle] sleep %d ms to Limit IO Rate.", sleepTime);
                std::this_thread::sleep_for(std::chrono::milliseconds(sleepTime));
            }
        }
    }
    totalBytes_ = 0;
    timer_.Reset();
}

void Throttle::Reset()
{
    totalBytes_ = 0;
    timer_.Reset();
}

Status Throttle::UpdateDesiredRatePerSec(uint64_t desiredRatePerSec)
{
    CHECK_FAIL_RETURN_STATUS(desiredRatePerSec > 0, K_INVALID, "desiredRatePerSec must be greater than 0");
    desiredRatePerSec_ = desiredRatePerSec;
    desiredRatePerMs_ = static_cast<float>(desiredRatePerSec_) / TIME_UNIT_CONVERSION;
    return Status::OK();
}

}  // namespace object_cache
}  // namespace datasystem
