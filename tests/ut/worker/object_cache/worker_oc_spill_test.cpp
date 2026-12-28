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
 * Description: Test SpillRequestHandler and SpillFileManager.
 */
#include "datasystem/worker/object_cache/spill/worker_oc_spill.h"

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <dirent.h>
#include <fcntl.h>
#include <functional>
#include <limits>
#include <limits.h>
#include <sstream>
#include <sys/eventfd.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <linux/io_uring.h>

#include "ut/bthread_test_helper.h"
#include "ut/common.h"
#include "datasystem/common/constants.h"
#include "datasystem/common/flags/flags.h"
#include "datasystem/common/iam/tenant_auth_manager.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/perf/perf_manager.h"
#include "datasystem/common/util/file_util.h"
#include "datasystem/common/util/random_data.h"
#include "datasystem/common/util/request_context.h"
#include "datasystem/common/util/thread_pool.h"
#include "datasystem/common/util/uuid_generator.h"
#include "datasystem/worker/object_cache/obj_cache_shm_unit.h"

DS_DECLARE_string(spill_directory);
DS_DECLARE_uint64(spill_size_limit);
DS_DECLARE_uint64(spill_file_open_limit);
DS_DECLARE_uint64(spill_file_max_size_mb);
DS_DECLARE_uint32(spill_thread_num);
DS_DECLARE_string(spill_io_mode);

using namespace datasystem::object_cache;

namespace datasystem {
namespace ut {
namespace {
constexpr auto READ_COMPLETION_TIMEOUT = std::chrono::seconds(5);

bool IoUringUnavailable()
{
    constexpr unsigned probeDepth = 16;
    io_uring_params params{};
    const int fd = static_cast<int>(syscall(__NR_io_uring_setup, probeDepth, &params));
    const int error = errno;
    if (fd < 0 && (error == ENOSYS || error == EOPNOTSUPP || error == EPERM || error == EACCES)) {
        return true;
    }
    EXPECT_GE(fd, 0) << "io_uring capability probe failed, errno=" << error;
    if (fd >= 0) {
        (void)close(fd);
    }
    return false;
}

bool DirectIoUnavailable()
{
    if (IoUringUnavailable()) {
        return true;
    }
    char path[] = "./spill-capability-XXXXXX";
    const int tmp = mkstemp(path);
    if (tmp < 0) {
        ADD_FAILURE() << "Cannot create Direct capability probe: " << errno;
        return false;
    }
    close(tmp);
    Raii remove([&] { (void)unlink(path); });
    const int fd = open(path, O_RDWR | O_DIRECT);
    if (fd < 0) {
        if (errno == EOPNOTSUPP || errno == EINVAL) {
            return true;
        }
        ADD_FAILURE() << "Unexpected Direct open failure: " << errno;
        return false;
    }
    Raii closeFd([fd] { close(fd); });
    alignas(4096) char block[4096]{};
    const auto written = pwrite(fd, block, sizeof(block), 0);
    if (written < 0 && (errno == EOPNOTSUPP || errno == EINVAL)) {
        return true;
    }
    EXPECT_EQ(written, static_cast<ssize_t>(sizeof(block)));
    return false;
}

std::vector<uint64_t> ParseSpillIoStats(const std::string &stats)
{
    std::vector<uint64_t> values;
    std::stringstream stream(stats);
    std::string token;
    while (std::getline(stream, token, '/')) {
        values.emplace_back(std::stoull(token));
    }
    return values;
}

size_t CountOpenSpillFds(const std::string &path, bool directory = false)
{
    char expected[PATH_MAX] = { 0 };
    if (realpath(path.c_str(), expected) == nullptr) {
        return 0;
    }
    DIR *dir = opendir("/proc/self/fd");
    if (dir == nullptr) {
        return 0;
    }
    auto closeDir = Raii([dir]() { (void)closedir(dir); });
    const std::string prefix = std::string(expected) + "/";
    size_t count = 0;
    struct dirent *entry = nullptr;
    while ((entry = readdir(dir)) != nullptr) {
        if (entry->d_name[0] == '.') {
            continue;
        }
        std::string fdPath = std::string("/proc/self/fd/") + entry->d_name;
        char target[PATH_MAX] = { 0 };
        ssize_t len = readlink(fdPath.c_str(), target, sizeof(target) - 1);
        if (len <= 0) {
            continue;
        }
        target[len] = '\0';
        if (directory ? std::strncmp(target, prefix.c_str(), prefix.size()) == 0 : std::strcmp(target, expected) == 0) {
            ++count;
        }
    }
    return count;
}

bool IsFileOpenInCurrentProcess(const std::string &path)
{
    return CountOpenSpillFds(path) > 0;
}

SpillIoOptions DirectIoOptions(uint32_t writeBatchOps = 1, uint32_t queueCapacity = 64,
                               uint64_t writeBatchTimeoutUs = 1000)
{
    SpillIoOptions options;
    options.mode = SpillIoMode::DIRECT_IO_URING;
    options.queueCapacity = queueCapacity;
    options.queueDepth = std::min(options.queueDepth, queueCapacity);
    options.readReservedDepth = std::min(options.readReservedDepth, options.queueDepth - 1);
    options.writeBatchOps = writeBatchOps;
    options.writeBatchBytes = std::numeric_limits<uint64_t>::max();
    options.writeBatchTimeoutUs = writeBatchTimeoutUs;
    return options;
}
}  // namespace

class SpillFileManagerTest : public CommonTest {
    void SetUp() override
    {
        FLAGS_v = 0;
    }

protected:
    SpillIoCounters spillIoCounters_;

    static constexpr size_t engineCount = 4;
    static void CheckEngineDirectories(WorkerOcSpill &spill, const std::vector<std::string> &roots);

    using WriteResult = std::pair<Status, ObjectLocation>;

    template <typename Manager>
    static std::future<WriteResult> StartWrite(Manager &manager, const std::string &key, const void *data,
                                               size_t size, uint64_t version = 0)
    {
        auto promise = std::make_shared<std::promise<WriteResult>>();
        auto future = promise->get_future();
        Status rc = manager.SubmitAsync(key, data, size, [promise](const Status &status, const auto &location) {
            promise->set_value({ status, *location });
        }, version);
        if (rc.IsError()) {
            promise->set_value({ rc, {} });
        }
        return future;
    }

    static WriteResult WaitWrite(std::future<WriteResult> &future,
                                 std::chrono::milliseconds timeout = std::chrono::seconds(5))
    {
        if (future.wait_for(timeout) != std::future_status::ready) {
            return { Status(K_RPC_DEADLINE_EXCEEDED, "Spill test write did not complete"), {} };
        }
        return future.get();
    }

    static WriteResult WriteAsync(SpillFileManager &manager, const std::string &key,
                                  const std::vector<uint8_t> &input, uint64_t version = 0)
    {
        auto future = StartWrite(manager, key, input.data(), input.size(), version);
        return WaitWrite(future);
    }
};

TEST_F(SpillFileManagerTest, SpillDirectoriesValidatesEachPath)
{
    const auto oldDirectories = FLAGS_spill_directory;
    Raii restore([&] { FLAGS_spill_directory = oldDirectories; });
    std::string error;
    for (const char *paths : { "", "./spill_a", "./spill_a,./spill_b" }) {
        EXPECT_TRUE(SetCommandLineOption("spill_directory", paths, error)) << error;
        EXPECT_EQ(FLAGS_spill_directory, paths);
    }
    for (const char *paths : { ",./spill_a", "./spill_a,", "./spill_a,,./spill_b", "./spill_a,./bad path" }) {
        EXPECT_FALSE(SetCommandLineOption("spill_directory", paths, error)) << paths;
    }
}

void SpillFileManagerTest::CheckEngineDirectories(WorkerOcSpill &spill, const std::vector<std::string> &roots)
{
    std::array<bool, engineCount> observed{};
    const std::string payload(128 * 1024, 's');
    for (size_t i = 0; std::count(observed.begin(), observed.end(), false) > 0 && i < 1024; ++i) {
        const auto key = "engine_mapping_" + std::to_string(i);
        const size_t engine = std::hash<std::string>{}(key) % engineCount;
        if (observed[engine]) {
            continue;
        }
        DS_ASSERT_OK(spill.Spill(key, payload.data(), payload.size()));
        const auto expectedRoot = roots[engine % roots.size()] + SPILL_PATH_PREFIX + "/";
        EXPECT_NE(spill.GetObjectLocation(key).find(expectedRoot), std::string::npos);
        observed[engine] = true;
    }
    EXPECT_TRUE(std::all_of(observed.begin(), observed.end(), [](bool seen) { return seen; }));
}

TEST_F(SpillFileManagerTest, PreparationThreadCountDoesNotChangeEngineCapacity)
{
    auto *spill = WorkerOcSpill::Instance();
    spill->ResetForTest();
    const auto oldDirectories = FLAGS_spill_directory;
    const auto oldThreadNum = FLAGS_spill_thread_num;
    const auto oldMode = FLAGS_spill_io_mode;
    Raii restore([&] {
        spill->ResetForTest();
        FLAGS_spill_directory = oldDirectories;
        FLAGS_spill_thread_num = oldThreadNum;
        FLAGS_spill_io_mode = oldMode;
    });
    FLAGS_spill_io_mode = "direct_io_uring";
    FLAGS_spill_directory.clear();
    DS_ASSERT_OK(spill->Init());
    EXPECT_FALSE(spill->IsEnabled());
    EXPECT_EQ(spill->GetAsyncRequestCapacity(), 0u);
    EXPECT_EQ(spill->GetAsyncRequestByteCapacity(), 0u);
    spill->ResetForTest();

    constexpr size_t requestsPerEngine = 192;
    constexpr uint64_t bytesPerEngine = 24u * 1024 * 1024 - requestsPerEngine * (DEFAULT_SPILL_DIRECT_ALIGNMENT - 1);
    for (const auto &directories : { "./spill_engine_a", "./spill_engine_a,./spill_engine_b" }) {
        FLAGS_spill_directory = directories;
        const auto roots = WorkerOcSpill::ParseGFlagDirectories();
        ASSERT_FALSE(roots.empty());
        for (uint32_t threads : { 1u, 7u }) {
            FLAGS_spill_thread_num = threads;
            DS_ASSERT_OK(spill->Init());
            EXPECT_EQ(spill->GetAsyncRequestCapacity(), engineCount * requestsPerEngine);
            EXPECT_EQ(spill->GetAsyncRequestByteCapacity(), engineCount * bytesPerEngine);
            ASSERT_NO_FATAL_FAILURE(CheckEngineDirectories(*spill, roots));
            spill->ResetForTest();
        }
    }
}

TEST_F(SpillFileManagerTest, TestWriteToFile)
{
    std::shared_ptr<SpillFileManager> fileMgr_ = std::make_shared<SpillFileManager>(0, spillIoCounters_);
    std::string objectKey = "ThisisAObject";
    std::string in = "Test1234567890";
    fileMgr_->Init("./spill_TestWriteToFile");
    DS_EXPECT_OK(fileMgr_->Spill(objectKey, &in.front(), in.size()));
    std::string out;
    out.resize(in.size());
    DS_EXPECT_OK(fileMgr_->LoadFromDisk(objectKey, &out.front(), in.size(), 0));
    ASSERT_EQ(in, out);
    uint64_t decSize;
    DS_EXPECT_OK(fileMgr_->DeleteFromDisk(objectKey, decSize));
    ASSERT_EQ(decSize, in.size());
    DS_ASSERT_OK(fileMgr_->DeleteFromDisk(objectKey, decSize, true));
    EXPECT_EQ(decSize, 0u);
    EXPECT_EQ(spillIoCounters_.spillEvictCount.load(), 0u);
    EXPECT_EQ(spillIoCounters_.spillEvictBytes.load(), 0u);
}

TEST_F(SpillFileManagerTest, SpillCompletionYieldsBthreadWorkersAndPropagatesFailure)
{
    auto ready = std::make_shared<SpillReadEvent>();
    SpillCompletion completion(ready);
    EXPECT_FALSE(ready->WaitUntil(std::chrono::steady_clock::now()));
    ExpectBthreadProgressWhileBlocked(
        [&](size_t) { EXPECT_EQ(ready->Wait().GetCode(), K_IO_ERROR); },
        [&] { EXPECT_TRUE(completion.CompleteOnce(Status(K_IO_ERROR, "controlled read failure"))); });
    ready->Notify();
    EXPECT_EQ(ready->Wait().GetCode(), K_IO_ERROR);
}

TEST_F(SpillFileManagerTest, SpillCompletionCompletesOnlyOnce)
{
    auto ready = std::make_shared<SpillReadEvent>();
    auto completion = std::make_shared<SpillCompletion>(ready);
    ASSERT_TRUE(completion->CompleteOnce(Status::OK()));
    ASSERT_FALSE(completion->CompleteOnce(Status(K_RUNTIME_ERROR, "must be ignored")));
    ASSERT_TRUE(ready->WaitUntil(std::chrono::steady_clock::now()));
    DS_EXPECT_OK(ready->Wait());
}

TEST_F(SpillFileManagerTest, AbandonedReadDeliversFailureAndNotifiesOnce)
{
    size_t notifications = 0;
    Status result;
    {
        SpillCompletion completion([&](Status rc) {
            ++notifications;
            result = std::move(rc);
        });
    }
    EXPECT_EQ(result.GetCode(), K_RUNTIME_ERROR);
    EXPECT_EQ(notifications, 1u);
}

TEST_F(SpillFileManagerTest, SpillFileManagerUsesInternalDefaults)
{
    SpillIoOptions options;
    ASSERT_EQ(options.mode, SpillIoMode::BUFFERED);
    ASSERT_EQ(options.queueDepth, 16u);
    ASSERT_EQ(options.queueCapacity, 128u);
    ASSERT_EQ(options.queueBytes, 24 * 1024 * 1024u);
    ASSERT_EQ(options.bouncePoolBytes, 64 * 1024 * 1024u);
    ASSERT_EQ(options.activeFileNum, 1u);
    ASSERT_EQ(options.standbyFileNum, 1u);
    ASSERT_EQ(options.readReservedDepth, 8u);
    ASSERT_EQ(options.readWeight, 4u);
    ASSERT_EQ(options.writeWeight, 1u);
    ASSERT_EQ(options.completionThreadNum, 1u);
    ASSERT_EQ(options.writeBatchOps, 64u);
    ASSERT_EQ(options.writeBatchBytes, 9 * 1024 * 1024u);
    ASSERT_EQ(options.writeBatchTimeoutUs, 1000u);
    ASSERT_EQ(options.directAlignment, 4096u);
    ASSERT_TRUE(options.directRead);
    ASSERT_EQ(options.directReadMinSize, 64 * 1024u);
    constexpr uint64_t recordSize = 132 * 1024;
    ASSERT_GE(options.queueCapacity, 2 * options.writeBatchOps);
    ASSERT_GE(options.queueBytes, 2 * options.writeBatchOps * recordSize);
}

TEST_F(SpillFileManagerTest, RemovedDeploymentFlagsAreNotRegistered)
{
    std::vector<FlagInfo> flags;
    GetAllFlags(flags);
    const auto hasFlag = [&flags](const std::string &name) {
        return std::any_of(flags.begin(), flags.end(), [&name](const FlagInfo &flag) { return flag.name == name; });
    };
    EXPECT_TRUE(hasFlag("spill_directory"));
    for (const auto *name : { "spill_read_bounce_pool_bytes", "spill_preallocate_file", "spill_read_batch_thread_num",
                             "spill_read_mode", "spill_direct_read_min_size", "spill_directories",
                             "spill_io_engine_num", "spill_io_queue_depth", "memory_drop_trigger_ratio",
                             "spill_active_file_num_per_engine", "spill_standby_file_num", "spill_io_queue_capacity",
                             "eviction_check_interval_ms",
                             "spill_reclaim_schedule_batch", "spill_read_admission_wait_ms", "spill_io_queue_bytes",
                             "spill_io_buffer_pool_bytes", "spill_read_reserved_depth", "spill_read_weight",
                             "spill_write_weight", "spill_completion_thread_num" }) {
        EXPECT_FALSE(hasFlag(name)) << name;
    }
}

TEST_F(SpillFileManagerTest, AsyncRequestCapacityIsBoundToInitializedMode)
{
    SpillIoOptions bufferedOptions;
    SpillFileManager bufferedManager(0, spillIoCounters_, bufferedOptions);
    ASSERT_EQ(bufferedManager.GetAsyncRequestCapacity(), 0u);
    ASSERT_EQ(bufferedManager.GetAsyncRequestByteCapacity(), 0u);

    auto directOptions = DirectIoOptions();
    SpillFileManager directManager(1, spillIoCounters_, directOptions);
    ASSERT_EQ(directManager.GetAsyncRequestCapacity(), directOptions.queueCapacity);
    ASSERT_EQ(directManager.GetAsyncRequestByteCapacity(),
              directOptions.queueBytes
                  - static_cast<uint64_t>(directOptions.queueCapacity) * (directOptions.directAlignment - 1));
}

TEST_F(SpillFileManagerTest, MaximumQueueDepthKeepsAsyncByteBackpressure)
{
    auto options = DirectIoOptions();
    options.queueDepth = 4096;
    options.queueCapacity = 4 * options.queueDepth;
    SpillFileManager manager(0, spillIoCounters_, options);
    EXPECT_EQ(manager.GetAsyncRequestCapacity(), 16384u);
    constexpr uint64_t queueBytes = 24 * 1024 * 1024;
    constexpr uint64_t maxDirectRecords = queueBytes / (64 * 1024);
    EXPECT_EQ(manager.GetAsyncRequestByteCapacity(), queueBytes - maxDirectRecords * (4096 - 1));
}

TEST_F(SpillFileManagerTest, IoUringWriteChunkSizeDoesNotOverflowSqeLength)
{
    constexpr uint32_t alignment = 4096;
    constexpr uint64_t fourGiB = 4ULL * 1024 * 1024 * 1024;
    const uint32_t maxChunk = SpillIoUring::WriteChunkSize(fourGiB, alignment);
    ASSERT_EQ(maxChunk, 0x7ffff000u);
    ASSERT_EQ(maxChunk % alignment, 0u);
    ASSERT_LE(maxChunk, static_cast<uint64_t>(std::numeric_limits<int32_t>::max()));

    uint64_t remaining = fourGiB + alignment;
    uint64_t total = 0;
    while (remaining > 0) {
        const uint32_t chunk = SpillIoUring::WriteChunkSize(remaining, alignment);
        ASSERT_GT(chunk, 0u);
        ASSERT_EQ(chunk % alignment, 0u);
        ASSERT_LE(chunk, static_cast<uint64_t>(std::numeric_limits<int32_t>::max()));
        total += chunk;
        remaining -= chunk;
    }
    ASSERT_EQ(total, fourGiB + alignment);
}

TEST_F(SpillFileManagerTest, SpillBatchPolicySealsByOperationCount)
{
    SpillIoOptions options;
    options.writeBatchOps = 16;
    options.writeBatchBytes = std::numeric_limits<uint64_t>::max();
    options.writeBatchTimeoutUs = 1000;
    SpillBatchPolicy policy(options);
    const auto now = std::chrono::steady_clock::now();
    for (uint32_t i = 0; i < 15; ++i) {
        policy.Add(135168, now);
    }
    ASSERT_FALSE(policy.ShouldSeal(now));
    policy.Add(135168, now);
    ASSERT_TRUE(policy.ShouldSeal(now));
    ASSERT_EQ(policy.Ops(), 16u);
    ASSERT_EQ(policy.Bytes(), 16u * 135168u);
}

TEST_F(SpillFileManagerTest, SpillBatchPolicySealsByBytesAndTimeout)
{
    SpillIoOptions options;
    options.writeBatchOps = 32;
    options.writeBatchBytes = 2 * 1024 * 1024;
    options.writeBatchTimeoutUs = 1000;
    SpillBatchPolicy policy(options);
    const auto start = std::chrono::steady_clock::now();
    for (uint32_t i = 0; i < 15; ++i) {
        policy.Add(135168, start);
    }
    ASSERT_FALSE(policy.ShouldSeal(start));
    policy.Add(135168, start);
    ASSERT_TRUE(policy.ShouldSeal(start));

    policy.Reset();
    policy.Add(135168, start);
    ASSERT_FALSE(policy.ReachedCapacity());
    ASSERT_FALSE(policy.ShouldSeal(start + std::chrono::microseconds(999)));
    ASSERT_TRUE(policy.ShouldSeal(start + std::chrono::microseconds(1000)));
    policy.Reset();
    ASSERT_FALSE(policy.ShouldSeal(start, true));
}

TEST_F(SpillFileManagerTest, AsyncWriteCompletionPrecedesLocationPublication)
{
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    manager.Init("./spill_AsyncWriteCompletionPrecedesLocationPublication");
    constexpr size_t recordSize = 132 * 1024;
    void *alignedBuffer = nullptr;
    ASSERT_EQ(posix_memalign(&alignedBuffer, 4096, recordSize), 0);
    auto freeBuffer = Raii([alignedBuffer] { free(alignedBuffer); });
    std::memset(alignedBuffer, 0x5a, recordSize);

    auto future = StartWrite(manager, "async-object", alignedBuffer, recordSize);
    auto result = WaitWrite(future);
    DS_EXPECT_OK(result.first);
    ASSERT_TRUE(manager.GetObjectLocation("async-object").empty());
    DS_EXPECT_OK(manager.FinishAsync("async-object", result.second, true));

    std::vector<RpcMessage> output;
    DS_EXPECT_OK(manager.LoadFromDisk("async-object", output, recordSize));
    ASSERT_EQ(output.size(), 1u);
    ASSERT_TRUE(std::all_of(static_cast<uint8_t *>(output[0].Data()),
                            static_cast<uint8_t *>(output[0].Data()) + output[0].Size(),
                            [](uint8_t value) { return value == 0x5a; }));
    manager.ShutdownAsync();
}

TEST_F(SpillFileManagerTest, ReservationInsertionFailureLeavesCapacityAvailable)
{
    constexpr char point[] = "SpillFileManager.ReserveAsyncCapacity.beforeInsert";
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions(1, 1));
    DS_ASSERT_OK(manager.Init("./spill_ReservationInsertionFailure"));
    const std::vector<uint8_t> input(4096, 0x27);
    const auto oldLimit = FLAGS_spill_size_limit;
    Raii cleanup([&] {
        FLAGS_spill_size_limit = oldLimit;
        (void)inject::Clear(point);
    });
    FLAGS_spill_size_limit = totalSpillFileDiskSize.load() + input.size() + 1;
    DS_ASSERT_OK(inject::Set(point, "1*call()"));
    auto rejected = WriteAsync(manager, "reservation", input);
    EXPECT_EQ(rejected.first.GetCode(), K_OUT_OF_MEMORY);
    EXPECT_FALSE(manager.GetAsyncRuntimeSnapshot().HasPendingWork());
    auto accepted = WriteAsync(manager, "reservation", input);
    DS_ASSERT_OK(accepted.first);
    DS_ASSERT_OK(manager.FinishAsync("reservation", accepted.second, true));
}

TEST_F(SpillFileManagerTest, InflightSpillReservesCapacityAcrossManagers)
{
    constexpr char point[] = "SpillFileManager.beforeQueryDirectorySpace";
    const auto oldLimit = FLAGS_spill_size_limit;
    Raii restore([&] { FLAGS_spill_size_limit = oldLimit; });
    SpillFileManager first(0, spillIoCounters_, DirectIoOptions());
    SpillFileManager second(1, spillIoCounters_, DirectIoOptions());
    DS_ASSERT_OK(first.Init(std::vector<std::string>{ "./spill_SharedBudgetA", "./spill_SharedBudgetB" }));
    DS_ASSERT_OK(second.Init("./spill_SharedBudgetC"));
    const std::vector<uint8_t> input(64 * 1024, 0x27);
    FLAGS_spill_size_limit = totalSpillFileDiskSize.load() + input.size() + 1;
    DS_ASSERT_OK(inject::Set(point, "1*pause()"));
    auto write = std::async(std::launch::async, [&] { return WriteAsync(first, "first", input); });
    Raii resume([&] { (void)inject::Clear(point); });
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (inject::GetExecuteCount(point) == 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    ASSERT_GT(inject::GetExecuteCount(point), 0u);
    EXPECT_EQ(WriteAsync(second, "second", input).first.GetCode(), K_NO_SPACE);
    DS_ASSERT_OK(inject::Clear(point));
    auto result = write.get();
    DS_ASSERT_OK(result.first);
    DS_ASSERT_OK(first.FinishAsync("first", result.second, true));
    EXPECT_EQ(WriteAsync(second, "second", input).first.GetCode(), K_NO_SPACE);
}

TEST_F(SpillFileManagerTest, DirectSpillUsesAlignedBudgetAndRefundsFallbackPadding)
{
    if (DirectIoUnavailable()) {
        GTEST_SKIP() << "io_uring is unavailable in this test environment";
    }
    constexpr char point[] = "worker.Spill.OpenAsyncReadFd";
    const auto oldLimit = FLAGS_spill_size_limit;
    Raii restore([&] {
        (void)inject::Clear(point);
        FLAGS_spill_size_limit = oldLimit;
    });
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_ASSERT_OK(manager.Init("./spill_AlignedBudget"));
    ASSERT_EQ(manager.GetAsyncBackend(), "direct_io_uring");
    const auto initial = totalSpillFileDiskSize.load();
    constexpr size_t kib = 1024;
    const std::vector<uint8_t> input(65 * kib, 0x31);
    FLAGS_spill_size_limit = initial + 66 * kib;
    EXPECT_EQ(WriteAsync(manager, "over-limit", input).first.GetCode(), K_NO_SPACE);
    FLAGS_spill_size_limit = initial + 68 * kib;
    EXPECT_EQ(WriteAsync(manager, "at-limit", input).first.GetCode(), K_NO_SPACE);
    FLAGS_spill_size_limit = initial + 68 * kib + 1;
    DS_ASSERT_OK(inject::Set(point, "1*return(K_IO_ERROR)"));
    auto fallback = WriteAsync(manager, "fallback", input);
    DS_ASSERT_OK(fallback.first);
    DS_ASSERT_OK(manager.FinishAsync("fallback", fallback.second, true));
    EXPECT_EQ(fallback.second.physicalSize, input.size());
    EXPECT_EQ(totalSpillFileDiskSize.load(), initial + input.size());
    const std::vector<uint8_t> padding(3 * kib, 0x32);
    auto last = WriteAsync(manager, "remaining", padding);
    DS_ASSERT_OK(last.first);
    DS_ASSERT_OK(manager.FinishAsync("remaining", last.second, true));
    EXPECT_EQ(totalSpillFileDiskSize.load(), initial + 68 * kib);
}

TEST_F(SpillFileManagerTest, FailedPublicationPreservesVisibleVersionAndReleasesReservation)
{
    constexpr char insert[] = "SpillFileManager.beforeIndexInsert";
    constexpr char retire[] = "SpillFileManager.beforeRetireReplacedLocation";
    const std::string key = "publish-index";
    const std::vector<uint8_t> oldData(4096, 0x25);
    const std::vector<uint8_t> newData(4096, 0x69);
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions(1, 1));
    DS_ASSERT_OK(manager.Init("./spill_PublicationFailure"));
    Raii cleanup([&] {
        (void)inject::Clear(insert);
        (void)inject::Clear(retire);
        manager.ShutdownAsync();
    });
    auto submit = [&](const std::vector<uint8_t> &data, uint64_t version) {
        auto result = std::make_shared<std::promise<Status>>();
        auto done = result->get_future();
        Status rc = manager.SubmitAsync(key, data.data(), data.size(), [&, result](const Status &io, const auto &loc) {
            result->set_value(io.IsError() ? io : manager.FinishAsync(key, *loc, true));
        }, version);
        if (rc.IsError() || done.wait_for(std::chrono::seconds(2)) != std::future_status::ready) {
            return Status(K_RUNTIME_ERROR, "Write did not reach publication");
        }
        return done.get();
    };
    DS_ASSERT_OK(inject::Set(insert, "1*call()"));
    EXPECT_EQ(submit(newData, 1).GetCode(), K_OUT_OF_MEMORY);
    EXPECT_FALSE(manager.GetAsyncRuntimeSnapshot().HasPendingWork());
    std::vector<uint8_t> output(oldData.size());
    EXPECT_EQ(manager.LoadFromDisk(key, output.data(), output.size()).GetCode(), K_NOT_FOUND);

    DS_ASSERT_OK(submit(oldData, 2));
    DS_ASSERT_OK(inject::Set(retire, "1*call()"));
    EXPECT_EQ(submit(newData, 3).GetCode(), K_OUT_OF_MEMORY);
    EXPECT_FALSE(manager.GetAsyncRuntimeSnapshot().HasPendingWork());
    DS_ASSERT_OK(manager.LoadFromDisk(key, output.data(), output.size()));
    EXPECT_EQ(output, oldData);
    DS_ASSERT_OK(submit(newData, 4));
    DS_ASSERT_OK(manager.LoadFromDisk(key, output.data(), output.size()));
    EXPECT_EQ(output, newData);
}

TEST_F(SpillFileManagerTest, SlowDirectorySpaceQueryAllowsConcurrentRead)
{
    constexpr char point[] = "SpillFileManager.beforeQueryDirectorySpace";
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_ASSERT_OK(manager.Init(std::vector<std::string>{ "./spill_SlowSpaceA", "./spill_SlowSpaceB" }));
    const std::vector<uint8_t> input(4096, 0x3a);
    auto previous = WriteAsync(manager, "published", input);
    DS_ASSERT_OK(previous.first);
    DS_ASSERT_OK(manager.FinishAsync("published", previous.second, true));

    DS_ASSERT_OK(inject::Set(point, "1*pause()"));
    auto write = std::async(std::launch::async, [&] { return WriteAsync(manager, "new", input); });
    std::future<Status> read;
    std::vector<uint8_t> output(input.size());
    Raii cleanup([&] {
        (void)inject::Clear(point);
        if (read.valid()) {
            read.wait();
        }
    });
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (inject::GetExecuteCount(point) == 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    ASSERT_GT(inject::GetExecuteCount(point), 0u);
    read = std::async(std::launch::async, [&] {
        return manager.LoadFromDisk("published", output.data(), output.size());
    });
    ASSERT_EQ(read.wait_for(std::chrono::seconds(1)), std::future_status::ready);
    DS_ASSERT_OK(read.get());
    EXPECT_EQ(output, input);
    DS_ASSERT_OK(inject::Clear(point));
    auto next = write.get();
    DS_ASSERT_OK(next.first);
    DS_ASSERT_OK(manager.FinishAsync("new", next.second, true));
}

TEST_F(SpillFileManagerTest, AsyncWriteOwnsImmutableSnapshotUntilCompletion)
{
    if (DirectIoUnavailable()) {
        GTEST_SKIP() << "Kernel or test filesystem lacks Direct I/O support";
    }
    auto restore = Raii([] { (void)inject::Clear("worker.Spill.IoUringWriteError"); });
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_EXPECT_OK(manager.Init("./spill_AsyncWriteOwnsImmutableSnapshot"));
    ASSERT_EQ(manager.GetAsyncBackend(), "direct_io_uring");

    constexpr size_t recordSize = 132 * 1024;
    void *source = nullptr;
    ASSERT_EQ(posix_memalign(&source, DEFAULT_SPILL_DIRECT_ALIGNMENT, recordSize), 0);
    auto freeSource = Raii([source] { free(source); });
    std::memset(source, 0x4d, recordSize);
    DS_ASSERT_OK(inject::Set("worker.Spill.IoUringWriteError", "1*sleep(300)"));

    auto future = StartWrite(manager, "immutable-snapshot", source, recordSize);
    std::memset(source, 0x7e, recordSize);

    auto result = WaitWrite(future);
    DS_EXPECT_OK(result.first);
    DS_EXPECT_OK(manager.FinishAsync("immutable-snapshot", result.second, true));
    std::vector<uint8_t> output(recordSize);
    DS_EXPECT_OK(manager.LoadFromDisk("immutable-snapshot", output.data(), output.size()));
    ASSERT_TRUE(std::all_of(output.begin(), output.end(), [](uint8_t value) { return value == 0x4d; }));
    manager.ShutdownAsync();
}

TEST_F(SpillFileManagerTest, AsyncDirectUsesBounceBufferForUnalignedRecord)
{
    if (DirectIoUnavailable()) {
        GTEST_SKIP() << "Kernel or test filesystem lacks Direct I/O support";
    }
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_EXPECT_OK(manager.Init("./spill_AsyncDirectUsesBounceBufferForUnalignedRecord"));
    ASSERT_EQ(manager.GetAsyncBackend(), "direct_io_uring");
    constexpr size_t logicalSize = 132 * 1024 - 3;
    constexpr size_t physicalSize = 132 * 1024;
    std::vector<uint8_t> buffer(logicalSize + 1);
    std::fill(buffer.begin() + 1, buffer.end(), 0x6b);
    auto future = StartWrite(manager, "unaligned", buffer.data() + 1, logicalSize);
    auto result = WaitWrite(future);
    DS_EXPECT_OK(result.first);
    ASSERT_EQ(manager.GetAsyncBackend(), "direct_io_uring");
    ASSERT_EQ(result.second.logicalLength, logicalSize);
    ASSERT_EQ(result.second.physicalLength, physicalSize);
    DS_EXPECT_OK(manager.FinishAsync("unaligned", result.second, true));
    std::vector<uint8_t> output(logicalSize);
    DS_EXPECT_OK(manager.LoadFromDisk("unaligned", output.data(), output.size()));
    ASSERT_TRUE(std::all_of(output.begin(), output.end(), [](uint8_t value) { return value == 0x6b; }));
    manager.ShutdownAsync();
}

TEST_F(SpillFileManagerTest, IoUringInitializationFailureFallsBackToBufferedAsyncIo)
{
    auto restore = Raii([] { (void)inject::Clear("worker.Spill.IoUringInitError"); });
    DS_ASSERT_OK(inject::Set("worker.Spill.IoUringInitError", "return(K_RUNTIME_ERROR)"));
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_EXPECT_OK(manager.Init("./spill_IoUringInitializationFailureFallsBack"));
    ASSERT_EQ(manager.GetAsyncBackend(), "buffered_async_pwrite");
    EXPECT_FALSE(manager.HasAsyncReadBackend());
    manager.ShutdownAsync();
}

TEST_F(SpillFileManagerTest, ShutdownDisablesAsyncReadBackend)
{
    if (DirectIoUnavailable()) {
        GTEST_SKIP() << "Kernel or test filesystem lacks Direct I/O support";
    }
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_ASSERT_OK(manager.Init("./spill_shutdown_read_backend"));
    ASSERT_TRUE(manager.HasAsyncReadBackend());
    manager.ShutdownAsync();
    EXPECT_FALSE(manager.HasAsyncReadBackend());
}

TEST_F(SpillFileManagerTest, IoUringSubmitFailureCancelsRingAndFallsBack)
{
    if (DirectIoUnavailable()) {
        GTEST_SKIP() << "Kernel or test filesystem lacks Direct I/O support";
    }
    auto restore = Raii([] { (void)inject::Clear("worker.Spill.IoUringSubmitError"); });
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_EXPECT_OK(manager.Init("./spill_IoUringSubmitFailure"));
    ASSERT_EQ(manager.GetAsyncBackend(), "direct_io_uring");
    EXPECT_TRUE(manager.HasAsyncReadBackend());
    constexpr size_t recordSize = 64 * 1024 + 1;
    void *buffer = nullptr;
    ASSERT_EQ(posix_memalign(&buffer, 4096, recordSize), 0);
    auto freeBuffer = Raii([buffer] { free(buffer); });
    std::memset(buffer, 0x19, recordSize);
    DS_ASSERT_OK(inject::Set("worker.Spill.IoUringSubmitError", "1*return(K_RUNTIME_ERROR)"));
    auto future = StartWrite(manager, "submit-error", buffer, recordSize);
    ASSERT_EQ(future.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    auto result = WaitWrite(future);
    ASSERT_TRUE(result.first.IsError());
    DS_EXPECT_OK(manager.FinishAsync("submit-error", result.second, false));
    ASSERT_EQ(manager.GetAsyncBackend(), "direct_pwrite");
    EXPECT_FALSE(manager.HasAsyncReadBackend());

    auto fallbackFuture = StartWrite(manager, "direct-pwrite", buffer, recordSize);
    auto fallbackResult = WaitWrite(fallbackFuture);
    DS_EXPECT_OK(fallbackResult.first);
    DS_EXPECT_OK(manager.FinishAsync("direct-pwrite", fallbackResult.second, true));
    std::vector<uint8_t> output(recordSize);
    DS_EXPECT_OK(manager.LoadFromDisk("direct-pwrite", output.data(), output.size()));
    ASSERT_TRUE(std::all_of(output.begin(), output.end(), [](uint8_t value) { return value == 0x19; }));
    std::vector<uint8_t> another(recordSize, 0x27);
    auto next = WriteAsync(manager, "direct-pwrite-next", another);
    DS_ASSERT_OK(next.first);
    DS_ASSERT_OK(manager.FinishAsync("direct-pwrite-next", next.second, true));
    DS_ASSERT_OK(manager.LoadFromDisk("direct-pwrite-next", output.data(), output.size()));
    EXPECT_EQ(output, another);
    manager.ShutdownAsync();
}

TEST_F(SpillFileManagerTest, ConcurrentFallbackSubmissionStartsOnlyOneWorker)
{
    if (DirectIoUnavailable()) {
        GTEST_SKIP() << "Kernel or sandbox does not support io_uring";
    }
    constexpr char pausePoint[] = "SpillFileManager.SwitchToDirectPwrite.beforeStart";
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_ASSERT_OK(manager.Init("./spill_ConcurrentFallback"));
    ASSERT_EQ(manager.GetAsyncBackend(), "direct_io_uring");
    const std::vector<uint8_t> input(132 * 1024, 0x37);
    Raii cleanup([&] {
        (void)inject::Clear(pausePoint);
        (void)inject::Clear("worker.Spill.IoUringSubmitError");
        manager.ShutdownAsync();
    });
    DS_ASSERT_OK(inject::Set(pausePoint, "1*pause()"));
    DS_ASSERT_OK(inject::Set("worker.Spill.IoUringSubmitError", "1*return(K_RUNTIME_ERROR)"));
    auto failed = StartWrite(manager, "failed", input.data(), input.size());
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (inject::GetExecuteCount(pausePoint) == 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    ASSERT_GT(inject::GetExecuteCount(pausePoint), 0u);
    auto written = WriteAsync(manager, "concurrent", input);
    DS_ASSERT_OK(written.first);
    DS_ASSERT_OK(manager.FinishAsync("concurrent", written.second, true));
    DS_ASSERT_OK(inject::Clear(pausePoint));
    ASSERT_EQ(failed.wait_for(std::chrono::seconds(3)), std::future_status::ready);
    auto result = WaitWrite(failed);
    EXPECT_TRUE(result.first.IsError());
    DS_ASSERT_OK(manager.FinishAsync("failed", result.second, false));
    std::vector<uint8_t> output(input.size());
    DS_ASSERT_OK(manager.LoadFromDisk("concurrent", output.data(), output.size()));
    EXPECT_EQ(output, input);
}

TEST_F(SpillFileManagerTest, PendingReadWakesEngineWithBounceCapacityWaiter)
{
    if (IoUringUnavailable()) {
        GTEST_SKIP() << "Kernel or sandbox does not support io_uring";
    }
    SpillIoEngineOptions options;
    options.measureQueueDepth = true;
    options.queueDepth = 2;
    options.queueCapacity = 2;
    options.readReservedDepth = 1;
    options.bouncePoolBytes = 4096;
    SpillIoEngine engine(0, options);
    std::shared_ptr<uint8_t> heldBuffer;
    DS_ASSERT_OK(engine.AllocateBounceBuffer(4096, heldBuffer));
    std::shared_ptr<uint8_t> waitingBuffer;
    auto waiter = std::async(std::launch::async, [&] { return engine.AllocateBounceBuffer(4096, waitingBuffer); });
    EXPECT_EQ(waiter.wait_for(std::chrono::milliseconds(20)), std::future_status::timeout);
    Raii drain([&] {
        engine.ShutdownAndDrain();
        heldBuffer.reset();
        if (waiter.valid()) {
            waiter.wait();
        }
        waitingBuffer.reset();
        engine.ShutdownAndDrain();
    });
    DS_ASSERT_OK(engine.Init());
    const std::string path = "./spill_engine_wakeup_record";
    int fd = open(path.c_str(), O_CREAT | O_TRUNC | O_RDWR | O_DIRECT, 0600);
    ASSERT_GE(fd, 0);
    Raii closeFile([&] { (void)close(fd); (void)unlink(path.c_str()); });
    std::memset(heldBuffer.get(), 0x31, 4096);
    ASSERT_EQ(pwrite(fd, heldBuffer.get(), 4096, 0), 4096);
    auto completion = std::make_shared<std::promise<Status>>();
    auto done = completion->get_future();
    DS_ASSERT_OK(engine.EnqueueRead(fd, { heldBuffer, nullptr, nullptr }, 4096, 0,
                                    [completion](const Status &rc) { completion->set_value(rc); }));
    EXPECT_EQ(done.wait_for(std::chrono::seconds(2)), std::future_status::ready);
    engine.ShutdownAndDrain();
    heldBuffer.reset();
    EXPECT_EQ(waiter.get().GetCode(), K_INTERRUPTED);
    waitingBuffer.reset();
    engine.ShutdownAndDrain();
    DS_EXPECT_OK(done.get());
    EXPECT_EQ(engine.GetSnapshot().readAdmittedBytes, options.bouncePoolBytes);
    EXPECT_EQ(engine.GetSnapshot().writeAdmittedBytes, 0u);
    const auto idleSnapshot = engine.GetSnapshot();
    EXPECT_EQ(idleSnapshot.submittedInflight, 0u);
    EXPECT_EQ(idleSnapshot.submittedReadBytes, options.bouncePoolBytes);
    EXPECT_LE(idleSnapshot.submittedAreaNs, idleSnapshot.inflightAreaNs);
    EXPECT_GT(idleSnapshot.qdZeroNs, 0u);
    EXPECT_LE(idleSnapshot.qdZeroNs + idleSnapshot.qdFullNs, idleSnapshot.inflightObservedNs);
    engine.ResetStatistics();
    EXPECT_EQ(engine.GetSnapshot().readAdmittedBytes, 0u);
}

TEST_F(SpillFileManagerTest, ReadSnapshotProgressesWhileWriteAwaitsPublication)
{
    if (DirectIoUnavailable()) {
        GTEST_SKIP() << "Kernel or sandbox does not support io_uring";
    }
    auto options = DirectIoOptions();
    options.bouncePoolBytes = 132 * 1024;
    SpillFileManager manager(0, spillIoCounters_, options);
    DS_ASSERT_OK(manager.Init("./spill_ReadSnapshotPublication"));
    ASSERT_EQ(manager.GetAsyncBackend(), "direct_io_uring");
    const std::vector<uint8_t> input(options.bouncePoolBytes, 0x52);
    auto published = WriteAsync(manager, "read", input);
    DS_ASSERT_OK(published.first);
    DS_ASSERT_OK(manager.FinishAsync("read", published.second, true));
    auto unpublished = WriteAsync(manager, "pending-publication", input);
    DS_ASSERT_OK(unpublished.first);
    std::vector<uint8_t> output(input.size());
    auto read = std::async(std::launch::async, [&] {
        return manager.LoadFromDisk("read", output.data(), output.size());
    });
    const auto ready = read.wait_for(std::chrono::seconds(2));
    EXPECT_EQ(ready, std::future_status::ready);
    DS_EXPECT_OK(manager.FinishAsync("pending-publication", unpublished.second, true));
    DS_EXPECT_OK(read.get());
    EXPECT_EQ(output, input);
}

TEST_F(SpillFileManagerTest, SameFilesystemDirectoriesCountCapacityOnce)
{
    auto *spill = WorkerOcSpill::Instance();
    spill->ResetForTest();
    const auto oldDirectories = FLAGS_spill_directory;
    const auto oldMode = FLAGS_spill_io_mode;
    const auto oldLimit = FLAGS_spill_size_limit;
    Raii restore([&] {
        spill->ResetForTest();
        FLAGS_spill_directory = oldDirectories;
        FLAGS_spill_io_mode = oldMode;
        FLAGS_spill_size_limit = oldLimit;
    });
    FLAGS_spill_directory = "./spill_same_fs_a,./spill_same_fs_b";
    FLAGS_spill_io_mode = "buffered";
    FLAGS_spill_size_limit = 0;
    DS_ASSERT_OK(spill->Init());
    const auto freeBytes = GetFreeSpaceBytes("./spill_same_fs_a" + SPILL_PATH_PREFIX);
    const auto limit = spill->GetSpillLimitSize();
    EXPECT_GT(limit, freeBytes / 100 * 90);
    EXPECT_LT(limit, freeBytes / 100 * 100);
}

TEST_F(SpillFileManagerTest, IoUringWaitFailureCancelsInflightAndFallsBack)
{
    if (DirectIoUnavailable()) {
        GTEST_SKIP() << "Kernel or test filesystem lacks Direct I/O support";
    }
    constexpr char cancel[] = "worker.Spill.CancelSubmitFailure";
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_ASSERT_OK(manager.Init("./spill_IoUringWaitFailure"));
    Raii restore([&] {
        (void)inject::Clear(cancel);
        (void)inject::Clear("worker.Spill.IoUringWaitCompletionError");
    });
    ASSERT_EQ(manager.GetAsyncBackend(), "direct_io_uring");
    std::vector<uint8_t> data(132 * 1024, 0x29);
    auto old = WriteAsync(manager, "old", data);
    DS_ASSERT_OK(old.first);
    DS_ASSERT_OK(manager.FinishAsync("old", old.second, true));

    DS_ASSERT_OK(inject::Set(cancel, "1*pause()"));
    DS_ASSERT_OK(inject::Set("worker.Spill.IoUringWaitCompletionError", "1*return(K_RUNTIME_ERROR)"));
    auto failed = WriteAsync(manager, "wait-error", data);
    ASSERT_TRUE(failed.first.IsError());
    ASSERT_NE(failed.second.record, nullptr);
    DS_ASSERT_OK(manager.FinishAsync("wait-error", failed.second, false));
    EXPECT_EQ(failed.second.record->readers.load(), 1u);
    std::vector<uint8_t> output(data.size());
    EXPECT_EQ(manager.LoadFromDisk("old", output.data(), output.size()).GetCode(), K_IO_ERROR);
    EXPECT_EQ(WriteAsync(manager, "blocked", data).first.GetCode(), K_IO_ERROR);

    DS_ASSERT_OK(inject::Clear(cancel));
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (manager.LoadFromDisk("old", output.data(), output.size()).IsError()) {
        ASSERT_LT(std::chrono::steady_clock::now(), deadline);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_EQ(output, data);
    EXPECT_EQ(failed.second.record->readers.load(), 0u);
    ASSERT_EQ(manager.GetAsyncBackend(), "direct_pwrite");
    data.front() = 0x73;
    auto next = WriteAsync(manager, "new", data);
    DS_ASSERT_OK(next.first);
    DS_ASSERT_OK(manager.FinishAsync("new", next.second, true));
    DS_ASSERT_OK(manager.LoadFromDisk("new", output.data(), output.size()));
    EXPECT_EQ(output, data);
    manager.ShutdownAsync();
    EXPECT_EQ(failed.second.record->readers.load(), 0u);
    EXPECT_FALSE(manager.GetAsyncRuntimeSnapshot().HasPendingWork());
    EXPECT_EQ(manager.LoadFromDisk("old", output.data(), output.size()).GetCode(), K_INTERRUPTED);
}

TEST_F(SpillFileManagerTest, ShutdownInterruptsIoUringCompletionWait)
{
    if (DirectIoUnavailable()) {
        GTEST_SKIP() << "Kernel or test filesystem lacks Direct I/O support";
    }
    auto restore = Raii([] { (void)inject::Clear("worker.Spill.IoUringWaitCompletionTimeout"); });
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_EXPECT_OK(manager.Init("./spill_ShutdownInterruptsIoUringCompletionWait"));
    ASSERT_EQ(manager.GetAsyncBackend(), "direct_io_uring");
    constexpr size_t recordSize = 132 * 1024;
    void *buffer = nullptr;
    ASSERT_EQ(posix_memalign(&buffer, 4096, recordSize), 0);
    auto freeBuffer = Raii([buffer] { free(buffer); });
    std::memset(buffer, 0x2a, recordSize);
    DS_ASSERT_OK(inject::Set("worker.Spill.IoUringWaitCompletionTimeout", "return(K_TRY_AGAIN)"));
    auto future = StartWrite(manager, "shutdown-wait", buffer, recordSize);

    const auto start = std::chrono::steady_clock::now();
    manager.ShutdownAsync();
    ASSERT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(2));
    ASSERT_EQ(future.wait_for(std::chrono::seconds(1)), std::future_status::ready);
    auto result = WaitWrite(future);
    DS_EXPECT_OK(result.first);
    DS_EXPECT_OK(manager.FinishAsync("shutdown-wait", result.second, false));
}

TEST_F(SpillFileManagerTest, BufferedAsyncRolloverClosesIdleFullFile)
{
    const auto oldMaxFileSize = FLAGS_spill_file_max_size_mb;
    const auto oldOpenLimit = FLAGS_spill_file_open_limit;
    auto restore = Raii([=] {
        FLAGS_spill_file_max_size_mb = oldMaxFileSize;
        FLAGS_spill_file_open_limit = oldOpenLimit;
        (void)inject::Clear("worker.Spill.IoUringInitError");
    });
    FLAGS_spill_file_max_size_mb = 1;
    FLAGS_spill_file_open_limit = 1;
    DS_ASSERT_OK(inject::Set("worker.Spill.IoUringInitError", "return(K_RUNTIME_ERROR)"));
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_EXPECT_OK(manager.Init("./spill_BufferedAsyncRolloverClosesIdleFullFile"));

    constexpr size_t recordSize = 600 * 1024;
    std::vector<uint8_t> buffer(recordSize, 0x35);
    auto writeObject = [&manager, &buffer](const std::string &key) {
        auto future = StartWrite(manager, key, buffer.data(), buffer.size());
        auto result = WaitWrite(future);
        DS_EXPECT_OK(result.first);
        DS_EXPECT_OK(manager.FinishAsync(key, result.second, true));
        return result.second.path;
    };

    const std::string firstPath = writeObject("rollover-first");
    ASSERT_TRUE(IsFileOpenInCurrentProcess(firstPath));
    const std::string secondPath = writeObject("rollover-second");
    ASSERT_NE(firstPath, secondPath);
    ASSERT_FALSE(IsFileOpenInCurrentProcess(firstPath));
    ASSERT_TRUE(IsFileOpenInCurrentProcess(secondPath));

    std::vector<uint8_t> output(recordSize);
    const auto initialFdCount = openFdCount.load();
    for (const char *point : { "worker.Spill.beforeReopenedFileOwner", "worker.Spill.beforeReopenedReadLease" }) {
        SCOPED_TRACE(point);
        DS_ASSERT_OK(inject::Set(point, "1*return(K_OUT_OF_MEMORY)"));
        Raii clear([point] { (void)inject::Clear(point); });
        EXPECT_EQ(manager.LoadFromDisk("rollover-first", output.data(), output.size()).GetCode(), K_OUT_OF_MEMORY);
        EXPECT_FALSE(IsFileOpenInCurrentProcess(firstPath));
        EXPECT_EQ(initialFdCount, openFdCount.load());
    }
    EXPECT_EQ(manager.LoadFromDisk("rollover-first", output.data(), output.size(), 1).GetCode(), K_INVALID);
    EXPECT_FALSE(IsFileOpenInCurrentProcess(firstPath));
    DS_EXPECT_OK(manager.LoadFromDisk("rollover-first", output.data(), output.size()));
    ASSERT_EQ(output, buffer);
    const std::vector<uint8_t> small(4096, 0x46);
    auto append = WriteAsync(manager, "after-reopen", small);
    DS_ASSERT_OK(append.first);
    DS_ASSERT_OK(manager.FinishAsync("after-reopen", append.second, true));
    EXPECT_EQ(append.second.path, secondPath);
    uint64_t removed;
    DS_ASSERT_OK(manager.DeleteFromDisk("rollover-first", removed));
    DS_ASSERT_OK(manager.CompactFiles(1.0));
    EXPECT_FALSE(FileExist(firstPath));
    append = WriteAsync(manager, "after-removal", small);
    DS_ASSERT_OK(append.first);
    DS_ASSERT_OK(manager.FinishAsync("after-removal", append.second, true));
    EXPECT_EQ(append.second.path, secondPath);
    manager.ShutdownAsync();
}

TEST_F(SpillFileManagerTest, DirectAsyncRolloverReservesBothNewFileDescriptors)
{
    if (DirectIoUnavailable()) {
        GTEST_SKIP() << "Kernel or test filesystem lacks Direct I/O support";
    }
    const auto oldMaxFileSize = FLAGS_spill_file_max_size_mb;
    const auto oldOpenLimit = FLAGS_spill_file_open_limit;
    auto restore = Raii([=] {
        FLAGS_spill_file_max_size_mb = oldMaxFileSize;
        FLAGS_spill_file_open_limit = oldOpenLimit;
    });
    FLAGS_spill_file_max_size_mb = 1;
    FLAGS_spill_file_open_limit = 2;
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_EXPECT_OK(manager.Init("./spill_DirectAsyncRolloverReservesBothFds"));
    ASSERT_EQ(manager.GetAsyncBackend(), "direct_io_uring");

    constexpr size_t recordSize = 600 * 1024;
    void *rawBuffer = nullptr;
    ASSERT_EQ(posix_memalign(&rawBuffer, 4096, recordSize), 0);
    auto freeBuffer = Raii([rawBuffer] { free(rawBuffer); });
    auto *buffer = static_cast<uint8_t *>(rawBuffer);
    std::memset(buffer, 0x46, recordSize);
    auto writeObject = [&manager, buffer](const std::string &key) {
        auto future = StartWrite(manager, key, buffer, recordSize);
        auto result = WaitWrite(future);
        DS_EXPECT_OK(result.first);
        DS_EXPECT_OK(manager.FinishAsync(key, result.second, true));
        return result.second.path;
    };

    const std::string firstPath = writeObject("direct-rollover-first");
    ASSERT_TRUE(IsFileOpenInCurrentProcess(firstPath));
    const std::string secondPath = writeObject("direct-rollover-second");
    ASSERT_NE(firstPath, secondPath);
    ASSERT_FALSE(IsFileOpenInCurrentProcess(firstPath));
    ASSERT_TRUE(IsFileOpenInCurrentProcess(secondPath));

    std::vector<RpcMessage> output;
    DS_EXPECT_OK(manager.LoadFromDisk("direct-rollover-first", output, recordSize));
    ASSERT_EQ(output.size(), 1u);
    ASSERT_EQ(output[0].Size(), recordSize);
    ASSERT_EQ(reinterpret_cast<uintptr_t>(output[0].Data()) % DEFAULT_SPILL_DIRECT_ALIGNMENT, 0u);
    ASSERT_TRUE(std::all_of(static_cast<uint8_t *>(output[0].Data()),
                            static_cast<uint8_t *>(output[0].Data()) + output[0].Size(),
                            [](uint8_t value) { return value == 0x46; }));

    void *rawOutput = nullptr;
    ASSERT_EQ(posix_memalign(&rawOutput, DEFAULT_SPILL_DIRECT_ALIGNMENT, recordSize), 0);
    auto freeOutput = Raii([rawOutput] { free(rawOutput); });
    DS_EXPECT_OK(manager.LoadFromDisk("direct-rollover-first", rawOutput, recordSize));
    ASSERT_EQ(std::memcmp(rawOutput, buffer, recordSize), 0);
    std::vector<uint8_t> unalignedOutput(recordSize + 1);
    DS_EXPECT_OK(manager.LoadFromDisk("direct-rollover-first", unalignedOutput.data() + 1, recordSize));
    ASSERT_EQ(std::memcmp(unalignedOutput.data() + 1, buffer, recordSize), 0);
    manager.ShutdownAsync();
}

TEST_F(SpillFileManagerTest, StandbyOpenFailureKeepsActiveDirectFile)
{
    constexpr char point[] = "worker.Spill.OpenAsyncReadFd";
    const auto oldLimit = FLAGS_spill_file_open_limit;
    const auto initialFds = openFdCount.load();
    Raii restore([&] {
        FLAGS_spill_file_open_limit = oldLimit;
        (void)inject::Clear(point);
    });
    FLAGS_spill_file_open_limit = initialFds + 2;
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_ASSERT_OK(manager.Init("./spill_StandbyOpenFailure"));
    if (DirectIoUnavailable()) {
        GTEST_SKIP() << "io_uring is unavailable in this test environment";
    }
    ASSERT_EQ(manager.GetAsyncBackend(), "direct_io_uring");
    const std::vector<uint8_t> data(128 * 1024, 0x73);
    auto first = WriteAsync(manager, "active", data);
    DS_ASSERT_OK(first.first);
    DS_ASSERT_OK(manager.FinishAsync("active", first.second, true));
    ASSERT_EQ(openFdCount.load(), initialFds + 2);
    FLAGS_spill_file_open_limit += 2;
    DS_ASSERT_OK(inject::Set(point, "return(K_NO_SPACE)"));
    auto second = WriteAsync(manager, "standby-failed", data);
    DS_ASSERT_OK(second.first);
    DS_ASSERT_OK(manager.FinishAsync("standby-failed", second.second, true));
    EXPECT_EQ(first.second.path, second.second.path);
    EXPECT_EQ(inject::GetExecuteCount(point), 1u);
    EXPECT_EQ(openFdCount.load(), initialFds + 2);
    EXPECT_EQ(manager.GetIoEngineSnapshot().writeOps, 2u);
    std::vector<uint8_t> output(data.size());
    DS_ASSERT_OK(manager.LoadFromDisk("standby-failed", output.data(), output.size()));
    EXPECT_EQ(output, data);
}

TEST_F(SpillFileManagerTest, ActiveDirectFilesReclaimStandbyFdsAcrossManagers)
{
    if (DirectIoUnavailable()) {
        GTEST_SKIP() << "Kernel or test filesystem lacks Direct I/O support";
    }
    const auto oldLimit = FLAGS_spill_file_open_limit;
    const auto oldSize = FLAGS_spill_file_max_size_mb;
    Raii restore([&] {
        FLAGS_spill_file_open_limit = oldLimit;
        FLAGS_spill_file_max_size_mb = oldSize;
    });
    const auto initialFds = openFdCount.load();
    constexpr size_t expectedFds = engineCount * 2;
    FLAGS_spill_file_open_limit = initialFds + expectedFds;
    FLAGS_spill_file_max_size_mb = 1;
    for (bool concurrent : { false, true }) {
        SCOPED_TRACE(concurrent);
        const std::string root = concurrent ? "./spill_ConcurrentFdBudget" : "./spill_SequentialFdBudget";
        std::vector<std::unique_ptr<SpillFileManager>> managers;
        std::promise<void> start;
        auto ready = start.get_future().share();
        std::vector<std::future<WriteResult>> writes;
        const std::vector<uint8_t> data(128 * 1024, 0x73);
        for (size_t i = 0; i < engineCount; ++i) {
            managers.emplace_back(std::make_unique<SpillFileManager>(i, spillIoCounters_, DirectIoOptions()));
            DS_ASSERT_OK(managers.back()->Init(root + "/" + std::to_string(i)));
            ASSERT_EQ(managers.back()->GetAsyncBackend(), "direct_io_uring");
        }
        for (auto &manager : managers) {
            writes.emplace_back(std::async(concurrent ? std::launch::async : std::launch::deferred,
                                           [&, shard = manager.get()] {
                                               ready.wait();
                                               return WriteAsync(*shard, "first", data);
                                           }));
        }
        start.set_value();
        for (size_t i = 0; i < writes.size(); ++i) {
            auto write = writes[i].get();
            DS_ASSERT_OK(write.first);
            DS_ASSERT_OK(managers[i]->FinishAsync("first", write.second, true));
            EXPECT_EQ(CountOpenSpillFds(write.second.path), 2u);
        }
        EXPECT_EQ(openFdCount.load(), initialFds + expectedFds);
        EXPECT_EQ(CountOpenSpillFds(root, true), expectedFds);
        const std::vector<uint8_t> next(960 * 1024, 0x84);
        auto rollover = WriteAsync(*managers.front(), "rollover", next);
        DS_ASSERT_OK(rollover.first);
        DS_ASSERT_OK(managers.front()->FinishAsync("rollover", rollover.second, true));
        std::vector<uint8_t> output(next.size());
        DS_ASSERT_OK(managers.front()->LoadFromDisk("rollover", output.data(), output.size()));
        EXPECT_EQ(output, next);
        output.resize(data.size());
        for (auto &manager : managers) {
            DS_ASSERT_OK(manager->LoadFromDisk("first", output.data(), output.size()));
            EXPECT_EQ(output, data);
        }
        EXPECT_LE(CountOpenSpillFds(root, true), expectedFds);
        managers.clear();
        EXPECT_EQ(openFdCount.load(), initialFds);
        EXPECT_EQ(CountOpenSpillFds(root, true), 0u);
    }
}

TEST_F(SpillFileManagerTest, DirectAsyncRoutesAcrossConfiguredActiveFiles)
{
    if (DirectIoUnavailable()) {
        GTEST_SKIP() << "Kernel or test filesystem lacks Direct I/O support";
    }
    auto options = DirectIoOptions();
    options.activeFileNum = 2;
    SpillFileManager manager(0, spillIoCounters_, options);
    DS_EXPECT_OK(manager.Init("./spill_DirectAsyncActiveFiles"));
    ASSERT_EQ(manager.GetAsyncBackend(), "direct_io_uring");

    constexpr size_t recordSize = 132 * 1024;
    void *rawBuffer = nullptr;
    ASSERT_EQ(posix_memalign(&rawBuffer, 4096, recordSize), 0);
    auto freeBuffer = Raii([rawBuffer] { free(rawBuffer); });
    std::memset(rawBuffer, 0x53, recordSize);
    std::array<std::string, 2> keys;
    for (uint32_t value = 0; keys[0].empty() || keys[1].empty(); ++value) {
        std::string key = "active-file-" + std::to_string(value);
        keys[std::hash<std::string>{}(key) % keys.size()] = std::move(key);
    }
    std::array<ObjectLocation, 2> locations;
    for (size_t i = 0; i < keys.size(); ++i) {
        auto future = StartWrite(manager, keys[i], rawBuffer, recordSize);
        auto result = WaitWrite(future);
        DS_EXPECT_OK(result.first);
        locations[i] = result.second;
        DS_EXPECT_OK(manager.FinishAsync(keys[i], result.second, true));
    }
    ASSERT_NE(locations[0].path, locations[1].path);
    ASSERT_NE(locations[0].fileId, locations[1].fileId);
    ASSERT_EQ(locations[0].engineId, 0u);
    ASSERT_EQ(locations[1].engineId, 0u);
    manager.ShutdownAsync();
}

TEST_F(SpillFileManagerTest, IoUringWriteCqeFailureDoesNotPublishLocation)
{
    if (DirectIoUnavailable()) {
        GTEST_SKIP() << "io_uring is unavailable in this test environment";
    }
    constexpr size_t recordSize = 132 * 1024;
    void *buffer = nullptr;
    ASSERT_EQ(posix_memalign(&buffer, 4096, recordSize), 0);
    auto freeBuffer = Raii([buffer] { free(buffer); });
    std::memset(buffer, 0x31, recordSize);
    const std::pair<const char *, const char *> scenarios[] = {
        { "failed-cqe", "1*call(-5)" }, { "short-write", "1*call(4096)" }
    };
    for (const auto &scenario : scenarios) {
        SCOPED_TRACE(scenario.first);
        SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
        DS_ASSERT_OK(manager.Init(std::string("./spill_cqe_") + scenario.first));
        ASSERT_EQ(manager.GetAsyncBackend(), "direct_io_uring");
        auto restore = Raii([] { (void)inject::Clear("worker.Spill.IoUringCompletionResult"); });
        const auto initial = totalSpillFileDiskSize.load();
        DS_ASSERT_OK(inject::Set("worker.Spill.IoUringCompletionResult", scenario.second));
        auto future = StartWrite(manager, scenario.first, buffer, recordSize);
        auto result = WaitWrite(future);
        ASSERT_TRUE(result.first.IsError());
        ASSERT_TRUE(manager.GetObjectLocation(scenario.first).empty());
        EXPECT_EQ(totalSpillFileDiskSize.load(), initial + recordSize);
        DS_ASSERT_OK(manager.FinishAsync(scenario.first, result.second, false));
        DS_ASSERT_OK(manager.CompactFiles(1.0));
        DS_ASSERT_OK(manager.CompactFiles(1.0));
        EXPECT_EQ(totalSpillFileDiskSize.load(), initial);
        const auto afterFailure = manager.GetAsyncRuntimeSnapshot();
        EXPECT_EQ(afterFailure.managerReservations, 0u);
        EXPECT_EQ(afterFailure.managerBounceBytes, 0u);
        EXPECT_EQ(afterFailure.managerOutstandingBytes, 0u);
        const std::vector<uint8_t> retry(recordSize, 0x42);
        auto next = WriteAsync(manager, scenario.first, retry);
        DS_ASSERT_OK(next.first);
        DS_ASSERT_OK(manager.FinishAsync(scenario.first, next.second, true));
        manager.ShutdownAsync();
    }
}

TEST_F(SpillFileManagerTest, IoUringPublishesAfterCompleteWriteCqe)
{
    if (DirectIoUnavailable()) {
        GTEST_SKIP() << "Kernel or test filesystem lacks Direct I/O support";
    }
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_EXPECT_OK(manager.Init("./spill_IoUringPublishesAfterWriteCqe"));
    ASSERT_EQ(manager.GetAsyncBackend(), "direct_io_uring");
    constexpr size_t recordSize = 132 * 1024;
    void *buffer = nullptr;
    ASSERT_EQ(posix_memalign(&buffer, 4096, recordSize), 0);
    auto freeBuffer = Raii([buffer] { free(buffer); });
    std::memset(buffer, 0x24, recordSize);
    auto future = StartWrite(manager, "write-completed", buffer, recordSize, 42);
    auto result = WaitWrite(future);
    DS_EXPECT_OK(result.first);
    ASSERT_EQ(result.second.objectVersion, 42u);
    auto stats = manager.GetIoEngineSnapshot();
    ASSERT_EQ(stats.writeOps, 1u);
    ASSERT_EQ(stats.writeCqeBytes, recordSize);
    ASSERT_EQ(stats.writeErrors, 0u);
    DS_EXPECT_OK(manager.FinishAsync("write-completed", result.second, true));
    std::vector<RpcMessage> output;
    DS_EXPECT_OK(manager.LoadFromDisk("write-completed", output, recordSize));
    ASSERT_EQ(output.size(), 1u);
    ASSERT_TRUE(std::all_of(static_cast<uint8_t *>(output[0].Data()),
                            static_cast<uint8_t *>(output[0].Data()) + output[0].Size(),
                            [](uint8_t value) { return value == 0x24; }));
    manager.ShutdownAsync();
}

TEST_F(SpillFileManagerTest, IoUringRefillsQueueDepthWithinDurabilityGroup)
{
    if (DirectIoUnavailable()) {
        GTEST_SKIP() << "Kernel or test filesystem lacks Direct I/O support";
    }
    constexpr uint32_t batchOps = 32;
    constexpr size_t recordSize = 132 * 1024;
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions(batchOps, 64, 1000 * 1000));
    DS_EXPECT_OK(manager.Init("./spill_IoUringCqeDrivenRefill"));
    ASSERT_EQ(manager.GetAsyncBackend(), "direct_io_uring");
    void *buffer = nullptr;
    ASSERT_EQ(posix_memalign(&buffer, 4096, recordSize), 0);
    auto freeBuffer = Raii([buffer] { free(buffer); });
    std::memset(buffer, 0x35, recordSize);

    using Result = std::pair<Status, ObjectLocation>;
    std::vector<std::string> keys;
    std::vector<std::future<Result>> futures;
    for (uint32_t i = 0; i < batchOps; ++i) {
        keys.emplace_back("refill-" + std::to_string(i));
        futures.emplace_back(StartWrite(manager, keys.back(), buffer, recordSize));
    }
    for (uint32_t i = 0; i < batchOps; ++i) {
        auto result = WaitWrite(futures[i]);
        DS_EXPECT_OK(result.first);
        DS_EXPECT_OK(manager.FinishAsync(keys[i], result.second, true));
    }

    auto stats = manager.GetIoEngineSnapshot();
    ASSERT_EQ(stats.writeOps, batchOps);
    ASSERT_EQ(stats.writeCqeBytes, batchOps * recordSize);
    ASSERT_GT(stats.refillSubmissions, 1u);
    manager.ShutdownAsync();
}

TEST_F(SpillFileManagerTest, IoUringReadCqeFailureReturnsError)
{
    if (DirectIoUnavailable()) {
        GTEST_SKIP() << "Kernel or test filesystem lacks Direct I/O support";
    }
    auto restore = Raii([] { (void)inject::Clear("worker.Spill.IoUringReadCompletionResult"); });
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_EXPECT_OK(manager.Init("./spill_IoUringReadCqeFailure"));
    ASSERT_EQ(manager.GetAsyncBackend(), "direct_io_uring");
    constexpr size_t recordSize = 132 * 1024;
    void *buffer = nullptr;
    ASSERT_EQ(posix_memalign(&buffer, 4096, recordSize), 0);
    auto freeBuffer = Raii([buffer] { free(buffer); });
    std::memset(buffer, 0x25, recordSize);
    auto future = StartWrite(manager, "read-cqe-failed", buffer, recordSize);
    auto result = WaitWrite(future);
    DS_EXPECT_OK(result.first);
    DS_EXPECT_OK(manager.FinishAsync("read-cqe-failed", result.second, true));
    DS_ASSERT_OK(inject::Set("worker.Spill.IoUringReadCompletionResult", "1*call(-12)"));
    std::vector<RpcMessage> output;
    ObjectLocation corrupt;
    EXPECT_EQ(manager.LoadFromDisk("read-cqe-failed", output, recordSize, 0, &corrupt).GetCode(), K_IO_ERROR);
    EXPECT_TRUE(corrupt.path.empty());
    DS_ASSERT_OK(inject::Clear("worker.Spill.IoUringReadCompletionResult"));
    std::vector<uint8_t> retry(recordSize);
    DS_ASSERT_OK(manager.LoadFromDisk("read-cqe-failed", retry.data(), retry.size()));
    EXPECT_TRUE(std::all_of(retry.begin(), retry.end(), [](uint8_t b) { return b == 0x25; }));
    ASSERT_EQ(manager.GetIoEngineSnapshot().readErrors, 1u);
    manager.ShutdownAsync();
}

TEST_F(SpillFileManagerTest, FullReadRejectsCorruptionInUnalignedTail)
{
    if (DirectIoUnavailable()) {
        GTEST_SKIP() << "Kernel or sandbox does not support io_uring";
    }
    constexpr size_t allocatorBytes = 8 * 1024 * 1024;
    DS_ASSERT_OK(memory::Allocator::Instance()->Init(allocatorBytes));
    Raii shutdown([] { memory::Allocator::Instance()->Shutdown(); });
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_ASSERT_OK(manager.Init("./spill_CorruptTail"));
    ASSERT_EQ(manager.GetAsyncBackend(), "direct_io_uring");
    const std::string key = "corrupt-tail";
    const std::vector<uint8_t> input(128 * 1024 + 1, 0x57);
    auto written = WriteAsync(manager, key, input);
    DS_ASSERT_OK(written.first);
    const auto &location = written.second;
    ASSERT_TRUE(location.checksumValid);
    DS_ASSERT_OK(manager.FinishAsync(key, location, true));
    std::vector<uint8_t> output(input.size());
    DS_ASSERT_OK(manager.LoadFromDisk(key, output.data(), output.size()));
    ASSERT_EQ(output, input);

    const int fd = open(location.path.c_str(), O_WRONLY);
    ASSERT_GE(fd, 0);
    Raii closeFd([fd] { close(fd); });
    const uint8_t corruptByte = input.back() ^ 1;
    ASSERT_EQ(pwrite(fd, &corruptByte, 1, static_cast<off_t>(location.offset + input.size() - 1)), 1);
    ASSERT_EQ(fsync(fd), 0);
    std::fill(output.begin(), output.end(), 0);
    EXPECT_EQ(manager.LoadFromDisk(key, output.data(), output.size()).GetCode(), K_IO_ERROR);
    EXPECT_TRUE(std::all_of(output.begin(), output.end(), [](uint8_t b) { return b == 0; }));
    std::vector<RpcMessage> messages;
    EXPECT_EQ(manager.LoadFromDisk(key, messages, input.size()).GetCode(), K_IO_ERROR);
    EXPECT_TRUE(messages.empty());
}

TEST_F(SpillFileManagerTest, SpillChecksumMismatchReturnsIoError)
{
    auto restore = Raii([] { (void)inject::Clear("worker.Spill.ChecksumResult"); });
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_EXPECT_OK(manager.Init("./spill_SpillChecksumMismatch"));
    constexpr size_t recordSize = 132 * 1024;
    std::vector<uint8_t> buffer(recordSize, 0x6d);
    auto result = WriteAsync(manager, "checksum-mismatch", buffer);
    DS_EXPECT_OK(result.first);
    ASSERT_TRUE(result.second.checksumValid);
    DS_EXPECT_OK(manager.FinishAsync("checksum-mismatch", result.second, true));

    DS_ASSERT_OK(inject::Set("worker.Spill.ChecksumResult", "2*call(4294967295)"));
    std::vector<uint8_t> output(recordSize);
    ASSERT_EQ(manager.LoadFromDisk("checksum-mismatch", output.data(), output.size()).GetCode(), K_IO_ERROR);
    std::vector<RpcMessage> messages(1);
    DS_ASSERT_OK(messages.front().CopyString("previous object"));
    EXPECT_EQ(manager.LoadFromDisk("checksum-mismatch", messages, recordSize).GetCode(), K_IO_ERROR);
    ASSERT_EQ(messages.size(), 1u);
    EXPECT_EQ(messages.front().ToString(), "previous object");
    DS_ASSERT_OK(manager.LoadFromDisk("checksum-mismatch", messages, recordSize));
    ASSERT_EQ(messages.size(), 2u);
    EXPECT_EQ(messages.front().ToString(), "previous object");
    ASSERT_EQ(messages.back().Size(), buffer.size());
    EXPECT_EQ(memcmp(messages.back().Data(), buffer.data(), buffer.size()), 0);
    manager.ShutdownAsync();
}

TEST_F(SpillFileManagerTest, SynchronousSpillReadsKeepBthreadWorkersRunnable)
{
    if (DirectIoUnavailable()) {
        GTEST_SKIP() << "Kernel or sandbox does not support io_uring";
    }
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_ASSERT_OK(manager.Init("./spill_BthreadRead"));
    ASSERT_EQ(manager.GetAsyncBackend(), "direct_io_uring");
    const std::vector<uint8_t> input(128 * 1024, 0x73);
    auto written = WriteAsync(manager, "bthread-read", input);
    DS_ASSERT_OK(written.first);
    DS_ASSERT_OK(manager.FinishAsync("bthread-read", written.second, true));

    constexpr char point[] = "SpillFileManager.beforeReadVerification";
    std::promise<void> paused;
    auto entered = paused.get_future();
    DS_ASSERT_OK(inject::Set(point, "1*pause()"));
    Raii cleanup([&] {
        (void)inject::Clear(point);
        manager.ShutdownAsync();
    });
    DS_ASSERT_OK(inject::SetPauseEnteredHook(point, [&] { paused.set_value(); }));
    ExpectBthreadProgressWhileBlocked(
        [&](size_t) {
            ScopedRequestContext context;
            std::vector<uint8_t> output(input.size());
            DS_EXPECT_OK(manager.LoadFromDisk("bthread-read", output.data(), output.size()));
            EXPECT_EQ(output, input);
        },
        [&] {
            EXPECT_EQ(entered.wait_for(std::chrono::seconds(2)), std::future_status::ready);
            DS_EXPECT_OK(inject::Clear(point));
        });
}

TEST_F(SpillFileManagerTest, NativeAsyncReadChecksDataOffsetsAndFailures)
{
    if (DirectIoUnavailable()) {
        GTEST_SKIP() << "Kernel or sandbox does not support io_uring";
    }
    constexpr size_t recordSize = 128 * 1024 + 7;
    std::vector<uint8_t> input(recordSize);
    for (size_t i = 0; i < input.size(); ++i) {
        input[i] = static_cast<uint8_t>(i * 31);
    }
    std::vector<uint8_t> output(recordSize);
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_ASSERT_OK(manager.Init("./spill_NativeAsyncRead"));
    ASSERT_EQ(manager.GetAsyncBackend(), "direct_io_uring");
    auto drain = Raii([&manager] {
        (void)inject::Clear("worker.Spill.IoUringReadCompletionResult");
        (void)inject::Clear("worker.Spill.ChecksumResult");
        (void)inject::Clear("worker.Spill.IoUringSubmitError");
        manager.ShutdownAsync();
    });
    auto writeFuture = StartWrite(manager, "native-async", input.data(), input.size());
    auto write = WaitWrite(writeFuture);
    DS_ASSERT_OK(write.first);
    DS_ASSERT_OK(manager.FinishAsync("native-async", write.second, true));
    auto read = [&](size_t size, size_t offset) {
        auto ready = std::make_shared<SpillReadEvent>();
        auto completion = std::make_shared<SpillCompletion>(ready);
        auto rc = manager.LoadFromDiskAsync("native-async", output.data(), size, offset, [completion](auto result) {
            completion->CompleteOnce(std::move(result));
        });
        if (rc.IsError()) {
            return rc;
        }
        if (!ready->WaitUntil(std::chrono::steady_clock::now() + READ_COMPLETION_TIMEOUT)) {
            return Status(K_RUNTIME_ERROR, "Native async read did not complete");
        }
        return ready->Wait();
    };
    DS_ASSERT_OK(read(input.size(), 0));
    ASSERT_EQ(input, output);
    constexpr size_t offset = 4091;
    constexpr size_t partialSize = 5000;
    DS_ASSERT_OK(read(partialSize, offset));
    ASSERT_TRUE(std::equal(output.begin(), output.begin() + partialSize, input.begin() + offset));
    for (auto result : { "1*call(1)", "1*call(-5)" }) {
        DS_ASSERT_OK(inject::Set("worker.Spill.IoUringReadCompletionResult", result));
        EXPECT_EQ(read(input.size(), 0).GetCode(), K_IO_ERROR);
        DS_ASSERT_OK(inject::Clear("worker.Spill.IoUringReadCompletionResult"));
    }
    std::fill(output.begin(), output.end(), 0xa5);
    const auto untouched = output;
    DS_ASSERT_OK(inject::Set("worker.Spill.ChecksumResult", "1*call(4294967295)"));
    EXPECT_EQ(read(input.size(), 0).GetCode(), K_IO_ERROR);
    EXPECT_EQ(output, untouched);
    DS_ASSERT_OK(inject::Clear("worker.Spill.ChecksumResult"));
    DS_ASSERT_OK(read(input.size(), 0));
    ASSERT_EQ(input, output);
    EXPECT_EQ(manager.GetIoEngineSnapshot().readErrors, 2u);
    DS_ASSERT_OK(inject::Set("worker.Spill.IoUringSubmitError", "1*return(K_RUNTIME_ERROR)"));
    EXPECT_TRUE(read(input.size(), 0).IsError());
    DS_ASSERT_OK(inject::Clear("worker.Spill.IoUringSubmitError"));
    DS_ASSERT_OK(read(input.size(), 0));
    ASSERT_EQ(input, output);
    manager.ShutdownAsync();
    EXPECT_TRUE(read(input.size(), 0).IsError());
}

TEST_F(SpillFileManagerTest, RejectedReservationDoesNotReclaimAnotherObjectsDiskBytes)
{
    if (DirectIoUnavailable()) {
        GTEST_SKIP() << "Kernel or sandbox does not support io_uring";
    }
    constexpr char rejectPoint[] = "SpillIoEngine.EnqueueWrite.beforeEnqueue";
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_ASSERT_OK(manager.Init("./spill_RejectedReservationAccounting"));
    ASSERT_EQ(manager.GetAsyncBackend(), "direct_io_uring");
    auto drain = Raii([&manager, &rejectPoint] {
        (void)inject::Clear(rejectPoint);
        manager.ShutdownAsync();
    });
    const std::vector<uint8_t> input(132 * 1024, 0x53);
    auto written = WriteAsync(manager, "accounted-object", input);
    DS_ASSERT_OK(written.first);
    DS_ASSERT_OK(manager.FinishAsync("accounted-object", written.second, true));
    const auto beforeReject = totalSpillFileDiskSize.load();

    DS_ASSERT_OK(inject::Set(rejectPoint, "1*return(K_TRY_AGAIN)"));
    auto rejected = WriteAsync(manager, "rejected-object", input);
    ASSERT_EQ(rejected.first.GetCode(), K_TRY_AGAIN);
    DS_ASSERT_OK(inject::Clear(rejectPoint));
    DS_ASSERT_OK(manager.CompactFiles(1.0));
    EXPECT_EQ(totalSpillFileDiskSize.load(), beforeReject);
    DS_ASSERT_OK(manager.CompactFiles(1.0));
    EXPECT_EQ(totalSpillFileDiskSize.load(), beforeReject);
    std::vector<uint8_t> output(input.size());
    DS_ASSERT_OK(manager.LoadFromDisk("accounted-object", output.data(), output.size()));
    EXPECT_EQ(output, input);
}

TEST_F(SpillFileManagerTest, SyncWriteDoesNotBlockDeleteOfAnotherKeyInSameShard)
{
    auto *spill = WorkerOcSpill::Instance();
    spill->ResetForTest();
    const auto dirs = FLAGS_spill_directory;
    const auto mode = FLAGS_spill_io_mode;
    Raii restore([&] {
        spill->ResetForTest();
        FLAGS_spill_directory = dirs;
        FLAGS_spill_io_mode = mode;
    });
    FLAGS_spill_directory = "./spill_sync_write_collision";
    FLAGS_spill_io_mode = "buffered";
    DS_ASSERT_OK(spill->Init());
    constexpr size_t shards = 256;
    const std::string first = "sync-first";
    std::string other;
    for (size_t i = 0; i < 100000; ++i) {
        other = "sync-other-" + std::to_string(i);
        if (std::hash<std::string>{}(other) % shards == std::hash<std::string>{}(first) % shards) {
            break;
        }
    }
    ASSERT_EQ(std::hash<std::string>{}(other) % shards, std::hash<std::string>{}(first) % shards);
    const std::vector<uint8_t> input(128 * 1024, 0x4b);
    DS_ASSERT_OK(spill->Spill(other, input.data(), input.size(), true));
    constexpr char point[] = "worker.Spill.Sync";
    DS_ASSERT_OK(inject::Set(point, "1*pause()"));
    std::future<Status> write, remove;
    Raii unblock([&] { (void)inject::Clear(point); });
    write = std::async(std::launch::async, [&] { return spill->Spill(first, input.data(), input.size(), true); });
    const auto start = std::chrono::steady_clock::now();
    while (inject::GetExecuteCount(point) == 0 && std::chrono::steady_clock::now() - start < std::chrono::seconds(5)) {
        std::this_thread::yield();
    }
    ASSERT_GT(inject::GetExecuteCount(point), 0u);
    remove = std::async(std::launch::async, [&] { return spill->Delete(other); });
    EXPECT_EQ(remove.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    DS_ASSERT_OK(inject::Clear(point));
    DS_ASSERT_OK(write.get());
    DS_ASSERT_OK(remove.get());
}

TEST_F(SpillFileManagerTest, PendingReadPinsDeletedExtentUntilCompletion)
{
    if (DirectIoUnavailable()) {
        GTEST_SKIP() << "Kernel or sandbox does not support io_uring";
    }
    constexpr char pausePoint[] = "SpillFileManager.LoadFromDiskAsync.beforeSubmit";
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_ASSERT_OK(manager.Init("./spill_ReadPinsDeletedExtent"));
    ASSERT_EQ(manager.GetAsyncBackend(), "direct_io_uring");
    const std::vector<uint8_t> input(132 * 1024, 0x73);
    std::vector<uint8_t> output(input.size(), 0);
    auto written = WriteAsync(manager, "read-delete", input);
    DS_ASSERT_OK(written.first);
    DS_ASSERT_OK(manager.FinishAsync("read-delete", written.second, true));
    auto sentinel = WriteAsync(manager, "keep-file-open", input);
    DS_ASSERT_OK(sentinel.first);
    DS_ASSERT_OK(manager.FinishAsync("keep-file-open", sentinel.second, true));
    auto ready = std::make_shared<SpillReadEvent>();
    auto completed = std::make_shared<SpillCompletion>(ready);
    DS_ASSERT_OK(inject::Set(pausePoint, "1*pause()"));
    auto submitted = std::async(std::launch::async, [&] {
        return manager.LoadFromDiskAsync("read-delete", output.data(), output.size(), 0,
                                         [completed](auto rc) { completed->CompleteOnce(std::move(rc)); });
    });
    auto drain = Raii([&manager, &submitted, &pausePoint] {
        (void)inject::Clear(pausePoint);
        if (submitted.valid()) {
            submitted.wait();
        }
        manager.ShutdownAsync();
    });
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (inject::GetExecuteCount(pausePoint) == 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_GT(inject::GetExecuteCount(pausePoint), 0u);
    uint64_t removed = 0;
    DS_ASSERT_OK(manager.DeleteFromDisk("read-delete", removed));
    EXPECT_EQ(removed, input.size());
    DS_ASSERT_OK(manager.CompactFiles(1.0));
    DS_ASSERT_OK(inject::Clear(pausePoint));
    DS_ASSERT_OK(submitted.get());
    ASSERT_TRUE(ready->WaitUntil(std::chrono::steady_clock::now() + READ_COMPLETION_TIMEOUT));
    DS_ASSERT_OK(ready->Wait());
    EXPECT_EQ(output, input);
    EXPECT_EQ(manager.LoadFromDisk("read-delete", output.data(), output.size()).GetCode(), K_NOT_FOUND);
    manager.ShutdownAsync();
    DS_ASSERT_OK(manager.CompactFiles(1.0));
}

TEST_F(SpillFileManagerTest, FailedOldReadDoesNotInvalidateReplacementLocation)
{
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_ASSERT_OK(manager.Init("./spill_OldReadReplacement"));
    auto drain = Raii([&manager] {
        (void)inject::Clear("worker.Spill.ChecksumResult");
        manager.ShutdownAsync();
    });
    const std::vector<uint8_t> oldInput(132 * 1024, 0x31);
    const std::vector<uint8_t> newInput(oldInput.size(), 0x72);
    std::vector<uint8_t> output(oldInput.size(), 0);
    auto oldWrite = WriteAsync(manager, "replacement", oldInput, 1);
    DS_ASSERT_OK(oldWrite.first);
    DS_ASSERT_OK(manager.FinishAsync("replacement", oldWrite.second, true));
    ObjectLocation failedLocation;
    DS_ASSERT_OK(inject::Set("worker.Spill.ChecksumResult", "1*call(4294967295)"));
    EXPECT_EQ(manager.LoadFromDisk("replacement", output.data(), output.size(), 0, &failedLocation).GetCode(),
              K_IO_ERROR);
    DS_ASSERT_OK(inject::Clear("worker.Spill.ChecksumResult"));
    auto newWrite = WriteAsync(manager, "replacement", newInput, 2);
    DS_ASSERT_OK(newWrite.first);
    DS_ASSERT_OK(manager.FinishAsync("replacement", newWrite.second, true));
    EXPECT_EQ(manager.InvalidateObjectLocation("replacement", &failedLocation), 0u);
    DS_ASSERT_OK(manager.LoadFromDisk("replacement", output.data(), output.size()));
    EXPECT_EQ(output, newInput);
}

TEST_F(SpillFileManagerTest, FailedReadDoesNotPublishReusedIncompleteShm)
{
    SafeObjType entry(std::make_unique<ObjCacheShmUnit>());
    DS_ASSERT_OK(entry.WLock());
    auto unlock = Raii([&entry] { entry.WUnlock(); });
    constexpr size_t recordSize = 128 * 1024;
    constexpr size_t memoryLimit = 8 * 1024 * 1024;
    DS_ASSERT_OK(memory::Allocator::Instance()->Init(memoryLimit));
    Raii shutdown([] { memory::Allocator::Instance()->Shutdown(); });
    auto reused = std::make_shared<ShmUnit>();
    DS_ASSERT_OK(reused->AllocateMemory("", recordSize, false));
    entry->SetDataSize(recordSize);
    entry->SetShmUnit(reused);
    Raii release([&entry] { entry->SetShmUnit(nullptr); });
    entry->stateInfo.SetSpillState(true);
    entry->stateInfo.SetIncompleted(true);
    const std::string key = "failed-reused-shm";
    ReadKey readKey(key);
    ReadObjectKV object(readKey, entry);
    PreparedSpillRead read;
    DS_ASSERT_OK(PrepareSpilledObjectRead(object, nullptr, read, false));
    ASSERT_TRUE(read.needsRead);
    EXPECT_EQ(read.allocatedShmUnit, nullptr);
    EXPECT_EQ(read.buffer, reused->GetPointer());
    EXPECT_EQ(FinishSpilledObjectRead(object, nullptr, read, Status(K_IO_ERROR, "short read")).GetCode(), K_IO_ERROR);
    EXPECT_EQ(entry->GetShmUnit(), reused);
    EXPECT_TRUE(entry->stateInfo.IsIncomplete());
    EXPECT_FALSE(entry->IsShmUnitExistsAndComplete());
}

TEST_F(SpillFileManagerTest, IoUringCompletionWaitWakesForPendingRequests)
{
    if (IoUringUnavailable()) {
        GTEST_SKIP() << "Kernel or sandbox does not support io_uring";
    }
    SpillIoUring ring;
    DS_ASSERT_OK(ring.Init(16));
    const int wakeFd = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
    ASSERT_GE(wakeFd, 0);
    auto closeFd = Raii([wakeFd] { close(wakeFd); });
    auto wait = std::async(std::launch::async, [&] {
        SpillIoUring::Completion completion;
        return ring.WaitCompletion(completion, 5000, wakeFd);
    });
    const uint64_t notification = 1;
    ASSERT_EQ(write(wakeFd, &notification, sizeof(notification)), static_cast<ssize_t>(sizeof(notification)));
    ASSERT_EQ(wait.wait_for(std::chrono::seconds(1)), std::future_status::ready);
    EXPECT_EQ(wait.get().GetCode(), K_TRY_AGAIN);
}

TEST_F(SpillFileManagerTest, WorkerInvalidatesLocationAfterChecksumMismatch)
{
    auto *spill = WorkerOcSpill::Instance();
    spill->ResetForTest();
    EXPECT_FALSE(spill->HasAsyncReadBackend());
    const auto oldDirectories = FLAGS_spill_directory;
    const auto oldMode = FLAGS_spill_io_mode;
    auto restore = Raii([spill, oldDirectories, oldMode] {
        (void)inject::Clear("worker.Spill.ChecksumResult");
        (void)inject::Clear("SpillFileManager.beforeReadVerification");
        spill->ResetForTest();
        FLAGS_spill_directory = oldDirectories;
        FLAGS_spill_io_mode = oldMode;
    });
    FLAGS_spill_directory = "./spill_WorkerChecksumMismatch";
    FLAGS_spill_io_mode = "direct_io_uring";
    DS_ASSERT_OK(spill->Init());

    const std::string migrated(4096, 'm');
    DS_ASSERT_OK(spill->Spill("sync-migration", migrated.data(), migrated.size()));
    ASSERT_EQ(spill->GetObjectLocation("sync-migration"), SPILL_BUFFER);
    DS_ASSERT_OK(spill->RetireForReplacement("sync-migration", 1));
    EXPECT_EQ(spill->GetSpilledSize(), 0u);
    EXPECT_TRUE(spill->GetObjectLocation("sync-migration").empty());

    constexpr size_t recordSize = 132 * 1024;
    std::vector<uint8_t> buffer(recordSize, 0x2f);
    constexpr uint64_t version = 42;
    auto future = StartWrite(*spill, "worker-checksum-mismatch", buffer.data(), buffer.size(), version);
    auto result = WaitWrite(future);
    DS_EXPECT_OK(result.first);
    DS_EXPECT_OK(spill->FinishAsync("worker-checksum-mismatch", result.second, true, true));
    DS_ASSERT_OK(spill->RetireForReplacement("worker-checksum-mismatch", version + 1));
    ASSERT_FALSE(spill->GetObjectLocation("worker-checksum-mismatch").empty());

    std::vector<uint8_t> output(recordSize);
    auto sampleCount = []() -> uint64_t {
        if (auto manager = PerfManager::Instance()) {
            std::vector<std::pair<std::string, PerfInfo>> points;
            manager->GetPerfInfoList(points);
            for (const auto &point : points) {
                if (point.first == "WORKER_SPILL_GET") {
                    return point.second.count.load();
                }
            }
        }
        return 0;
    };
    const auto before = sampleCount();
    DS_ASSERT_OK(spill->Get("worker-checksum-mismatch", output.data(), output.size()));
    EXPECT_EQ(output, buffer);
    auto readAsync = [&] {
        auto result = std::make_shared<std::promise<Status>>();
        auto ready = result->get_future();
        spill->GetAsync("worker-checksum-mismatch", output.data(), output.size(), 0,
                        [result](Status rc) { result->set_value(std::move(rc)); });
        return ready;
    };
    const bool direct = spill->GetAsyncRuntimeSnapshot().ioEngine.readOps > 0;
    if (direct) {
        DS_ASSERT_OK(inject::Set("SpillFileManager.beforeReadVerification", "1*return(K_OUT_OF_MEMORY)"));
        auto failed = readAsync();
        ASSERT_EQ(failed.wait_for(std::chrono::seconds(5)), std::future_status::ready);
        EXPECT_EQ(failed.get().GetCode(), K_OUT_OF_MEMORY);
        auto next = readAsync();
        ASSERT_EQ(next.wait_for(std::chrono::seconds(5)), std::future_status::ready);
        DS_EXPECT_OK(next.get());
        EXPECT_EQ(output, buffer);
    }
    DS_ASSERT_OK(inject::Set("worker.Spill.ChecksumResult", "1*call(4294967295)"));
    ASSERT_EQ(spill->Get("worker-checksum-mismatch", output.data(), output.size()).GetCode(), K_IO_ERROR);
    ASSERT_TRUE(spill->GetObjectLocation("worker-checksum-mismatch").empty());
    EXPECT_TRUE(spill->IsCorrupt("worker-checksum-mismatch", version));
    DS_ASSERT_OK(spill->RetireForReplacement("worker-checksum-mismatch", version + 1));
    EXPECT_TRUE(spill->IsCorrupt("worker-checksum-mismatch", version));
    DS_ASSERT_OK(spill->RetireForReplacement("worker-checksum-mismatch", version));
    EXPECT_FALSE(spill->IsCorrupt("worker-checksum-mismatch", version));
    ASSERT_EQ(spill->GetSpilledSize(), 0u);
    DS_ASSERT_OK(spill->Delete("worker-checksum-mismatch"));
    DS_ASSERT_OK(spill->Delete("worker-checksum-mismatch"));
    EXPECT_EQ(spill->GetSpilledSize(), 0u);

    std::promise<std::pair<Status, ObjectLocation>> rewritten;
    auto rewriteFuture = rewritten.get_future();
    DS_ASSERT_OK(spill->SubmitAsync(
        "worker-checksum-mismatch", buffer.data(), buffer.size(),
        [&rewritten](const Status &rc, const auto &location) { rewritten.set_value({ rc, *location }); }));
    auto rewrite = rewriteFuture.get();
    DS_ASSERT_OK(rewrite.first);
    DS_ASSERT_OK(spill->FinishAsync("worker-checksum-mismatch", rewrite.second, true, true));
    EXPECT_FALSE(spill->IsCorrupt("worker-checksum-mismatch", version));
    EXPECT_EQ(spill->GetSpilledSize(), recordSize);
    DS_ASSERT_OK(inject::Set("worker.Spill.ChecksumResult", "1*call(4294967295)"));
    auto asyncRead = readAsync();
    ASSERT_EQ(asyncRead.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    if (direct) {
        EXPECT_EQ(asyncRead.get().GetCode(), K_IO_ERROR);
    } else {
        EXPECT_EQ(asyncRead.get().GetCode(), K_NOT_SUPPORTED);
        EXPECT_EQ(spill->Get("worker-checksum-mismatch", output.data(), output.size()).GetCode(), K_IO_ERROR);
    }
    EXPECT_TRUE(spill->GetObjectLocation("worker-checksum-mismatch").empty());
    auto missing = readAsync();
    ASSERT_EQ(missing.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    EXPECT_EQ(missing.get().GetCode(), K_IO_ERROR);
    EXPECT_EQ(spill->GetSpilledSize(), 0u);
    DS_ASSERT_OK(spill->Delete("worker-checksum-mismatch"));
    EXPECT_FALSE(spill->IsCorrupt("worker-checksum-mismatch", rewrite.second.objectVersion));
    EXPECT_EQ(spill->GetSpilledSize(), 0u);
    spill->ShutdownAsync();
    auto stopped = readAsync();
    ASSERT_EQ(stopped.wait_for(std::chrono::seconds(0)), std::future_status::ready);
    EXPECT_EQ(stopped.get().GetCode(), K_INTERRUPTED);
    if (PerfManager::Instance() != nullptr) {
        // Both modes sample the initial and corrupt synchronous reads, checksum failure, miss and shutdown.
        // Direct mode also samples the failed verification and the subsequent successful asynchronous read.
        EXPECT_EQ(sampleCount() - before, direct ? 7u : 5u);
    }
    EXPECT_FALSE(spill->GetAsyncRuntimeSnapshot().HasPendingWork());
}

TEST_F(SpillFileManagerTest, BufferedFallbackPublishesAfterWriteCompletion)
{
    auto restore = Raii([] { (void)inject::Clear("worker.Spill.IoUringInitError"); });
    DS_ASSERT_OK(inject::Set("worker.Spill.IoUringInitError", "return(K_RUNTIME_ERROR)"));
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_EXPECT_OK(manager.Init("./spill_BufferedWriteCompletion"));
    ASSERT_EQ(manager.GetAsyncBackend(), "buffered_async_pwrite");

    constexpr size_t recordSize = 132 * 1024;
    std::vector<uint8_t> buffer(recordSize, 0x27);
    auto result = WriteAsync(manager, "buffered-write-completed", buffer);
    DS_EXPECT_OK(result.first);

    auto stats = manager.GetAsyncIoStats();
    ASSERT_EQ(stats.completedOps, 1u);
    ASSERT_EQ(stats.completedBytes, recordSize);
    ASSERT_EQ(stats.failedOps, 0u);
    ASSERT_EQ(stats.batches, 1u);

    DS_EXPECT_OK(manager.FinishAsync("buffered-write-completed", result.second, true));
    std::vector<uint8_t> output(recordSize);
    DS_EXPECT_OK(manager.LoadFromDisk("buffered-write-completed", output.data(), output.size()));
    ASSERT_EQ(output, buffer);
    manager.ShutdownAsync();
}

TEST_F(SpillFileManagerTest, BufferedBatchSyncFailureRejectsBothWritesAndAllowsRetry)
{
    constexpr char point[] = "worker.Spill.SyncError";
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions(2, 2, 2000000));
    DS_ASSERT_OK(manager.Init("./spill_BufferedBatchSyncFailure"));
    Raii restore([&] { (void)inject::Clear(point); });
    const std::vector<uint8_t> data(32 * 1024, 0x39);
    auto submit = [&](const std::string &key) {
        return StartWrite(manager, key, data.data(), data.size());
    };
    const auto initial = totalSpillFileDiskSize.load();
    DS_ASSERT_OK(inject::Set(point, "return()"));
    for (bool retry : { false, true }) {
        auto first = submit("first");
        auto second = submit("second");
        for (auto item : { std::make_pair("first", &first), std::make_pair("second", &second) }) {
            ASSERT_EQ(item.second->wait_for(std::chrono::seconds(5)), std::future_status::ready);
            auto result = item.second->get();
            if (retry) {
                DS_ASSERT_OK(result.first);
                DS_ASSERT_OK(manager.FinishAsync(item.first, result.second, true));
                std::vector<uint8_t> output(data.size());
                DS_ASSERT_OK(manager.LoadFromDisk(item.first, output.data(), output.size()));
                EXPECT_EQ(data, output);
            } else {
                EXPECT_EQ(result.first.GetCode(), K_IO_ERROR);
                EXPECT_EQ(manager.FinishAsync(item.first, result.second, true).GetCode(), K_NOT_READY);
                DS_ASSERT_OK(manager.FinishAsync(item.first, result.second, false));
                EXPECT_TRUE(manager.GetObjectLocation(item.first).empty());
            }
        }
        EXPECT_FALSE(manager.GetAsyncRuntimeSnapshot().HasPendingWork());
        if (!retry) {
            EXPECT_EQ(inject::GetExecuteCount(point), 1u);
            EXPECT_EQ(totalSpillFileDiskSize.load(), initial + 2 * data.size());
            DS_ASSERT_OK(inject::Clear(point));
            DS_ASSERT_OK(manager.CompactFiles(1.0));
            DS_ASSERT_OK(manager.CompactFiles(1.0));
            EXPECT_EQ(totalSpillFileDiskSize.load(), initial);
        }
    }
    auto stats = manager.GetAsyncIoStats();
    EXPECT_EQ(stats.batches, 2u);
    EXPECT_EQ(stats.completedOps, 2u);
    EXPECT_EQ(stats.failedOps, 2u);
}

TEST_F(SpillFileManagerTest, ShutdownSealsPartialBatchAndCompletesFuture)
{
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions(32, 64, 60 * 1000 * 1000));
    DS_EXPECT_OK(manager.Init("./spill_ShutdownSealsPartialBatch"));
    constexpr size_t recordSize = 132 * 1024;
    void *buffer = nullptr;
    ASSERT_EQ(posix_memalign(&buffer, 4096, recordSize), 0);
    auto freeBuffer = Raii([buffer] { free(buffer); });
    std::memset(buffer, 0x18, recordSize);
    auto future = StartWrite(manager, "shutdown-partial", buffer, recordSize);
    manager.ShutdownAsync();
    ASSERT_EQ(future.wait_for(std::chrono::seconds(1)), std::future_status::ready);
    auto result = WaitWrite(future);
    DS_EXPECT_OK(result.first);
    DS_EXPECT_OK(manager.FinishAsync("shutdown-partial", result.second, true));
}

TEST_F(SpillFileManagerTest, AsyncQueueCapacityIncludesWriteCompletedUnconsumedRequest)
{
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions(1, 1));
    DS_EXPECT_OK(manager.Init("./spill_AsyncQueueCapacity"));
    constexpr size_t recordSize = 132 * 1024;
    void *buffer = nullptr;
    ASSERT_EQ(posix_memalign(&buffer, 4096, recordSize), 0);
    auto freeBuffer = Raii([buffer] { free(buffer); });
    std::memset(buffer, 0x39, recordSize);
    auto future = StartWrite(manager, "queue-first", buffer, recordSize);
    auto result = WaitWrite(future);
    DS_EXPECT_OK(result.first);
    Status secondRc =
        manager.SubmitAsync("queue-second", buffer, recordSize, [](const Status &, const auto &) {});
    ASSERT_EQ(secondRc.GetCode(), StatusCode::K_TRY_AGAIN);
    DS_EXPECT_OK(manager.FinishAsync("queue-first", result.second, true));
    manager.ShutdownAsync();
}

TEST_F(SpillFileManagerTest, AsyncQueueAllowsSingleObjectLargerThanByteBudget)
{
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_EXPECT_OK(manager.Init("./spill_AsyncQueueAllowsLargeObject"));

    constexpr size_t recordSize = 8 * 1024 * 1024 + 4096;
    void *buffer = nullptr;
    ASSERT_EQ(posix_memalign(&buffer, 4096, recordSize), 0);
    auto freeBuffer = Raii([buffer] { free(buffer); });
    std::memset(buffer, 0x51, recordSize);
    auto future = StartWrite(manager, "large-object", buffer, recordSize);
    auto result = WaitWrite(future);
    DS_EXPECT_OK(result.first);
    DS_EXPECT_OK(manager.FinishAsync("large-object", result.second, true));
    manager.ShutdownAsync();
}

TEST_F(SpillFileManagerTest, OversizedSpillReturnsWholeObject)
{
    auto options = DirectIoOptions();
    options.bouncePoolBytes = 64 * 1024;
    SpillFileManager manager(0, spillIoCounters_, options);
    DS_ASSERT_OK(manager.Init("./spill_OversizedSpillReturnsWholeObject"));
    std::vector<uint8_t> data(options.bouncePoolBytes + 1, 0x73);
    std::vector<uint8_t> output(data.size(), 0);
    DS_ASSERT_OK(manager.Spill("scale-in", data.data(), data.size()));
    DS_ASSERT_OK(manager.LoadFromDisk("scale-in", output.data(), output.size()));
    EXPECT_EQ(data, output);
    data.back() = 0x82;
    auto write = WriteAsync(manager, "reclaim", data, 7);
    DS_ASSERT_OK(write.first);
    EXPECT_TRUE(write.second.checksumValid);
    DS_ASSERT_OK(manager.FinishAsync("reclaim", write.second, true));
    DS_ASSERT_OK(manager.LoadFromDisk("reclaim", output.data(), output.size()));
    EXPECT_EQ(data, output);
}

TEST_F(SpillFileManagerTest, PunchedAsyncFileRetiresAfterRollover)
{
    const auto oldLimit = FLAGS_spill_file_max_size_mb;
    constexpr char unlinkPoint[] = "worker.Spill.UnlinkRetiredFile";
    Raii restore([&] {
        FLAGS_spill_file_max_size_mb = oldLimit;
        (void)inject::Clear(unlinkPoint);
        (void)inject::Clear("worker.Spill.IoUringInitError");
    });
    FLAGS_spill_file_max_size_mb = 1;
    DS_ASSERT_OK(inject::Set("worker.Spill.IoUringInitError", "return(K_RUNTIME_ERROR)"));
    const std::string directory = "./spill_PunchedAsyncFileRetiresAfterRollover";
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_ASSERT_OK(manager.Init(directory));
    const auto initial = totalSpillFileDiskSize.load();
    std::vector<uint8_t> data(600 * 1024, 0x51);
    std::vector<uint8_t> output(data.size());
    auto write = WriteAsync(manager, "live", data);
    DS_ASSERT_OK(write.first);
    DS_ASSERT_OK(manager.FinishAsync("live", write.second, true));
    uint64_t removed;
    for (size_t round = 0; round < 3; ++round) {
        const auto oldPath = write.second.path;
        DS_ASSERT_OK(manager.DeleteFromDisk("live", removed));
        DS_ASSERT_OK(manager.CompactFiles(1.0));
        ASSERT_EQ(totalSpillFileDiskSize.load(), initial);
        ASSERT_TRUE(FileExist(oldPath));

        ++data.front();
        write = WriteAsync(manager, "live", data);
        DS_ASSERT_OK(write.first);
        DS_ASSERT_OK(manager.FinishAsync("live", write.second, true));
        ASSERT_NE(oldPath, write.second.path);
        ASSERT_EQ(manager.GetFileCountForTest(DEFAULT_TENANT_ID), 2u);
        DS_ASSERT_OK(inject::Set(unlinkPoint, "call(" + std::to_string(EIO) + ")"));
        DS_ASSERT_OK(manager.CompactFiles(1.0));
        EXPECT_GT(inject::GetExecuteCount(unlinkPoint), 0u);
        EXPECT_TRUE(FileExist(oldPath));
        EXPECT_EQ(manager.GetFileCountForTest(DEFAULT_TENANT_ID), 1u);

        DS_ASSERT_OK(inject::Clear(unlinkPoint));
        DS_ASSERT_OK(manager.CompactFiles(1.0));
        EXPECT_FALSE(FileExist(oldPath));
        EXPECT_EQ(WorkerOcSpill::GetSpilledFileName(directory).size(), 1u);
        EXPECT_EQ(totalSpillFileDiskSize.load(), initial + data.size());
        DS_ASSERT_OK(manager.LoadFromDisk("live", output.data(), output.size()));
        EXPECT_EQ(output, data);
    }
    DS_ASSERT_OK(manager.DeleteFromDisk("live", removed));
    DS_ASSERT_OK(manager.CompactFiles(1.0));
    EXPECT_EQ(totalSpillFileDiskSize.load(), initial);
}

TEST_F(SpillFileManagerTest, UnsupportedHolePunchReclaimsFilesOnLastDelete)
{
    constexpr char point[] = "worker.Spill.PunchHoleErrno";
    constexpr char closePoint[] = "worker.Spill.CloseErrno";
    auto cleanup = Raii([&] {
        (void)inject::Clear(point);
        (void)inject::Clear(closePoint);
        (void)inject::Clear("worker.Spill.IoUringInitError");
    });
    DS_ASSERT_OK(inject::Set("worker.Spill.IoUringInitError", "return(K_RUNTIME_ERROR)"));
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_ASSERT_OK(manager.Init("./spill_UnsupportedHolePunch"));
    const std::vector<uint8_t> data(64 * 1024, 0x23);
    auto first = WriteAsync(manager, "first", data);
    DS_ASSERT_OK(first.first);
    DS_ASSERT_OK(manager.FinishAsync("first", first.second, true));
    auto second = WriteAsync(manager, "second", data);
    DS_ASSERT_OK(second.first);
    DS_ASSERT_OK(manager.FinishAsync("second", second.second, true));
    ASSERT_EQ(first.second.path, second.second.path);
    DS_ASSERT_OK(inject::Set(point, "call(" + std::to_string(EOPNOTSUPP) + ")"));
    const auto oldLimit = FLAGS_spill_file_open_limit;
    Raii restoreLimit([&] { FLAGS_spill_file_open_limit = oldLimit; });
    FLAGS_spill_file_open_limit = static_cast<uint64_t>(openFdCount.load()) + 2;
    DS_ASSERT_OK(inject::Set(closePoint, "call(" + std::to_string(EINTR) + ")"));
    uint64_t removed;
    DS_ASSERT_OK(manager.DeleteFromDisk("first", removed));
    DS_ASSERT_OK(manager.CompactFiles(1.0));
    EXPECT_EQ(inject::GetExecuteCount(closePoint), 1u);
    DS_ASSERT_OK(inject::Clear(closePoint));
    DS_ASSERT_OK(manager.CompactFiles(1.0));
    EXPECT_EQ(inject::GetExecuteCount(point), 1u);
    std::vector<uint8_t> output(data.size());
    DS_ASSERT_OK(manager.LoadFromDisk("second", output.data(), output.size()));
    EXPECT_EQ(output, data);
    DS_ASSERT_OK(manager.DeleteFromDisk("second", removed));
    DS_ASSERT_OK(manager.CompactFiles(1.0));
    EXPECT_FALSE(FileExist(first.second.path));
    auto third = WriteAsync(manager, "third", data);
    DS_ASSERT_OK(third.first);
    DS_ASSERT_OK(manager.FinishAsync("third", third.second, true));
    DS_ASSERT_OK(manager.DeleteFromDisk("third", removed));
    DS_ASSERT_OK(manager.CompactFiles(1.0));
    EXPECT_FALSE(FileExist(third.second.path));
    EXPECT_EQ(inject::GetExecuteCount(point), 1u);
}

TEST_F(SpillFileManagerTest, BufferedRolloverCanReachFifthDirectory)
{
    auto *worker = WorkerOcSpill::Instance();
    worker->ResetForTest();
    const auto directories = FLAGS_spill_directory;
    const auto mode = FLAGS_spill_io_mode;
    const auto fileSize = FLAGS_spill_file_max_size_mb;
    Raii restore([&] {
        worker->ResetForTest();
        FLAGS_spill_directory = directories;
        FLAGS_spill_io_mode = mode;
        FLAGS_spill_file_max_size_mb = fileSize;
    });
    FLAGS_spill_file_max_size_mb = 1;
    FLAGS_spill_io_mode = "buffered";
    FLAGS_spill_directory = "./spill_five_a,./spill_five_b,./spill_five_c,./spill_five_d,./spill_five_e";
    DS_ASSERT_OK(worker->Init());
    const std::string payload(1024 * 1024, 's');
    std::unordered_set<std::string> paths;
    const auto roots = WorkerOcSpill::ParseGFlagDirectories();
    for (size_t i = 0; paths.size() < roots.size() && i < 128; ++i) {
        const auto key = "round_robin_" + std::to_string(i);
        DS_ASSERT_OK(worker->Spill(key, payload.data(), payload.size()));
        for (const auto &root : roots) {
            if (worker->GetObjectLocation(key).find(root + SPILL_PATH_PREFIX + "/") == 0) {
                paths.insert(root);
            }
        }
    }
    EXPECT_EQ(paths.size(), roots.size());
}

TEST_F(SpillFileManagerTest, BufferedSyncFailurePreservesPublishedFileDuringCompaction)
{
    const auto oldLimit = FLAGS_spill_file_max_size_mb;
    auto restore = Raii([&] {
        FLAGS_spill_file_max_size_mb = oldLimit;
        (void)inject::Clear("worker.Spill.UnlinkRetiredFile");
        (void)inject::Clear("worker.Spill.SyncError");
        (void)inject::Set("worker.Spill.Sync", "return()");
    });
    FLAGS_spill_file_max_size_mb = 1;
    SpillFileManager manager(0, spillIoCounters_);
    DS_ASSERT_OK(manager.Init("./spill_BufferedSyncFailure"));
    std::vector<uint8_t> data(512 * 1024, 0x32);
    const uint64_t initial = totalSpillFileDiskSize.load();
    DS_ASSERT_OK(manager.Spill("a", data.data(), data.size()));
    const auto path = manager.GetObjectLocation("a");
    DS_ASSERT_OK(inject::Set("worker.Spill.Sync", "off"));
    DS_ASSERT_OK(inject::Set("worker.Spill.SyncError", "return()"));
    EXPECT_EQ(manager.Spill("b", data.data(), data.size()).GetCode(), K_IO_ERROR);
    EXPECT_TRUE(manager.GetObjectLocation("b").empty());
    EXPECT_EQ(totalSpillFileDiskSize.load(), initial + 2 * data.size());
    DS_ASSERT_OK(inject::Clear("worker.Spill.SyncError"));
    data.front() = 0x55;
    DS_ASSERT_OK(manager.Spill("c", data.data(), data.size()));
    DS_ASSERT_OK(inject::Set("worker.Spill.SyncError", "return()"));
    DS_ASSERT_OK(inject::Set("worker.Spill.UnlinkRetiredFile", "call(5)"));
    EXPECT_EQ(manager.CompactFiles(0.1).GetCode(), K_IO_ERROR);
    EXPECT_EQ(manager.GetObjectLocation("a"), path);
    EXPECT_EQ(totalSpillFileDiskSize.load(), initial + 4 * data.size());
    DS_ASSERT_OK(inject::Clear("worker.Spill.UnlinkRetiredFile"));
    DS_ASSERT_OK(manager.CompactFiles(1.0));
    EXPECT_EQ(totalSpillFileDiskSize.load(), initial + 3 * data.size());
    DS_ASSERT_OK(inject::Clear("worker.Spill.SyncError"));
    DS_ASSERT_OK(inject::Set("worker.Spill.UnlinkRetiredFile", "call(5)"));
    DS_ASSERT_OK(manager.CompactFiles(0.1));
    EXPECT_TRUE(FileExist(path));
    EXPECT_EQ(totalSpillFileDiskSize.load(), initial + 4 * data.size());
    DS_ASSERT_OK(inject::Clear("worker.Spill.UnlinkRetiredFile"));
    DS_ASSERT_OK(manager.CompactFiles(1.0));
    EXPECT_FALSE(FileExist(path));
    EXPECT_TRUE(manager.GetObjectLocation("b").empty());
    EXPECT_EQ(totalSpillFileDiskSize.load(), initial + 2 * data.size());
    std::vector<uint8_t> output(data.size());
    DS_ASSERT_OK(manager.LoadFromDisk("c", output.data(), output.size()));
    EXPECT_EQ(output, data);
    data.front() = 0x32;
    DS_ASSERT_OK(manager.LoadFromDisk("a", output.data(), output.size()));
    EXPECT_EQ(output, data);
}

TEST_F(SpillFileManagerTest, SmallObjectFlushPreservesBufferOnSyncFailure)
{
    std::shared_ptr<SpillFileManager> fileMgr = std::make_shared<SpillFileManager>(0, spillIoCounters_);
    fileMgr->Init("./spill_SmallObjectFlushPreservesBufferOnSyncFailure");

    const size_t objectSize = 10 * 1024;
    const size_t bufferedObjectCount = SpillFileManager::LARGE_OBJ_SIZE_THRESHOLD / objectSize;
    const std::string data(objectSize, 's');
    const std::string preservedKey = "preserved_key";
    const std::string failedKey = "failed_key";

    for (size_t i = 0; i < bufferedObjectCount; i++) {
        const std::string key = i == 0 ? preservedKey : "buffered_" + std::to_string(i);
        DS_EXPECT_OK(fileMgr->Spill(key, const_cast<char *>(data.data()), data.size()));
    }

    ASSERT_TRUE(inject::Set("worker.Spill.Sync", "off").IsOk());
    ASSERT_TRUE(inject::Set("worker.Spill.SyncError", "return()").IsOk());
    auto restoreSyncInject = Raii([]() {
        (void)inject::Set("worker.Spill.Sync", "return()");
        (void)inject::Clear("worker.Spill.SyncError");
    });
    Status rc = fileMgr->Spill(failedKey, const_cast<char *>(data.data()), data.size());
    EXPECT_EQ(rc.GetCode(), K_IO_ERROR);

    std::string loaded(objectSize, '\0');
    DS_EXPECT_OK(fileMgr->LoadFromDisk(preservedKey, loaded.data(), loaded.size()));
    ASSERT_EQ(loaded, data);
    EXPECT_TRUE(fileMgr->GetObjectLocation(failedKey).empty());
}

TEST_F(SpillFileManagerTest, FailedSmallFlushCanRetryWithoutGrowingTheBuffer)
{
    const uint64_t limit = FLAGS_spill_size_limit;
    Raii restore([&] { FLAGS_spill_size_limit = limit; });
    SpillFileManager manager(0, spillIoCounters_);
    DS_ASSERT_OK(manager.Init("./spill_bounded_small_retries"));
    std::string data(10 * 1024, 's'), output(data.size(), ' ');
    constexpr size_t count = 102;
    for (size_t i = 0; i < count; ++i) {
        DS_ASSERT_OK(manager.Spill(std::to_string(i), data.data(), data.size()));
    }
    FLAGS_spill_size_limit = 512 * 1024;
    for (size_t i = 0; i < 512; ++i) {
        ASSERT_EQ(manager.Spill("retry", data.data(), data.size()).GetCode(), K_NO_SPACE);
    }
    FLAGS_spill_size_limit = limit;
    DS_ASSERT_OK(manager.Spill("retry", data.data(), data.size()));
    for (size_t i = 0; i < count; ++i) {
        DS_ASSERT_OK(manager.LoadFromDisk(std::to_string(i), output.data(), output.size()));
        ASSERT_EQ(output, data);
    }
}

TEST_F(SpillFileManagerTest, UnfilledFailedFileReleasesCreditAfterCleanup)
{
    const auto limit = FLAGS_spill_size_limit;
    Raii restore([&] {
        FLAGS_spill_size_limit = limit;
        (void)inject::Clear("worker.Spill.SyncError");
        (void)inject::Set("worker.Spill.Sync", "return()");
    });
    DS_ASSERT_OK(inject::Set("worker.Spill.Sync", "off"));
    std::vector<uint8_t> data(512 * 1024, 0x4c);
    for (const size_t liveBytes : { 0u, 256u * 1024 }) {
        SCOPED_TRACE(liveBytes);
        SpillFileManager manager(0, spillIoCounters_);
        DS_ASSERT_OK(manager.Init("./spill_failed_unfilled"));
        const auto before = totalSpillFileDiskSize.load();
        FLAGS_spill_size_limit = before + 1024 * 1024;
        if (liveBytes != 0) {
            DS_ASSERT_OK(manager.Spill("live", data.data(), liveBytes));
        }
        DS_ASSERT_OK(inject::Set("worker.Spill.SyncError", "return()"));
        EXPECT_EQ(manager.Spill("failed", data.data(), data.size()).GetCode(), K_IO_ERROR);
        DS_ASSERT_OK(inject::Clear("worker.Spill.SyncError"));
        ASSERT_EQ(manager.GetFileCountForTest(DEFAULT_TENANT_ID), 1u);
        EXPECT_EQ(totalSpillFileDiskSize.load(), before + liveBytes + data.size());
        if (liveBytes != 0) {
            uint64_t removed = 0;
            DS_ASSERT_OK(manager.DeleteFromDisk("live", removed));
            EXPECT_EQ(removed, liveBytes);
        }
        EXPECT_EQ(manager.Spill("failed", data.data(), data.size()).GetCode(), K_NO_SPACE);
        DS_ASSERT_OK(manager.CompactFiles(0.5));
        EXPECT_EQ(manager.GetFileCountForTest(DEFAULT_TENANT_ID), 0u);
        EXPECT_EQ(totalSpillFileDiskSize.load(), before);
        DS_ASSERT_OK(manager.Spill("failed", data.data(), data.size()));
        DS_ASSERT_OK(manager.CompactFiles(0.5));
        EXPECT_EQ(totalSpillFileDiskSize.load(), before + data.size());
        uint64_t removed = 0;
        DS_ASSERT_OK(manager.DeleteFromDisk("failed", removed));
        DS_ASSERT_OK(manager.CompactFiles(0.5));
        EXPECT_EQ(totalSpillFileDiskSize.load(), before);
    }
}

TEST_F(SpillFileManagerTest, ThrowingFileCallbackDoesNotRepeatOrBlockNextRequest)
{
    DS_ASSERT_OK(inject::Set("worker.Spill.IoUringInitError", "return(K_IO_ERROR)"));
    Raii restore([] { (void)inject::Clear("worker.Spill.IoUringInitError"); });
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_ASSERT_OK(manager.Init("./spill_throwing_callback"));
    std::atomic<uint32_t> calls{ 0 };
    std::vector<uint8_t> data(4096, 0x42);
    std::promise<ObjectLocation> first;
    auto finished = first.get_future();
    DS_ASSERT_OK(manager.SubmitAsync("first", data.data(), data.size(), [&](const Status &rc, const auto &loc) {
        EXPECT_TRUE(rc.IsOk());
        ++calls;
        first.set_value(*loc);
        throw std::runtime_error("injected completion exception");
    }));
    ASSERT_EQ(finished.wait_for(std::chrono::seconds(2)), std::future_status::ready);
    DS_ASSERT_OK(manager.FinishAsync("first", finished.get(), true));
    auto second = WriteAsync(manager, "second", data);
    DS_ASSERT_OK(second.first);
    DS_ASSERT_OK(manager.FinishAsync("second", second.second, true));
    manager.ShutdownAsync();
    EXPECT_EQ(calls.load(), 1u);
    EXPECT_EQ(manager.GetAsyncIoStats().pwriteOps, 2u);
    EXPECT_EQ(manager.GetIoEngineSnapshot().writeCqes, 0u);
}

TEST_F(SpillFileManagerTest, ProbeRemovesOnlyItsOwnFile)
{
    if (DirectIoUnavailable()) {
        GTEST_SKIP() << "io_uring unavailable";
    }
    const std::string dir = "./spill_probe_ownership";
    DS_ASSERT_OK(CreateDir(dir, true, 0700));
    const auto path = dir + "/.spill-direct-probe-sentinel";
    int fd = open(path.c_str(), O_CREAT | O_TRUNC | O_RDWR, 0600);
    ASSERT_GE(fd, 0);
    Raii cleanup([&] {
        close(fd);
        (void)unlink(path.c_str());
        (void)inject::Clear("worker.Spill.ProbeName");
        (void)inject::Clear("worker.Spill.ProbeReadOpen");
    });
    ASSERT_EQ(write(fd, "keep", 4), 4);
    DS_ASSERT_OK(inject::Set("worker.Spill.ProbeName", "call()"));
    {
        SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
        DS_ASSERT_OK(manager.Init(dir));
        EXPECT_EQ(manager.GetAsyncBackend(), "buffered_async_pwrite");
        EXPECT_TRUE(FileExist(path));
        char bytes[4];
        ASSERT_EQ(pread(fd, bytes, sizeof(bytes), 0), 4);
        EXPECT_EQ(std::string(bytes, sizeof(bytes)), "keep");
    }
    ASSERT_EQ(unlink(path.c_str()), 0);
    DS_ASSERT_OK(inject::Set("worker.Spill.ProbeReadOpen", "return(K_IO_ERROR)"));
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_ASSERT_OK(manager.Init(dir));
    EXPECT_FALSE(FileExist(path));
}

TEST_F(SpillFileManagerTest, PressureCountsQueuedAndReservedBytesOnce)
{
    auto *worker = WorkerOcSpill::Instance();
    worker->ResetForTest();
    const auto limit = FLAGS_spill_size_limit;
    const auto directory = FLAGS_spill_directory;
    const auto mode = FLAGS_spill_io_mode;
    Raii restore([&] {
        worker->ResetForTest();
        FLAGS_spill_size_limit = limit;
        FLAGS_spill_directory = directory;
        FLAGS_spill_io_mode = mode;
        (void)inject::Clear("worker.Spill.Write");
    });
    constexpr size_t unit = 1024;
    FLAGS_spill_size_limit = 1024 * unit;
    FLAGS_spill_directory = "./spill_pressure_once";
    FLAGS_spill_io_mode = "buffered";
    DS_ASSERT_OK(worker->Init());
    std::vector<char> data(800 * unit, 'p');
    DS_ASSERT_OK(worker->Spill("base", data.data(), data.size()));
    std::atomic<size_t> waiting{ 80 * unit };
    EXPECT_FALSE(worker->IsSpaceExceed(0.95, 20 * unit, &waiting));
    DS_ASSERT_OK(inject::Set("worker.Spill.Write", "1*sleep(300)"));
    auto write = std::async(std::launch::async, [&] {
        waiting.store(0);
        return worker->Spill("reserved", data.data(), 80 * unit);
    });
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (!inject::GetExecuteCount("worker.Spill.Write") && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    EXPECT_EQ(inject::GetExecuteCount("worker.Spill.Write"), 1u);
    EXPECT_FALSE(worker->IsSpaceExceed(0.95, 20 * unit, &waiting));
    EXPECT_TRUE(worker->IsSpaceExceed(0.95, 100 * unit, &waiting));
    DS_ASSERT_OK(write.get());
}

TEST_F(SpillFileManagerTest, FailedAlignedAllocationRefundsTheReadBudget)
{
    SpillReadBufferPool pool;
    std::shared_ptr<uint8_t> output;
    DS_ASSERT_OK(inject::Set("worker.Spill.AlignedAllocationError", "call(12)"));
    Raii clear([] { (void)inject::Clear("worker.Spill.AlignedAllocationError"); });
    EXPECT_EQ(pool.Allocate(4096, 4096, 4096, output).GetCode(), K_OUT_OF_MEMORY);
    EXPECT_EQ(pool.Used(), 0u);
    DS_ASSERT_OK(inject::Clear("worker.Spill.AlignedAllocationError"));
    DS_ASSERT_OK(pool.Allocate(4096, 4096, 4096, output));
    EXPECT_EQ(pool.Used(), 4096u);
    output.reset();
    EXPECT_EQ(pool.Used(), 0u);
}

TEST_F(SpillFileManagerTest, SmallBufferTailIsReusedAfterEachRejection)
{
    SpillBuffer buffer;
    const std::string data(10 * 1024, 'p');
    buffer.Append("retained", data.data(), data.size());
    for (int i = 0; i < 512; ++i) {
        buffer.Append("rejected", data.data(), data.size());
        buffer.Remove("rejected");
        ASSERT_EQ(buffer.Size(), data.size());
        ASSERT_EQ(buffer.LiveBytes(), data.size());
    }
}

TEST_F(SpillFileManagerTest, UnalignedRpcReadsSurviveEngineFailure)
{
    if (DirectIoUnavailable()) {
        GTEST_SKIP() << "io_uring unavailable";
    }
    DS_ASSERT_OK(memory::Allocator::Instance()->Init(8 * 1024 * 1024));
    const auto oldLimit = FLAGS_spill_file_open_limit;
    const auto oldFileSize = FLAGS_spill_file_max_size_mb;
    Raii restore([&] {
        memory::Allocator::Instance()->Shutdown();
        FLAGS_spill_file_open_limit = oldLimit;
        FLAGS_spill_file_max_size_mb = oldFileSize;
        (void)inject::Clear("worker.Spill.IoUringSubmitError");
    });
    for (const bool forceReopen : { false, true }) {
        FLAGS_spill_file_open_limit = forceReopen ? 1 : oldLimit;
        FLAGS_spill_file_max_size_mb = 1;
        SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
        const std::string key = forceReopen ? "reopen" : "cached";
        DS_ASSERT_OK(manager.Init("./spill_rpc_failure_" + key));
        ASSERT_EQ(manager.GetAsyncBackend(), "direct_io_uring");
        const size_t size = 65 * 1024;
        std::vector<uint8_t> value(size);
        for (size_t i = 0; i < size; ++i) {
            value[i] = static_cast<uint8_t>(i);
        }
        auto saved = WriteAsync(manager, key, value);
        DS_ASSERT_OK(saved.first);
        DS_ASSERT_OK(manager.FinishAsync(key, saved.second, true));
        if (forceReopen) {
            // Roll the current file so the old descriptor can be closed under the FD cap.
            auto other = WriteAsync(manager, "rollover", std::vector<uint8_t>(1024 * 1024, 1));
            DS_ASSERT_OK(other.first);
            DS_ASSERT_OK(manager.FinishAsync("rollover", other.second, true));
            EXPECT_FALSE(IsFileOpenInCurrentProcess(saved.second.path));
        }
        DS_ASSERT_OK(inject::Set("worker.Spill.IoUringSubmitError", "1*return(K_IO_ERROR)"));
        std::vector<uint8_t> first(size);
        EXPECT_TRUE(manager.LoadFromDisk(key, first.data(), size).IsError());
        DS_ASSERT_OK(inject::Clear("worker.Spill.IoUringSubmitError"));
        for (size_t offset : { size_t{ 0 }, size_t{ 4093 } }) {
            std::vector<RpcMessage> messages;
            DS_ASSERT_OK(manager.LoadFromDisk(key, messages, size - offset, offset));
            size_t cursor = offset;
            for (auto &msg : messages) {
                ASSERT_LE(cursor + msg.Size(), size);
                ASSERT_EQ(memcmp(msg.Data(), value.data() + cursor, msg.Size()), 0);
                cursor += msg.Size();
            }
            ASSERT_EQ(cursor, size);
        }
        manager.ShutdownAsync();
        std::vector<RpcMessage> stopped;
        EXPECT_TRUE(manager.LoadFromDisk(key, stopped, size).IsError());
    }
}

TEST_F(SpillFileManagerTest, WriteHelperPreservesRejectionAndLateCallbackLifetime)
{
    struct DeferredWrite {
        Status admission;
        SpillFileManager::AsyncWriteCallback complete;
        Status SubmitAsync(const std::string &, const void *, size_t, SpillFileManager::AsyncWriteCallback callback,
                           uint64_t)
        {
            if (admission.IsOk()) {
                complete = std::move(callback);
            }
            return admission;
        }
    } stub;
    stub.admission = Status(K_NO_SPACE, "forced refusal");
    auto rejected = StartWrite(stub, "rejected", nullptr, 0);
    EXPECT_EQ(WaitWrite(rejected, std::chrono::milliseconds(0)).first.GetCode(), K_NO_SPACE);
    stub.admission = Status::OK();
    {
        auto delayed = StartWrite(stub, "delayed", nullptr, 0);
        EXPECT_EQ(WaitWrite(delayed, std::chrono::milliseconds(0)).first.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    }
    ASSERT_TRUE(stub.complete);
    EXPECT_NO_THROW(stub.complete(Status::OK(), std::make_shared<ObjectLocation>()));
}

TEST_F(SpillFileManagerTest, ProbeMismatchIsNotAnEnvironmentSkip)
{
    if (DirectIoUnavailable()) {
        GTEST_SKIP() << "Kernel or test filesystem lacks Direct I/O support";
    }
    DS_ASSERT_OK(inject::Set("worker.Spill.CorruptProbeRead", "1*call()"));
    Raii clear([] { (void)inject::Clear("worker.Spill.CorruptProbeRead"); });
    SpillFileManager manager(0, spillIoCounters_, DirectIoOptions());
    DS_ASSERT_OK(manager.Init("./spill_mismatching_probe"));
    EXPECT_EQ(inject::GetExecuteCount("worker.Spill.CorruptProbeRead"), 1u);
    EXPECT_NE(manager.GetAsyncBackend(), "direct_io_uring");
    EXPECT_FALSE(DirectIoUnavailable());
}

TEST_F(SpillFileManagerTest, InvalidDirectAlignmentIsRejectedAtInit)
{
    auto options = DirectIoOptions();
    options.directAlignment = 12288;
    SpillFileManager manager(0, spillIoCounters_, options);
    EXPECT_EQ(manager.Init("./spill_bad_alignment").GetCode(), K_INVALID);
}

TEST_F(SpillFileManagerTest, TestTenantIsolation1)
{
    std::shared_ptr<SpillFileManager> fileMgr_ = std::make_shared<SpillFileManager>(0, spillIoCounters_);
    const std::string spillDirectory = "./spill_TestTenantIsolation1";
    fileMgr_->Init(spillDirectory);

    // No tenant id, big object, spill to file.
    std::string key1 = "key_1";
    std::string data1 = RandomData().GetRandomString(1024 * 1024);
    DS_EXPECT_OK(fileMgr_->Spill(key1, data1.data(), data1.size()));
    ASSERT_TRUE(fileMgr_->GetObjectLocation(key1).find(spillDirectory + "/" + DEFAULT_TENANT_ID + "/")
                != std::string::npos);
    std::string out1;
    out1.resize(data1.size());
    DS_EXPECT_OK(fileMgr_->LoadFromDisk(key1, const_cast<char *>(out1.data()), out1.size(), 0));
    ASSERT_EQ(data1, out1);
    uint64_t decSize1;
    DS_EXPECT_OK(fileMgr_->DeleteFromDisk(key1, decSize1));
    ASSERT_EQ(decSize1, data1.size());

    // No tenant id, small object, spill to buffer.
    std::string key2 = "key_2";
    std::string data2 = RandomData().GetRandomString(1024);
    DS_EXPECT_OK(fileMgr_->Spill(key2, data2.data(), data2.size()));
    ASSERT_TRUE(fileMgr_->GetObjectLocation(key2).find(SPILL_BUFFER) != std::string::npos);
    std::string out2;
    out2.resize(data2.size());
    DS_EXPECT_OK(fileMgr_->LoadFromDisk(key2, const_cast<char *>(out2.data()), out2.size(), 0));
    ASSERT_EQ(data2, out2);
    uint64_t decSize2;
    DS_EXPECT_OK(fileMgr_->DeleteFromDisk(key2, decSize2));
    ASSERT_EQ(decSize2, data2.size());
}

TEST_F(SpillFileManagerTest, TestTenantIsolation2)
{
    std::shared_ptr<SpillFileManager> fileMgr_ = std::make_shared<SpillFileManager>(0, spillIoCounters_);
    const std::string spillDirectory = "./spill_TestTenantIsolation2";
    fileMgr_->Init(spillDirectory);
    std::string tenantId = "tenant123";

    // Has tenant id, big object, spill to file.
    std::string key1 = tenantId + K_SEPARATOR + "key_1";
    std::string data1 = RandomData().GetRandomString(1024 * 1024);
    DS_EXPECT_OK(fileMgr_->Spill(key1, data1.data(), data1.size()));
    ASSERT_TRUE(fileMgr_->GetObjectLocation(key1).find(spillDirectory + "/" + tenantId + "/")
                != std::string::npos);
    std::string out1;
    out1.resize(data1.size());
    DS_EXPECT_OK(fileMgr_->LoadFromDisk(key1, const_cast<char *>(out1.data()), out1.size(), 0));
    ASSERT_EQ(data1, out1);
    uint64_t decSize1;
    DS_EXPECT_OK(fileMgr_->DeleteFromDisk(key1, decSize1));
    ASSERT_EQ(decSize1, data1.size());

    // Has tenant id, small object, spill to file.
    std::string key2 = tenantId + K_SEPARATOR + "key_2";
    std::string data2 = RandomData().GetRandomString(1024);
    DS_EXPECT_OK(fileMgr_->Spill(key2, data2.data(), data2.size()));
    ASSERT_TRUE(fileMgr_->GetObjectLocation(key2).find(tenantId) != std::string::npos);
    std::string out2;
    out2.resize(data2.size());
    DS_EXPECT_OK(fileMgr_->LoadFromDisk(key2, const_cast<char *>(out2.data()), out2.size(), 0));
    ASSERT_EQ(data2, out2);
    uint64_t decSize2;
    DS_EXPECT_OK(fileMgr_->DeleteFromDisk(key2, decSize2));
    ASSERT_EQ(decSize2, data2.size());
}

TEST_F(SpillFileManagerTest, TestTenantIsolation3)
{
    std::shared_ptr<SpillFileManager> fileMgr_ = std::make_shared<SpillFileManager>(0, spillIoCounters_);
    const std::string spillDirectory = "./spill_TestTenantIsolation3";
    fileMgr_->Init(spillDirectory);
    std::string tenantId = "/tenant/1/2/3";
    std::string key1 = tenantId + K_SEPARATOR + "key_1";
    std::replace(tenantId.begin(), tenantId.end(), '/', '_');
    std::string data1 = RandomData().GetRandomString(1024 * 1024);

    // Spill path is ./spill/_tenant_1_2_3/UUID.
    DS_EXPECT_OK(fileMgr_->Spill(key1, data1.data(), data1.size()));
    ASSERT_TRUE(fileMgr_->GetObjectLocation(key1).find(spillDirectory + "/" + tenantId + "/")
                != std::string::npos);
    std::string out1;
    out1.resize(data1.size());
    DS_EXPECT_OK(fileMgr_->LoadFromDisk(key1, const_cast<char *>(out1.data()), out1.size(), 0));
    ASSERT_EQ(data1, out1);
    uint64_t decSize1;
    DS_EXPECT_OK(fileMgr_->DeleteFromDisk(key1, decSize1));
    ASSERT_EQ(decSize1, data1.size());
}

TEST_F(SpillFileManagerTest, LEVEL1_TestSpillBuffer)
{
    std::shared_ptr<SpillFileManager> fileMgr_ = std::make_shared<SpillFileManager>(0, spillIoCounters_);
    fileMgr_->Init("./spill_TestSpillBuffer");
    std::vector<size_t> sizeArray = { 10, 100, 1024, 10240, 102400 };
    int maxLoop = 100;
    int spillSize = 10 * 1024 * 1024;
    for (const auto &size : sizeArray) {
        std::vector<std::string> data;
        int loop = std::min<int>(spillSize / size, maxLoop);
        for (int i = 0; i < loop; i++) {
            std::string tmp = RandomData().GetPartRandomString(size, 10);
            data.emplace_back(tmp);
        }
        Timer timer;
        for (int i = 0; i < loop; i++) {
            std::string objectKey = "key_" + std::to_string(i);
            DS_EXPECT_OK(fileMgr_->Spill(objectKey, data[i].data(), data[i].size()));
        }
        auto writeTime = static_cast<uint64_t>(timer.ElapsedMilliSecond());

        char *buff = (char *)malloc(size);
        timer.Reset();
        for (int i = 0; i < loop; i++) {
            std::string objectKey = "key_" + std::to_string(i);
            DS_EXPECT_OK(fileMgr_->LoadFromDisk(objectKey, buff, size, 0));
            std::string out(buff, size);
            ASSERT_EQ(data[i], out);
        }
        auto readTime = static_cast<uint64_t>(timer.ElapsedMilliSecond());
        free(buff);

        timer.Reset();
        for (int i = 0; i < loop; i++) {
            std::string objectKey = "key_" + std::to_string(i);
            uint64_t decSize;
            DS_EXPECT_OK(fileMgr_->DeleteFromDisk(objectKey, decSize));
            ASSERT_EQ(decSize, size);
        }
        auto delTime = static_cast<uint64_t>(timer.ElapsedMilliSecond());
        LOG(INFO) << FormatString("size=%ld, loop=%ld, write time=%ld, read time=%ld, del time=%ld", size, loop,
                                  writeTime, readTime, delTime);
        PerfManager::Instance()->PrintPerfLog();
        PerfManager::Instance()->ResetPerfLog();
    }
}

TEST_F(SpillFileManagerTest, DISABLED_TestSpillBuffer2)
{
    std::shared_ptr<SpillFileManager> fileMgr_ = std::make_shared<SpillFileManager>(0, spillIoCounters_);
    fileMgr_->Init("./spill_TestSpillBuffer2");
    int loop = 100;
    std::vector<size_t> sizeArray = { 10, 100, 1024, 10240, 102400 };

    std::unordered_map<std::string, std::string> data;
    for (int i = 0; i < loop; i++) {
        for (const auto &size : sizeArray) {
            std::string objKey = "key_" + std::to_string(i) + "_" + std::to_string(size);
            std::string tmp = RandomData().GetRandomString(size);
            data.emplace(objKey, tmp);
        }
    }

    for (int i = 0; i < loop; i++) {
        for (const auto &size : sizeArray) {
            std::string objKey = "key_" + std::to_string(i) + "_" + std::to_string(size);
            ASSERT_EQ(data.count(objKey), static_cast<size_t>(1));
            DS_EXPECT_OK(fileMgr_->Spill(objKey, data[objKey].data(), data[objKey].size()));
        }
    }

    for (int i = 0; i < loop; i++) {
        for (const auto &size : sizeArray) {
            char *buff = (char *)malloc(size);
            std::string objKey = "key_" + std::to_string(i) + "_" + std::to_string(size);
            DS_EXPECT_OK(fileMgr_->LoadFromDisk(objKey, buff, size, 0));
            std::string out(buff, size);
            ASSERT_EQ(data[objKey], out);
            free(buff);
        }
    }

    for (int i = 0; i < loop; i++) {
        for (const auto &size : sizeArray) {
            std::string objKey = "key_" + std::to_string(i) + "_" + std::to_string(size);
            uint64_t decSize;
            DS_EXPECT_OK(fileMgr_->DeleteFromDisk(objKey, decSize));
            ASSERT_EQ(decSize, size);
        }
    }
}

TEST_F(SpillFileManagerTest, OpenFileLimitTest)
{
    FLAGS_spill_file_max_size_mb = 10;
    FLAGS_spill_file_open_limit = 1;
    std::string data = RandomData().GetPartRandomString(20 * 1024 * 1024, 10);

    std::shared_ptr<SpillFileManager> fileMgr = std::make_shared<SpillFileManager>(0, spillIoCounters_);
    fileMgr->Init("./spill_OpenFileLimitTest");

    std::string key0 = "key_1";
    DS_EXPECT_OK(fileMgr->Spill(key0, data.data(), data.size()));
    std::string key2 = "key_2";
    DS_EXPECT_OK(fileMgr->Spill(key2, data.data(), data.size()));

    ASSERT_FALSE(IsFileOpenInCurrentProcess(fileMgr->GetObjectLocation(key0)));
    ASSERT_TRUE(IsFileOpenInCurrentProcess(fileMgr->GetObjectLocation(key2)));

    std::string out;
    out.resize(data.size());
    DS_EXPECT_OK(fileMgr->LoadFromDisk(key0, const_cast<char *>(out.data()), out.size(), 0));
    ASSERT_EQ(out, data);
    DS_EXPECT_OK(fileMgr->LoadFromDisk(key2, const_cast<char *>(out.data()), out.size(), 0));
    ASSERT_EQ(out, data);

    uint64_t decSize;
    DS_EXPECT_OK(fileMgr->DeleteFromDisk(key0, decSize));
    DS_EXPECT_OK(fileMgr->DeleteFromDisk(key2, decSize));
}

TEST_F(SpillFileManagerTest, TestCloneSpillBuffer)
{
    SpillBuffer buffer;
    const int loop = 1000;
    const uint32_t minSize = 8;
    const uint32_t maxSize = 1024;
    std::vector<std::pair<std::string, bool>> dataList;
    for (int i = 0; i < loop; i++) {
        auto size = RandomData().GetRandomUint32(minSize, maxSize);
        std::string tmp = RandomData().GetPartRandomString(size, 10);
        dataList.emplace_back(tmp, true);
        std::string objectKey = "object-" + std::to_string(i);
        buffer.Append(objectKey, tmp.data(), tmp.size());
    }

    size_t remainingSize = 0;
    size_t remainingCount = 0;
    const uint32_t count = 2;
    for (int i = 0; i < loop; i++) {
        if (RandomData().GetRandomUint32(0, maxSize) > maxSize / count) {
            std::string objectKey = "object-" + std::to_string(i);
            buffer.Remove(objectKey);
            dataList[i].second = false;
        } else {
            remainingSize += dataList[i].first.size();
            remainingCount += 1;
        }
    }

    SpillBuffer copyBuffer;
    buffer.CloneTo(copyBuffer);
    ASSERT_EQ(copyBuffer.Size(), remainingSize);
    ASSERT_EQ(copyBuffer.GetIndex().size(), remainingCount);
    for (int i = 0; i < loop; i++) {
        if (dataList[i].second) {
            auto size = dataList[i].first.size();
            std::string objectKey = "object-" + std::to_string(i);
            LOG(INFO) << objectKey;
            auto buff = std::make_unique<char[]>(size);
            DS_ASSERT_OK(copyBuffer.CopyTo(objectKey, buff.get(), size, 0));
            std::string out(buff.get(), size);
            ASSERT_EQ(dataList[i].first, out);
        }
    }
}

TEST_F(SpillFileManagerTest, OffsetReadSpilledObject)
{
    int maxFileSizeMb = 10;
    FLAGS_spill_file_max_size_mb = maxFileSizeMb;
    FLAGS_spill_file_open_limit = 1;
    int dataSize1 = 1024 * 1024 * 2;
    int dataSize2 = 64;
    std::string data1 = RandomData().GetRandomString(dataSize1);
    std::string data2 = RandomData().GetRandomString(dataSize2);

    std::shared_ptr<SpillFileManager> fileMgr = std::make_shared<SpillFileManager>(0, spillIoCounters_);
    fileMgr->Init("./spill_OffsetReadSpilledObject");

    int loopCount = 10;
    std::vector<std::pair<std::string, std::string>> keys;
    for (int i = 0; i < loopCount; i++) {
        std::string key1 = "key1_" + std::to_string(i);
        DS_EXPECT_OK(fileMgr->Spill(key1, data1.data(), data1.size()));
        keys.emplace_back(std::make_pair(key1, data1));

        std::string key2 = "key2_" + std::to_string(i);
        DS_EXPECT_OK(fileMgr->Spill(key2, data2.data(), data2.size()));
        keys.emplace_back(std::make_pair(key2, data2));
    }

    for (auto kv : keys) {
        const auto &data = kv.second;
        // Test invalid size
        auto ptr = std::make_unique<char[]>(data.size());
        DS_EXPECT_NOT_OK(fileMgr->LoadFromDisk(kv.first, ptr.get(), 0, 1));

        // Test invalid offset
        DS_EXPECT_NOT_OK(fileMgr->LoadFromDisk(kv.first, ptr.get(), 1, data.size()));

        // Test read
        std::vector<std::pair<size_t, size_t>> offsetInfos = {
            { 0, data.size() }, { 0, 1 }, { data.size() - 1, 1 }, { 0, 10 }, { 16, 32 }, { data.size() - 10, 10 }
        };
        for (auto info : offsetInfos) {
            size_t readOffset = info.first;
            size_t readSize = info.second;
            DS_EXPECT_OK(fileMgr->LoadFromDisk(kv.first, ptr.get(), readSize, readOffset));
            std::string val(ptr.get(), readSize);
            ASSERT_EQ(val, data.substr(readOffset, readSize));
        }
    }
}

class SpillRequestHandlerTest : public CommonTest {
public:
    WorkerOcSpill *handler;

    void SetUp()
    {
        CommonTest::SetUp();
        FLAGS_spill_directory = "./spill" + GetStringUuid();
        FLAGS_v = 1;
        handler = WorkerOcSpill::Instance();
        DS_EXPECT_OK(handler->Init());
    }

    void TearDown() override
    {
        (void)inject::Clear("worker.Spill.Write");
        handler->ResetForTest();
        CommonTest::TearDown();
    }

    void CompactSmallObjFile()
    {
        size_t size = 512 * 1024;
        int loop = 3600;
        int mode = 256;
        std::string data(size, 's');
        std::unordered_set<int> objectKeys;
        for (int i = 0; i < loop; i++) {
            std::string objectKey = "key_small_obj" + std::to_string(i);
            data[0] = (char)i % mode;
            objectKeys.insert(i);
            DS_EXPECT_OK(handler->Spill(objectKey, const_cast<char *>(data.data()), data.size()));
        }

        std::string loadData;
        loadData.reserve(size);
        std::mt19937 gen((unsigned int)time(NULL));
        int minValue = 1;
        int maxValue = 10;
        int threshold = 6;
        std::uniform_int_distribution<int> distribute(minValue, maxValue);
        for (int i = 0; i < loop; i++) {
            std::string objectKey = "key_small_obj" + std::to_string(i);
            if (distribute(gen) <= threshold) {
                DS_EXPECT_OK(handler->Delete(objectKey));
                objectKeys.erase(i);
            }
        }

        int sleepTimeSec = 10;
        sleep(sleepTimeSec);
        for (auto i : objectKeys) {
            std::string objectKey = "key_small_obj" + std::to_string(i);
            data[0] = (char)i % mode;
            DS_EXPECT_OK(handler->Get(objectKey, const_cast<char *>(loadData.data()), size, 0));
            ASSERT_EQ(memcmp(loadData.c_str(), data.c_str(), size), 0);
            DS_EXPECT_OK(handler->Delete(objectKey));
        }
    }

    void GetAndDelWhenCompact()
    {
        size_t size = 512 * 1024;
        int loop = 3600;
        std::string data(size, 's');
        std::unordered_set<int> objectKeys;
        std::string loadData;
        loadData.reserve(size);
        std::mt19937 gen((unsigned int)time(NULL));
        int minValue = 1;
        int maxValue = 100;
        int mode = 256;
        std::uniform_int_distribution<int> distribute(minValue, maxValue);
        for (int i = 0; i < loop; i++) {
            std::string objectKey = "key_small_obj" + std::to_string(i);
            data[0] = (char)i % mode;
            objectKeys.insert(i);
            DS_EXPECT_OK(handler->Spill(objectKey, const_cast<char *>(data.data()), data.size()));
            int tmpThreshold = 60;
            if (distribute(gen) <= tmpThreshold) {
                DS_EXPECT_OK(handler->Delete(objectKey));
                objectKeys.erase(i);
            }
        }

        int sleepSec = 8;
        sleep(sleepSec);
        Timer timer;
        while (true) {
            std::unordered_set<int> objectKeysCopy(objectKeys.begin(), objectKeys.end());
            for (auto i : objectKeysCopy) {
                std::string objectKey = "key_small_obj" + std::to_string(i);
                data[0] = (char)i % mode;
                DS_EXPECT_OK(handler->Get(objectKey, const_cast<char *>(loadData.data()), size, 0));
                ASSERT_EQ(memcmp(loadData.c_str(), data.c_str(), size), 0);
                int tmpThreshold = 5;
                if (distribute(gen) <= tmpThreshold) {
                    DS_EXPECT_OK(handler->Delete(objectKey));
                    objectKeys.erase(i);
                }
            }
            std::string data1(size, 'A');
            int tmpLoop = 20;
            for (int i = 0; i < tmpLoop; i++) {
                const int tmp = 10000;
                std::string objectKey = "key_small_obj" + std::to_string(i + tmp);
                data1[0] = (char)(i + tmp) % mode;
                DS_EXPECT_OK(handler->Spill(objectKey, const_cast<char *>(data1.data()), data1.size()));
                DS_EXPECT_OK(handler->Get(objectKey, const_cast<char *>(loadData.data()), size, 0));
                ASSERT_EQ(memcmp(loadData.c_str(), data1.c_str(), size), 0);
                DS_EXPECT_OK(handler->Delete(objectKey));
            }
            auto costTime = static_cast<uint64_t>(timer.ElapsedMilliSecond());
            const uint64_t tmpThreshold = 1000 * 10;
            if (costTime > tmpThreshold) {
                break;
            }
        }
    }

    void GetAndDelWhenFallocate()
    {
        size_t size = 2 * 1024 * 1024;
        std::string data(size, 's');
        std::unordered_set<int> objectKeys;
        std::string loadData;
        loadData.reserve(size);
        std::mt19937 gen((unsigned int)time(NULL));
        int minValue = 1;
        int maxValue = 100;
        std::uniform_int_distribution<int> distribute(minValue, maxValue);
        int tmpLoop = 100;
        int mode = 256;
        for (int i = 0; i < tmpLoop; i++) {
            std::string objectKey = "key_small_obj" + std::to_string(i);
            data[0] = (char)i % mode;
            objectKeys.insert(i);
            DS_EXPECT_OK(handler->Spill(objectKey, const_cast<char *>(data.data()), data.size()));
            const int tmpThreshold = 50;
            if (distribute(gen) <= tmpThreshold) {
                DS_EXPECT_OK(handler->Delete(objectKey));
                objectKeys.erase(i);
            }
        }
        handler->ForceCompact();
        int sleepSec = 3;
        sleep(sleepSec);
        Timer timer;
        while (true) {
            std::unordered_set<int> objectKeysCopy(objectKeys.begin(), objectKeys.end());
            for (auto i : objectKeysCopy) {
                std::string objectKey = "key_small_obj" + std::to_string(i);
                data[0] = (char)i % mode;
                DS_EXPECT_OK(handler->Get(objectKey, const_cast<char *>(loadData.data()), size, 0));
                ASSERT_EQ(memcmp(loadData.c_str(), data.c_str(), size), 0);
                const int tmpThreshold = 5;
                if (distribute(gen) <= tmpThreshold) {
                    DS_EXPECT_OK(handler->Delete(objectKey));
                    objectKeys.erase(i);
                }
            }
            std::string data1(size, 'A');
            int loop = 10;
            for (int i = 0; i < loop; i++) {
                static const int tmpValue = 10000;
                std::string objectKey = "key_small_obj" + std::to_string(i + tmpValue);
                data1[0] = (char)(i + tmpValue) % mode;
                DS_EXPECT_OK(handler->Spill(objectKey, const_cast<char *>(data1.data()), data1.size()));
                DS_EXPECT_OK(handler->Get(objectKey, const_cast<char *>(loadData.data()), size, 0));
                ASSERT_EQ(memcmp(loadData.c_str(), data1.c_str(), size), 0);
                DS_EXPECT_OK(handler->Delete(objectKey));
            }
            handler->ForceCompact();
            auto costTime = static_cast<uint64_t>(timer.ElapsedMilliSecond());
            uint64_t timeThreshold = 1000 * 6;
            if (costTime > timeThreshold) {
                break;
            }
        }
    }

    void FallocateLargeObjFile01()
    {
        DS_ASSERT_OK(inject::Set("worker.Spill.Write", "return(K_OK)"));
        size_t size = 50 * 1024 * 1024;
        std::string data(size, 'l');
        size_t size2 = 1024 * 1024;
        std::string data1(size2, 'l');
        const int loop1 = 40;
        for (int i = 0; i < loop1; i++) {
            std::string objectKey = "key_large_obj" + std::to_string(i);
            DS_EXPECT_OK(handler->Spill(objectKey, const_cast<char *>(data.data()), data.size()));
            std::string objectKey2 = "key_large_obj_" + std::to_string(i);
            DS_EXPECT_OK(handler->Spill(objectKey2, const_cast<char *>(data1.data()), data1.size()));
        }
        std::string loadData;
        loadData.reserve(size);
        const int loop2 = 20;
        for (int i = 0; i < loop2; i++) {
            std::string objectKey = "key_large_obj" + std::to_string(i);
            DS_EXPECT_OK(handler->Delete(objectKey));
        }
        handler->ForceCompact();
        int sleepSec = 1;
        sleep(sleepSec);
        const int begin = 20;
        const int end = 40;
        for (int i = begin; i < end; i++) {
            std::string objectKey = "key_large_obj" + std::to_string(i);
            DS_EXPECT_OK(handler->Delete(objectKey));
        }
        handler->ForceCompact();
        // wait fallocate
        sleep(sleepSec);
    }
};

TEST_F(SpillRequestHandlerTest, EXCLUSIVE_CopyAndSplitBufferTest)
{
    RandomData random;
    size_t size = 2 * 1024L * 1024L * 1024L + 1024L * 1024L;
    std::string data = random.GetPartRandomString(size, 10);

    DS_ASSERT_OK(datasystem::memory::Allocator::Instance()->Init(size * 3));
    std::vector<RpcMessage> messages;
    DS_ASSERT_OK(CopyAndSplitBuffer(DEFAULT_TENANT_ID, data.data(), size, messages));

    size_t offset = 0;
    for (size_t i = 0; i < messages.size(); i++) {
        ASSERT_TRUE(offset + messages[i].Size() <= size);
        int ret = memcmp(data.data() + offset, messages[i].Data(), messages[i].Size());
        offset += messages[i].Size();
        ASSERT_EQ(ret, 0);
    }

    ASSERT_EQ(offset, size);
}

TEST_F(SpillRequestHandlerTest, TestSpillFile)
{
    std::string fileURL;
    std::string objectKey = "ThisisAObject";
    std::string content = "Test1234567890";
    std::string load;
    load.reserve(content.size());
    DS_EXPECT_OK(handler->Spill(objectKey, const_cast<char *>(content.data()), content.size()));
    DS_EXPECT_OK(handler->Get(objectKey, const_cast<char *>(load.data()), content.size()));
    std::string objectKey2 = "ThisisAObject2";
    std::string content2 = "ABCDEFGHIJKLMZ";
    DS_EXPECT_OK(handler->Spill(objectKey2, const_cast<char *>(content2.data()), content2.size()));
    DS_EXPECT_OK(handler->Get(objectKey2, const_cast<char *>(load.data()), content2.size()));
    DS_EXPECT_OK(handler->Delete(objectKey));
    DS_EXPECT_OK(handler->Delete(objectKey2));
}

TEST_F(SpillRequestHandlerTest, TestSpillFileDeleteAndAddAgain)
{
    std::string fileURL;
    std::string objectKey = "ThisisAObject";
    std::string content = "Test1234567890";
    std::string load;
    load.reserve(content.size());
    DS_EXPECT_OK(handler->Spill(objectKey, const_cast<char *>(content.data()), content.size()));
    DS_EXPECT_OK(handler->Get(objectKey, const_cast<char *>(load.data()), content.size()));
    std::string objectKey2 = "ThisisAObject2";
    std::string content2 = "ABCDEFGHIJKLMZ";
    DS_EXPECT_OK(handler->Spill(objectKey2, const_cast<char *>(content2.data()), content2.size()));
    DS_EXPECT_OK(handler->Get(objectKey2, const_cast<char *>(load.data()), content2.size()));
    DS_EXPECT_OK(handler->Delete(objectKey));
    DS_EXPECT_OK(handler->Delete(objectKey2));
    DS_EXPECT_OK(handler->Spill(objectKey, const_cast<char *>(content.data()), content.size()));
    DS_EXPECT_OK(handler->Spill(objectKey2, const_cast<char *>(content2.data()), content2.size()));
    DS_EXPECT_OK(handler->Get(objectKey2, const_cast<char *>(load.data()), content2.size()));
    DS_EXPECT_OK(handler->Get(objectKey, const_cast<char *>(load.data()), content.size()));
    DS_EXPECT_OK(handler->Delete(objectKey));
    DS_EXPECT_OK(handler->Delete(objectKey2));
}

TEST_F(SpillRequestHandlerTest, TestSpillMultiFileConcurrent1)
{
    // Test concurrent group 1
    std::string fileURL;
    std::string objectKey = "ThisisAObject";
    std::string content = "Test1234567890";
    int threadNum = 1024;
    std::atomic<int> okCount(0);
    std::atomic<int> notOkCount(0);
    std::vector<std::thread> clientThreads(threadNum);
    for (int i = 0; i < threadNum; ++i) {
        clientThreads[i] = std::thread([this, &objectKey, &content, &notOkCount, &okCount, i]() {
            std::ostringstream objKeyss;
            objKeyss << objectKey << i;
            auto rc = handler->Spill(objKeyss.str(), const_cast<char *>(content.data()), content.size());
            if (rc.IsError()) {
                notOkCount.fetch_add(1);
                LOG(INFO) << rc.GetCode() << ", " << rc.GetMsg();
            } else {
                okCount.fetch_add(1);
            }
        });
    }

    for (auto &t : clientThreads) {
        t.join();
    }

    EXPECT_EQ(okCount, threadNum);
}

TEST_F(SpillRequestHandlerTest, LEVEL1_TestSpillMultiFileConcurrent2)
{
    int loopPerThread = 5000;
    int threadNum = 10;
    std::vector<std::thread> threads(threadNum);
    std::vector<std::string> data;
    for (int i = 1; i <= threadNum; i++) {
        std::string tmp = RandomData().GetRandomString(i * 10);
        data.emplace_back(tmp);
    }

    Timer timer;
    for (int i = 0; i < threadNum; ++i) {
        threads[i] = std::thread([this, i, loopPerThread, data]() {
            for (int j = 0; j < loopPerThread; j++) {
                std::string objKey = "key_" + std::to_string(i) + "_" + std::to_string(j);
                DS_ASSERT_OK(handler->Spill(objKey, const_cast<char *>(data[i].data()), data[i].size()));
            }
        });
    }
    for (auto &t : threads) {
        t.join();
    }
    auto writeTime = static_cast<uint64_t>(timer.ElapsedMilliSecond());

    timer.Reset();
    for (int i = 0; i < threadNum; ++i) {
        threads[i] = std::thread([this, i, loopPerThread, data]() {
            size_t size = data[i].size();
            char *buff = (char *)malloc(size);
            for (int j = 0; j < loopPerThread; j++) {
                std::string objKey = "key_" + std::to_string(i) + "_" + std::to_string(j);
                DS_ASSERT_OK(handler->Get(objKey, buff, size));
                std::string out(buff, size);
                ASSERT_EQ(data[i], out);
            }
            free(buff);
        });
    }
    for (auto &t : threads) {
        t.join();
    }
    auto readTime = static_cast<uint64_t>(timer.ElapsedMilliSecond());

    timer.Reset();
    for (int i = 0; i < threadNum; ++i) {
        threads[i] = std::thread([this, i, loopPerThread]() {
            for (int j = 0; j < loopPerThread; j++) {
                std::string objKey = "key_" + std::to_string(i) + "_" + std::to_string(j);
                DS_ASSERT_OK(handler->Delete(objKey));
            }
        });
    }
    for (auto &t : threads) {
        t.join();
    }
    auto delTime = static_cast<uint64_t>(timer.ElapsedMilliSecond());
    LOG(INFO) << "write time = " << writeTime << ", read time = " << readTime << ", delete time = " << delTime;
}

TEST_F(SpillRequestHandlerTest, TestSpillBigObject)
{
    size_t size = 200 * 1024 * 1024;
    std::string data(size, 'a');
    for (int i = 0; i < 10; i++) {
        std::string objectKey = "key_" + std::to_string(i);
        DS_EXPECT_OK(handler->Spill(objectKey, const_cast<char *>(data.data()), data.size()));
    }
    for (int i = 0; i < 10; i++) {
        std::string objectKey = "key_" + std::to_string(i);
        DS_EXPECT_OK(handler->Delete(objectKey));
    }
    auto files = handler->GetSpilledFileName(FLAGS_spill_directory + SPILL_PATH_PREFIX);
    ASSERT_TRUE(files.empty());
}

TEST_F(SpillRequestHandlerTest, TestSpillBigObject2)
{
    auto size = static_cast<size_t>(2.3 * 1024UL * 1024UL * 1024UL);
    std::string data(size, 'a');
    std::string objectKey = "key_0";
    DS_EXPECT_OK(handler->Spill(objectKey, const_cast<char *>(data.data()), data.size()));
    std::string loadData;
    loadData.reserve(size);
    DS_EXPECT_OK(handler->Get("key_0", const_cast<char *>(loadData.data()), size));
    ASSERT_EQ(memcmp(loadData.c_str(), data.c_str(), size), 0);
    DS_EXPECT_OK(handler->Delete(objectKey));
}

TEST_F(SpillRequestHandlerTest, LEVEL1_TestSpillBigObject3)
{
    auto size = static_cast<size_t>(3 * 1024UL * 1024UL * 1024UL);
    std::string data(size, 'a');
    std::string objectKey = "key_0";
    DS_EXPECT_OK(handler->Spill(objectKey, const_cast<char *>(data.data()), data.size()));
    std::vector<datasystem::RpcMessage> loadMsgs;
    DS_EXPECT_OK(handler->Get("key_0", loadMsgs, size));
    size_t msgLen = 0;
    for (auto &msg : loadMsgs) {
        msgLen += msg.Size();
    }
    ASSERT_EQ(msgLen, size);
    size_t offset = 0;
    for (auto &msg : loadMsgs) {
        ASSERT_EQ(memcmp(msg.Data(), data.c_str() + offset, msg.Size()), 0);
        offset += msg.Size();
    }
    DS_EXPECT_OK(handler->Delete(objectKey));
}

TEST_F(SpillRequestHandlerTest, TestSpillSmallObjFile01)
{
    // Write small objects
    size_t size = 1024;
    std::string data(size, 's');
    for (int i = 0; i < 50; i++) {
        std::string objectKey = "key_small_obj" + std::to_string(i);
        DS_EXPECT_OK(handler->Spill(objectKey, const_cast<char *>(data.data()), data.size()));
    }

    std::string loadData;
    loadData.reserve(size);
    for (int i = 0; i < 50; i++) {
        std::string objectKey = "key_small_obj" + std::to_string(i);
        DS_EXPECT_OK(handler->Get(objectKey, const_cast<char *>(loadData.data()), size));
        ASSERT_EQ(memcmp(loadData.c_str(), data.c_str(), size), 0);
        DS_EXPECT_OK(handler->Delete(objectKey));
    }

    // Fill small object file
    size = 512 * 1024;
    loadData.reserve(size);
    std::string data1(size, 's');
    std::string objectKey = "key_small_obj";
    for (int i = 0; i < 200 * 2; i++) {
        DS_EXPECT_OK(handler->Spill(objectKey, const_cast<char *>(data1.data()), data1.size()));
        DS_EXPECT_OK(handler->Get(objectKey, const_cast<char *>(loadData.data()), size));
        ASSERT_EQ(memcmp(loadData.c_str(), data1.c_str(), size), 0);
        DS_EXPECT_OK(handler->Delete(objectKey));
    }
}

TEST_F(SpillRequestHandlerTest, TestSpillSmallObjFile02)
{
    // Write small objects
    size_t size = 1024;
    std::string data(size, 's');
    std::string objectKey = "key_small_obj";
    DS_ASSERT_OK(datasystem::memory::Allocator::Instance()->Init(6 * 1024 * 1024));
    DS_EXPECT_OK(handler->Spill(objectKey, const_cast<char *>(data.data()), data.size()));

    std::vector<datasystem::RpcMessage> loadMsgs;
    // Get from spill buffer
    DS_EXPECT_OK(handler->Get("key_small_obj", loadMsgs, size));
    ASSERT_EQ(loadMsgs.size(), 1u);
    ASSERT_EQ(loadMsgs[0].Size(), size);
    ASSERT_EQ(memcmp(loadMsgs[0].Data(), data.c_str(), size), 0);
    DS_EXPECT_OK(handler->Delete(objectKey));

    size = 2 * 1024 * 1024;
    std::string data1(size, 's');
    loadMsgs.clear();
    DS_EXPECT_OK(handler->Spill(objectKey, const_cast<char *>(data1.data()), data1.size()));
    // Get from disk
    DS_EXPECT_OK(handler->Get("key_small_obj", loadMsgs, size));
    ASSERT_EQ(loadMsgs.size(), 1u);
    ASSERT_EQ(loadMsgs[0].Size(), size);
    ASSERT_EQ(memcmp(loadMsgs[0].Data(), data1.c_str(), size), 0);
    DS_EXPECT_OK(handler->Delete(objectKey));
}

TEST_F(SpillRequestHandlerTest, TestSpillLargeObjFile01)
{
    // 1M large obj
    size_t size = 1 * 1024 * 1024;
    std::string data(size, 'l');
    for (int i = 0; i < 100; i++) {
        std::string objectKey = "key_large_obj" + std::to_string(i);
        DS_EXPECT_OK(handler->Spill(objectKey, const_cast<char *>(data.data()), data.size()));
    }

    std::string loadData;
    loadData.reserve(size);
    for (int i = 0; i < 100; i++) {
        std::string objectKey = "key_large_obj" + std::to_string(i);
        DS_EXPECT_OK(handler->Get(objectKey, const_cast<char *>(loadData.data()), size));
        ASSERT_EQ(memcmp(loadData.c_str(), data.c_str(), size), 0);
        DS_EXPECT_OK(handler->Delete(objectKey));
    }
}

TEST_F(SpillRequestHandlerTest, LEVEL1_TestSpillSmallAndLargeObjMix)
{
    size_t size1 = 1 * 1024;
    size_t size2 = 2 * 1024 * 1024;
    std::string smallData(size1, 's');
    std::string largeData(size2, 'l');
    int dataCount = 100;
    for (int i = 0; i < dataCount; i++) {
        std::string smallObjectKey = "key_small_obj" + std::to_string(i);
        std::string largeObjectKey = "key_large_obj" + std::to_string(i);
        DS_EXPECT_OK(handler->Spill(smallObjectKey, const_cast<char *>(smallData.data()), smallData.size()));
        DS_EXPECT_OK(handler->Spill(largeObjectKey, const_cast<char *>(largeData.data()), largeData.size()));
    }

    std::string loadSmallObjData;
    loadSmallObjData.reserve(size1);
    std::string loadLargeObjData;
    loadLargeObjData.reserve(size2);
    for (int i = 0; i < dataCount; i++) {
        std::string smallObjectKey = "key_small_obj" + std::to_string(i);
        DS_EXPECT_OK(handler->Get(smallObjectKey, const_cast<char *>(loadSmallObjData.data()), size1));
        ASSERT_EQ(memcmp(loadSmallObjData.c_str(), smallData.c_str(), size1), 0);
        DS_EXPECT_OK(handler->Delete(smallObjectKey));
        std::string largeObjectKey = "key_large_obj" + std::to_string(i);
        DS_EXPECT_OK(handler->Get(largeObjectKey, const_cast<char *>(loadLargeObjData.data()), size2));
        ASSERT_EQ(memcmp(loadLargeObjData.c_str(), largeData.c_str(), size2), 0);
        DS_EXPECT_OK(handler->Delete(largeObjectKey));
    }
    handler->ForceCompact();
    // wait fallocate
    int waitTime = 3;
    sleep(waitTime);
}

TEST_F(SpillRequestHandlerTest, DISABLED_TestSpillCompactSmallObjFile)
{
    CompactSmallObjFile();
}

TEST_F(SpillRequestHandlerTest, DISABLED_TestSpillGetAndDelWhenCompact)
{
    GetAndDelWhenCompact();
}

TEST_F(SpillRequestHandlerTest, LEVEL1_TestSpillGetAndDelWhenFallocate)
{
    GetAndDelWhenFallocate();
}

TEST_F(SpillRequestHandlerTest, LEVEL1_TestSpillFallocateLargeObjFile01)
{
    FallocateLargeObjFile01();
}

TEST_F(SpillRequestHandlerTest, DISABLED_OpenFileLimitTest1)
{
    FLAGS_spill_file_open_limit = 1;
    CompactSmallObjFile();
}

TEST_F(SpillRequestHandlerTest, DISABLED_OpenFileLimitTest2)
{
    FLAGS_spill_file_open_limit = 1;
    GetAndDelWhenCompact();
}

TEST_F(SpillRequestHandlerTest, LEVEL1_OpenFileLimitTest3)
{
    FLAGS_spill_file_open_limit = 1;
    GetAndDelWhenFallocate();
}

TEST_F(SpillRequestHandlerTest, LEVEL1_OpenFileLimitTest4)
{
    FLAGS_spill_file_open_limit = 1;
    FallocateLargeObjFile01();
}

TEST_F(SpillRequestHandlerTest, LEVEL1_DeleteEmptyFileTest)
{
    size_t size = 140 * 1024 * 1024;
    std::string data(size, 'l');
    std::string loadData;
    loadData.reserve(size);
    for (int i = 0; i < 8; i++) {
        std::string objectKey = "key_large_obj" + std::to_string(i);
        DS_EXPECT_OK(handler->Spill(objectKey, &data[0], data.size()));
    }
    for (int i = 0; i < 8; i++) {
        std::string objectKey = "key_large_obj" + std::to_string(i);
        DS_EXPECT_OK(handler->Get(objectKey, &loadData[0], size));
        ASSERT_EQ(memcmp(loadData.c_str(), data.c_str(), size), 0);
        DS_EXPECT_OK(handler->Delete(objectKey));
    }
    // wait compaction thread delete
    sleep(13);

    std::vector<std::string> filePaths;
    DS_EXPECT_OK(Glob(FLAGS_spill_directory + "/datasystem_spill_data/*", filePaths));
    for (int i = 0; i < 8; i++) {
        std::string objectKey = "key_large_obj" + std::to_string(i);
        DS_EXPECT_OK(handler->Spill(objectKey, &data[0], data.size()));
    }
    std::vector<std::string> paths;
    DS_EXPECT_OK(Glob(FLAGS_spill_directory + "/datasystem_spill_data/*", paths));
    std::set<std::string> pathSet = { paths.begin(), paths.end() };
    for (const auto &path : filePaths) {
        ASSERT_EQ((pathSet.find(path) == pathSet.end()), true);
    }
    for (int i = 0; i < 8; i++) {
        std::string objectKey = "key_large_obj" + std::to_string(i);
        DS_EXPECT_OK(handler->Get(objectKey, &loadData[0], size));
        ASSERT_EQ(memcmp(loadData.c_str(), data.c_str(), size), 0);
        DS_EXPECT_OK(handler->Delete(objectKey));
    }
}

TEST_F(SpillRequestHandlerTest, TestTenantIsolation1)
{
    // No tenant id, big object, spill to file.
    std::string key1 = "key_1";
    std::string data1 = RandomData().GetRandomString(1024 * 1024);
    std::string realSpillDirectory = FLAGS_spill_directory + "/datasystem_spill_data";
    DS_EXPECT_OK(handler->Spill(key1, data1.data(), data1.size()));
    ASSERT_TRUE(handler->GetObjectLocation(key1).find(realSpillDirectory + "/" + DEFAULT_TENANT_ID + "/")
                != std::string::npos);
    std::string out1;
    out1.resize(data1.size());
    DS_EXPECT_OK(handler->Get(key1, const_cast<char *>(out1.data()), out1.size()));
    ASSERT_EQ(data1, out1);
    DS_EXPECT_OK(handler->Delete(key1));

    // No tenant id, small object, spill to buffer.
    std::string key2 = "key_2";
    std::string data2 = RandomData().GetRandomString(1024);
    DS_EXPECT_OK(handler->Spill(key2, data2.data(), data2.size()));
    ASSERT_TRUE(handler->GetObjectLocation(key2).find(SPILL_BUFFER) != std::string::npos);
    std::string out2;
    out2.resize(data2.size());
    DS_EXPECT_OK(handler->Get(key2, const_cast<char *>(out2.data()), out2.size()));
    ASSERT_EQ(data2, out2);
    DS_EXPECT_OK(handler->Delete(key2));
}

TEST_F(SpillRequestHandlerTest, TestTenantIsolation2)
{
    std::string tenantId = "tenant123";

    // Has tenant id, big object, spill to file.
    std::string key1 = tenantId + K_SEPARATOR + "key_1";
    std::string realSpillDirectory = FLAGS_spill_directory + "/datasystem_spill_data";
    std::string data1 = RandomData().GetRandomString(1024 * 1024);
    DS_EXPECT_OK(handler->Spill(key1, data1.data(), data1.size()));
    ASSERT_TRUE(handler->GetObjectLocation(key1).find(realSpillDirectory + "/" + tenantId + "/") != std::string::npos);
    std::string out1;
    out1.resize(data1.size());
    DS_EXPECT_OK(handler->Get(key1, const_cast<char *>(out1.data()), out1.size()));
    ASSERT_EQ(data1, out1);
    DS_EXPECT_OK(handler->Delete(key1));

    // Has tenant id, small object, spill to file.
    std::string key2 = tenantId + K_SEPARATOR + "key_2";
    std::string data2 = RandomData().GetRandomString(1024);
    DS_EXPECT_OK(handler->Spill(key2, data2.data(), data2.size()));
    ASSERT_TRUE(handler->GetObjectLocation(key2).find(realSpillDirectory + "/" + tenantId + "/") != std::string::npos);
    std::string out2;
    out2.resize(data2.size());
    DS_EXPECT_OK(handler->Get(key2, const_cast<char *>(out2.data()), out2.size()));
    ASSERT_EQ(data2, out2);
    DS_EXPECT_OK(handler->Delete(key2));
}

// ============================================================================
// Spill IO counters tests
// ============================================================================

TEST_F(SpillRequestHandlerTest, TestSpillIoCounters_BasicIncrement)
{
    // Verify single Spill/Get/Delete increments counters correctly.
    std::string objectKey = "test_basic_inc";
    const size_t objSize = 2 * 1024 * 1024;
    std::string data = RandomData().GetRandomString(objSize);
    std::string load(objSize, '\0');

    // Spill
    DS_EXPECT_OK(handler->Spill(objectKey, const_cast<char *>(data.data()), data.size()));
    std::string afterSpill = handler->GetSpillIoStats();
    auto spillValues = ParseSpillIoStats(afterSpill);
    ASSERT_EQ(spillValues.size(), 14u);

    // A partial read must count only the bytes read from the file.
    const size_t partialSize = objSize / 4;
    const size_t partialOffset = objSize / 4;
    std::string partialLoad(partialSize, '\0');
    DS_EXPECT_OK(handler->Get(objectKey, partialLoad.data(), partialSize, partialOffset));
    auto afterPartialGet = ParseSpillIoStats(handler->GetSpillIoStats());
    ASSERT_EQ(afterPartialGet.size(), 14u);
    ASSERT_EQ(afterPartialGet[4], spillValues[4] + partialSize);
    ASSERT_EQ(partialLoad, data.substr(partialOffset, partialSize));

    // Get
    DS_EXPECT_OK(handler->Get(objectKey, const_cast<char *>(load.data()), load.size()));
    std::string afterGet = handler->GetSpillIoStats();

    // Delete
    auto beforeDelete = ParseSpillIoStats(handler->GetSpillIoStats());
    DS_EXPECT_OK(handler->Delete(objectKey));
    auto afterDelete = ParseSpillIoStats(handler->GetSpillIoStats());

    ASSERT_FALSE(afterSpill.empty());
    ASSERT_FALSE(afterGet.empty());
    ASSERT_EQ(afterDelete.size(), 14u);
    ASSERT_EQ(afterDelete[5], beforeDelete[5]);
    ASSERT_EQ(afterDelete[6], beforeDelete[6]);
    ASSERT_EQ(data, load);

    // An eviction-triggered deletion increments spill eviction counters.
    std::string evictKey = "test_eviction_delete";
    DS_EXPECT_OK(handler->Spill(evictKey, const_cast<char *>(data.data()), data.size()));
    auto beforeEvictionDelete = ParseSpillIoStats(handler->GetSpillIoStats());
    DS_EXPECT_OK(handler->Delete(evictKey, true));
    auto afterEvictionDelete = ParseSpillIoStats(handler->GetSpillIoStats());
    ASSERT_EQ(afterEvictionDelete[5], beforeEvictionDelete[5] + 1);
    ASSERT_EQ(afterEvictionDelete[6], beforeEvictionDelete[6] + objSize);
}

TEST_F(SpillRequestHandlerTest, TestSpillIoCounters_MultipleOperations)
{
    // Verify cumulative counters after multiple operations.
    const int numObjects = 50;
    const size_t objSize = 2 * 1024 * 1024;
    std::string dataTemplate = RandomData().GetRandomString(objSize);

    // Spill 50 objects
    for (int i = 0; i < numObjects; i++) {
        std::string key = "test_multi_op_" + std::to_string(i);
        DS_EXPECT_OK(handler->Spill(key, const_cast<char *>(dataTemplate.data()), objSize));
    }

    // Get 20 out of 50
    for (int i = 0; i < 20; i++) {
        std::string key = "test_multi_op_" + std::to_string(i);
        std::string load(objSize, '\0');
        DS_EXPECT_OK(handler->Get(key, const_cast<char *>(load.data()), objSize));
    }

    // Delete 10 out of 50
    for (int i = 0; i < 10; i++) {
        std::string key = "test_multi_op_" + std::to_string(i);
        DS_EXPECT_OK(handler->Delete(key));
    }

    // Verify GetSpillIoStats returns well-formed output (14 fields, '/' separated)
    std::string stats = handler->GetSpillIoStats();
    ASSERT_FALSE(stats.empty());
    size_t slashCount = std::count(stats.begin(), stats.end(), '/');
    ASSERT_EQ(slashCount, 13u);  // 14 fields = 13 slashes

    // Cleanup remaining objects
    for (int i = 10; i < numObjects; i++) {
        std::string key = "test_multi_op_" + std::to_string(i);
        DS_EXPECT_OK(handler->Delete(key));
    }
}

TEST_F(SpillRequestHandlerTest, TestSpillIoCounters_FailCount)
{
    // Verify spillInFailCount increments when spill space is full.
    uint64_t savedLimit = FLAGS_spill_size_limit;
    FLAGS_spill_size_limit = static_cast<uint64_t>(1) * 1024 * 1024;  // 1 MB
    auto guard = Raii([savedLimit]() { FLAGS_spill_size_limit = savedLimit; });

    size_t largeSize = 10 * 1024 * 1024;  // 10 MB > 1 MB limit
    std::string largeData = RandomData().GetRandomString(largeSize);
    std::string key = "test_fail_count";
    auto beforeStats = ParseSpillIoStats(handler->GetSpillIoStats());
    ASSERT_EQ(beforeStats.size(), 14u);

    // Attempt to spill — should fail with K_NO_SPACE
    Status rc = handler->Spill(key, const_cast<char *>(largeData.data()), largeSize);
    ASSERT_TRUE(rc.IsError());
    ASSERT_EQ(rc.GetCode(), StatusCode::K_NO_SPACE);

    // Verify stats still well-formed
    std::string afterStats = handler->GetSpillIoStats();
    ASSERT_FALSE(afterStats.empty());
    auto values = ParseSpillIoStats(afterStats);
    ASSERT_EQ(values.size(), 14u);
    ASSERT_GE(values[2], beforeStats[2] + 1u);  // cumulative spill-in failures
    ASSERT_GE(values[9], beforeStats[9] + 1u);  // current-hour spill-in failures
}

TEST_F(SpillRequestHandlerTest, TestSpillIoCounters_SmallObjectFlushFailCount)
{
    const size_t smallSize = 10 * 1024;
    std::string data(smallSize, 'f');

    const std::string keyPrefix = "test_small_flush_fail_";
    const std::string flushKey = keyPrefix + "flush";
    constexpr size_t engineCount = 4;
    const auto targetEngine = std::hash<std::string>{}(flushKey) % engineCount;
    const size_t bufferedObjects = SpillFileManager::LARGE_OBJ_SIZE_THRESHOLD / smallSize;
    size_t buffered = 0;
    for (size_t i = 0; buffered < bufferedObjects; ++i) {
        const auto key = keyPrefix + "buffer_" + std::to_string(i);
        if (std::hash<std::string>{}(key) % engineCount == targetEngine) {
            DS_ASSERT_OK(handler->Spill(key, data.data(), data.size()));
            ++buffered;
        }
    }
    auto beforeValues = ParseSpillIoStats(handler->GetSpillIoStats());
    ASSERT_EQ(beforeValues.size(), 14u);

    ASSERT_TRUE(inject::Set("worker.Spill.Write", "return(K_RUNTIME_ERROR)").IsOk());
    auto clearInject = Raii([]() { (void)inject::Clear("worker.Spill.Write"); });
    Status rc = handler->Spill(flushKey, data.data(), data.size());
    ASSERT_TRUE(rc.IsError());

    auto afterValues = ParseSpillIoStats(handler->GetSpillIoStats());
    ASSERT_EQ(afterValues.size(), 14u);
    ASSERT_GE(afterValues[2], beforeValues[2] + 1u);  // cumulative spill-in failures
    ASSERT_GE(afterValues[9], beforeValues[9] + 1u);  // current-hour spill-in failures
}

TEST_F(SpillRequestHandlerTest, TestSpillIoCounters_CurrentHourDelta)
{
    // Verify rolling one-hour delta: accumulates within the window, then resets at the window boundary.
    const size_t objSize = 2 * 1024 * 1024;
    std::string data = RandomData().GetRandomString(objSize);

    // Call 1: baseline (first call triggers hourly snapshot init)
    std::string stats1 = handler->GetSpillIoStats();
    ASSERT_FALSE(stats1.empty());

    // Spill 3 objects → physical SSD IO
    for (int i = 0; i < 3; i++) {
        std::string key = "test_delta_" + std::to_string(i);
        DS_EXPECT_OK(handler->Spill(key, const_cast<char *>(data.data()), objSize));
    }

    // Call 2: current_hour delta reflects the 3 spills
    std::string stats2 = handler->GetSpillIoStats();
    ASSERT_FALSE(stats2.empty());
    auto values1 = ParseSpillIoStats(stats1);
    auto values2 = ParseSpillIoStats(stats2);
    ASSERT_EQ(values1.size(), 14u);
    ASSERT_EQ(values2.size(), 14u);
    ASSERT_GE(values2[0], values1[0] + 3u);  // cumulative spill-in count
    ASSERT_GE(values2[7], 3u);               // rolling-window spill-in count
    ASSERT_GE(values2[8], 3u * objSize);     // rolling-window spill-in bytes

    // Call 3: no ops between, current_hour delta stays the same (within same hour)
    std::string stats3 = handler->GetSpillIoStats();
    ASSERT_FALSE(stats3.empty());
    ASSERT_EQ(stats2, stats3);  // same rolling window, no new IO → same hour-to-date

    // Advance the clock across the hourly boundary. The boundary sample starts
    // a new window and must not report the previous hour's delta.
    constexpr char kClockOffsetPoint[] = "worker.Spill.GetSpillIoStats.clockOffsetMs";
    ASSERT_TRUE(inject::Set(kClockOffsetPoint, "100*call(3600000)").IsOk());
    auto clearClockOffset = Raii([&]() { (void)inject::Clear(kClockOffsetPoint); });
    auto boundaryValues = ParseSpillIoStats(handler->GetSpillIoStats());
    ASSERT_EQ(boundaryValues.size(), 14u);
    ASSERT_EQ(boundaryValues[7], 0u);  // new hour starts at zero
    ASSERT_EQ(boundaryValues[8], 0u);

    const std::string boundaryKey = "test_delta_boundary";
    DS_EXPECT_OK(handler->Spill(boundaryKey, const_cast<char *>(data.data()), objSize));
    auto afterBoundaryValues = ParseSpillIoStats(handler->GetSpillIoStats());
    ASSERT_EQ(afterBoundaryValues.size(), 14u);
    ASSERT_GE(afterBoundaryValues[7], 1u);  // subsequent IO belongs to the new hour
    ASSERT_GE(afterBoundaryValues[8], objSize);

    // Cleanup
    for (int i = 0; i < 3; i++) {
        DS_EXPECT_OK(handler->Delete("test_delta_" + std::to_string(i)));
    }
    DS_EXPECT_OK(handler->Delete(boundaryKey));
}

TEST_F(SpillRequestHandlerTest, TestSpillIoCounters_Concurrent)
{
    // Verify concurrent Spill/Get/Delete do not corrupt counters.
    const int numThreads = 4;
    const int opsPerThread = 100;
    const size_t objSize = 1024 * 1024;
    std::string data = RandomData().GetRandomString(objSize);
    std::atomic<size_t> spilledBytes(0);
    std::atomic<size_t> gotBytes(0);
    std::atomic<size_t> deletedBytes(0);

    std::vector<std::thread> threads;
    for (int t = 0; t < numThreads; t++) {
        threads.emplace_back([this, t, &data, objSize, &spilledBytes, &gotBytes, &deletedBytes]() {
            for (int i = 0; i < opsPerThread; i++) {
                std::string key = "test_concurr_" + std::to_string(t) + "_" + std::to_string(i);

                Status rc = handler->Spill(key, const_cast<char *>(data.data()), objSize);
                if (rc.IsOk()) {
                    spilledBytes.fetch_add(objSize);
                }

                std::string load(objSize, '\0');
                rc = handler->Get(key, const_cast<char *>(load.data()), objSize);
                if (rc.IsOk()) {
                    gotBytes.fetch_add(objSize);
                }

                rc = handler->Delete(key);
                if (rc.IsOk()) {
                    deletedBytes.fetch_add(objSize);
                }
            }
        });
    }

    for (auto &th : threads) {
        th.join();
    }

    // Verify stats output is well-formed after concurrent operations
    std::string stats = handler->GetSpillIoStats();
    ASSERT_FALSE(stats.empty());
    size_t slashCount = std::count(stats.begin(), stats.end(), '/');
    ASSERT_EQ(slashCount, 13u);

    LOG(INFO) << "Concurrent test: spilled=" << spilledBytes.load() << " got=" << gotBytes.load()
              << " deleted=" << deletedBytes.load();
}
TEST_F(SpillRequestHandlerTest, TestSpillIoCounters_NoPhysicalIoForBufferOnly)
{
    // Verify small objects in SpillBuffer do NOT trigger physical SSD IO counters.
    // Only actual file Write/Read/Delete should increment the counters.
    const size_t smallSize = 512;  // well below LARGE_OBJ_SIZE_THRESHOLD (1MB)
    std::string data = RandomData().GetRandomString(smallSize);
    std::string load(smallSize, '\0');
    std::string key = "test_buf_only";

    // Baseline: read stats before any operation
    std::string stats1 = handler->GetSpillIoStats();
    ASSERT_FALSE(stats1.empty());

    // Spill small object → goes to SpillBuffer, no physical SSD write
    DS_EXPECT_OK(handler->Spill(key, const_cast<char *>(data.data()), data.size()));
    std::string stats2 = handler->GetSpillIoStats();
    ASSERT_EQ(stats1, stats2);  // counters unchanged: no physical IO

    // Get from buffer → no physical SSD read
    DS_EXPECT_OK(handler->Get(key, const_cast<char *>(load.data()), load.size()));
    std::string stats3 = handler->GetSpillIoStats();
    ASSERT_EQ(stats1, stats3);  // counters unchanged: no physical IO

    // Delete from buffer before flush → no physical SSD delete
    DS_EXPECT_OK(handler->Delete(key));
    std::string stats4 = handler->GetSpillIoStats();
    ASSERT_EQ(stats1, stats4);  // counters unchanged: no physical IO
}

}  // namespace ut
}  // namespace datasystem
