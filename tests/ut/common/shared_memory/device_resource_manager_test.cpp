/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0 (the "License");
 */

/**
 * Description: MemMgrBase device/host allocation lock and retry tests.
 */
#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <set>
#include <sys/mman.h>
#include <thread>
#include <utility>
#include <vector>

#include "datasystem/common/device/device_resource_manager.h"
#include "datasystem/common/flags/common_flags.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/wait_post.h"

#include <gtest/gtest.h>

#include "ut/common.h"

namespace datasystem {
namespace ut {
namespace {
constexpr char ALLOCATE_INJECT[] = "worker.Allocator.AllocateMemory";
constexpr char EXPIRE_INJECT[] = "PreReleaseTenantResourceInfo.IsExpired";
constexpr uint64_t MB = 1024 * 1024;

bool WaitForAtomic(const std::atomic<bool> &flag, uint32_t timeoutMs = 5000)
{
    auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
    while (std::chrono::steady_clock::now() < deadline) {
        if (flag.load(std::memory_order_acquire)) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return flag.load(std::memory_order_acquire);
}

class TestMemMgr : public MemMgrBase {
public:
    explicit TestMemMgr(AllocateType type) : MemMgrBase(Allocator::Instance())
    {
        type_ = type;
        waitPost_ = std::make_unique<WaitPost>();
    }
};

class MemMgrBaseTest : public ::testing::Test {
protected:
    void TearDown() override
    {
        (void)inject::Clear(ALLOCATE_INJECT);
        (void)inject::Clear(EXPIRE_INJECT);
        Allocator::Instance()->ResetForTest();
    }

    AllocatorFuncRegister MmapCallbacks()
    {
        AllocatorFuncRegister reg;
        reg.createFunc = [](void **pointer, size_t length) -> Status {
            *pointer = mmap(nullptr, length, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
            if (*pointer == MAP_FAILED) {
                *pointer = nullptr;
                return Status(K_OUT_OF_MEMORY, "test mmap failed");
            }
            return Status::OK();
        };
        reg.destroyFunc = [](void *pointer, size_t length) -> Status {
            return munmap(pointer, length) == 0 ? Status::OK() : Status(K_RUNTIME_ERROR, "test munmap failed");
        };
        return reg;
    }

    Status InitPool(AllocateType type, uint64_t size)
    {
        return Allocator::Instance()->InitWithFlexibleRegister(type, size, MmapCallbacks());
    }
};

TEST_F(MemMgrBaseTest, ExternalHostBackingSplitsCapacityAndReleasesEachAllocationOnce)
{
    auto sizes = std::make_shared<std::vector<size_t>>();
    auto releases = std::make_shared<unsigned>(0);
    memory::SharedArenaBacking backing{ { 5, 2 }, MB, {}, {} };
    backing.createFunc = [sizes](int32_t device, void **ptr, size_t size) {
        EXPECT_EQ(device, sizes->empty() ? 5 : 2);
        *ptr = mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        if (*ptr == MAP_FAILED) {
            *ptr = nullptr;
            return Status(K_OUT_OF_MEMORY, "test mmap failed");
        }
        sizes->push_back(size);
        return Status::OK();
    };
    backing.destroyFunc = [releases](void *ptr, size_t size) {
        ++*releases;
        return munmap(ptr, size) == 0 ? Status::OK() : Status(K_RUNTIME_ERROR, "test munmap failed");
    };
    auto *allocator = Allocator::Instance();
    DS_ASSERT_OK(allocator->Init(16 * MB, false, true, 5000, 100, 100, backing));
    EXPECT_EQ(allocator->Init(16 * MB, false, true, 5000, 100, 100, backing).GetCode(), K_NOT_READY);
    std::shared_ptr<memory::ArenaGroup> group;
    EXPECT_EQ(allocator->CreateArenaGroup(15 * MB, group).GetCode(), K_INVALID);
    EXPECT_TRUE(sizes->empty());
    DS_ASSERT_OK(allocator->CreateArenaGroup(DEFAULT_TENANT_ID, 16 * MB, group));
    EXPECT_EQ(*sizes, (std::vector<size_t>{ 8 * MB, 8 * MB }));
    const auto fds = group->GetAllFds();
    ASSERT_EQ(fds.size(), 2u);
    EXPECT_GE(fds[0], 0);
    EXPECT_GE(fds[1], 0);
    EXPECT_NE(fds[0], fds[1]);
    {
        auto owner = std::make_shared<ShmOwner>();
        ShmUnit slice, standalone;
        DS_ASSERT_OK(owner->AllocateMemory(DEFAULT_TENANT_ID, 4096, false));
        DS_ASSERT_OK(owner->DistributeMemory(32, slice));
        DS_ASSERT_OK(standalone.AllocateMemory(DEFAULT_TENANT_ID, 32, false));
        EXPECT_EQ(owner->GetDeviceId(), 5);
        EXPECT_EQ(slice.GetDeviceId(), owner->GetDeviceId());
        EXPECT_EQ(standalone.GetDeviceId(), 2);
        EXPECT_NE(slice.GetFd(), standalone.GetFd());
    }
    DS_ASSERT_OK(group->DestroyAll());
    DS_ASSERT_OK(group->DestroyAll());
    EXPECT_EQ(*releases, 2u);
}

TEST_F(MemMgrBaseTest, OnlyDefaultExternalHostPoolSkipsIdleRelease)
{
    auto callbacks = MmapCallbacks();
    auto releases = std::make_shared<unsigned>(0);
    memory::SharedArenaBacking backing{ { 0 }, MB, {}, {} };
    backing.createFunc = [create = callbacks.createFunc](int32_t, void **ptr, size_t size) {
        return create(ptr, size);
    };
    backing.destroyFunc = [destroy = callbacks.destroyFunc, releases](void *ptr, size_t size) {
        ++*releases;
        return destroy(ptr, size);
    };
    auto *allocator = Allocator::Instance();
    constexpr uint64_t poolSize = 16 * MB;
    DS_ASSERT_OK(allocator->Init(poolSize, false, true, 5000, 100, 100, backing));
    std::shared_ptr<memory::ArenaGroup> group;
    DS_ASSERT_OK(allocator->GetArenaManager()->GetOrCreateArenaGroup(
        { DEFAULT_TENANT_ID, memory::CacheType::MEMORY }, poolSize, group));
    const auto fds = group->GetAllFds();
    ASSERT_EQ(fds.size(), 1u);
    DS_ASSERT_OK(inject::Set(EXPIRE_INJECT, "return(0)"));
    for (int i = 0; i < 2; ++i) {
        ShmUnit unit;
        DS_ASSERT_OK(unit.AllocateMemory(DEFAULT_TENANT_ID, 1, false));
        EXPECT_EQ(unit.GetFd(), fds.front());
        DS_ASSERT_OK(unit.FreeMemory());
        EXPECT_EQ(allocator->GetMemoryUsage(), 0u);
        EXPECT_TRUE(allocator->GetAllExpiredFds().empty());
    }

    ShmUnit other;
    DS_ASSERT_OK(other.AllocateMemory("tenant", 1, false));
    const int otherFd = other.GetFd();
    DS_ASSERT_OK(other.FreeMemory());
    EXPECT_EQ(allocator->GetAllExpiredFds(), std::set<int>{ otherFd });
    EXPECT_EQ(*releases, 0u);
    allocator->Shutdown();
    EXPECT_EQ(*releases, 2u);
}

#ifdef USE_URMA
TEST_F(MemMgrBaseTest, WholeArenaUrmaKeepsDefaultHostPoolWhenIdle)
{
    auto *allocator = Allocator::Instance();
    DS_ASSERT_OK(allocator->Init(16 * MB));
    DS_ASSERT_OK(inject::Set(EXPIRE_INJECT, "return(0)"));
    ShmUnit unit;
    DS_ASSERT_OK(unit.AllocateMemory(DEFAULT_TENANT_ID, 1, false));

    // Exercise the idle-release policy without registering memory on a device.
    Raii restore([enabled = FLAGS_enable_urma, whole = FLAGS_urma_register_whole_arena] {
        FLAGS_enable_urma = enabled;
        FLAGS_urma_register_whole_arena = whole;
    });
    FLAGS_enable_urma = true;
    FLAGS_urma_register_whole_arena = true;
    DS_ASSERT_OK(unit.FreeMemory());
    EXPECT_EQ(allocator->GetMemoryUsage(), 0u);
    EXPECT_TRUE(allocator->GetAllExpiredFds().empty());
    EXPECT_EQ(inject::GetExecuteCount(EXPIRE_INJECT), 0u);
}
#endif

TEST_F(MemMgrBaseTest, DefaultPosixHostPoolStillExpiresWhenIdle)
{
    auto *allocator = Allocator::Instance();
    DS_ASSERT_OK(allocator->Init(16 * MB));
    DS_ASSERT_OK(inject::Set(EXPIRE_INJECT, "return(0)"));
    ShmUnit unit;
    DS_ASSERT_OK(unit.AllocateMemory(DEFAULT_TENANT_ID, 1, false));
    const int fd = unit.GetFd();
    DS_ASSERT_OK(unit.FreeMemory());
    EXPECT_EQ(allocator->GetAllExpiredFds().count(fd), 1u);
}

TEST_F(MemMgrBaseTest, AllocationAndRetryRules)
{
    struct Case {
        const char *action;
        bool skip;
        StatusCode code;
        uint64_t attempts;
    };
    const Case cases[] = {
        { "call()", false, K_OK, 1 },
        { "1*return(K_RUNTIME_ERROR)", false, K_RUNTIME_ERROR, 1 },
        { "return(K_OUT_OF_MEMORY)", true, K_OUT_OF_MEMORY, 1 },
        { "return(K_OUT_OF_MEMORY)", false, K_OUT_OF_MEMORY, 11 },
    };
    DS_ASSERT_OK(InitPool(AllocateType::DEV_HOST, MB));
    TestMemMgr manager(AllocateType::DEV_HOST);
    for (const auto &item : cases) {
        SCOPED_TRACE(item.action);
        ASSERT_TRUE(inject::Set(ALLOCATE_INJECT, item.action).IsOk());
        std::vector<BufferMetaInfo> meta{ { 1, 0, 4096 } };
        std::vector<ShmUnit> pool(1);
        auto begin = std::chrono::steady_clock::now();
        auto rc = manager.Allocate(meta, pool, item.skip);
        if (item.attempts == 11) {
            EXPECT_GE(std::chrono::steady_clock::now() - begin, std::chrono::milliseconds(800));
        }
        EXPECT_EQ(rc.GetCode(), item.code);
        EXPECT_EQ(inject::GetExecuteCount(ALLOCATE_INJECT), item.attempts);
        DS_ASSERT_OK(manager.Free(pool));
        (void)inject::Clear(ALLOCATE_INJECT);
    }
}

TEST_F(MemMgrBaseTest, FreeFromAnotherBufferUnblocksOomWaiter)
{
    DS_ASSERT_OK(InitPool(AllocateType::DEV_HOST, MB));
    TestMemMgr manager(AllocateType::DEV_HOST);
    std::vector<BufferMetaInfo> metaB{ { 1, 0, 768 * 1024 } };
    std::vector<ShmUnit> poolB(1);
    DS_ASSERT_OK(manager.Allocate(metaB, poolB));

    ASSERT_TRUE(inject::Set(ALLOCATE_INJECT, "1*pause()").IsOk());
    std::vector<BufferMetaInfo> metaA{ { 1, 0, 512 * 1024 } };
    std::vector<ShmUnit> poolA(1);
    Status freeStatus;
    std::atomic<bool> freeStarted{ false };
    std::atomic<bool> freeDone{ false };
    Status allocateStatus;
    std::atomic<bool> allocateDone{ false };
    std::thread allocator([&]() {
        allocateStatus = manager.Allocate(metaA, poolA);
        allocateDone.store(true, std::memory_order_release);
    });

    std::thread releaser;
    Raii cleanup([&]() {
        (void)inject::Clear(ALLOCATE_INJECT);
        if (allocator.joinable()) {
            allocator.join();
        }
        if (releaser.joinable()) {
            releaser.join();
        }
    });
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (std::chrono::steady_clock::now() < deadline
           && inject::GetExecuteCount(ALLOCATE_INJECT) == 0) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(inject::GetExecuteCount(ALLOCATE_INJECT), 1u) << "allocator did not reach the pause";

    releaser = std::thread([&]() {
        freeStarted.store(true, std::memory_order_release);
        freeStatus = manager.Free(poolB);
        freeDone.store(true, std::memory_order_release);
    });
    ASSERT_TRUE(WaitForAtomic(freeStarted)) << "releasing thread did not start";

    (void)inject::Clear(ALLOCATE_INJECT);
    ASSERT_TRUE(WaitForAtomic(allocateDone)) << "allocator did not finish after memory was released";
    releaser.join();
    allocator.join();

    DS_EXPECT_OK(freeStatus);
    DS_EXPECT_OK(allocateStatus);
    EXPECT_TRUE(freeDone.load(std::memory_order_acquire));
    EXPECT_NE(poolA[0].pointer, nullptr);
    DS_ASSERT_OK(manager.Free(poolA));
}

TEST_F(MemMgrBaseTest, PartialSuccessCanBeFreedWithoutDoubleFree)
{
    DS_ASSERT_OK(InitPool(AllocateType::DEV_HOST, MB));
    TestMemMgr manager(AllocateType::DEV_HOST);
    constexpr uint64_t chunk = 400 * 1024;
    std::vector<BufferMetaInfo> meta{ { 1, 0, chunk }, { 1, chunk, chunk }, { 1, 2 * chunk, chunk } };
    std::vector<ShmUnit> pool(3);

    auto rc = manager.Allocate(meta, pool);
    EXPECT_EQ(rc.GetCode(), StatusCode::K_OUT_OF_MEMORY);
    EXPECT_NE(pool[0].pointer, nullptr);
    EXPECT_NE(pool[1].pointer, nullptr);
    EXPECT_EQ(pool[2].pointer, nullptr);

    DS_ASSERT_OK(manager.Free(pool));
    for (const auto &unit : pool) {
        EXPECT_EQ(unit.pointer, nullptr);
    }
}

TEST_F(MemMgrBaseTest, HostAndDeviceBatchSizes)
{
    for (auto type : { AllocateType::DEV_HOST, AllocateType::DEV_DEVICE }) {
        DS_ASSERT_OK(InitPool(type, MB));
        TestMemMgr manager(type);
        std::vector<BufferMetaInfo> meta{ { 1, 0, 1024 }, { 2, 1024, 4096 } };
        std::vector<ShmUnit> pool(2);
        DS_ASSERT_OK(manager.Allocate(meta, pool));
        EXPECT_EQ(pool[0].size, type == AllocateType::DEV_DEVICE ? 4096u : 1024u);
        EXPECT_EQ(pool[1].size, 4096u);
        DS_ASSERT_OK(manager.Free(pool));
    }
}
}  // namespace
}  // namespace ut
}  // namespace datasystem
