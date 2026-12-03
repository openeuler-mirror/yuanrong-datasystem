/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0.
 */
#ifndef DATASYSTEM_COMMON_TRANSFER_HIXL_EXECUTOR_H
#define DATASYSTEM_COMMON_TRANSFER_HIXL_EXECUTOR_H

#include <atomic>
#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <utility>
#include <vector>

#include "datasystem/common/rdma/npu/hixl_plugin_api.h"
#include "datasystem/utils/status.h"

namespace datasystem {
namespace transfer {
enum class HixlMode { FabricMem, BufferPool };
enum class HixlOp { Read, Write };
using HixlDeadline = std::chrono::steady_clock::time_point;
using HixlSegments = std::vector<DsHixlTransferDesc>;
using HixlDeviceBinder = std::function<Status(int32_t)>;

struct HixlOptions {
    HixlMode mode;
    bool client;
    std::vector<int32_t> devices;
    std::string localIp;
    std::string bufferPool;
    bool csEnable = false;
    bool aicpuUnfold = false;
    uint16_t commPort = 26666;
    size_t threads = 16;
    bool registerOwnerOnly = false;
};

struct HixlTransferTask {
    HixlOp op;
    std::string endpoint;
    HixlSegments segments;
    HixlDeadline deadline;
    uint64_t registrationEpoch = 0;
};

struct HixlTransferResult {
    HixlTransferResult(Status rc, bool safe = true) : status(std::move(rc)), safeToRelease(safe) {}
    Status status;
    bool safeToRelease;
};

class HixlTransferExecutor {
public:
    HixlTransferExecutor(HixlOptions options, const DsHixlApi &api, HixlDeviceBinder bind);
    ~HixlTransferExecutor();
    Status Init();
    Status AllocateHostArena(int32_t arenaDevice, size_t bytes, void *&address);
    Status RegisterMemory(void *address, size_t bytes);
    Status UnregisterMemory(void *address);
    Status GetLocalEndpoint(int32_t physicalDevice, int32_t arenaDevice, std::string &endpoint) const;
    HixlTransferResult Execute(const HixlTransferTask &task);
    Status Shutdown();
    const HixlOptions &Options() const { return options_; }
    bool IsQuarantined() const { return quarantined_.load(); }
    size_t FabricMemoryBytes() const { return fabricBytes_.load(std::memory_order_relaxed); }
    uint64_t RegistrationEpoch() const { return registrationEpoch_.load(std::memory_order_acquire); }

private:
    struct Region {
        size_t bytes;
        size_t references;
        bool ownsBacking;
        int32_t allocationDevice;
        std::vector<std::pair<int32_t, DsHixlMemHandle>> handles;
    };
    struct Connection {
        std::shared_timed_mutex mutex;
        bool connected = false;
        uint64_t registrationEpoch = 0;
    };
    Status InitEngine(int32_t device);
    Status CheckAndConnect(const HixlTransferTask &task, std::shared_lock<std::shared_timed_mutex> &lease);
    Status RefreshConnection(const HixlTransferTask &task, Connection &connection);
    Status RegisterRegion(uintptr_t address, size_t size, int32_t allocationDevice, bool *backingAdopted);
    Status ReleaseRegion(uintptr_t address, Region &region);
    bool Covers(uintptr_t address, size_t bytes) const;
    HixlTransferResult TransferSync(const HixlTransferTask &task);
    HixlTransferResult TransferBufferPool(const HixlTransferTask &task);

    const HixlOptions options_;
    const DsHixlApi &api_;
    const HixlDeviceBinder bind_;
    mutable std::shared_timed_mutex lifecycle_;
    std::map<int32_t, DsHixlEngineHandle> engines_;
    std::map<int32_t, std::string> endpoints_;
    std::map<uintptr_t, Region> regions_;
    std::atomic<size_t> fabricBytes_{ 0 };
    std::atomic<uint64_t> registrationEpoch_{ 0 };
    std::mutex connectionsMutex_;
    std::map<std::string, std::unique_ptr<Connection>> connections_;
    std::timed_mutex temporaryRegistrations_;
    std::atomic<bool> quarantined_{ false };
    bool ready_ = false;
};
}  // namespace transfer
}  // namespace datasystem
#endif
