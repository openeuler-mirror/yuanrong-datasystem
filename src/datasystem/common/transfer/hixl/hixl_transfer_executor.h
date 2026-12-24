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
enum class HixlMode { FabricMem, BufferPool, RoceDirect };
inline const char *HixlModeName(HixlMode mode)
{
    switch (mode) {
        case HixlMode::FabricMem: return "fabric_mem";
        case HixlMode::BufferPool: return "buffer_pool";
        case HixlMode::RoceDirect: return "roce_direct";
    }
    return "unknown";
}

enum class HixlOp { Read, Write };
// Only compare registration counters within the same listener instance: a restart can reuse an endpoint.
constexpr unsigned HIXL_EPOCH_COUNTER_BITS = 24;
inline bool SameHixlListener(uint64_t first, uint64_t second)
{
    return (first >> HIXL_EPOCH_COUNTER_BITS) == (second >> HIXL_EPOCH_COUNTER_BITS);
}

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
    bool aicpuUnfold = true;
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
    Status UnregisterMemories(std::vector<void *> &addresses, size_t first);
    Status GetLocalEndpoint(int32_t physicalDevice, int32_t arenaDevice, std::string &endpoint) const;
    HixlTransferResult Execute(const HixlTransferTask &task);
    Status Shutdown();
    const HixlOptions &Options() const { return options_; }
    uint64_t SessionId() const { return sessionId_; }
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
        uint64_t id;
    };
    struct Connection {
        std::shared_timed_mutex mutex;
        bool connected = false;
        std::atomic<bool> needsReconnect{ false };
        uint64_t registrationEpoch = 0;
        uint64_t localEpoch = 0;
    };
    Status InitEngine(int32_t device);
    Connection &GetConnection(const std::string &endpoint);
    Status CheckAndConnect(const HixlTransferTask &task, Connection &connection,
                           std::shared_lock<std::shared_timed_mutex> &lease);
    Status RefreshConnection(const HixlTransferTask &task, Connection &connection);
    Status DisconnectClientLinks();
    Status UnregisterRegion(void *address, bool &disconnect);
    Status RebuildClientEngine();
    Status RegisterRegion(uintptr_t address, size_t size, int32_t allocationDevice, bool *backingAdopted);
    Status ReleaseRegion(uintptr_t address, Region &region);
    HixlTransferResult TransferSync(const HixlTransferTask &task);

    const HixlOptions options_;
    const DsHixlApi &api_;
    const HixlDeviceBinder bind_;
    const uint64_t sessionId_;
    uint64_t nextRegionId_ = 0;
    mutable std::shared_timed_mutex lifecycle_;
    std::map<int32_t, DsHixlEngineHandle> engines_;
    std::map<int32_t, std::string> endpoints_;
    std::map<uintptr_t, Region> regions_;
    std::atomic<size_t> fabricBytes_{ 0 };
    std::atomic<uint64_t> registrationEpoch_{ 0 };
    std::mutex connectionsMutex_;
    std::map<std::string, std::unique_ptr<Connection>> connections_;
    std::atomic<bool> quarantined_{ false };
    std::atomic<bool> rebuildPending_{ false };
    bool ready_ = false;
};
}  // namespace transfer
}  // namespace datasystem
#endif
