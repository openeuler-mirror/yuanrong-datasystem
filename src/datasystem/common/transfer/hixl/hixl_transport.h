/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0.
 */
#ifndef DATASYSTEM_COMMON_TRANSFER_HIXL_TRANSPORT_H
#define DATASYSTEM_COMMON_TRANSFER_HIXL_TRANSPORT_H

#include <condition_variable>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <string>

#include "datasystem/common/transfer/hixl/hixl_transfer_executor.h"
#include "datasystem/common/util/thread_pool.h"

namespace datasystem {
namespace transfer {
struct HixlEndpointBatch {
    HixlSegments segments;
    uint64_t registrationEpoch = 0;
    bool completed = false;
};
using HixlEndpointBatches = std::map<std::string, HixlEndpointBatch>;

class HixlTransport {
public:
    HixlTransport(HixlOptions options, const DsHixlApi &api, HixlDeviceBinder bind);
    ~HixlTransport();

    Status Init();
    Status AllocateHostArena(int32_t arenaDevice, size_t bytes, void *&address);
    Status RegisterMemory(void *address, size_t bytes);
    // The caller owns and serializes its registration list, including entries left by a failed rollback.
    Status RegisterDeviceMemories(const std::vector<void *> &addresses, const std::vector<uint64_t> &sizes,
                                  std::vector<void *> &clientRegistrations);
    Status UnregisterMemory(void *address);
    // Removes completed entries; failed and unprocessed registrations remain with the caller.
    Status UnregisterMemories(std::vector<void *> &addresses);
    Status GetLocalEndpoint(int32_t physicalDevice, int32_t arenaDevice, std::string &endpoint) const;
    std::future<HixlTransferResult> Submit(HixlTransferTask task);
    HixlTransferResult Transfer(HixlOp op, HixlEndpointBatches batches, HixlDeadline deadline)
    {
        return ConsumeBatches(op, batches, deadline);
    }
    // Run caller-thread work once before waiting for admission or joining submitted DMA.
    HixlTransferResult ConsumeBatches(HixlOp op, HixlEndpointBatches &batches, HixlDeadline deadline,
                                      const std::function<void()> &whileInFlight = {});
    bool IsQuarantined() const;
    size_t FabricMemoryBytes() const;
    uint64_t RegistrationEpoch() const;
    uint64_t SessionId() const { return transferExecutor_->SessionId(); }
    Status Shutdown();

private:
    Status UnregisterMemoriesFrom(std::vector<void *> &addresses, size_t first);
    std::future<HixlTransferResult> Submit(HixlTransferTask task, std::function<void()> &beforeWait);
    std::unique_ptr<HixlTransferExecutor> transferExecutor_;
    std::unique_ptr<ThreadPool> pool_;
    std::mutex mutex_;
    std::mutex shutdownMutex_;
    std::condition_variable available_;
    size_t inFlight_ = 0;
    size_t pendingDrains_ = 0;
    size_t limit_ = 0;
    bool stopping_ = false;
};
}  // namespace transfer
}  // namespace datasystem
#endif
