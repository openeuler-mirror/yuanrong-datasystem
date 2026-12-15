/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0.
 */
#ifndef DATASYSTEM_COMMON_TRANSFER_HIXL_RUNTIME_H
#define DATASYSTEM_COMMON_TRANSFER_HIXL_RUNTIME_H

#include <optional>
#include "datasystem/common/flags/ascend_transfer_config.h"
#include "datasystem/common/transfer/hixl/hixl_transport.h"

namespace datasystem {
namespace transfer {
constexpr uint64_t FABRIC_ARENA_ALIGNMENT_MIB = 1024;

struct HixlSession {
    HixlSession(HixlOptions config, const DsHixlApi &api, HixlDeviceBinder bind, int32_t physical = -1)
        : options(std::move(config)), transport(options, api, std::move(bind)), physicalDevice(physical)
    {
    }
    HixlOptions options;
    HixlTransport transport;
    int32_t physicalDevice = -1;

    bool CanReuseForClient(const HixlOptions &requested, int32_t device) const
    {
        return options.client && !options.devices.empty() && options.devices.front() == device
               && options.localIp == requested.localIp && options.mode == requested.mode
               && options.bufferPool == requested.bufferPool && options.aicpuUnfold == requested.aicpuUnfold
               && options.csEnable == requested.csEnable && options.threads == requested.threads;
    }
};

inline bool WorkerHixlRequested() { return UsesHixl(WorkerAscendType()); }
Status BuildClientHixlOptions(const AscendTransferConfig &config, std::optional<HixlOptions> &options);
bool MatchesWorkerHixlMode(const std::optional<HixlOptions> &options, AscendTransferType workerType);
Status ReadWorkerHixlConfig(AscendTransferType type, const std::string &ip, uint64_t capacityMiB, HixlOptions &out);
Status ResolveDeviceTransfer(AscendTransferType workerType, bool usesNpu, int32_t device, AscendTransferType &active);
Status ClientPhysicalDevice(int32_t logicalDevice, int32_t &physicalDevice);
Status AcquireClientHixl(HixlOptions options, int32_t device, std::shared_ptr<HixlSession> &session);
void ReleaseClientHixl(std::shared_ptr<HixlSession> session);
Status StartWorkerHixl(AscendTransferType type, const std::string &ip, uint64_t capacityMiB,
                       std::shared_ptr<HixlSession> &owner);
std::shared_ptr<HixlSession> WorkerHixl();
Status StopWorkerHixl(std::shared_ptr<HixlSession> &owner);
}  // namespace transfer
}  // namespace datasystem
#endif
