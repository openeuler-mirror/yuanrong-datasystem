/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0.
 */
#ifndef DATASYSTEM_CLIENT_OBJECT_CACHE_HIXL_DEVICE_BATCH_H
#define DATASYSTEM_CLIENT_OBJECT_CACHE_HIXL_DEVICE_BATCH_H

#include <algorithm>
#include <string>
#include "datasystem/common/device/device_payload.h"
#include "datasystem/common/transfer/hixl/hixl_transport.h"
#include "datasystem/common/util/net_util.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/protos/object_posix.pb.h"
#include "datasystem/utils/device_blob.h"

namespace datasystem {
namespace object_cache {
inline Status CheckHixlTarget(transfer::HixlMode mode, const std::string &endpoint, uint64_t epoch)
{
    // FabricMem addresses belong to registered arenas; BufferPool does not register Worker memory.
    const bool fabric = epoch != 0;
    CHECK_FAIL_RETURN_STATUS(!endpoint.empty() && fabric == (mode == transfer::HixlMode::FabricMem),
                             K_NOT_SUPPORTED, "No matching HIXL memory mode at the data worker");
    HostPort peer;
    RETURN_IF_NOT_OK(peer.ParseString(endpoint));
    CHECK_FAIL_RETURN_STATUS(peer.Port() > 0, K_INVALID, "Invalid HIXL engine endpoint");
    return Status::OK();
}

inline Status CheckHixlWriteTargets(transfer::HixlMode mode, const MultiCreateRspPb &rsp)
{
    CHECK_FAIL_RETURN_STATUS(rsp.hixl_endpoints_size() == rsp.hixl_registration_epoch_size(), K_INVALID,
                             "HIXL write endpoint and registration epoch counts differ");
    for (int i = 0; i < rsp.hixl_endpoints_size(); ++i) {
        RETURN_IF_NOT_OK(CheckHixlTarget(mode, rsp.hixl_endpoints(i), rsp.hixl_registration_epoch(i)));
    }
    return Status::OK();
}

inline Status AppendHixlObject(const HixlRegionPb &region, const DeviceBlobList &object,
                               transfer::HixlEndpointBatch &batch)
{
    CHECK_FAIL_RETURN_STATUS(region.address() != 0 && region.size() > 0
                                 && region.size() <= UINTPTR_MAX - region.address(),
                             K_INVALID, "Invalid HIXL object range");
    uint64_t bytes;
    RETURN_IF_NOT_OK(VisitDevicePayload(object.blobs, region.size(), bytes, [&](const Blob &blob, uint64_t offset) {
        batch.segments.push_back({ reinterpret_cast<uintptr_t>(blob.pointer), region.address() + offset, blob.size });
    }));
    CHECK_FAIL_RETURN_STATUS(bytes == region.size(), K_INVALID, "Device payload size does not match HIXL object");
    return Status::OK();
}

inline Status AppendToEndpoint(const std::string &endpoint, uint64_t epoch, const HixlRegionPb &region,
                               const DeviceBlobList &object, transfer::HixlEndpointBatches &batches)
{
    auto [it, inserted] = batches.try_emplace(endpoint);
    auto &batch = it->second;
    const size_t previous = batch.segments.size();
    auto rc = AppendHixlObject(region, object, batch);
    if (rc.IsError()) {
        batch.segments.resize(previous);
        if (inserted) {
            batches.erase(it);
        }
        return rc;
    }
    batch.registrationEpoch = std::max(batch.registrationEpoch, epoch);
    return Status::OK();
}

inline Status AppendHixlWrite(const MultiCreateRspPb &rsp, const CreateRspPb &item, const DeviceBlobList &buffers,
                              transfer::HixlEndpointBatches &batches)
{
    const auto i = item.hixl_endpoint_index();
    const auto count = rsp.hixl_endpoints_size();
    const bool mapped = item.has_hixl_endpoint_index() && i < static_cast<uint32_t>(count);
    CHECK_FAIL_RETURN_STATUS(mapped && count == rsp.hixl_registration_epoch_size(), K_INVALID,
                             "Invalid HIXL write endpoint index");
    return AppendToEndpoint(rsp.hixl_endpoints(i), rsp.hixl_registration_epoch(i), item.hixl_region(), buffers,
                            batches);
}

inline Status AppendHixlRead(const GetRspPb &rsp, const GetRspPb::ObjectInfoPb &item, const DeviceBlobList &buffers,
                             transfer::HixlEndpointBatches &batches)
{
    const auto sourceCount = static_cast<uint32_t>(rsp.hixl_sources_size());
    CHECK_FAIL_RETURN_STATUS(item.has_hixl_source_index() && item.hixl_source_index() < sourceCount,
                             K_INVALID, "Invalid HIXL region source index");
    const auto &source = rsp.hixl_sources(item.hixl_source_index());
    return AppendToEndpoint(source.hixl_endpoint(), source.hixl_registration_epoch(), item.hixl_region(), buffers,
                            batches);
}
}  // namespace object_cache
}  // namespace datasystem
#endif
