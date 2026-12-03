/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0.
 */
#ifndef DATASYSTEM_COMMON_DEVICE_DEVICE_PAYLOAD_H
#define DATASYSTEM_COMMON_DEVICE_DEVICE_PAYLOAD_H

#include "datasystem/common/util/status_helper.h"
#include "datasystem/utils/device_blob.h"

namespace datasystem {
enum class HostBufferLayout { COMPOSED, CONTIGUOUS, DEVICE_READ };

template <typename Visitor>
Status VisitDevicePayload(const std::vector<Blob> &blobs, uint64_t capacity, uint64_t &bytes, Visitor visit)
{
    CHECK_FAIL_RETURN_STATUS(!blobs.empty(), K_INVALID, "Empty device payload");
    bytes = 0;
    for (const auto &blob : blobs) {
        const auto address = reinterpret_cast<uintptr_t>(blob.pointer);
        const bool validAddress = address != 0 && blob.size > 0 && blob.size <= UINTPTR_MAX - address;
        CHECK_FAIL_RETURN_STATUS(validAddress && blob.size <= capacity - bytes, K_INVALID,
                                 "Device blob exceeds payload range");
        visit(blob, bytes);
        bytes += blob.size;
    }
    return Status::OK();
}

inline Status DevicePayloadSize(const DeviceBlobList &object, uint64_t &bytes)
{
    return VisitDevicePayload(object.blobs, INT64_MAX, bytes, [](const Blob &, uint64_t) {});
}
// NX may discard an object before its source is accessed. New objects validate the full range before copying.
inline uint64_t DeviceReservationSize(const DeviceBlobList &object)
{
    uint64_t bytes = 0;
    return DevicePayloadSize(object, bytes).IsOk() ? bytes : 1;
}
}  // namespace datasystem
#endif
