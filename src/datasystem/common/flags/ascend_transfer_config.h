/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0.
 */
#ifndef DATASYSTEM_COMMON_FLAGS_ASCEND_TRANSFER_CONFIG_H
#define DATASYSTEM_COMMON_FLAGS_ASCEND_TRANSFER_CONFIG_H

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include "datasystem/common/util/status_helper.h"

namespace datasystem {
namespace transfer {
// NONE means no Worker capability. It is not a configuration spelling.
enum class AscendTransferType { NONE, ROCE, HCCS_FABRIC_MEM, HCCS_BUFFER_POOL, INVALID };

struct AscendTransferConfig {
    AscendTransferType type = AscendTransferType::NONE;
    std::string bufferPool;
    std::optional<bool> aicpuUnfold;
    std::optional<bool> csEnable;

    bool operator==(const AscendTransferConfig &other) const
    {
        return type == other.type && bufferPool == other.bufferPool && aicpuUnfold == other.aicpuUnfold
               && csEnable == other.csEnable;
    }
};

inline constexpr const char *AscendTransferName(AscendTransferType type)
{
    switch (type) {
        case AscendTransferType::ROCE: return "ROCE";
        case AscendTransferType::HCCS_FABRIC_MEM: return "HccsFabricMem";
        case AscendTransferType::HCCS_BUFFER_POOL: return "HccsBufferPool";
        case AscendTransferType::NONE: return "disabled";
        default: return "unknown";
    }
}

inline AscendTransferType ParseAscendTransferType(std::string_view name)
{
    for (auto type : { AscendTransferType::ROCE, AscendTransferType::HCCS_FABRIC_MEM,
                       AscendTransferType::HCCS_BUFFER_POOL }) {
        if (name == AscendTransferName(type)) {
            return type;
        }
    }
    return AscendTransferType::INVALID;
}

inline bool UsesHixl(AscendTransferType type)
{
    return type == AscendTransferType::ROCE || type == AscendTransferType::HCCS_FABRIC_MEM
           || type == AscendTransferType::HCCS_BUFFER_POOL;
}

inline bool SupportsBoundDeviceShm(AscendTransferType type)
{
    return type == AscendTransferType::ROCE || type == AscendTransferType::HCCS_BUFFER_POOL;
}

AscendTransferType WorkerAscendType();

inline Status CheckHixlTenant(std::string_view tenant)
{
    CHECK_FAIL_RETURN_STATUS(tenant.empty(), K_NOT_SUPPORTED, "HiXL device transfers require the default tenant");
    return Status::OK();
}

template <typename UInt>
bool ParseAscendUnsigned(std::string_view text, UInt &value)
{
    if (text.empty()) {
        return false;
    }
    auto parsed = std::from_chars(text.data(), text.data() + text.size(), value);
    return parsed.ec == std::errc{} && parsed.ptr == text.data() + text.size();
}

inline Status ValidateAscendBufferPool(std::string_view spec)
{
    CHECK_FAIL_RETURN_STATUS(!spec.empty() && spec != "0:0", K_INVALID,
                             "HccsBufferPool requires a configured buffer pool; empty and 0:0 mean no pool");
    const auto split = spec.find(':');
    uint64_t count = 0;
    uint64_t size = 0;
    CHECK_FAIL_RETURN_STATUS(split != spec.npos && ParseAscendUnsigned(spec.substr(0, split), count) && count > 0
                                 && ParseAscendUnsigned(spec.substr(split + 1), size) && size > 0,
                             K_INVALID, "HccsBufferPool requires a positive <count>:<size> buffer pool");
    return Status::OK();
}

inline Status ParseAscendDevices(std::string_view list, std::vector<int32_t> &devices)
{
    CHECK_FAIL_RETURN_STATUS(list.find_first_not_of(" \t\r\n") != list.npos, K_INVALID,
                             "ascend_device_ids requires a non-empty device list");
    std::vector<int32_t> parsed;
    size_t end;
    do {
        end = list.find(',');
        auto id = list.substr(0, end);
        const auto first = id.find_first_not_of(' ');
        if (first != id.npos) {
            id = id.substr(first, id.find_last_not_of(' ') - first + 1);
        }
        uint32_t device = 0;
        CHECK_FAIL_RETURN_STATUS(ParseAscendUnsigned(id, device) && device <= INT32_MAX
                                     && std::find(parsed.begin(), parsed.end(), static_cast<int32_t>(device))
                                            == parsed.end(),
                                 K_INVALID, "ascend_device_ids must contain distinct nonnegative NPU IDs");
        parsed.push_back(static_cast<int32_t>(device));
        if (end != list.npos) {
            list.remove_prefix(end + 1);
        }
    } while (end != list.npos);
    devices = std::move(parsed);
    return Status::OK();
}
}  // namespace transfer
}  // namespace datasystem
#endif
