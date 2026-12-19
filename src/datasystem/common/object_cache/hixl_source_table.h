/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0.
 */
#ifndef DATASYSTEM_COMMON_OBJECT_CACHE_HIXL_SOURCE_TABLE_H
#define DATASYSTEM_COMMON_OBJECT_CACHE_HIXL_SOURCE_TABLE_H

#include <algorithm>
#include <cstdint>
#include <string>
#include <unordered_map>

#include "datasystem/common/transfer/hixl/hixl_transfer_executor.h"
#include "datasystem/protos/object_posix.pb.h"

namespace datasystem {
namespace object_cache {
class HixlSourceTable {
public:
    HixlSourceTable() = default;
    ~HixlSourceTable() = default;

    template <typename Response>
    uint32_t Intern(const HixlSourcePb &source, Response &response)
    {
        auto [it, inserted] = indexes_.try_emplace(source.hixl_endpoint(), response.hixl_sources_size());
        if (inserted) {
            *response.add_hixl_sources() = source;
        } else {
            auto *existing = response.mutable_hixl_sources(it->second);
            if (existing->worker_address() != source.worker_address()
                || !transfer::SameHixlListener(existing->hixl_registration_epoch(), source.hixl_registration_epoch())) {
                // Keep both reference owners on the wire so the SDK can return them when it rejects this endpoint.
                const uint32_t index = response.hixl_sources_size();
                *response.add_hixl_sources() = source;
                return index;
            }
            existing->set_hixl_registration_epoch(std::max(existing->hixl_registration_epoch(),
                                                           source.hixl_registration_epoch()));
        }
        return it->second;
    }

private:
    std::unordered_map<std::string, uint32_t> indexes_;
};
}  // namespace object_cache
}  // namespace datasystem
#endif
