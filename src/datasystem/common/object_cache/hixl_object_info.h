/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0.
 */
#ifndef DATASYSTEM_COMMON_OBJECT_CACHE_HIXL_OBJECT_INFO_H
#define DATASYSTEM_COMMON_OBJECT_CACHE_HIXL_OBJECT_INFO_H

#include <map>
#include <string>
#include <utility>

#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/shared_memory/shm_unit.h"
#include "datasystem/common/transfer/hixl/hixl_runtime.h"
#include "datasystem/common/util/net_util.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/protos/object_posix.pb.h"

namespace datasystem {
namespace object_cache {
inline Status DescribeHixlEndpoint(const std::shared_ptr<transfer::HixlSession> &worker, int32_t physicalDevice,
                                   const ShmUnit &unit, std::string &endpoint)
{
    INJECT_POINT("HixlRuntime.DescribeSource", [&endpoint](const std::string &value) {
        endpoint = value;
        return Status::OK();
    });
    CHECK_FAIL_RETURN_STATUS(worker, K_NOT_READY, "Data worker HIXL engine unavailable");
    return worker->transport.GetLocalEndpoint(physicalDevice, unit.GetDeviceId(), endpoint);
}

inline Status DescribeHixlSource(const std::shared_ptr<transfer::HixlSession> &worker, int32_t physicalDevice,
                                 const ShmUnit &unit, const HostPort &address, HixlSourcePb &source)
{
    RETURN_IF_NOT_OK(DescribeHixlEndpoint(worker, physicalDevice, unit, *source.mutable_hixl_endpoint()));
    source.set_worker_address(address.ToString());
    source.set_hixl_registration_epoch(worker ? worker->transport.RegistrationEpoch() : 0);
    return Status::OK();
}

// One index per response (or parallel Get partition). Append stores a new endpoint and returns its wire index.
class LocalHixlEndpointIndex {
public:
    template <typename Append>
    Status Intern(int32_t physicalDevice, const ShmUnit &unit, uint32_t &index, Append append)
    {
        CHECK_FAIL_RETURN_STATUS(physicalDevice >= 0, K_INVALID, "Invalid physical device ID");
        if (!worker_) {
            worker_ = transfer::WorkerHixl();
        }
        const auto key = worker_ && worker_->options.registerOwnerOnly ? unit.GetDeviceId() : physicalDevice;
        auto it = indexes_.find(key);
        if (it == indexes_.end()) {
            std::string endpoint;
            RETURN_IF_NOT_OK(DescribeHixlEndpoint(worker_, physicalDevice, unit, endpoint));
            it = indexes_.emplace(key, append(std::move(endpoint))).first;
        }
        index = it->second;
        return Status::OK();
    }

    uint64_t RegistrationEpoch() const { return worker_ ? worker_->transport.RegistrationEpoch() : 0; }

private:
    std::shared_ptr<transfer::HixlSession> worker_;
    std::map<int32_t, uint32_t> indexes_;
};

class LocalHixlSources {
public:
    using Entries = google::protobuf::RepeatedPtrField<HixlSourcePb>;
    LocalHixlSources(const HostPort &address, Entries &entries) : address_(address), entries_(entries) {}
    LocalHixlSources(const LocalHixlSources &) = delete;
    LocalHixlSources &operator=(const LocalHixlSources &) = delete;

    Status Intern(int32_t physicalDevice, const ShmUnit &unit, uint32_t &index)
    {
        RETURN_IF_NOT_OK(endpoints_.Intern(physicalDevice, unit, index, [this](std::string endpoint) {
            auto slot = entries_.size();
            auto *source = entries_.Add();
            source->set_hixl_endpoint(std::move(endpoint));
            source->set_worker_address(address_.ToString());
            return slot;
        }));
        entries_.Mutable(index)->set_hixl_registration_epoch(endpoints_.RegistrationEpoch());
        return Status::OK();
    }

    const HixlSourcePb &At(uint32_t index) const { return entries_.Get(index); }

private:
    LocalHixlEndpointIndex endpoints_;
    const HostPort &address_;
    Entries &entries_;
};

inline Status SetHixlRegion(const ShmUnit &unit, uint64_t metadata, uint64_t objectSize, HixlRegionPb &region)
{
    auto base = reinterpret_cast<uintptr_t>(unit.GetPointer());
    CHECK_FAIL_RETURN_STATUS(base != 0 && unit.GetSize() <= UINTPTR_MAX - base && metadata <= unit.GetSize()
                                 && objectSize > 0 && objectSize <= unit.GetSize() - metadata,
                             K_INVALID, "HIXL payload exceeds object allocation");
    region.set_address(base + metadata);
    region.set_size(objectSize);
    return Status::OK();
}
}  // namespace object_cache
}  // namespace datasystem
#endif
