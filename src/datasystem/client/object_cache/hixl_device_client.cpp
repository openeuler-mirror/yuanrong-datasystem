/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0.
 */
#include "datasystem/client/object_cache/object_client_impl.h"

#include <string_view>
#include "datasystem/client/object_cache/hixl_device_batch.h"
#include "datasystem/client/object_cache/transport/data_plane/shm_connection.h"
#include "datasystem/common/rpc/api_deadline.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/uuid_generator.h"

namespace datasystem {
namespace object_cache {
namespace {
transfer::HixlDeadline Deadline()
{
    return std::chrono::steady_clock::now() + std::chrono::microseconds(ApiDeadline::Instance().ApiRemainingUs());
}

Status CheckSession(const std::shared_ptr<transfer::HixlSession> &session, int32_t device)
{
    if (session) {
        CHECK_FAIL_RETURN_STATUS(session->options.devices.front() == device, K_INVALID, "HIXL SDK device changed");
        CHECK_FAIL_RETURN_STATUS(!session->transport.IsQuarantined(), K_NOT_READY, "HIXL SDK requires restart");
    }
    return Status::OK();
}

void ReturnReferences(const client::TransportRequestContext &context, client::WorkerRpcDispatcher &rpc,
                      const HostPort &worker, const std::vector<ShmKey> &ids, ClientMemoryRefTable &clientRefs)
{
    if (ids.empty()) {
        return;
    }
    constexpr int64_t releaseMs = 1000;
    ApiDeadlineGuard releaseDeadline(releaseMs);
    auto result = rpc.Invoke(worker, "DecreaseReference", [&](client::WorkerRpcClient &c) {
        return c.InvokeDecreaseReferences(context, ids);
    });
    LOG_IF_ERROR(result.status, "Failed to return object references to data worker");
    for (const auto &id : ids) {
        (void)clientRefs.DecreaseRef(id);
    }
}

Status PrepareWrite(const std::vector<std::string> &keys, const std::vector<DeviceBlobList> &blobs,
                    const client::TransportRequestContext &context, const HostPort &worker,
                    client::WorkerRpcDispatcher &rpc, const transfer::HixlSession &session,
                    ClientMemoryRefTable &clientRefs, std::vector<ShmKey> &allocations, MultiPublishReqPb &publish,
                    transfer::HixlEndpointBatches &batches)
{
    MultiCreateReqPb req;
    req.set_client_id(context.clientId);
    req.set_tenant_id(context.tenantId);
    req.set_token(context.token);
    req.set_physical_device_id(session.physicalDevice);
    req.set_request_timeout(TimeoutDuration::CeilUsToMs(ApiDeadline::Instance().ApiRemainingUs()));
    for (size_t i = 0; i < keys.size(); ++i) {
        uint64_t size;
        RETURN_IF_NOT_OK(DevicePayloadSize(blobs[i], size));
        req.add_object_key(keys[i]);
        req.add_data_size(size);
        auto id = GetStringUuid();
        allocations.push_back(ShmKey::Intern(id));
        clientRefs.IncreaseRef(allocations.back());
        req.add_allocation_ids(std::move(id));
    }
    MultiCreateRspPb rsp;
    uint32_t version = 0;
    RETURN_IF_NOT_OK(rpc.Invoke(worker, "MultiCreate", [&](client::WorkerRpcClient &c) {
        return c.InvokeMultiCreate(req.request_timeout(), req, rsp, version);
    }).status);
    CHECK_FAIL_RETURN_STATUS(rsp.results_size() == req.object_key_size() && rsp.exists_size() == rsp.results_size(),
                             K_INVALID, "Incomplete HIXL MultiCreate");
    RETURN_IF_NOT_OK(CheckHixlWriteTargets(session.options.mode, rsp));
    for (int i = 0; i < rsp.results_size(); ++i) {
        if (rsp.exists(i)) {
            continue;
        }
        const auto &item = rsp.results(i);
        const bool matchesRegion = item.has_hixl_region() && item.hixl_region().size() == req.data_size(i);
        CHECK_FAIL_RETURN_STATUS(matchesRegion && item.shm_id() == req.allocation_ids(i), K_INVALID,
                                 "Invalid HIXL allocation");
        RETURN_IF_NOT_OK(AppendHixlWrite(rsp, item, blobs[i], batches));
        auto *object = publish.add_object_info();
        object->set_object_key(keys[i]);
        object->set_shm_id(item.shm_id());
        object->set_data_size(req.data_size(i));
    }
    return Status::OK();
}

Status PublishWrite(const client::TransportRequestContext &context, const HostPort &worker,
                    client::WorkerRpcDispatcher &rpc, int32_t timeoutMs, const SetParam &param,
                    MultiPublishReqPb &publish, std::vector<std::string> *confirmed)
{
    publish.set_client_id(context.clientId);
    publish.set_tenant_id(context.tenantId);
    publish.set_token(context.token);
    PublishParam::ForDeviceSet(param, confirmed != nullptr).ApplyTo(publish);
    publish.set_write_mode(static_cast<uint32_t>(param.writeMode));
    MultiPublishRspPb rsp;
    uint32_t version;
    RETURN_IF_NOT_OK(rpc.Invoke(worker, "MultiPublish", [&](client::WorkerRpcClient &c) {
        return c.InvokeMultiSet(timeoutMs, publish, {}, rsp, version);
    }).status);
    if (confirmed) {
        for (auto i : rsp.local_published_indexes()) {
            CHECK_FAIL_RETURN_STATUS(i < static_cast<uint32_t>(publish.object_info_size()), K_INVALID,
                                     "Invalid publish index");
            confirmed->push_back(publish.object_info(i).object_key());
        }
    }
    RETURN_IF_NOT_OK(Status(static_cast<StatusCode>(rsp.last_rc().error_code()), rsp.last_rc().error_msg()));
    CHECK_FAIL_RETURN_STATUS(rsp.failed_object_keys().empty(), K_RUNTIME_ERROR, "HIXL publish failed");
    return Status::OK();
}

using SourceRefs = std::unordered_map<HostPort, std::vector<ShmKey>>;

Status CollectDeviceReadRefs(const GetRspPb &rsp, transfer::HixlMode mode, ClientMemoryRefTable &clientRefs,
                             SourceRefs &refs)
{
    std::vector<HostPort> owners(rsp.hixl_sources_size());
    for (int i = 0; i < rsp.hixl_sources_size(); ++i) {
        RETURN_IF_NOT_OK(owners[i].ParseString(rsp.hixl_sources(i).worker_address()));
    }
    for (const auto &item : rsp.objects()) {
        if (!item.has_hixl_region()) {
            continue;
        }
        CHECK_FAIL_RETURN_STATUS(item.has_hixl_source_index() && item.hixl_source_index() < owners.size(), K_INVALID,
                                 "Unmapped HIXL source in bound Get response");
        if (!item.shm_id().empty()) {
            auto &ids = refs[owners[item.hixl_source_index()]];
            ids.emplace_back(ShmKey::Intern(item.shm_id()));
            clientRefs.IncreaseRef(ids.back());
        }
    }
    for (const auto &source : rsp.hixl_sources()) {
        RETURN_IF_NOT_OK(CheckHixlTarget(mode, source.hixl_endpoint(), source.hixl_registration_epoch()));
    }
    return Status::OK();
}
}  // namespace

Status ObjectClientImpl::InitClientHixl(int32_t device)
{
    auto existing = std::atomic_load(&hixl_);
    if (!existing) {
        auto options = *hixlOptions_;
        if (options.localIp.empty()) {
            options.localIp = ipAddress_.Host();
        }
        RETURN_IF_NOT_OK(transfer::AcquireClientHixl(std::move(options), device, existing));
        std::atomic_store(&hixl_, existing);
    }
    return CheckSession(existing, device);
}

bool ObjectClientImpl::UseShmForHccsTransfer(const HostPort &worker) const
{
    return hixlOptions_->mode == transfer::HixlMode::BufferPool && transportLayer_->HasBoundShmChannel(worker);
}

// A future TransferEngine will dispatch SHM, UB, TCP and HIXL for both reads and writes.
// Until then the bound-worker device paths below use HixlTransport directly for HIXL transfers.
Status ObjectClientImpl::BondSetWithHixlTransport(const std::vector<std::string> &keys,
                                                  const std::vector<DeviceBlobList> &blobs, const SetParam &param,
                                                  std::vector<std::string> *confirmed)
{
    std::shared_lock<std::shared_timed_mutex> guard(shutdownMux_);
    RETURN_IF_NOT_OK(IsClientReady());
    RETURN_RUNTIME_ERROR_IF_NULL(transportLayer_);
    CHECK_FAIL_RETURN_STATUS(!blobs.empty() && keys.size() == blobs.size(), K_INVALID, "Invalid HCCS write batch");
    ApiDeadlineGuard deadline(requestTimeoutMs_);
    std::unordered_set<std::string_view> unique;
    for (size_t i = 0; i < keys.size(); ++i) {
        CHECK_FAIL_RETURN_STATUS(blobs[i].deviceIdx == blobs.front().deviceIdx && unique.emplace(keys[i]).second,
                                 K_INVALID, "Mixed devices or duplicate HCCS write key");
    }
    HostPort worker;
    RETURN_IF_NOT_OK(GetCurrentWorkerHostPort(worker));
    CHECK_FAIL_RETURN_STATUS(workerApi_->ascendTransferType_.load() == requestedAscendType_, K_NOT_SUPPORTED,
                             "Bound worker Ascend transfer type changed before device write");
    if (UseShmForHccsTransfer(worker)) {
        RETURN_IF_NOT_OK(CheckSession(std::atomic_load(&hixl_), blobs.front().deviceIdx));
        guard.unlock();
        return MSetD2HViaBuffers(keys, blobs, param, confirmed, true);
    }
    RETURN_IF_NOT_OK(InitClientHixl(blobs.front().deviceIdx));
    auto session = std::atomic_load(&hixl_);
    auto rpc = transportLayer_->GetRpcDispatcher();
    RETURN_RUNTIME_ERROR_IF_NULL(rpc);
    auto context = BuildTransportRequestContext();
    std::vector<ShmKey> allocations;
    bool safe = true;
    Raii release([&] {
        if (safe) {
            ReturnReferences(context, *rpc, worker, allocations, memoryRefCount_);
        }
    });
    MultiPublishReqPb publish;
    transfer::HixlEndpointBatches batches;
    RETURN_IF_NOT_OK(PrepareWrite(keys, blobs, context, worker, *rpc, *session, memoryRefCount_, allocations,
                                  publish, batches));
    RETURN_OK_IF_TRUE(publish.object_info().empty());
    safe = false;
    auto rc = session->transport.Transfer(transfer::HixlOp::Write, std::move(batches), Deadline());
    safe = !session->transport.IsQuarantined();
    RETURN_IF_NOT_OK(rc);
    return PublishWrite(context, worker, *rpc, requestTimeoutMs_, param, publish, confirmed);
}

Status ObjectClientImpl::BondGetWithHixlTransport(const std::vector<std::string> &keys,
                                                  const std::vector<DeviceBlobList> &blobs, uint64_t timeoutMs,
                                                  std::vector<std::string> &failed)
{
    // Buffer destruction takes shutdownMux_; destroy mapped SHM results after dropping the read guard.
    std::vector<std::shared_ptr<Buffer>> buffers(keys.size());
    std::shared_lock<std::shared_timed_mutex> guard(shutdownMux_);
    RETURN_IF_NOT_OK(IsClientReady());
    RETURN_RUNTIME_ERROR_IF_NULL(transportLayer_);
    failed = keys;
    RETURN_IF_NOT_OK(CheckValidObjectKeyVector(keys));
    const bool validSize = !blobs.empty() && keys.size() == blobs.size();
    CHECK_FAIL_RETURN_STATUS(validSize && Validator::IsBatchSizeUnderLimit(keys.size()) && timeoutMs <= INT32_MAX,
                             K_INVALID, "Invalid HCCS read batch");
    for (const auto &object : blobs) {
        CHECK_FAIL_RETURN_STATUS(object.deviceIdx == blobs.front().deviceIdx, K_INVALID, "Mixed HCCS read devices");
    }
    ApiDeadlineGuard deadline(std::max<int64_t>(requestTimeoutMs_, timeoutMs));
    std::shared_ptr<IClientWorkerApi> api;
    std::unique_ptr<Raii> invocation;
    RETURN_IF_NOT_OK(GetAvailableWorkerApi(api, invocation));
    CHECK_FAIL_RETURN_STATUS(api->ascendTransferType_.load() == requestedAscendType_, K_NOT_SUPPORTED,
                             "Bound worker Ascend transfer type changed before device read");
    auto session = std::atomic_load(&hixl_);
    RETURN_IF_NOT_OK(CheckSession(session, blobs.front().deviceIdx));
    GetParam param{ .objectKeys = keys, .subTimeoutMs = static_cast<int64_t>(timeoutMs),
                    .readParams = {}, .queryL2Cache = false };
    if (session) {
        param.hixlPhysicalDevice = session->physicalDevice;
    } else {
        RETURN_IF_NOT_OK(transfer::ClientPhysicalDevice(blobs.front().deviceIdx, param.hixlPhysicalDevice));
    }
    auto rpc = transportLayer_->GetRpcDispatcher();
    RETURN_RUNTIME_ERROR_IF_NULL(rpc);
    auto context = BuildTransportRequestContext();
    HixlReadResult result;
    RETURN_IF_NOT_OK(api->Get(param, result.version, result.response, result.payload));
    SourceRefs refs;
    Raii release([&] {
        if (result.safeToRelease) {
            for (const auto &[worker, ids] : refs) {
                ReturnReferences(context, *rpc, worker, ids, memoryRefCount_);
            }
        }
    });
    RETURN_IF_NOT_OK(CollectDeviceReadRefs(result.response, hixlOptions_->mode, memoryRefCount_, refs));
    return CopyHixlReadResult(keys, blobs, *api, result, buffers, failed);
}

Status ObjectClientImpl::CopyHixlReadResult(const std::vector<std::string> &keys,
                                            const std::vector<DeviceBlobList> &blobs, const IClientWorkerApi &api,
                                            HixlReadResult &result, std::vector<std::shared_ptr<Buffer>> &buffers,
                                            std::vector<std::string> &failed)
{
    const auto &rsp = result.response;
    const bool hasPayload = !result.payload.empty() || !rsp.payload_info().empty();
    CHECK_FAIL_RETURN_STATUS(static_cast<size_t>(rsp.objects_size()) == keys.size() && !hasPayload,
                             K_INVALID, "Unexpected device Get response");
    transfer::HixlEndpointBatches batches;
    std::vector<H2DObjectView> local;
    std::vector<std::string> missing;
    for (int slot = 0; slot < rsp.objects_size(); ++slot) {
        const auto &item = rsp.objects(slot);
        CHECK_FAIL_RETURN_STATUS(item.object_index() == static_cast<uint32_t>(slot), K_INVALID,
                                 "Invalid device Get slot");
        if (item.has_hixl_region()) {
            RETURN_IF_NOT_OK(AppendHixlRead(rsp, item, blobs[slot], batches));
        } else if (item.store_fd() == -1) {
            missing.push_back(keys[slot]);
        } else {
            CHECK_FAIL_RETURN_STATUS(hixlOptions_->mode == transfer::HixlMode::BufferPool && api.IsShmEnable(),
                                     K_INVALID, "Unexpected device Get SHM result");
            RETURN_IF_NOT_OK(client::ValidateGetShmObject(item));
            auto &buffer = buffers[slot];
            RETURN_IF_NOT_OK(SetShmObjectBuffer(keys[slot], item, result.version, buffer));
            RETURN_IF_NOT_OK(buffer->CheckDeprecated());
            local.push_back({ &blobs[slot], buffer.get(), static_cast<size_t>(slot) });
        }
    }
    if (missing.size() == keys.size()) {
        RETURN_IF_NOT_OK(Status(static_cast<StatusCode>(rsp.last_rc().error_code()), rsp.last_rc().error_msg()));
        RETURN_STATUS(K_NOT_FOUND, "No device object available");
    }
    if (!local.empty()) {
        RETURN_IF_NOT_OK(devOcImpl_->MemCopyBetweenDevAndHost(local, api.enableHugeTlb_, HostBufferLayout::CONTIGUOUS));
    }
    if (!batches.empty()) {
        RETURN_IF_NOT_OK(InitClientHixl(blobs.front().deviceIdx));
        auto session = std::atomic_load(&hixl_);
        result.safeToRelease = false;
        auto rc = session->transport.Transfer(transfer::HixlOp::Read, std::move(batches), Deadline());
        result.safeToRelease = !session->transport.IsQuarantined();
        RETURN_IF_NOT_OK(rc);
    }
    failed = std::move(missing);
    return Status::OK();
}
}  // namespace object_cache
}  // namespace datasystem
