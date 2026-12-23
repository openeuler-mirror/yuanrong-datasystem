/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0.
 */
#include "datasystem/client/object_cache/object_client_impl.h"

#include <string_view>
#include <tbb/parallel_for.h>
#include "datasystem/client/object_cache/hixl_device_batch.h"
#include "datasystem/client/object_cache/transport/data_plane/shm_connection.h"
#include "datasystem/common/log/access_recorder.h"
#include "datasystem/common/rpc/api_deadline.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/request_context.h"
#include "datasystem/common/util/rpc_util.h"
#include "datasystem/common/util/timer.h"
#include "datasystem/common/util/uuid_generator.h"

namespace datasystem {
namespace object_cache {
namespace {
transfer::HixlDeadline Deadline()
{
    return std::chrono::steady_clock::now() + std::chrono::microseconds(ApiDeadline::Instance().ApiRemainingUs());
}

constexpr int64_t RELEASE_TIMEOUT_MS = 1000;

void DropClientReferences(ClientMemoryRefTable &refs, const std::vector<ShmKey> &ids)
{
    for (const auto &id : ids) {
        (void)refs.DecreaseRef(id);
    }
}

void ReturnWorkerReferences(const client::TransportRequestContext &context, client::WorkerRpcDispatcher &rpc,
                            const HostPort &worker, const std::vector<ShmKey> &ids)
{
    ApiDeadlineGuard deadline(RELEASE_TIMEOUT_MS);
    auto result = rpc.Invoke(worker, "DecreaseReference", [&](client::WorkerRpcClient &c) {
        return c.InvokeDecreaseReferences(context, ids);
    });
    LOG_IF_ERROR(result.status, "Failed to return object references to data worker");
}

Status BuildWriteBatch(const MultiCreateReqPb &req, const MultiCreateRspPb &rsp,
                       const std::vector<const DeviceBlobList *> &blobs, MultiPublishReqPb &publish,
                       transfer::HixlEndpointBatches &batches)
{
    for (int i = 0; i < rsp.results_size(); ++i) {
        if (rsp.exists(i)) {
            continue;
        }
        const auto &item = rsp.results(i);
        const bool matchesRegion = item.has_hixl_region() && item.hixl_region().size() == req.data_size(i);
        CHECK_FAIL_RETURN_STATUS(matchesRegion && item.shm_id() == req.allocation_ids(i), K_INVALID,
                                 "Invalid HIXL allocation");
        RETURN_IF_NOT_OK(AppendHixlWrite(rsp, item, *blobs[i], batches));
        auto *object = publish.add_object_info();
        object->set_object_key(req.object_key(i));
        object->set_shm_id(item.shm_id());
        object->set_data_size(req.data_size(i));
        for (const auto &blob : blobs[i]->blobs) {
            object->add_blob_sizes(blob.size);
        }
    }
    return Status::OK();
}

Status PrepareWrite(const std::vector<std::string> &keys, const std::vector<const DeviceBlobList *> &blobs, bool routed,
                    const client::TransportRequestContext &context, const HostPort &worker,
                    client::WorkerRpcDispatcher &rpc, const transfer::HixlSession &session,
                    ClientMemoryRefTable &clientRefs, const std::shared_ptr<client::Routing> &routing,
                    std::vector<ShmKey> &allocations, MultiPublishReqPb &publish,
                    transfer::HixlEndpointBatches &batches)
{
    MultiCreateReqPb req;
    req.set_client_id(context.clientId);
    req.set_tenant_id(context.tenantId);
    req.set_token(context.token);
    req.set_physical_device_id(session.physicalDevice);
    req.set_is_routed(routed);
    req.set_request_timeout(TimeoutDuration::CeilUsToMs(ApiDeadline::Instance().ApiRemainingUs()));
    for (size_t i = 0; i < keys.size(); ++i) {
        req.add_object_key(keys[i]);
        req.add_data_size(DeviceReservationSize(*blobs[i]));
        auto id = GetStringUuid();
        allocations.push_back(ShmKey::Intern(id));
        clientRefs.IncreaseRef(allocations.back());
        req.add_allocation_ids(std::move(id));
    }
    MultiCreateRspPb rsp;
    uint32_t version = 0;
    req.set_protect_hixl_write(true);
    const auto create = rpc.Invoke(worker, "MultiCreate", [&](client::WorkerRpcClient &c) {
        return c.InvokeMultiCreate(req.request_timeout(), req, rsp, version);
    });
    if (routing && IsRoutingEvictionFailure(create.status)) {
        routing->UpdateState(worker, create.status.GetCode());
    }
    if (create.executionState == client::RpcExecutionState::NOT_SENT) {
        DropClientReferences(clientRefs, allocations);
        allocations.clear();
    }
    RETURN_IF_NOT_OK(create.status);
    CHECK_FAIL_RETURN_STATUS(rsp.results_size() == req.object_key_size() && rsp.exists_size() == rsp.results_size(),
                             K_INVALID, "Incomplete HIXL MultiCreate");
    RETURN_OK_IF_TRUE(std::all_of(rsp.exists().begin(), rsp.exists().end(), [](bool exists) { return exists; }));
    if (!rsp.hixl_write_protected()) {
        ReturnWorkerReferences(context, rpc, worker, allocations);
        DropClientReferences(clientRefs, allocations);
        allocations.clear();
        RETURN_STATUS(K_NOT_SUPPORTED, "Target worker does not support protected HIXL writes");
    }
    RETURN_IF_NOT_OK(CheckHixlWriteTargets(session.options.mode, rsp));
    return BuildWriteBatch(req, rsp, blobs, publish, batches);
}

Status PublishWrite(client::WorkerRpcDispatcher &rpc, const HostPort &worker,
                    const client::TransportRequestContext &context, const SetParam &param,
                    int32_t timeoutMs, bool routed, MultiPublishReqPb &publish,
                    std::vector<std::string> *confirmed, bool *usedHixl)
{
    if (usedHixl) {
        *usedHixl = true;
    }
    AccessTransportTracker::Record(AccessTransportKind::HIXL);
    publish.set_is_routed(routed);
    publish.set_hixl_write_complete(true);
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

void RememberReadError(Status &error, const Status &rc)
{
    if (rc.IsError() && (error.IsOk() || error.GetCode() == K_NOT_FOUND)) {
        error = rc;
    }
}

bool HasBoundShmRef(const GetRspPb::ObjectInfoPb &item, bool boundOwner)
{
    return boundOwner && !item.has_hixl_region() && item.store_fd() > 0 && !item.shm_id().empty();
}

bool RefetchOnBoundShm(const HixlSourcePb &source, bool boundOwner, const std::string &boundShmAddress)
{
    return !boundOwner && !boundShmAddress.empty() && source.worker_address() == boundShmAddress;
}

Status CollectDeviceReadRefs(const GetRspPb &rsp, transfer::HixlMode mode, ClientMemoryRefTable &clientRefs,
                             SourceRefs &refs, bool boundOwner, const std::string &boundShmAddress,
                             std::vector<ShmKey> &forwardedLocalRefs)
{
    Status rc;
    std::vector<HostPort> owners(rsp.hixl_sources_size());
    for (int i = 0; i < rsp.hixl_sources_size(); ++i) {
        const auto &source = rsp.hixl_sources(i);
        auto parsed = owners[i].ParseString(source.worker_address());
        if (parsed.IsError()) {
            owners[i] = HostPort{};
        }
        RememberReadError(rc, parsed);
        RememberReadError(rc, CheckHixlTarget(mode, source.hixl_endpoint(), source.hixl_registration_epoch()));
    }
    for (const auto &item : rsp.objects()) {
        if (!item.has_hixl_region()) {
            if (HasBoundShmRef(item, boundOwner)) {
                clientRefs.IncreaseRef(ShmKey::Intern(item.shm_id()));
            }
            continue;
        }
        const auto i = item.hixl_source_index();
        if (!item.has_hixl_source_index() || i >= owners.size() || owners[i].Empty()) {
            RememberReadError(rc, Status(K_INVALID, "Unmapped HIXL source in Get response"));
            continue;  // Other recognized references in this reply must still be returned.
        }
        if (!item.shm_id().empty()) {
            const bool refetch = RefetchOnBoundShm(rsp.hixl_sources(i), boundOwner, boundShmAddress);
            auto &ids = refetch ? forwardedLocalRefs : refs[owners[i]];
            ids.emplace_back(ShmKey::Intern(item.shm_id()));
            clientRefs.IncreaseRef(ids.back());
        }
    }
    return rc;
}

struct HixlReadGroup {
    HixlReadGroup(const HostPort &owner, size_t count) : owner(owner), count(count) {}
    HixlReadGroup(const HostPort &owner, const std::vector<size_t> &slots)
        : owner(owner), count(slots.size()), slots_(slots.data()) {}

    // Bound reads use wire positions directly; routed reads borrow the slot array until the response is staged.
    size_t InputSlot(size_t i) const { return slots_ ? slots_[i] : i; }
    bool HasInputIndexes() const { return slots_ != nullptr; }

    HostPort owner;
    const size_t count;
    GetRspPb response;
    SourceRefs refs;
    std::vector<ShmKey> forwardedLocalRefs;
    uint32_t version = 0;
    Status status;

private:
    const size_t *slots_ = nullptr;
};

template <typename Fetch>
void FetchReadGroups(std::vector<HixlReadGroup> &groups, const std::string &tenant, Fetch fetch)
{
    if (groups.size() == 1) {
        groups.front().status = fetch(groups.front());
        return;
    }
    const auto trace = Trace::Instance().GetContext();
    const auto dispatch = std::chrono::steady_clock::now();
    const auto remaining = ApiDeadline::Instance().ApiRemainingUs();
    tbb::parallel_for(size_t{ 0 }, groups.size(), [&](size_t i) {
        ScopedRequestContext context(ScopedRequestContext::IsolatedTask{});
        TraceGuard traceGuard = Trace::Instance().SetTraceContext(trace);
        GetRequestContext()->tenantId = tenant;
        auto &group = groups[i];
        group.status = InitTimeoutsFromDispatch(remaining, dispatch);
        if (group.status.IsOk()) {
            group.status = fetch(group);
        }
    });
}
}  // namespace

Status ObjectClientImpl::CheckHccsDevice(const std::shared_ptr<transfer::HixlSession> &session, int32_t device)
{
    if (session) {
        CHECK_FAIL_RETURN_STATUS(session->options.devices.front() == device, K_INVALID, "HIXL SDK device changed");
    }
    return Status::OK();
}

Status ObjectClientImpl::InitClientHixl(int32_t device)
{
    CHECK_FAIL_RETURN_STATUS(transfer::MatchesWorkerHixlMode(hixlOptions_, workerApi_->ascendTransferType_.load()),
                             K_NOT_SUPPORTED,
                             "Bound worker Ascend configuration changed before HIXL transfer");
    auto existing = std::atomic_load(&hixl_);
    if (!existing) {
        auto options = *hixlOptions_;
        if (options.localIp.empty()) {
            options.localIp = ipAddress_.Host();
        }
        RETURN_IF_NOT_OK(transfer::AcquireClientHixl(std::move(options), device, existing));
        std::atomic_store(&hixl_, existing);
    }
    CHECK_FAIL_RETURN_STATUS(!existing->transport.IsQuarantined(), K_NOT_READY, "HIXL SDK requires restart");
    return CheckHccsDevice(existing, device);
}

bool ObjectClientImpl::CanUseBoundShmForDeviceIo(const HostPort &worker) const
{
    return transfer::SupportsBoundDeviceShm(workerApi_->ascendTransferType_.load())
           && transportLayer_->HasBoundShmChannel(worker);
}

namespace {
struct D2HWriteGroup {
    const HostPort &worker;
    const std::vector<std::string> &keys;
    std::vector<const DeviceBlobList *> sources;
    Status status;
    bool usedHixl = false;
};

Status GroupD2HSources(const std::unordered_map<HostPort, std::vector<std::string>> &groups,
                       const std::vector<std::string> &keys, const std::vector<DeviceBlobList> &blobs,
                       std::vector<D2HWriteGroup> &writes)
{
    std::unordered_map<std::string_view, size_t> indexes;
    indexes.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        CHECK_FAIL_RETURN_STATUS(indexes.emplace(keys[i], i).second, K_INVALID, "Duplicate D2H object key");
    }
    writes.reserve(groups.size());
    for (const auto &[worker, groupKeys] : groups) {
        writes.push_back({ worker, groupKeys, {}, {} });
        auto &sources = writes.back().sources;
        sources.reserve(groupKeys.size());
        for (const auto &key : groupKeys) {
            auto slot = indexes.find(key);
            CHECK_FAIL_RETURN_STATUS(slot != indexes.end(), K_RUNTIME_ERROR, "Routing returned an unknown D2H key");
            sources.push_back(&blobs[slot->second]);
        }
    }
    return Status::OK();
}

template <typename Write>
Status DispatchD2HWrites(std::vector<D2HWriteGroup> &writes, const Write &run)
{
    const auto traceId = Trace::Instance().GetTraceID();
    const auto tenant = GetRequestContext()->tenantId;
    const auto dispatchTime = std::chrono::steady_clock::now();
    const auto remainingUs = ApiDeadline::Instance().ApiRemainingUs();
    tbb::parallel_for(size_t{ 0 }, writes.size(), [&](size_t i) {
        ScopedRequestContext context(traceId);
        GetRequestContext()->tenantId = tenant;
        ApiDeadlineGuard groupDeadline(remainingUs, InUs{});
        auto &group = writes[i];
        group.status = InitTimeoutsFromDispatch(remainingUs, dispatchTime);
        if (group.status.IsOk()) {
            group.status = run(group);
        }
    });
    Status firstError;
    for (const auto &group : writes) {
        if (group.usedHixl) {
            AccessTransportTracker::Record(AccessTransportKind::HIXL);
        }
        if (firstError.IsOk() && group.status.IsError()) {
            firstError = group.status;
        }
    }
    return firstError;
}
}  // namespace

Status ObjectClientImpl::SetWithTransport(const std::vector<std::string> &keys, const std::vector<DeviceBlobList> &blobs,
                                          const SetParam &param, std::vector<std::string> *confirmed)
{
    return configuredPlacementPolicy_ == client::DataPlacementPolicy::PREFERRED_META_OWNER
               ? RouteSetWithHixlTransport(keys, blobs, param, confirmed)
               : BondSetWithHixlTransport(keys, blobs, param, confirmed);
}

Status ObjectClientImpl::RouteSetWithHixlTransport(const std::vector<std::string> &keys,
                                       const std::vector<DeviceBlobList> &blobs, const SetParam &param,
                                       std::vector<std::string> *confirmedKeys)
{
    std::shared_lock<std::shared_timed_mutex> lock(shutdownMux_);
    RETURN_IF_NOT_OK(IsClientReady());
    RETURN_RUNTIME_ERROR_IF_NULL(transportLayer_);
    auto routing = std::atomic_load(&routing_);
    RETURN_RUNTIME_ERROR_IF_NULL(routing);
    std::unordered_map<HostPort, std::vector<std::string>> groups;
    const HostPort boundWorker = workerApi_->hostPort_;
    CHECK_FAIL_RETURN_STATUS(transfer::MatchesWorkerHixlMode(hixlOptions_, workerApi_->ascendTransferType_.load()),
                             K_NOT_SUPPORTED, "Bound worker Ascend transfer type changed before routed write");
    const bool hasBoundShm = transportLayer_->HasBoundShmChannel(boundWorker);
    RETURN_IF_NOT_OK(routing->SelectWorkers(keys, configuredPlacementPolicy_, client::WorkerAccessAction::HCCS_SET,
                                            groups, {}, {},
                                            hasBoundShm ? &boundWorker : nullptr));
    RETURN_IF_NOT_OK(CheckDeviceValid({ static_cast<uint32_t>(blobs.front().deviceIdx) }));
    std::vector<D2HWriteGroup> writes;
    RETURN_IF_NOT_OK(GroupD2HSources(groups, keys, blobs, writes));
    auto write = [&](D2HWriteGroup &group, std::shared_lock<std::shared_timed_mutex> &guard) -> Status {
        auto *confirmed = group.worker == boundWorker ? confirmedKeys : nullptr;
        if (group.worker == boundWorker && CanUseBoundShmForDeviceIo(group.worker)) {
            RETURN_IF_NOT_OK(CheckHccsDevice(std::atomic_load(&hixl_), blobs.front().deviceIdx));
            guard.unlock();
            return WriteBoundShmGroup(group.worker, group.keys, group.sources, param, confirmed);
        }
        return WriteHccsGroup(group.worker, group.keys, group.sources, param, true, confirmed, &group.usedHixl);
    };
    if (writes.size() == 1) {
        return write(writes.front(), lock);
    }
    lock.unlock();
    return DispatchD2HWrites(writes, [&](D2HWriteGroup &group) -> Status {
        std::shared_lock<std::shared_timed_mutex> guard(shutdownMux_);
        RETURN_IF_NOT_OK(IsClientReady());
        RETURN_RUNTIME_ERROR_IF_NULL(transportLayer_);
        return write(group, guard);
    });
}

Status ObjectClientImpl::WriteBoundShmGroup(const HostPort &worker, const std::vector<std::string> &keys,
                                           const std::vector<const DeviceBlobList *> &sources, const SetParam &param,
                                           std::vector<std::string> *confirmed)
{
    FullParam create;
    create.writeMode = param.writeMode;
    std::vector<size_t> sizes;
    sizes.reserve(sources.size());
    for (auto *source : sources) {
        sizes.push_back(DeviceReservationSize(*source));
    }
    std::vector<std::shared_ptr<Buffer>> buffers;
    std::vector<bool> exists(keys.size());
    RETURN_IF_NOT_OK(MultiCreate(keys, sizes, create, false, buffers, exists, &worker));
    std::vector<D2HObjectView> views;
    std::vector<std::shared_ptr<Buffer>> created;
    std::vector<const DeviceBlobList *> publishBlobs;
    const auto count = std::count(exists.begin(), exists.end(), false);
    views.reserve(count);
    created.reserve(count);
    publishBlobs.reserve(count);
    for (size_t i = 0; i < exists.size(); ++i) {
        if (!exists[i]) {
            views.push_back({ sources[i], buffers[i].get(), i });
            created.push_back(std::move(buffers[i]));
            publishBlobs.push_back(sources[i]);
        }
    }
    RETURN_OK_IF_TRUE(views.empty());
    RETURN_IF_NOT_OK(CopyDeviceDataToBoundShm(views));
    RETURN_IF_NOT_OK(ApiDeadline::Instance().CheckApiDeadline());
    return MultiPublish(created, param, publishBlobs, confirmed);
}

Status ObjectClientImpl::BondSetWithHixlTransport(const std::vector<std::string> &keys,
                                                  const std::vector<DeviceBlobList> &blobs, const SetParam &param,
                                                  std::vector<std::string> *confirmed)
{
    std::shared_lock<std::shared_timed_mutex> guard(shutdownMux_);
    RETURN_IF_NOT_OK(IsClientReady());
    RETURN_RUNTIME_ERROR_IF_NULL(transportLayer_);
    std::unordered_set<std::string_view> unique;
    unique.reserve(keys.size());
    for (const auto &key : keys) {
        CHECK_FAIL_RETURN_STATUS(unique.emplace(key).second, K_INVALID, "Duplicate HCCS write key");
    }
    std::vector<const DeviceBlobList *> sources;
    sources.reserve(blobs.size());
    for (const auto &object : blobs) {
        sources.push_back(&object);
    }
    HostPort worker;
    RETURN_IF_NOT_OK(GetCurrentWorkerHostPort(worker));
    CHECK_FAIL_RETURN_STATUS(configuredPlacementPolicy_ != client::DataPlacementPolicy::REQUIRED_SAME_NODE
                                 || transportLayer_->HasBoundShmChannel(worker) || transportLayer_->IsSameHostWorker(worker),
                             K_NO_AVAILABLE_WORKER, "Required same-node device write has no confirmed local worker");
    CHECK_FAIL_RETURN_STATUS(transfer::MatchesWorkerHixlMode(hixlOptions_, workerApi_->ascendTransferType_.load()),
                             K_NOT_SUPPORTED,
                             "Bound worker Ascend transfer type changed before device write");
    if (CanUseBoundShmForDeviceIo(worker)) {
        RETURN_IF_NOT_OK(CheckHccsDevice(std::atomic_load(&hixl_), blobs.front().deviceIdx));
        RETURN_IF_NOT_OK(CheckDeviceValid({ static_cast<uint32_t>(blobs.front().deviceIdx) }));
        guard.unlock();
        return WriteBoundShmGroup(worker, keys, sources, param, confirmed);
    }
    return WriteHccsGroup(worker, keys, sources, param, false, confirmed);
}

Status ObjectClientImpl::WriteHccsGroup(const HostPort &worker, const std::vector<std::string> &keys,
                                        const std::vector<const DeviceBlobList *> &blobs, const SetParam &param,
                                        bool routed, std::vector<std::string> *confirmed, bool *usedHixl)
{
    RETURN_IF_NOT_OK(InitClientHixl(blobs.front()->deviceIdx));
    auto session = std::atomic_load(&hixl_);
    auto rpc = transportLayer_->GetRpcDispatcher();
    RETURN_RUNTIME_ERROR_IF_NULL(rpc);
    auto context = BuildTransportRequestContext();
    std::vector<ShmKey> allocations;
    Raii release([&] { DropClientReferences(memoryRefCount_, allocations); });
    MultiPublishReqPb publish;
    transfer::HixlEndpointBatches batches;
    bool safeToRelease = true;
    auto rc = PrepareWrite(keys, blobs, routed, context, worker, *rpc, *session, memoryRefCount_,
                           routed ? std::atomic_load(&routing_) : nullptr, allocations, publish, batches);
    if (rc.IsError()) {
        LOG(ERROR) << "HIXL write prepare failed: session_id=" << session->transport.SessionId()
                   << " worker=" << worker.ToString() << " code=" << rc.GetCode();
    } else if (!publish.object_info().empty()) {
        auto write = session->transport.Transfer(transfer::HixlOp::Write, std::move(batches), Deadline());
        safeToRelease = write.safeToRelease;
        rc = std::move(write.status);
        if (rc.IsOk()) {
            const auto remainingMs = TimeoutDuration::CeilUsToMs(ApiDeadline::Instance().ApiRemainingUs());
            rc = remainingMs > 0
                ? PublishWrite(*rpc, worker, context, param, remainingMs, routed, publish, confirmed, usedHixl)
                : Status(K_RPC_DEADLINE_EXCEEDED, "HIXL deadline expired before publish");
            LOG_IF(ERROR, rc.IsError())
                << "HIXL write publish failed: session_id=" << session->transport.SessionId()
                << " worker=" << worker.ToString() << " code=" << rc.GetCode();
        }
    }
    if (rc.IsError() && !allocations.empty()) {
        ApiDeadlineGuard deadline(RELEASE_TIMEOUT_MS);
        const auto cleanup = rpc->Invoke(worker, "DecreaseReference", [&](client::WorkerRpcClient &c) {
            return c.ReleaseHixlWrites(context, allocations, !safeToRelease);
        });
        LOG_IF(ERROR, cleanup.status.IsError())
            << "HIXL write DecreaseReference failed: session_id=" << session->transport.SessionId()
            << " worker=" << worker.ToString() << " status=" << cleanup.status
            << "; Worker will recover unreturned HIXL writes";
    }
    return rc;
}

struct ObjectClientImpl::HixlReadBatch {
    HixlReadBatch(ObjectClientImpl &client, const std::vector<std::string> &keys,
                  const std::vector<DeviceBlobList> &blobs)
        : client(client), keys(keys), blobs(blobs), buffers(keys.size()), paths(keys.size()),
          shutdownGuard(client.shutdownMux_)
    {
    }

    bool shmCopied = false;
    ObjectClientImpl &client;
    const std::vector<std::string> &keys;
    const std::vector<DeviceBlobList> &blobs;
    std::vector<std::shared_ptr<Buffer>> buffers;
    std::vector<const bool *> paths;  // Points to shmCopied or a stable endpoint batch until Copy() joins.
    // Buffer destruction takes shutdownMux_; release this guard before destroying buffers.
    std::shared_lock<std::shared_timed_mutex> shutdownGuard;
    std::shared_ptr<IClientWorkerApi> api;
    std::unique_ptr<Raii> invocation;
    Status boundStatus;
    int32_t device = -1;
    std::shared_ptr<client::WorkerRpcDispatcher> rpc;
    client::TransportRequestContext context;
    transfer::HixlEndpointBatches remote;
    std::vector<H2DObjectView> local;
    std::vector<size_t> forwardedLocalSlots;
    std::vector<ShmKey> forwardedLocalRefs;
    std::string boundShmAddress;
    SourceRefs refs;
    std::unordered_map<std::string, std::pair<std::string, uint64_t>> endpointOwners;
    bool conflictingOwner = false;
    std::vector<ShmKey> unreadShm;
    Status firstError;
    bool safeToRelease = true;

    Status StageItem(const HixlReadGroup &group, int i, bool allowShm)
    {
        const auto &item = group.response.objects(i);
        const size_t slot = group.InputSlot(i);
        CHECK_FAIL_RETURN_STATUS(item.object_index() == static_cast<uint32_t>(i), K_INVALID, "Invalid device Get slot");
        if (item.has_hixl_region()) {
            if (item.has_hixl_source_index()
                && item.hixl_source_index() < static_cast<uint32_t>(group.response.hixl_sources_size())
                && RefetchOnBoundShm(group.response.hixl_sources(item.hixl_source_index()),
                                     group.owner == api->hostPort_, boundShmAddress)) {
                // An off-node ingress cannot return a usable FD. Request these slots on the registered channel.
                forwardedLocalSlots.push_back(slot);
                return Status::OK();
            }
            RETURN_IF_NOT_OK(AppendHixlRead(group.response, item, blobs[slot], remote));
            paths[slot] = &remote.at(group.response.hixl_sources(item.hixl_source_index()).hixl_endpoint()).completed;
        } else if (item.store_fd() != -1) {
            CHECK_FAIL_RETURN_STATUS(allowShm, K_INVALID, "Unexpected device Get SHM result");
            RETURN_IF_NOT_OK(client::ValidateGetShmObject(item));
            uint64_t bytes;
            RETURN_IF_NOT_OK(DevicePayloadSize(blobs[slot], bytes));
            CHECK_FAIL_RETURN_STATUS(bytes == static_cast<uint64_t>(item.data_size()), K_INVALID,
                                     "Device payload size does not match SHM object");
            auto &buffer = buffers[slot];
            RETURN_IF_NOT_OK(client.SetShmObjectBuffer(keys[slot], item, group.version, buffer, true));
            RETURN_IF_NOT_OK(buffer->CheckDeprecated());
            local.push_back({ &blobs[slot], buffer.get(), slot });
            paths[slot] = &shmCopied;
        }
        return Status::OK();
    }

    void StageGroup(HixlReadGroup &group)
    {
        forwardedLocalRefs.insert(forwardedLocalRefs.end(), group.forwardedLocalRefs.begin(),
                                  group.forwardedLocalRefs.end());
        for (const auto &source : group.response.hixl_sources()) {
            auto [it, inserted] = endpointOwners.try_emplace(source.hixl_endpoint(), source.worker_address(),
                                                             source.hixl_registration_epoch());
            conflictingOwner |= !inserted && (it->second.first != source.worker_address()
                || !transfer::SameHixlListener(it->second.second, source.hixl_registration_epoch()));
        }
        refs.merge(group.refs);
        for (const auto &[owner, ids] : group.refs) {
            auto &all = refs.at(owner);
            all.insert(all.end(), ids.begin(), ids.end());
        }
        RememberReadError(firstError, group.status);
        const bool boundShm =
            group.owner == api->hostPort_ && api->IsShmEnable() && client.CanUseBoundShmForDeviceIo(group.owner);
        for (int i = 0; i < group.response.objects_size(); ++i) {
            if (group.status.IsOk()) {
                auto rc = StageItem(group, i, boundShm);
                if (rc.IsOk()) {
                    continue;
                }
                RememberReadError(firstError, rc);
            }
            const auto &item = group.response.objects(i);
            const bool owned = static_cast<size_t>(i) < group.count && buffers[group.InputSlot(i)];
            if (!owned && HasBoundShmRef(item, group.owner == api->hostPort_)) {
                // No Buffer took this SHM reference. Balance it just as a mapped and immediately dropped Buffer.
                auto id = ShmKey::Intern(item.shm_id());
                if (client.memoryRefCount_.DecreaseRef(id)) {
                    unreadShm.emplace_back(std::move(id));
                }
            }
        }
        const auto &error = group.response.last_rc();
        RememberReadError(firstError, Status(static_cast<StatusCode>(error.error_code()), error.error_msg()));
    }

    ~HixlReadBatch()
    {
        if (!forwardedLocalRefs.empty()) {
            ReturnWorkerReferences(context, *rpc, api->hostPort_, forwardedLocalRefs);
            DropClientReferences(client.memoryRefCount_, forwardedLocalRefs);
        }
        if (!unreadShm.empty()) {
            ReturnWorkerReferences(context, *rpc, api->hostPort_, unreadShm);
        }
        if (safeToRelease) {
            for (const auto &[owner, ids] : refs) {
                ReturnWorkerReferences(context, *rpc, owner, ids);
                DropClientReferences(client.memoryRefCount_, ids);
            }
        }
    }

    Status Prepare();
    Status Fetch(HixlReadGroup &group, int64_t subTimeout) const;
    Status Copy(std::vector<std::string> &failed);
};

Status ObjectClientImpl::GetWithTransport(const std::vector<std::string> &keys,
                                          const std::vector<DeviceBlobList> &blobs, uint64_t timeoutMs,
                                          std::vector<std::string> &failed)
{
    auto rc = configuredPlacementPolicy_ == client::DataPlacementPolicy::PREFERRED_META_OWNER
                  ? RouteGetWithHixlTransport(keys, blobs, timeoutMs, failed)
                  : BondGetWithHixlTransport(keys, blobs, timeoutMs, failed);
    if (rc.IsError()) {
        failed = keys;
    }
    return rc;
}

Status ObjectClientImpl::HixlReadBatch::Prepare()
{
    RETURN_IF_NOT_OK(client.IsClientReady());
    RETURN_RUNTIME_ERROR_IF_NULL(client.transportLayer_);
    RETURN_IF_NOT_OK(client.CheckValidObjectKeyVector(keys));
    CHECK_FAIL_RETURN_STATUS(!blobs.empty() && blobs.size() == keys.size(), K_INVALID, "Invalid HCCS read batch");
    for (const auto &object : blobs) {
        CHECK_FAIL_RETURN_STATUS(object.deviceIdx == blobs.front().deviceIdx, K_INVALID, "Mixed HCCS read devices");
    }
    boundStatus = client.GetAvailableWorkerApi(api, invocation);
    RETURN_RUNTIME_ERROR_IF_NULL(api);
    CHECK_FAIL_RETURN_STATUS(transfer::MatchesWorkerHixlMode(client.hixlOptions_, api->ascendTransferType_.load()),
                             K_NOT_SUPPORTED,
                             "Bound worker Ascend configuration changed before device read");
    auto session = std::atomic_load(&client.hixl_);
    if (boundStatus.IsOk() && api->IsShmEnable() && client.CanUseBoundShmForDeviceIo(api->hostPort_)) {
        boundShmAddress = api->hostPort_.ToString();
    }
    RETURN_IF_NOT_OK(client.CheckHccsDevice(session, blobs.front().deviceIdx));
    if (session) {
        device = session->physicalDevice;
    } else {
        RETURN_IF_NOT_OK(transfer::ClientPhysicalDevice(blobs.front().deviceIdx, device));
    }
    rpc = client.transportLayer_->GetRpcDispatcher();
    RETURN_RUNTIME_ERROR_IF_NULL(rpc);
    context = client.BuildTransportRequestContext();
    return Status::OK();
}

Status ObjectClientImpl::HixlReadBatch::Fetch(HixlReadGroup &group, int64_t subTimeout) const
{
    const auto remaining = TimeoutDuration::CeilUsToMs(ApiDeadline::Instance().ApiRemainingUs());
    CHECK_FAIL_RETURN_STATUS(remaining > 0, K_RPC_DEADLINE_EXCEEDED, "HIXL Get deadline exceeded");
    subTimeout = std::min(subTimeout, remaining);
    std::vector<RpcMessage> payloads;
    if (group.owner == api->hostPort_) {
        RETURN_IF_NOT_OK(boundStatus);
        std::vector<std::string> subset;
        if (group.HasInputIndexes()) {
            subset.reserve(group.count);
            for (size_t i = 0; i < group.count; ++i) {
                subset.push_back(keys[group.InputSlot(i)]);
            }
        }
        GetParam param{ .objectKeys = subset.empty() ? keys : subset, .subTimeoutMs = subTimeout,
                        .readParams = {}, .queryL2Cache = false, .hixlPhysicalDevice = device };
        group.status = api->Get(param, group.version, group.response, payloads);
    } else {
        GetReqPb req;
        req.set_routed_hixl_read(true);
        req.set_physical_device_id(device);
        req.set_client_id(context.clientId);
        req.set_token(context.token);
        req.set_tenant_id(context.tenantId);
        req.set_return_object_index(true);
        req.set_no_query_l2cache(true);
        req.set_request_timeout(remaining);
        req.set_sub_timeout(IClientWorkerApi::ClientGetRequestTimeout(static_cast<int32_t>(subTimeout)));
        req.mutable_object_keys()->Reserve(group.count);
        for (size_t i = 0; i < group.count; ++i) {
            req.add_object_keys(keys[group.InputSlot(i)]);
        }
        auto attempt = rpc->Invoke(group.owner, "Get", [&](client::WorkerRpcClient &c) {
            return c.InvokeClientGet(req, group.response, payloads);
        });
        if (attempt.executionState == client::RpcExecutionState::NOT_SENT && boundStatus.IsOk()) {
            client.HandleMetadataOwnerFailure(group.owner, attempt.status);
            group.owner = api->hostPort_;
            return Fetch(group, subTimeout);
        }
        group.status = std::move(attempt.status);
    }
    auto refsRc = CollectDeviceReadRefs(group.response, client.hixlOptions_->mode, client.memoryRefCount_,
                                        group.refs, group.owner == api->hostPort_, boundShmAddress,
                                        group.forwardedLocalRefs);
    if (group.status.IsError()) {
        if (auto session = std::atomic_load(&client.hixl_)) {
            LOG(ERROR) << "HIXL Get failed: session_id=" << session->transport.SessionId()
                       << " worker=" << group.owner.ToString() << " code=" << group.status.GetCode();
        }
        return group.status;
    }
    RETURN_IF_NOT_OK(refsRc);
    CHECK_FAIL_RETURN_STATUS(payloads.empty() && group.response.payload_info().empty()
                                 && static_cast<size_t>(group.response.objects_size()) == group.count,
                             K_INVALID, "Unexpected device Get response");
    return Status::OK();
}

Status ObjectClientImpl::BondGetWithHixlTransport(const std::vector<std::string> &keys,
                                                  const std::vector<DeviceBlobList> &blobs, uint64_t timeoutMs,
                                                  std::vector<std::string> &failed)
{
    HixlReadBatch batch(*this, keys, blobs);
    RETURN_IF_NOT_OK(batch.Prepare());
    HixlReadGroup group(batch.api->hostPort_, keys.size());
    group.status = batch.Fetch(group, timeoutMs);
    batch.StageGroup(group);
    return batch.Copy(failed);
}

Status ObjectClientImpl::RouteGetWithHixlTransport(const std::vector<std::string> &keys,
                                                   const std::vector<DeviceBlobList> &blobs, uint64_t timeoutMs,
                                                   std::vector<std::string> &failed)
{
    HixlReadBatch batch(*this, keys, blobs);
    RETURN_IF_NOT_OK(batch.Prepare());
    auto routing = std::atomic_load(&routing_);
    RETURN_RUNTIME_ERROR_IF_NULL(routing);
    client::ReadOwnerGroups owners;
    RETURN_IF_NOT_OK(routing->GroupReadsByOwner(keys, owners));
    std::vector<HixlReadGroup> groups;
    groups.reserve(owners.size());
    for (const auto &[owner, slots] : owners) {
        if (owners.size() == 1) {
            groups.emplace_back(owner, keys.size());  // GroupReadsByOwner preserves input order.
        } else {
            groups.emplace_back(owner, slots);
        }
    }
    FetchReadGroups(groups, batch.context.tenantId, [&](HixlReadGroup &group) {
        return batch.Fetch(group, timeoutMs);
    });
    for (auto &group : groups) {
        if (group.status.IsError()) {
            HandleMetadataOwnerFailure(group.owner, group.status);
        }
        batch.StageGroup(group);
    }
    if (!batch.forwardedLocalSlots.empty() && !batch.conflictingOwner) {
        HixlReadGroup bound(batch.api->hostPort_, batch.forwardedLocalSlots);
        bound.status = batch.Fetch(bound, 0);
        batch.StageGroup(bound);
    }
    return batch.Copy(failed);
}

Status ObjectClientImpl::HixlReadBatch::Copy(std::vector<std::string> &failed)
{
    CHECK_FAIL_RETURN_STATUS(!conflictingOwner, K_INVALID, "Conflicting data workers for one HIXL endpoint");
    Status localRc;
    Status remoteRc;
    auto copyLocal = [&] {
        if (!local.empty()) {
            localRc = client.devOcImpl_->MemCopyBetweenDevAndHost(local, api->enableHugeTlb_,
                                                                  HostBufferLayout::CONTIGUOUS);
            shmCopied = localRc.IsOk();
            AccessTransportTracker::Record(AccessTransportKind::SHM);
        }
    };
    std::function<void()> whileInFlight;
    if (!local.empty() && !remote.empty()) {
        whileInFlight = copyLocal;
    } else {
        copyLocal();
    }
    if (!remote.empty()) {
        remoteRc = client.InitClientHixl(blobs.front().deviceIdx);
        if (remoteRc.IsOk()) {
            safeToRelease = false;
            auto session = std::atomic_load(&client.hixl_);
            auto read = session->transport.ConsumeBatches(transfer::HixlOp::Read, remote, Deadline(), whileInFlight);
            safeToRelease = read.safeToRelease;
            remoteRc = std::move(read.status);
            AccessTransportTracker::Record(AccessTransportKind::HIXL);
            if (!safeToRelease) {
                return remoteRc;  // Uncertain DMA completion must not be masked by a successful SHM copy.
            }
        } else if (whileInFlight) {
            copyLocal();  // Remote initialization failure must not discard valid local keys.
        }
    }
    std::vector<std::string> missing;
    for (size_t i = 0; i < keys.size(); ++i) {
        if (!paths[i] || !*paths[i]) {
            missing.push_back(keys[i]);
        }
    }
    if (missing.size() != keys.size()) {
        failed = std::move(missing);
        return Status::OK();
    }
    RETURN_IF_NOT_OK(localRc);
    RETURN_IF_NOT_OK(remoteRc);
    return firstError.IsError() ? firstError : Status(K_NOT_FOUND, "No device object available");
}
}  // namespace object_cache
}  // namespace datasystem
