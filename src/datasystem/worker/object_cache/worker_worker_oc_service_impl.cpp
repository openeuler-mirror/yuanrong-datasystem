/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2022. All rights reserved.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/**
 * Description: Defines the worker worker service processing main class.
 */
#include "datasystem/worker/object_cache/worker_worker_oc_service_impl.h"

#include "datasystem/worker/object_cache/service/worker_oc_service_append_impl.h"

#include <algorithm>
#include <cstdint>
#include <thread>
#include <type_traits>
#include <utility>


#include "datasystem/common/util/request_context.h"
#include "datasystem/common/util/thread_local.h"
#include "datasystem/utils/status.h"
#include "tbb/blocked_range.h"
#include "tbb/parallel_for.h"

#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/log/access_recorder.h"
#include "datasystem/common/log/latency_phase.h"
#include "datasystem/common/log/log.h"
#include "datasystem/common/log/trace.h"
#include "datasystem/common/util/request_context.h"
#include "datasystem/common/metrics/kv_metrics.h"
#include "datasystem/common/object_cache/provider_ub_failure_detail.h"
#include "datasystem/common/object_cache/urma_fallback_tcp_limiter.h"
#include "datasystem/common/object_cache/hixl_object_info.h"
#include "datasystem/common/iam/tenant_auth_manager.h"
#include "datasystem/common/object_cache/hixl_source_table.h"
#include "datasystem/common/object_cache/ub_health_summary_codec.h"
#include "datasystem/common/object_cache/shm_guard.h"
#include "datasystem/common/os_transport_pipeline/os_transport_pipeline_worker_api.h"
#include "datasystem/common/rdma/fast_transport_manager_wrapper.h"
#ifdef USE_NPU
#include "datasystem/common/rdma/npu/remote_h2d_manager.h"
#endif
#include "datasystem/common/util/deadlock_util.h"
#include "datasystem/common/util/format.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/strings_util.h"
#include "datasystem/common/util/timer.h"
#include "datasystem/protos/utils.pb.h"
#include "datasystem/worker/object_cache/object_kv.h"
#include "datasystem/worker/object_cache/cache_hit_info.h"
#include "datasystem/worker/object_cache/spill/worker_oc_spill.h"
#include "datasystem/common/perf/perf_manager.h"
#include "datasystem/worker/object_cache/worker_oc_service_impl.h"
#include "datasystem/worker/object_cache/worker_oc_constants.h"
#include "datasystem/worker/object_cache/worker_worker_oc_api.h"
#include "datasystem/worker/object_cache/worker_worker_oc_gather_layout.h"
#include "datasystem/worker/object_cache/worker_worker_peer_state_codec.h"

DS_DECLARE_string(worker_address);

namespace datasystem {
namespace {
constexpr char BATCH_GET_RUNTIME_ERROR_KEY_PREFIX[] = "transport_get_inject_runtime_";
constexpr char BATCH_GET_NOT_FOUND_KEY_PREFIX[] = "transport_get_inject_not_found_";

constexpr double US_PER_MS = 1000.0;

}  // namespace

inline std::ostream &operator<<(std::ostream &os, const GetObjectRemoteReqPb &req)
{
    os << "(";
    os << req.object_key() << ",";
    os << req.request_id() << ",";
    os << req.read_offset() << ",";
    os << req.read_size();
    os << ")";
    return os;
}
namespace object_cache {
namespace {
template <typename Response>
void AttachPublishedSelfUbHealth(const std::shared_ptr<WorkerOCServiceImpl> &service, Response &rsp)
{
    if (service == nullptr) {
        return;
    }
    auto summary = service->GetPublishedSelfUbHealthProto();
    if (summary != nullptr) {
        rsp.mutable_ub_health_summary()->CopyFrom(*summary);
    }
}

void MovePayload(std::vector<RpcMessage> &src, std::vector<RpcMessage> &dst)
{
    dst.insert(dst.end(), std::make_move_iterator(src.begin()), std::make_move_iterator(src.end()));
}

void RefreshHixlSourceEpoch(BatchGetObjectRemoteRspPb &rsp)
{
    if (rsp.hixl_sources().empty()) {
        return;
    }
    // Refilling a spilled object may have registered an arena after endpoint selection.
    if (auto worker = transfer::WorkerHixl()) {
        const auto epoch = worker->transport.RegistrationEpoch();
        for (auto &source : *rsp.mutable_hixl_sources()) {
            source.set_hixl_registration_epoch(epoch);
        }
    }
}

std::string GetRemoteAddressForLog(const GetObjectRemoteReqPb &req)
{
    if (req.has_urma_info()) {
        return FormatString("%s:%d", req.urma_info().request_address().host(),
                            req.urma_info().request_address().port());
    }
    if (req.has_ucp_info()) {
        return FormatString("%s:%d", req.ucp_info().remote_ip_addr().host(), req.ucp_info().remote_ip_addr().port());
    }
    return "";
}

const char *GetRemoteGetTransportName(const GetObjectRemoteReqPb &req)
{
    if (req.has_urma_info()) {
        return "UB";
    }
    if (req.has_ucp_info()) {
        return "RDMA";
    }
    return "TCP";
}

const char *GetRemoteGetTransportName(const BatchGetObjectRemoteReqPb &req)
{
    return req.requests_size() == 0 ? "UNKNOWN" : GetRemoteGetTransportName(req.requests(0));
}

std::string GetBatchRemoteGetObjectKeys(const BatchGetObjectRemoteReqPb &req)
{
    std::string objectKeys = "[";
    uint64_t totalKeySize = 0;
    uint64_t keyCount = 0;
    for (const auto &request : req.requests()) {
        if (keyCount >= LOG_TOTAL_KEYS_SIZE_LIMIT) {
            return objectKeys.append("***,total:").append(std::to_string(req.requests_size())).append("]");
        }
        const auto &key = request.object_key();
        if (totalKeySize > 0 && key.size() > LOG_OBJECT_KEY_SIZE_LIMIT - totalKeySize) {
            return objectKeys.append("total:").append(std::to_string(req.requests_size())).append("]");
        }
        ++keyCount;
        const size_t displaySize = std::min<uint64_t>(key.size(), LOG_OBJECT_KEY_SIZE_LIMIT);
        totalKeySize = std::min<uint64_t>(totalKeySize + key.size(), LOG_OBJECT_KEY_SIZE_LIMIT);
        objectKeys.append(key.data(), displaySize).append(",");
    }
    if (objectKeys.size() > 1) {
        objectKeys.pop_back();
    }
    return objectKeys.append("]");
}

uint64_t GetRemoteGetDataSize(const GetObjectRemoteRspPb &rsp)
{
    return rsp.data_size() > 0 ? static_cast<uint64_t>(rsp.data_size()) : 0;
}

uint64_t GetBatchRemoteGetDataSize(const BatchGetObjectRemoteRspPb &rsp)
{
    uint64_t totalDataSize = 0;
    for (const auto &response : rsp.responses()) {
        if (response.error().error_code() == K_OK && response.data_size() > 0) {
            totalDataSize += static_cast<uint64_t>(response.data_size());
        }
    }
    return totalDataSize;
}

// UB data-transfer logs describe the RPC request direction (src=requester, dst=this worker), which reads
// inverted against the data flow direction (worker pushes to the SDK). Append explicit roles.
std::string AppendRequesterProviderForLog(const std::string &prefix, const std::string &requesterAddr,
                                          const std::string &providerAddr)
{
    return prefix + AppendSrcDstForLog(requesterAddr, providerAddr)
           + FormatString(", requester=%s, provider=%s", requesterAddr.c_str(), providerAddr.c_str());
}

Status GetRemoteAddressFromBatchGetReq(const BatchGetObjectRemoteReqPb &req, HostPort &requestAddress)
{
    CHECK_FAIL_RETURN_STATUS(req.requests_size() > 0, K_INVALID, "BatchGetObjectRemote request is empty");
    const auto &firstReq = req.requests(0);
    std::string host;
    int port = -1;
    if (firstReq.has_urma_info()) {
        host = firstReq.urma_info().request_address().host();
        port = firstReq.urma_info().request_address().port();
    } else if (firstReq.has_ucp_info()) {
        host = firstReq.ucp_info().remote_ip_addr().host();
        port = firstReq.ucp_info().remote_ip_addr().port();
    } else {
        RETURN_STATUS(K_INVALID, "BatchGetObjectRemote request has no remote address");
    }
    requestAddress = HostPort(host, port);
    return Status::OK();
}

void LogBatchGetObjectRemotePrepareFailed(const BatchGetObjectRemoteReqPb &req, const std::string &callerAddress,
                                          const std::string &firstObjectKey, const Status &status)
{
    VLOG(1) << "[REMOTE_GET_CONNECTION_CHECK_FAILED] method=BatchGetObjectRemote"
            << ", count=" << req.requests_size() << ", firstObjectKey=" << firstObjectKey
            << ", src=" << callerAddress << ", dst=" << FLAGS_worker_address
            << ", status=" << status.ToString() << ", willReturnViaBrpcSetFailed=true";
}

void LogBatchGetObjectRemoteFinish(const LatencyTraceConfig &config, const BatchGetObjectRemoteReqPb &req,
                                   const std::vector<RpcMessage> &payload, const std::string &firstObjectKey,
                                   uint64_t realRemainingTime, const std::string &callerAddress, const Timer &timer)
{
    const auto elapsedUs = static_cast<uint64_t>(timer.ElapsedMicroSecond());
    const double elapsedMs = static_cast<double>(elapsedUs) / US_PER_MS;
    // Per-phase breakdown: RemoteLockEntry / RemoteTryRLatch / RemoteWriteFastTransport.
    SLOW_LOG_IF_OR_VLOG(
        INFO, config.processSlowerThanUs > 0 && elapsedUs >= config.processSlowerThanUs, 1,
        AppendRequesterProviderForLog(
            FormatString("[Get/RemotePull] finish, count: %d, firstObjectKey: %s, payload size: %zu, start "
                         "remainingTime: %zu, cost: %.3fms, breakdown: %s",
                         req.requests_size(), firstObjectKey, payload.size(), realRemainingTime, elapsedMs,
                         GetWorkerTimeCost().GetInfo()),
            callerAddress, FLAGS_worker_address));
}
}  // namespace

WorkerWorkerOCServiceImpl::WorkerWorkerOCServiceImpl(
    std::shared_ptr<datasystem::object_cache::WorkerOCServiceImpl> clientSvc,
    const cluster::MembershipEndpointView &membership, CoordinationAvailabilityProvider coordinationAvailable,
    BackendObservationProvider backendObservationProvider)
    : WorkerWorkerOCService(clientSvc == nullptr ? HostPort() : clientSvc->GetLocalAddr()),
      ocClientWorkerSvc_(std::move(clientSvc)),
      membership_(membership),
      coordinationAvailable_(std::move(coordinationAvailable)),
      backendObservationProvider_(std::move(backendObservationProvider))
{
}

WorkerWorkerOCServiceImpl::~WorkerWorkerOCServiceImpl()
{
    communicatorThreadPool_.reset();
    LOG(INFO) << "WorkerWorkerOCServiceImpl exit";
}

Status WorkerWorkerOCServiceImpl::Init()
{
    CHECK_FAIL_RETURN_STATUS(ocClientWorkerSvc_ != nullptr, StatusCode::K_NOT_READY,
                             "ClientWorkerService must be initialized before WorkerWorkerService construction");
    RETURN_IF_EXCEPTION_OCCURS(communicatorThreadPool_ = std::make_shared<ThreadPool>(0, 4, "CommInit"));
    return WorkerWorkerOCService::Init();
}

Status WorkerWorkerOCServiceImpl::GetObjectRemote(
    std::shared_ptr<::datasystem::ServerUnaryWriterReader<GetObjectRemoteRspPb, GetObjectRemoteReqPb>> serverApi)
{
    ScopedRequestContext ctx;
    Timer timer;
    METRIC_TIMER(metrics::KvMetricId::WORKER_RPC_REMOTE_GET_INBOUND_LATENCY);
    PerfPoint point(PerfKey::WORKER_SERVER_GET_REMOTE);
    GetObjectRemoteReqPb req;
    GetObjectRemoteRspPb rsp;
    std::vector<RpcMessage> payload;
    bool wasRequestRead = false;
    auto access = AccessRecorder::Object(AccessRecorderKey::DS_POSIX_REMOTE_GET);
    access.ObjectKeyProvider([&req] { return req.object_key(); }).DataSizeProvider([&rsp] {
        return GetRemoteGetDataSize(rsp);
    });
    RemoteGetRpcExecutionContext executionContext{timer, point, wasRequestRead};
    Status rc = ProcessGetObjectRemoteRpc(serverApi, req, rsp, payload, executionContext);
    access.TransportType(wasRequestRead ? GetRemoteGetTransportName(req) : "UNKNOWN").Result(rc).Record();
    return rc;
}

Status WorkerWorkerOCServiceImpl::ProcessGetObjectRemoteRpc(
    const std::shared_ptr<::datasystem::ServerUnaryWriterReader<GetObjectRemoteRspPb, GetObjectRemoteReqPb>> &serverApi,
    GetObjectRemoteReqPb &req, GetObjectRemoteRspPb &rsp, std::vector<RpcMessage> &payload,
    RemoteGetRpcExecutionContext &executionContext)
{
    auto &[timer, point, wasRequestRead] = executionContext;
    auto config = GetServerLatencyTraceConfig();
    const bool traceEnabled = ShouldCollectLatencyTrace(config);
    PerfPoint pointImpl(PerfKey::WORKER_SERVER_GET_REMOTE_READ);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(serverApi->Read(req), "GetObjectRemote read error");
    wasRequestRead = true;
    if (traceEnabled) {
        Trace::Instance().AddLatencyTick(LatencyTickKey::DATA_REMOTEGET_START);
    }
    pointImpl.RecordAndReset(PerfKey::WORKER_SERVER_GET_REMOTE_IMPL);
    INJECT_POINT("worker.GetObjectRemote.afterRead");
    BatchRh2dContext transportContext;
    HitSource stagedHit = HitSource::kNone;
    auto getRc = ProcessSingleGetObjectRemote(req, rsp, payload, &transportContext, true, stagedHit);
    const bool providerUbFailureEncoded = TryEncodeProviderUbFailureResponse(getRc, rsp);
    if (!providerUbFailureEncoded) {
        RETURN_IF_NOT_OK_EXCEPT(getRc, StatusCode::K_OC_REMOTE_GET_NOT_ENOUGH);
    }
    TryEncodeRemoteGetLatencySummary(config, traceEnabled, rsp);
    AttachPublishedSelfUbHealth(ocClientWorkerSvc_, rsp);
    pointImpl.RecordAndReset(PerfKey::WORKER_SERVER_GET_REMOTE_WRITE);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(serverApi->Write(rsp), "GetObjectRemote write error");
    pointImpl.RecordAndReset(PerfKey::WORKER_SERVER_GET_REMOTE_SENDPAYLOAD);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(SendGetObjectRemotePayload(serverApi, rsp, payload),
                                     "GetObjectRemote send payload error");
    CommitHitInfo(stagedHit);
    pointImpl.Record();
    const auto elapsedUs = static_cast<uint64_t>(timer.ElapsedMicroSecond());
    const double elapsedMs = static_cast<double>(elapsedUs) / US_PER_MS;
    const char *requestTransport = req.has_urma_info() ? "UB" : (req.has_ucp_info() ? "RDMA" : "RPC_PAYLOAD");
    SLOW_LOG_IF_OR_VLOG(INFO, config.processSlowerThanUs > 0 && elapsedUs >= config.processSlowerThanUs, 1,
                        AppendRequesterProviderForLog(
                            FormatString("[GetObjRemote] finish, objKey: %s, reqTransport: %s, dataSrc: %d, "
                                         "payloadCnt: %zu, cost: %.3fms",
                                         req.object_key(), requestTransport, static_cast<int>(rsp.data_source()),
                                         payload.size(), elapsedMs),
                            GetRemoteAddressForLog(req), FLAGS_worker_address));
    point.Record();
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::GetObjectRemote(GetObjectRemoteReqPb &req, GetObjectRemoteRspPb &rsp,
                                                  std::vector<RpcMessage> &payload)
{
    Raii attachHealth([this, &rsp] { AttachPublishedSelfUbHealth(ocClientWorkerSvc_, rsp); });
    // Internal in-process pull (fromClientRead=false): never counted, the staged slot is discarded.
    HitSource stagedHit = HitSource::kNone;
    return ProcessSingleGetObjectRemote(req, rsp, payload, nullptr, false, stagedHit);
}

Status WorkerWorkerOCServiceImpl::ProcessSingleGetObjectRemote(GetObjectRemoteReqPb &req,
                                                               GetObjectRemoteRspPb &rsp,
                                                               std::vector<RpcMessage> &payload,
                                                               BatchRh2dContext *transportContext,
                                                               bool fromClientRead, HitSource &pendingHit)
{
    // Inherit the SDK traceID from the worker thread's thread_local Trace (set by
    // WorkerEntryImpl's SetTraceContextFromMeta) into the per-request context so
    // that any access recorder or log emitted inside the pull handler scope carries
    // the same traceID as the original SDK request. Without this, the pull handler
    // runs without an active RequestContext and nested recorders fall back to a
    // detached UUID that does not correlate with the SDK request.
    ScopedRequestContext ctx;
    METRIC_TIMER(metrics::KvMetricId::WORKER_RPC_REMOTE_GET_INBOUND_LATENCY);
    Timer slowLogTimer;
    const std::string callerAddress = GetRemoteAddressForLog(req);
    if (transportContext != nullptr) {
        RETURN_IF_NOT_OK(PrepareSingleGetObjectRemoteReq(req, *transportContext));
    }
    std::vector<uint64_t> eventKeys;
    RETURN_IF_NOT_OK(GetObjectRemoteHandler(req, rsp, payload, true, eventKeys, fromClientRead, pendingHit, nullptr,
                                            nullptr, nullptr, transportContext));
    auto config = GetServerLatencyTraceConfig();
    uint64_t elapsedUs = static_cast<uint64_t>(slowLogTimer.ElapsedMicroSecond());
    SLOW_LOG_IF_OR_VLOG(
        INFO,
        (config.processSlowerThanUs > 0 && elapsedUs >= config.processSlowerThanUs) || FLAGS_enable_perf_trace_log, 1,
        AppendRequesterProviderForLog(
            FormatString("Processing pull obj[%s] offset[%ld] size[%ld], expectDataSize[%ld], ver[%ld], "
                         "hasUrmaInfo[%d], cost: %.3fms",
                         req.object_key(), req.read_offset(), req.read_size(), req.data_size(), req.version(),
                         req.has_urma_info(), static_cast<double>(elapsedUs) / US_PER_MS),
            callerAddress, FLAGS_worker_address));
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::PrepareSingleGetObjectRemoteReq(const GetObjectRemoteReqPb &req,
                                                                  BatchRh2dContext &transportContext)
{
    if (IsUrmaEnabled() && req.has_urma_info()) {
        const auto &remoteAddress = req.urma_info().request_address();
        auto admissionRc = CheckRemoteGetWriteTarget(ocClientWorkerSvc_->GetUbAdmission(), localAddress_,
                                                     HostPort(remoteAddress.host(), remoteAddress.port()));
        if (admissionRc.IsError()) {
            if (!FLAGS_enable_transport_fallback) {
                return admissionRc;
            }
            transportContext.urmaTransportMode = BatchRh2dContext::UrmaTransportMode::TCP_FALLBACK;
            transportContext.urmaFallbackStatus = admissionRc;
            transportContext.urmaFallbackName = "UrmaWriteAdmission";
            return Status::OK();
        }
    }
    auto connectionRc = CheckConnectionStable(req);
    if (connectionRc.IsError()) {
        VLOG(1) << "[REMOTE_GET_CONNECTION_CHECK_FAILED] method=GetObjectRemote"
                << ", objectKey=" << req.object_key() << ", src=" << GetRemoteAddressForLog(req)
                << ", dst=" << FLAGS_worker_address << ", status=" << connectionRc.ToString()
                << ", willReturnViaBrpcSetFailed=true";
    }
    return connectionRc;
}

Status WorkerWorkerOCServiceImpl::SendGetObjectRemotePayload(
    std::shared_ptr<::datasystem::ServerUnaryWriterReader<GetObjectRemoteRspPb, GetObjectRemoteReqPb>> serverApi,
    const GetObjectRemoteRspPb &rsp, std::vector<RpcMessage> &payload)
{
    if (rsp.data_source() == DataTransferSource::DATA_ALREADY_TRANSFERRED
        || rsp.data_source() == DataTransferSource::DATA_DELAY_TRANSFER
        || rsp.data_source() == DataTransferSource::DATA_ALREADY_TRANSFERRED_MEMSET_META) {
        return serverApi->SendPayload({});
    }
    if (rsp.data_source() == DataTransferSource::DATA_IN_PAYLOAD) {
        return serverApi->SendPayload(payload);
    }
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::GetObjectRemoteBatchWrite(uint32_t paraIndex, const GetObjectRemoteReqPb &subReq,
                                                            BatchGetObjectRemoteRspPb &rsp,
                                                            std::vector<ParallelRes> &parallelRes,
                                                            std::shared_ptr<AggregateMemory> batchPtr,
                                                            BatchRh2dContext *batchRh2dContext)
{
    PerfPoint point(PerfKey::WORKER_SERVER_BATCH_GET_REMOTE_BATCH_WRITE);
    GetObjectRemoteRspPb &subRsp = parallelRes[paraIndex].respPbs.emplace_back();
    uint64_t &subIndex = parallelRes[paraIndex].subIndex;

    std::vector<RpcMessage> subPayload;
    std::vector<uint64_t> eventKeys;
    auto isGatherWrite = IsFastTransportEnabled() && batchPtr != nullptr;
    const std::string callerAddress = GetRemoteAddressForLog(subReq);
    VLOG(1) << AppendSrcDstForLog(FormatString("Processing pull object[%s] offset[%ld] size[%ld]", subReq.object_key(),
                                               subReq.read_offset(), subReq.read_size()),
                                  callerAddress, FLAGS_worker_address);
    Status fallbackStatus;
    HitSource pendingHit = HitSource::kNone;
    auto status = GetObjectRemoteHandler(subReq, subRsp, subPayload, false, eventKeys, true, pendingHit, batchPtr,
                                         rsp.mutable_root_info(), isGatherWrite ? nullptr : &fallbackStatus,
                                         batchRh2dContext);
    if (status.IsError()) {
        subPayload.clear();
        subRsp.mutable_error()->set_error_code(status.GetCode());
        subRsp.mutable_error()->set_error_msg(status.GetMsg());
    }
    // Exactly one pendingHit per respPb keeps the merge-time commit aligned with the response order.
    parallelRes[paraIndex].pendingHits.emplace_back(pendingHit);

    if (isGatherWrite) {
        // pre save subPayload to fallbackPayloads, for fallback when GatherWrite failed
        batchPtr->fallbackPayloads.insert(batchPtr->fallbackPayloads.end(), std::make_move_iterator(subPayload.begin()),
                                          std::make_move_iterator(subPayload.end()));
        return Status::OK();
    }

    // empty requestIds means failed fastTransport or tcp mode.
    // Note: Pipeline RH2D sub-requests are completed by MLCacheDirect pipeline sender and must not be waited by
    // normal fast-transport event logic.
    std::vector<uint64_t> requestIds;
    if (!(subReq.has_urma_info() && OsXprtPipln::IsPiplnH2DRequest(subReq.urma_info()))) {
        requestIds = std::move(eventKeys);
    }

    parallelRes[paraIndex].kps.emplace_back(subIndex, std::make_pair(std::move(requestIds), std::move(subPayload)));
    parallelRes[paraIndex].fallbackStatuses.emplace_back(fallbackStatus);
    subIndex++;
    point.Record();
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::PrepareAggregateMemory(BatchGetObjectRemoteReqPb &req, AggregateInfo &info)
{
    info.canBatchHandler = false;
    info.batchReqSize.clear();
    info.batchStartIndex.clear();
    info.batchSizes.clear();

    std::vector<object_cache::AggregateGatherSubgroup> subgroups;
    if (!object_cache::ShouldUseAggregateGather(
            req, OsXprtPipln::IsPiplnH2DRequest(req), ocClientWorkerSvc_->GetMetadataSize(),
            object_cache::WORKER_BATCH_GET_AGGREGATE_OBJECT_MAX_SIZE,
            object_cache::WORKER_BATCH_GET_AGGREGATE_GROUP_MAX_SIZE,
            object_cache::WORKER_BATCH_GET_AGGREGATE_KEY_MAX_COUNT, subgroups)) {
        return Status::OK();
    }
    for (const auto &subgroup : subgroups) {
        info.batchStartIndex.emplace_back(subgroup.startIndex);
        info.batchSizes.emplace_back(subgroup.byteSize);
        info.batchReqSize.emplace_back(subgroup.requestCount);
    }
    info.canBatchHandler = true;
    return Status::OK();
}

void WorkerWorkerOCServiceImpl::ApplyGatherWriteFailure(ParallelRes &result, uint64_t requestCount,
                                                        const Status &status)
{
    if (status.GetCode() != K_URMA_WORKER_UNAVAILABLE) {
        LOG_IF_ERROR(status, "GatherWrite failed, all objects will fallback to payload");
    }
    result.kps.emplace_back(result.subIndex,
                            std::make_pair(std::vector<uint64_t>(), std::vector<RpcMessage>()));
    for (uint64_t i = 0; i < requestCount; ++i) {
        result.respPbs[i].set_data_source(datasystem::DataTransferSource::DATA_IN_PAYLOAD);
        if (!FLAGS_enable_transport_fallback) {
            result.respPbs[i].mutable_error()->set_error_code(status.GetCode());
            result.respPbs[i].mutable_error()->set_error_msg(status.GetMsg());
        }
    }
}

Status WorkerWorkerOCServiceImpl::GatherWrite(uint64_t subIndex, AggregateInfo &info,
                                              std::shared_ptr<AggregateMemory> aggregatedMem,
                                              std::vector<ParallelRes> &parallelRes, BatchGetObjectRemoteReqPb &req,
                                              const std::shared_ptr<UrmaSendLaneLease> &sendLaneLease)
{
    if (!info.canBatchHandler) {
        return Status::OK();
    }
    auto *subReq = req.mutable_requests(info.batchStartIndex[subIndex]);
    ParallelRes &loc = parallelRes[subIndex];

    Status rc = Status::OK();
    if (IsUrmaEnabled() && subReq->has_urma_info()) {
        auto &urmaInfo = subReq->urma_info();
        CHECK_FAIL_RETURN_STATUS(urmaInfo.seg_data_offset() >= ocClientWorkerSvc_->GetMetadataSize(), K_RUNTIME_ERROR,
                                 "Aggregate URMA target has no metadata headroom");
        RemoteSegInfo remoteSegInfo{
            .segAddr = urmaInfo.seg_va(),
            .segOffset = urmaInfo.seg_data_offset() - ocClientWorkerSvc_->GetMetadataSize(),
            .host = urmaInfo.request_address().host(),
            .port = urmaInfo.request_address().port(),
            .dstChipId = urmaInfo.has_chip_id() ? static_cast<uint8_t>(urmaInfo.chip_id()) : INVALID_CHIP_ID,
        };
        auto *ubAdmission = ocClientWorkerSvc_->GetUbAdmission();
        const HostPort remotePeer(remoteSegInfo.host, remoteSegInfo.port);
        rc = CheckRemoteGetWriteTarget(ubAdmission, localAddress_, remotePeer);
        if (rc.IsOk()) {
            auto lateCompletionContext =
                ubAdmission == nullptr
                    ? std::nullopt
                    : ubAdmission->BuildLateCompletionContext(UbOperationKind::WORKER_REMOTE_GET_WRITEBACK,
                                                              remotePeer);
            if (sendLaneLease != nullptr) {
                rc = UrmaGatherWriteWithLane(remoteSegInfo, aggregatedMem->localSgeInfos, false, loc.eventKeys,
                                             sendLaneLease, lateCompletionContext);
            } else {
                rc = UrmaGatherWrite(remoteSegInfo, aggregatedMem->localSgeInfos, false, loc.eventKeys,
                                     lateCompletionContext);
            }
        }
    } else if (IsUcpEnabled() && subReq->has_ucp_info()) {
        CHECK_FAIL_RETURN_STATUS(subReq->ucp_info().remote_buf() >= ocClientWorkerSvc_->GetMetadataSize(),
                                 K_RUNTIME_ERROR, "Aggregate UCP target has no metadata headroom");
        rc = UcpGatherPut(subReq->ucp_info(), ocClientWorkerSvc_->GetMetadataSize(), aggregatedMem->localSgeInfos,
                          false, loc.eventKeys);
    }

    loc.fallbackPayloads = std::move(aggregatedMem->fallbackPayloads);

    if (rc.IsError()) {
        ApplyGatherWriteFailure(loc, info.batchReqSize[subIndex], rc);
        return Status::OK();
    }

    auto subKeys = std::move(loc.eventKeys);
    loc.kps.emplace_back(loc.subIndex, std::make_pair(std::move(subKeys), std::vector<RpcMessage>()));
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::PrepareBatchRh2dContext(const GetObjectRemoteReqPb &req,
                                                          BatchRh2dContext &batchRh2dContext)
{
#ifdef USE_NPU
    if (!IsRemoteH2DEnabled() || req.comm_id().empty()) {
        return Status::OK();
    }

    RETURN_IF_NOT_OK(RemoteH2DManager::Instance().GetDevIdForComm(req.comm_id(), batchRh2dContext.devId));
    RETURN_IF_NOT_OK(RemoteH2DManager::Instance().SetDeviceIdx(batchRh2dContext.devId));
    batchRh2dContext.prepared = true;
#else
    (void)req;
    (void)batchRh2dContext;
#endif
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::GetObjectRemoteHandler(const GetObjectRemoteReqPb &req, GetObjectRemoteRspPb &rsp,
                                                         std::vector<RpcMessage> &payload, bool blocking,
                                                         std::vector<uint64_t> &eventKeys,
                                                         bool fromClientRead, HitSource &pendingHit,
                                                         std::shared_ptr<AggregateMemory> batchPtr,
                                                         RemoteH2DRootInfoPb *batchRootInfo, Status *fallbackStatus,
                                                         BatchRh2dContext *batchRh2dContext)
{
    PerfPoint point(PerfKey::WORKER_SERVER_BATCH_GET_REMOTE_HANDLER);
    const std::string &objectKey = req.object_key();
    const std::string &requestId = req.request_id();
    CHECK_FAIL_RETURN_STATUS(!objectKey.empty(), K_INVALID, "objectKey is empty.");
    INJECT_POINT("worker.worker_worker_remote_get_sleep");
    INJECT_POINT("worker.worker_worker_remote_get_failure");
    Status status = GetObjectRemoteImpl(req, rsp, payload, blocking, eventKeys, fromClientRead, pendingHit, batchPtr,
                                        batchRootInfo, fallbackStatus, batchRh2dContext);
    if (status.GetCode() == K_INVALID || status.GetCode() == K_NOT_FOUND) {
        status = Status(K_WORKER_PULL_OBJECT_NOT_FOUND, status.GetMsg());
    }
    if (status.IsError()) {
        LOG(ERROR) << FormatString("[ObjectKey %s] Get object remote failed, requestId: %s, workerAddr: %s", objectKey,
            requestId, localAddress_.ToString()) << ", Detail: " << status;
        return status;
    }
    point.Record();
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::GetSafeObjectEntry(const std::string &objectKey, bool tryLock, uint64_t version,
                                                     std::shared_ptr<SafeObjType> &safeEntry)
{
    bool insert = false;
    auto func = [this, &objectKey, &safeEntry, &insert]() {
        return ocClientWorkerSvc_->objectTable_->ReserveGetAndLock(objectKey, safeEntry, insert, false, false);
    };
    RETURN_IF_NOT_OK(RetryWhenDeadlock(func));
    if (insert) {
        Status rc(StatusCode::K_NOT_FOUND, "Object not found");
        Raii innerUnlock([&safeEntry]() { safeEntry->WUnlock(); });
        if (!tryLock) {
            // get data from L2 cache if worker is primary copy
            rc = ocClientWorkerSvc_->GetDataFromL2CacheForPrimaryCopy(objectKey, version, safeEntry);
            RETURN_OK_IF_TRUE(rc.IsOk());
        }
        LOG_IF_ERROR(ocClientWorkerSvc_->objectTable_->Erase(objectKey, *safeEntry),
                     FormatString("[ObjectKey %s] Erase empty remote get entry failed", objectKey));
        // tryLock callers must not load a missing entry from L2; the remote-get handler maps not-found for retry.
        return rc;
    }
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::EstablishConnAndFillSeg(const std::string &commId, const uint64_t &localSegAddress,
                                                          const uint64_t &localSegSize,
                                                          std::shared_ptr<ShmUnit> shmUnit, uint64_t metadataSize,
                                                          GetObjectRemoteRspPb &rsp, RemoteH2DRootInfoPb *batchRootInfo,
                                                          BatchRh2dContext *batchRh2dContext)
{
    (void)commId;
    (void)localSegAddress;
    (void)localSegSize;
    (void)shmUnit;
    (void)metadataSize;
    (void)rsp;
    (void)batchRootInfo;
    (void)batchRh2dContext;
#ifdef USE_NPU
    PerfPoint point(PerfKey::WORKER_REMOTE_GET_PREPARE_RH2D_HOST_INFO);

    int32_t devId = -1;
    if (batchRh2dContext != nullptr && batchRh2dContext->prepared) {
        devId = batchRh2dContext->devId;
    } else {
        RETURN_IF_NOT_OK(RemoteH2DManager::Instance().GetDevIdForComm(commId, devId));
        RETURN_IF_NOT_OK(RemoteH2DManager::Instance().SetDeviceIdx(devId));
    }

    // Send root info to client
    auto *rootInfo = batchRootInfo ? batchRootInfo : rsp.mutable_host_info()->mutable_root_info();
    if (rootInfo->internal().empty()) {
        RETURN_IF_NOT_OK(RemoteH2DManager::Instance().P2PGetRootInfo(commId, rootInfo));
    }

    // Initialize communicator connection (accept client).
    std::shared_ptr<RemoteH2DContext> p2pComm;
    RETURN_IF_NOT_OK(RemoteH2DManager::Instance().P2PCommInitRootInfo(commId, *rootInfo, P2P_SENDER, p2pComm, devId,
                                                                      communicatorThreadPool_));
    // Send segment info to client
    auto *segmentPb = rsp.mutable_host_info()->mutable_remote_host_segment();
    RETURN_IF_NOT_OK(RemoteH2DManager::Instance().FillSegmentInfo(localSegSize, shmUnit->GetOffset() + metadataSize,
                                                                  localSegAddress, *segmentPb, devId));

    // Send offset info to client
    uint64_t *dataPtr = reinterpret_cast<uint64_t *>(static_cast<uint8_t *>(shmUnit->GetPointer()) + metadataSize);
    auto *dataInfoPb = rsp.mutable_host_info()->mutable_data_info();
    RETURN_IF_NOT_OK(RemoteH2DManager::Instance().FillDataInfo(dataPtr, *dataInfoPb));
    point.Record();
#endif
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::LoadPayloadAndFillResponse(
    const GetObjectRemoteReqPb &req, GetObjectRemoteRspPb &rsp, SafeObjType &entry, std::vector<RpcMessage> &outPayload,
    const std::string &objectKey, uint64_t offset, uint64_t size, bool blocking, std::vector<uint64_t> &eventKeys,
    const std::shared_ptr<AggregateMemory> &batchPtr, RemoteH2DRootInfoPb *batchRootInfo,
    BatchRh2dContext *batchRh2dContext, Status *fallbackStatus, bool isFastTransportEnabled, bool isUrmaFastTransport,
    bool isPipelineH2DRequest, PerfPoint &batchImplPoint)
{
    PerfPoint loadDataPoint(PerfKey::WORKER_LOAD_OBJECT_DATA);
    PerfPoint pointImpl(PerfKey::WORKER_REMOTE_GET_READ_KEY);
    ReadObjectKV objKv(ReadKey(objectKey, offset, size), entry);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(objKv.CheckReadOffset(), "Read offset verify failed");
    if (entry->IsSpilled() && entry->GetShmUnit() == nullptr) {
        RETURN_IF_NOT_OK(LoadSpilledObjectData(objectKey, outPayload, objKv, pointImpl));
    } else {
        pointImpl.RecordAndReset(PerfKey::WORKER_REMOTE_GET_PAYLOAD_SHM_UNIT);
        ShmGuard shmGuard(entry->GetShmUnit(), entry->GetDataSize(), entry->GetMetadataSize());
        if (WorkerOcServiceCrudCommonApi::ShmEnable()) {
            // Timing: SHM read-latch contention → breakdown "RemoteTryRLatch: Nms".
            Timer latchTimer;
            RETURN_IF_NOT_OK(shmGuard.TryRLatch());
            GetWorkerTimeCost().Append("RemoteTryRLatch", latchTimer.ElapsedMilliSecond());
        }
        INJECT_POINT("worker.LoadObjectData.AddPayload");
        pointImpl.RecordAndReset(PerfKey::WORKER_REMOTE_GET_PAYLOAD);

        auto shmUnit = entry->GetShmUnit();
        uint64_t localSegAddress;
        uint64_t localSegSize;
        GetSegmentInfoFromShmUnit(shmUnit, reinterpret_cast<uint64_t>(shmUnit->GetPointer()), localSegAddress,
                                  localSegSize);
        Status fastTransportStatus = Status::OK();
        std::string fastTransportName;

        // Timing: URMA/UCP transport latency → breakdown "RemoteWriteFastTransport: Nms".
        {
            Timer writeTimer;
            RETURN_IF_NOT_OK(WriteViaFastTransport(req, rsp, entry, shmUnit, localSegAddress, localSegSize, offset,
                                                   size, blocking, eventKeys, batchPtr, isFastTransportEnabled,
                                                   isPipelineH2DRequest, batchRh2dContext, fastTransportStatus,
                                                   fastTransportName));
            GetWorkerTimeCost().Append("RemoteWriteFastTransport", writeTimer.ElapsedMilliSecond());
        }
        RETURN_IF_NOT_OK(HandlePayloadFallback(
            req, rsp, entry, outPayload, shmGuard, shmUnit, fastTransportStatus, fastTransportName, objectKey,
            isFastTransportEnabled, isUrmaFastTransport, isPipelineH2DRequest, blocking, batchPtr, fallbackStatus,
            batchRootInfo, batchRh2dContext, objKv, localSegAddress, localSegSize));
        pointImpl.RecordAndReset(PerfKey::WORKER_REMOTE_GET_RESP);
    }

    FillGetObjectRemoteResponse(rsp, entry, loadDataPoint, batchImplPoint);
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::LoadSpilledObjectData(const std::string &objectKey,
                                                        std::vector<RpcMessage> &outPayload,
                                                        const ReadObjectKV &objKv, PerfPoint &point)
{
    point.RecordAndReset(PerfKey::WORKER_REMOTE_GET_PAYLOAD_FROM_DISK);
    RETURN_IF_NOT_OK(
        WorkerOcSpill::Instance()->Get(objectKey, outPayload, objKv.GetReadSize(), objKv.GetReadOffset()));
    point.RecordAndReset(PerfKey::WORKER_REMOTE_GET_RESP);
    return Status::OK();
}

void WorkerWorkerOCServiceImpl::FillGetObjectRemoteResponse(GetObjectRemoteRspPb &rsp, const SafeObjType &entry,
                                                            PerfPoint &loadDataPoint, PerfPoint &batchImplPoint)
{
    PerfPoint fillRspPoint(PerfKey::WORKER_SERVER_BATCH_GET_REMOTE_FILL_RESPONSE);
    rsp.mutable_error()->set_error_code(StatusCode::K_OK);
    rsp.set_data_size(static_cast<int64_t>(entry->GetDataSize()));
    rsp.set_create_time(static_cast<int64_t>(entry->GetCreateTime()));
    rsp.set_life_state(static_cast<uint32_t>(entry->GetLifeState()));
    fillRspPoint.Record();
    loadDataPoint.Record();
    batchImplPoint.Record();
}

Status WorkerWorkerOCServiceImpl::LockEntryForRemoteGet(const std::string &objectKey, bool tryLock, uint64_t version,
                                                        std::shared_ptr<SafeObjType> &safeEntry)
{
    RETURN_IF_NOT_OK(GetSafeObjectEntry(objectKey, tryLock, version, safeEntry));
    if (tryLock) {
        int maxRetryCount = 5;
        Status s;
        do {
            s = safeEntry->TryRLock();
            if (s.IsOk()) {
                break;
            }
            --maxRetryCount;
        } while (maxRetryCount > 0 && s.GetCode() == StatusCode::K_TRY_AGAIN);
        RETURN_IF_NOT_OK(s);
    } else {
        RETURN_IF_NOT_OK(safeEntry->RLock());
    }
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::CheckFastTransportSize(const SafeObjType &entry, uint64_t expectedDataSize,
                                                         const std::string &objectKey, bool isFastTransportEnabled,
                                                         GetObjectRemoteRspPb &rsp)
{
    if (isFastTransportEnabled && entry->GetDataSize() != expectedDataSize) {
        rsp.mutable_error()->set_error_code(StatusCode::K_OC_REMOTE_GET_NOT_ENOUGH);
        rsp.set_data_size(static_cast<int64_t>(entry->GetDataSize()));
        INJECT_POINT("WorkerWorkerOCServiceImpl.GetObjectRemoteImpl.changeDataSize", [&rsp](int64_t size) {
            rsp.set_data_size(size);
            return Status::OK();
        });
        rsp.set_create_time(static_cast<int64_t>(entry->GetCreateTime()));
        rsp.set_life_state(static_cast<uint32_t>(entry->GetLifeState()));
        RETURN_STATUS_LOG_ERROR(K_OC_REMOTE_GET_NOT_ENOUGH,
                                FormatString("[ObjectKey %s] data size mismatch, actual = %zu, expected = %zu",
                                             objectKey, entry->GetDataSize(), expectedDataSize));
    }
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::WriteViaFastTransport(
    const GetObjectRemoteReqPb &req, GetObjectRemoteRspPb &rsp, SafeObjType &entry, std::shared_ptr<ShmUnit> shmUnit,
    uint64_t localSegAddress, uint64_t localSegSize, uint64_t offset, uint64_t size, bool blocking,
    std::vector<uint64_t> &eventKeys, const std::shared_ptr<AggregateMemory> &batchPtr, bool isFastTransportEnabled,
    bool isPipelineH2DRequest, BatchRh2dContext *batchRh2dContext, Status &fastTransportStatus,
    std::string &fastTransportName)
{
    auto markFastTransferResult = [&rsp, isPipelineH2DRequest](const Status &status) {
        if (status.IsError()) {
            if (isPipelineH2DRequest) {
                return status;
            }
            CHECK_FAIL_RETURN_STATUS(FLAGS_enable_transport_fallback, status.GetCode(), status.GetMsg());
            return Status::OK();
        }
        rsp.set_data_source(datasystem::DataTransferSource::DATA_ALREADY_TRANSFERRED);
        return Status::OK();
    };

    if (isFastTransportEnabled) {
        if (batchRh2dContext != nullptr && batchRh2dContext->IsUrmaTcpFallback()) {
            fastTransportStatus = batchRh2dContext->urmaFallbackStatus;
            fastTransportName = batchRh2dContext->urmaFallbackName;
            RETURN_IF_NOT_OK(markFastTransferResult(fastTransportStatus));
        } else if (batchPtr) {
            batchPtr->localSgeInfos.emplace_back(
                LocalSgeInfo{ .segAddr = localSegAddress,
                              .segSize = localSegSize,
                              .sgeAddr = uintptr_t(shmUnit->GetPointer()),
                              .readOffset = req.read_offset(),
                              .writeSize = Align4BitsCeiling(entry->GetDataSize() + entry->GetMetadataSize()),
                              .metaDataSize = 0,
                              .srcChipId = NumaIdToChipId(shmUnit->GetNumaId()) });
            rsp.set_data_source(datasystem::DataTransferSource::DATA_ALREADY_TRANSFERRED_MEMSET_META);
        } else if (IsUrmaEnabled()) {
            const uint8_t srcChipId = NumaIdToChipId(shmUnit->GetNumaId());
            const uint8_t dstChipId =
                req.urma_info().has_chip_id() ? static_cast<uint8_t>(req.urma_info().chip_id()) : INVALID_CHIP_ID;
            Status rc;
            UrmaWriteFailure failure;
            auto *ubAdmission = ocClientWorkerSvc_->GetUbAdmission();
            const auto &remoteAddress = req.urma_info().request_address();
            const HostPort remotePeer(remoteAddress.host(), remoteAddress.port());
            auto writeTargetRc = CheckRemoteGetWriteTarget(ubAdmission, localAddress_, remotePeer);
            if (writeTargetRc.IsError()) {
                fastTransportStatus = writeTargetRc;
                fastTransportName = "UrmaWriteAdmission";
                return markFastTransferResult(writeTargetRc);
            }
            auto lateCompletionContext =
                ubAdmission == nullptr
                    ? std::nullopt
                    : ubAdmission->BuildLateCompletionContext(UbOperationKind::WORKER_REMOTE_GET_WRITEBACK,
                                                              remotePeer);
            if (batchRh2dContext != nullptr && batchRh2dContext->sendLaneLease != nullptr) {
                rc = UrmaWritePayloadWithLane(
                    req.urma_info(), localSegAddress, localSegSize,
                    reinterpret_cast<uint64_t>(shmUnit->GetPointer()), offset, size, entry->GetMetadataSize(),
                    srcChipId, dstChipId, blocking, eventKeys, batchRh2dContext->sendLaneLease, nullptr, &failure,
                    lateCompletionContext);
            } else {
                rc = UrmaWritePayload(req.urma_info(), localSegAddress, localSegSize,
                                      reinterpret_cast<uint64_t>(shmUnit->GetPointer()), offset, size,
                                      entry->GetMetadataSize(), srcChipId, dstChipId, blocking, eventKeys, nullptr,
                                      &failure, lateCompletionContext);
            }
            fastTransportStatus = rc;
            fastTransportName = "UrmaWrite";
            if (rc.IsError()) {
                RecordProviderUbWriteFailure(req, rc, localAddress_, rsp, &failure,
                                             ocClientWorkerSvc_->GetUbAdmission());
            }
            RETURN_IF_NOT_OK(markFastTransferResult(rc));
        } else if (IsUcpEnabled()) {
            auto rc = UcpPutPayload(req.ucp_info(), reinterpret_cast<uint64_t>(shmUnit->GetPointer()), offset, size,
                                    entry->GetMetadataSize(), blocking, eventKeys);
            fastTransportStatus = rc;
            fastTransportName = "UcpWrite";
            RETURN_IF_NOT_OK(markFastTransferResult(rc));
        }
    }
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::CheckRemoteGetWriteTarget(PeerUbAdmission *ubAdmission,
                                                            const HostPort &localWorker,
                                                            const HostPort &remotePeer)
{
    if (ubAdmission == nullptr) {
        return Status::OK();
    }
    RETURN_IF_NOT_OK(ubAdmission->CheckWriteTarget(localWorker,
                                                   UbOperationKind::WORKER_REMOTE_GET_WRITEBACK));
    return ubAdmission->CheckWriteTarget(remotePeer, UbOperationKind::WORKER_REMOTE_GET_WRITEBACK);
}

void WorkerWorkerOCServiceImpl::RecordProviderUbWriteFailure(const GetObjectRemoteReqPb &req, const Status &status,
                                                             const HostPort &operatorWorker, GetObjectRemoteRspPb &rsp,
                                                             const UrmaWriteFailure *failure,
                                                             PeerUbAdmission *ubAdmission)
{
    const auto &address = req.urma_info().request_address();
    HostPort failedEndpoint(address.host(), address.port());
    const std::string failedEndpointIdentity =
        failedEndpoint.Empty() && !req.urma_info().client_id().empty()
            ? "client_id=" + req.urma_info().client_id()
            : failedEndpoint.ToString();
    auto &detail = *rsp.mutable_provider_ub_failure_detail();
    if (failure != nullptr) {
        FillProviderUbFailureDetail(status, failedEndpointIdentity, operatorWorker.ToString(),
                                    failure->providerStatus, failure->cqeStatus, detail);
    } else {
        FillProviderUbFailureDetail(status, failedEndpointIdentity, operatorWorker.ToString(), std::nullopt,
                                    std::nullopt, detail);
    }
    ReportLocalUbOperationFailure(
        ubAdmission, operatorWorker, failedEndpoint, UbOperationKind::WORKER_REMOTE_GET_WRITEBACK, status,
        failure == nullptr ? std::nullopt : failure->providerStatus,
        failure == nullptr ? std::nullopt : failure->cqeStatus);
}

bool WorkerWorkerOCServiceImpl::TryEncodeProviderUbFailureResponse(const Status &status, GetObjectRemoteRspPb &rsp)
{
    if (status.IsOk() || !rsp.has_provider_ub_failure_detail()) {
        return false;
    }
    rsp.mutable_error()->set_error_code(status.GetCode());
    rsp.mutable_error()->set_error_msg(status.GetMsg());
    return true;
}

Status WorkerWorkerOCServiceImpl::ProcessFallbackTrackError(const Status &rc, const Status &fastTransportStatus,
                                                            bool blocking, Status *fallbackStatus,
                                                            bool &canPrepareFallbackPayload,
                                                            const std::string &objectKey)
{
    if (!rc.IsError()) {
        return Status::OK();
    }
    bool nonBlockingOk = fastTransportStatus.IsOk() && !blocking;
    if (nonBlockingOk && fallbackStatus != nullptr) {
        *fallbackStatus = rc;
    }
    if (nonBlockingOk) {
        canPrepareFallbackPayload = false;
        return Status::OK();
    }
    LOG(WARNING) << FormatString("Worker-to-worker TCP fallback payload rejected for object %s: %s", objectKey,
                                 rc.ToString());
    return rc;
}

Status WorkerWorkerOCServiceImpl::HandlePayloadFallback(
    const GetObjectRemoteReqPb &req, GetObjectRemoteRspPb &rsp, SafeObjType &entry, std::vector<RpcMessage> &outPayload,
    ShmGuard &shmGuard, std::shared_ptr<ShmUnit> shmUnit, Status &fastTransportStatus,
    const std::string &fastTransportName,
    const std::string &objectKey, bool isFastTransportEnabled, bool isUrmaFastTransport,
    bool isPipelineH2DRequest, bool blocking, const std::shared_ptr<AggregateMemory> &batchPtr, Status *fallbackStatus,
    RemoteH2DRootInfoPb *batchRootInfo, BatchRh2dContext *batchRh2dContext, const ReadObjectKV &objKv,
    uint64_t localSegAddress, uint64_t localSegSize)
{
    if (!isPipelineH2DRequest && IsRemoteH2DEnabled() && !req.comm_id().empty()) {
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
            EstablishConnAndFillSeg(req.comm_id(), localSegAddress, localSegSize, shmUnit, entry->GetMetadataSize(),
                                    rsp, batchRootInfo, batchRh2dContext),
            "");
        rsp.set_data_source(datasystem::DataTransferSource::DATA_DELAY_TRANSFER);
    }

    const bool skipTcpPayload = isPipelineH2DRequest || (IsRemoteH2DEnabled() && !req.comm_id().empty());
    // Use request-level isFastTransportEnabled, not worker-level IsFastTransportEnabled(). When URMA is globally
    // enabled but this request carries no urma_info, the global flag would skip TCP payload preparation while
    // data_size is nonzero, producing an empty payload.
    if ((!isFastTransportEnabled || !blocking || fastTransportStatus.IsError()) && !skipTcpPayload) {
        bool canPrepareFallbackPayload = true;
        if (FLAGS_enable_transport_fallback && (fastTransportStatus.IsError() || (!blocking && batchPtr == nullptr))
            && isUrmaFastTransport) {
            auto trackStatus = fastTransportStatus.IsOk()
                                   ? Status(StatusCode::K_URMA_ERROR, "URMA wait fallback payload precheck")
                                   : fastTransportStatus;
            auto rc = shmGuard.TrackUrmaFallbackTcp(objKv.GetReadSize(), trackStatus, "worker->worker");
            if (rc.IsError() && rsp.has_provider_ub_failure_detail()) {
                UpdateProviderUbFailureDetailForWrappedStatus(trackStatus, rc,
                                                              *rsp.mutable_provider_ub_failure_detail());
            }
            RETURN_IF_NOT_OK(ProcessFallbackTrackError(rc, fastTransportStatus, blocking, fallbackStatus,
                                                       canPrepareFallbackPayload, objectKey));
        }
        if (canPrepareFallbackPayload) {
            // Per-object-in-batch fallback diagnostic. Under a sustained URMA fault every object in every
            // remote-get batch falls back here. The fast-transport failure root cause is already recorded in
            // the response's provider_ub_failure_detail above (UpdateProviderUbFailureDetailForWrappedStatus),
            // so this WARN is only the fallback notice -- throttle it like the batch-level fallback log,
            // not a root-cause signal.
            SLOW_LOG(WARNING) << FormatString("%s[%s] fallback to tcp, rc = %s", fastTransportName, objectKey,
                fastTransportStatus.ToString());
            RETURN_IF_NOT_OK(shmGuard.TransferTo(outPayload, objKv.GetReadOffset(), objKv.GetReadSize()));
        }
    }
    return Status::OK();
}

void WorkerWorkerOCServiceImpl::CommitHitInfo(HitSource source)
{
    if (source == HitSource::kMemory) {
        CacheHitInfo::Instance().IncMemHit(1);
    } else if (source == HitSource::kDisk) {
        CacheHitInfo::Instance().IncDiskHit(1);
    }
}

Status WorkerWorkerOCServiceImpl::LockEntryForRemoteGetWithTiming(const std::string &objectKey, bool tryLock,
                                                                  uint64_t version,
                                                                  std::shared_ptr<SafeObjType> &safeEntry)
{
    // Timing: SafeObject RLock blocked by drain WLock → breakdown "RemoteLockEntry: Nms".
    Timer lockEntryTimer;
    RETURN_IF_NOT_OK(LockEntryForRemoteGet(objectKey, tryLock, version, safeEntry));
    GetWorkerTimeCost().Append("RemoteLockEntry", lockEntryTimer.ElapsedMilliSecond());
    return Status::OK();
}

namespace {
// Release the payload and its TCP fallback quota together.
struct AppendFallbackPayload {
    UrmaFallbackTcpLimiter::Ticket ticket;
    RpcMessage bytes;
};

Status BuildAppendFallbackPayload(const GetObjEntryParams &snapshot, const Status &reason,
                                  std::vector<RpcMessage> &payload)
{
    auto owner = std::make_unique<AppendFallbackPayload>();
    RETURN_IF_NOT_OK(UrmaFallbackTcpLimiter::TryAcquireProcessScope(snapshot.dataSize, reason, "worker->worker",
                                                                   owner->ticket));
    RETURN_IF_NOT_OK(WorkerOcServiceAppendImpl::BuildTcpPayload(snapshot, owner->bytes));
    RpcMessage message;
    auto release = [](void *, void *hint) { delete static_cast<AppendFallbackPayload *>(hint); };
    RETURN_IF_NOT_OK(message.TransferOwnership(owner->bytes.Data(), owner->bytes.Size(), release, owner.get()));
    (void)owner.release();
    payload.emplace_back(std::move(message));
    return Status::OK();
}
}  // namespace

Status WorkerWorkerOCServiceImpl::ReadAppendObject(const GetObjectRemoteReqPb &req, GetObjectRemoteRspPb &rsp,
                                                   std::vector<RpcMessage> &payload, BatchRh2dContext *batch,
                                                   SafeObjType &lockedEntry, bool standardRead)
{
    if (!standardRead) {
        lockedEntry.RUnlock();
        RETURN_STATUS(K_NOT_SUPPORTED, "Append reads require the primary Worker and standard TCP or UB");
    }
    WorkerOcServiceAppendImpl::LocalRead read;
    RETURN_IF_NOT_OK(ocClientWorkerSvc_->appendProc_->ReadAppendAndUnlock(req.object_key(), lockedEntry, read));
    const auto &snapshot = *read.snapshot;
    RETURN_IF_NOT_OK(WorkerOcServiceAppendImpl::PrepareRemoteRead(snapshot, req, rsp, payload,
                                                                 batch && batch->IsUrmaTcpFallback()));
    RETURN_OK_IF_TRUE(!req.has_urma_info());
    Status rc = batch && batch->IsUrmaTcpFallback() ? batch->urmaFallbackStatus
                                                    : WriteAppendObjectToUb(req, snapshot, rsp, batch);
    if (rc.IsOk() || !FLAGS_enable_transport_fallback) {
        return rc;
    }
    RETURN_IF_NOT_OK(BuildAppendFallbackPayload(snapshot, rc, payload));
    rsp.set_data_size(static_cast<int64_t>(snapshot.dataSize));
    rsp.set_data_source(DATA_IN_PAYLOAD);
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::WriteAppendObjectToUb(const GetObjectRemoteReqPb &req,
                                                       const GetObjEntryParams &params, GetObjectRemoteRspPb &rsp,
                                                       BatchRh2dContext *batch)
{
    const auto &address = req.urma_info().request_address();
    const HostPort peer(address.host(), address.port());
    auto *admission = ocClientWorkerSvc_->GetUbAdmission();
    RETURN_IF_NOT_OK(CheckRemoteGetWriteTarget(admission, localAddress_, peer));
    const auto lateContext =
        admission == nullptr
            ? std::nullopt
            : admission->BuildLateCompletionContext(UbOperationKind::WORKER_REMOTE_GET_WRITEBACK, peer);
    UrmaWriteFailure failure;
    uint64_t bytesWritten = 0;
    const auto readSize = std::min(params.dataSize, req.data_size());
    const auto rc = WorkerOcServiceAppendImpl::WriteToUb(
        params, req.urma_info(), readSize, bytesWritten, &failure, lateContext,
        batch ? batch->sendLaneLease : nullptr);
    if (rc.IsError()) {
        RecordProviderUbWriteFailure(req, rc, localAddress_, rsp, &failure, admission);
        return rc;
    }
    CHECK_FAIL_RETURN_STATUS(bytesWritten > 0, K_OUT_OF_RANGE, "Empty Append UB result");
    rsp.set_data_size(static_cast<int64_t>(bytesWritten));
    rsp.set_data_source(DATA_ALREADY_TRANSFERRED);
    return Status::OK();
}

namespace {
[[maybe_unused]] Status SetInjectedBatchGetFailure(const std::string &objectKey, Status &rc)
{
    if (objectKey == "key2" || objectKey.rfind(BATCH_GET_RUNTIME_ERROR_KEY_PREFIX, 0) == 0) {
        rc = Status(K_RUNTIME_ERROR, "Injected K_RUNTIME_ERROR");
    } else if (objectKey == "key3" || objectKey.rfind(BATCH_GET_NOT_FOUND_KEY_PREFIX, 0) == 0) {
        rc = Status(K_WORKER_PULL_OBJECT_NOT_FOUND, "Injected K_WORKER_PULL_OBJECT_NOT_FOUND");
    } else if (objectKey == "key0") {
        rc = Status(K_OUT_OF_MEMORY, "Injected K_OUT_OF_MEMORY");
    }
    return Status::OK();
}
}  // namespace

Status WorkerWorkerOCServiceImpl::GetObjectRemoteImpl(const GetObjectRemoteReqPb &req, GetObjectRemoteRspPb &rsp,
                                                      std::vector<RpcMessage> &outPayload, bool blocking,
                                                      std::vector<uint64_t> &eventKeys, bool fromClientRead,
                                                      HitSource &pendingHit, std::shared_ptr<AggregateMemory> batchPtr,
                                                      RemoteH2DRootInfoPb *batchRootInfo, Status *fallbackStatus,
                                                      BatchRh2dContext *batchRh2dContext)
{
    // Outer scope (BatchGetObjectRemote/GetObjectRemote) already created ScopedRequestContext.
    // No nested scope here: workerTimeCost is a value member not inherited by inner scopes.
    PerfPoint batchImplPoint(PerfKey::WORKER_SERVER_BATCH_GET_REMOTE_IMPL);
    const std::string &objectKey = req.object_key();
    const uint64_t version = req.version();
    std::shared_ptr<SafeObjType> safeEntry;

    Status rc;
    INJECT_POINT("worker.batch_get_failure_for_keys", [&] { return SetInjectedBatchGetFailure(objectKey, rc); });
    RETURN_IF_NOT_OK(rc);

    RETURN_IF_NOT_OK(LockEntryForRemoteGetWithTiming(objectKey, req.try_lock(), version, safeEntry));
    const auto *batchReader = batchRh2dContext ? batchRh2dContext->hixlReader : nullptr;
    const auto *reader = req.has_hixl_reader() ? &req.hixl_reader() : batchReader;
    if ((*safeEntry)->IsAppend()) {
        RETURN_IF_NOT_OK(ReadAppendObject(req, rsp, outPayload, batchRh2dContext, *safeEntry,
                                          reader == nullptr && batchPtr == nullptr));
        if (req.try_lock() && fromClientRead) {
            pendingHit = HitSource::kMemory;
        }
        return Status::OK();
    }
    bool writeLocked = false;
    if (reader && (*safeEntry)->IsSpilled() && !(*safeEntry)->IsShmUnitExistsAndComplete()) {
        safeEntry->RUnlock();
        RETURN_IF_NOT_OK(safeEntry->WLock());
        writeLocked = true;
    }
    Raii raii([&]() { writeLocked ? safeEntry->WUnlock() : safeEntry->RUnlock(); });
    auto &entry = *safeEntry;
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(!entry->stateInfo.IsCacheInvalid() && !entry->IsInvalid(), K_INVALID,
                                         FormatString("[ObjectKey %s] is invalid", objectKey));
    LOG_IF(WARNING, version != 0 && entry->GetCreateTime() != version) << FormatString(
        "[ObjectKey %s] Version: %ld, require version: %ld", objectKey, entry->GetCreateTime(), version);

    const bool isUrmaFastTransport = IsUrmaEnabled() && req.has_urma_info();
    const bool isPipelineH2DRequest = isUrmaFastTransport && OsXprtPipln::IsPiplnH2DRequest(req.urma_info());
    bool isFastTransportEnabled = isUrmaFastTransport || (IsUcpEnabled() && req.has_ucp_info());
    RETURN_IF_NOT_OK(CheckFastTransportSize(entry, req.data_size(), objectKey, isFastTransportEnabled, rsp));

    // Read before LoadPayloadAndFillResponse: the spill branch may change the entry state. countHit keeps
    // the in-process QueryMeta inline pull (try_lock=true from the master) out of the hit-info counters so
    // bound-mode hit_info stays unchanged; only client data-plane reads count.
    const bool countHit = req.try_lock() && fromClientRead;
    const bool fromSpill = countHit && entry->IsSpilled() && entry->GetShmUnit() == nullptr;
    if (reader) {
        return FillHixlReadLocation(objectKey, *reader, batchRh2dContext ? batchRh2dContext->hixlSources : nullptr,
                                    writeLocked, entry, rsp);
    }
    Status loadRc = LoadPayloadAndFillResponse(req, rsp, entry, outPayload, objectKey, req.read_offset(),
                                               req.read_size(), blocking, eventKeys, batchPtr, batchRootInfo,
                                               batchRh2dContext, fallbackStatus, isFastTransportEnabled,
                                               isUrmaFastTransport, isPipelineH2DRequest, batchImplPoint);
    if (loadRc.IsOk() && countHit) {
        // Staged here and committed by the RPC layer only after the response is delivered: a local
        // delivery failure (Write/SendPayload error) must not count keys the client never received.
        pendingHit = fromSpill ? HitSource::kDisk : HitSource::kMemory;
    }
    return loadRc;
}

Status WorkerWorkerOCServiceImpl::FillHixlReadLocation(const std::string &objectKey, const HixlReaderPb &reader,
                                                       LocalHixlSources *batchSources, bool writeLocked,
                                                       SafeObjType &entry, GetObjectRemoteRspPb &rsp)
{
    const bool validReader = !reader.client_id().empty() && reader.physical_device_id() >= 0;
    RETURN_IF_NOT_OK(transfer::CheckHixlTenant(TenantAuthManager::ExtractTenantId(objectKey)));
    CHECK_FAIL_RETURN_STATUS(transfer::WorkerHixlRequested() && validReader, K_NOT_SUPPORTED, "Invalid HIXL reader");
    if (writeLocked && entry->IsSpilled()) {
        ReadObjectKV kv(ReadKey(objectKey), entry);
        RETURN_IF_NOT_OK(LoadSpilledObjectToMemory(kv, ocClientWorkerSvc_->evictionManager_));
    }
    const bool available = !entry->stateInfo.IsMigrationUnconfirmed() && !entry->stateInfo.IsNeedToDelete();
    CHECK_FAIL_RETURN_STATUS(entry->IsPublished() && entry->HasCompleteMigrationPayload() && available,
                             K_NOT_FOUND, "HIXL source is not readable");
    auto unit = entry->GetShmUnit();
    auto *location = rsp.mutable_hixl_location();
    if (batchSources) {
        uint32_t sourceIndex = 0;
        RETURN_IF_NOT_OK(batchSources->Intern(reader.physical_device_id(), *unit, sourceIndex));
        rsp.set_hixl_source_index(sourceIndex);
    } else {
        RETURN_IF_NOT_OK(DescribeHixlSource(transfer::WorkerHixl(), reader.physical_device_id(), *unit, localAddress_,
                                            *location->mutable_source()));
    }
    RETURN_IF_NOT_OK(SetHixlRegion(*unit, entry->GetMetadataSize(), entry->GetDataSize(), *location->mutable_region()));
    location->set_shm_id(unit->GetId());
    const auto client = ClientKey::Intern(reader.client_id());
    RETURN_IF_NOT_OK(ocClientWorkerSvc_->memoryRefTable_->AddReadReference(client, unit));
    rsp.set_data_source(DATA_DELAY_TRANSFER);
    rsp.set_data_size(entry->GetDataSize());
    rsp.set_create_time(entry->GetCreateTime());
    rsp.set_life_state(static_cast<uint32_t>(entry->GetLifeState()));
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::CheckCoordinatorState(const CheckCoordinatorStateReqPb &,
                                                        CheckCoordinatorStateRspPb &rsp)
{
    ScopedRequestContext ctx;
    CHECK_FAIL_RETURN_STATUS(static_cast<bool>(coordinationAvailable_), K_NOT_READY,
                             "Coordination availability provider is not initialized.");
    bool isCoordinationAvailable = coordinationAvailable_();
    rsp.set_available(isCoordinationAvailable);
    LOG_IF(INFO, isCoordinationAvailable) << "Coordination backend is available";
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::GetClusterState(const GetClusterStateReqPb &, GetClusterStateRspPb &rsp)
{
    ScopedRequestContext ctx;
    INJECT_POINT("WorkerWorkerOCServiceImpl.GetClusterState.returnError");
    CHECK_FAIL_RETURN_STATUS(static_cast<bool>(backendObservationProvider_), K_NOT_READY,
                             "Control-backend observation provider is not initialized.");
    RETURN_IF_NOT_OK(FillGetClusterStateRspPbFromControlBackendObservation(backendObservationProvider_(), rsp));
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::QueryObjectInfo(const QueryObjectInfoReqPb &req, QueryObjectInfoRspPb &rsp)
{
    ScopedRequestContext ctx;
    CHECK_FAIL_RETURN_STATUS(!req.object_keys().empty(), K_INVALID, "Object info query is empty");
    rsp.mutable_results()->Reserve(req.object_keys_size());
    for (const auto &key : req.object_keys()) {
        WorkerOcServiceAppendImpl::LocalRead read;
        const auto rc = ocClientWorkerSvc_->appendProc_->ReadLocalSize(key, read);
        auto &result = *rsp.add_results();
        if (rc.IsOk()) {
            result.set_data_size(read.dataSize);
        } else {
            auto &error = *result.mutable_error();
            error.set_error_code(rc.GetCode());
            error.set_error_msg(rc.GetMsg());
        }
    }
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::GetPeerHashRing(const GetHashRingReqPb &req, GetHashRingRspPb &rsp)
{
    RETURN_RUNTIME_ERROR_IF_NULL(ocClientWorkerSvc_);
    return ocClientWorkerSvc_->GetHashRing(req, rsp);
}

Status WorkerWorkerOCServiceImpl::QueryUbPortHealth(const QueryUbPortHealthReqPb &req,
                                                    QueryUbPortHealthRspPb &rsp)
{
    RETURN_RUNTIME_ERROR_IF_NULL(ocClientWorkerSvc_);
    return ocClientWorkerSvc_->QuerySelfUbPortHealth(req, rsp);
}

Status WorkerWorkerOCServiceImpl::MigrateData(const MigrateDataReqPb &req, MigrateDataRspPb &rsp,
                                              std::vector<::datasystem::RpcMessage> payloads)
{
    ScopedRequestContext ctx;
    return ocClientWorkerSvc_->MigrateData(req, rsp, std::move(payloads));
}

Status WorkerWorkerOCServiceImpl::CheckConnectionStable(const GetObjectRemoteReqPb &req)
{
    const bool isUrmaRequest = IsUrmaEnabled() && req.has_urma_info();
    const bool isUcpRequest = IsUcpEnabled() && req.has_ucp_info();
    const bool isFastTransportEnabled = isUrmaRequest || isUcpRequest;
    if (!isFastTransportEnabled) {
        return Status::OK();
    }
    std::string host;
    int port = 0;
    if (req.has_urma_info()) {
        host = req.urma_info().request_address().host();
        port = req.urma_info().request_address().port();
    }
    if (req.has_ucp_info()) {
        host = req.ucp_info().remote_ip_addr().host();
        port = req.ucp_info().remote_ip_addr().port();
    }
    const HostPort requestAddress(host, port);
    const std::string requestAddressStr = requestAddress.ToString();
    const bool isClientUrmaRequest = isUrmaRequest && !req.urma_info().client_id().empty();
    const std::string &remoteConnectionId =
        isClientUrmaRequest ? req.urma_info().client_id() : requestAddressStr;
    auto rc = CheckTransportConnectionStable(remoteConnectionId, req.urma_instance_id(), requestAddressStr);
    if (rc.IsError() && rc.GetCode() == K_URMA_NEED_CONNECT) {
        std::string remoteWorkerId = "UNKNOWN";
        cluster::MemberEndpoint remoteEndpoint;
        if (!isClientUrmaRequest && membership_.ResolveByAddress(requestAddressStr, remoteEndpoint).IsOk()
            && !remoteEndpoint.identity.id.empty()) {
            remoteWorkerId = remoteEndpoint.identity.id;
        }
        SLOW_LOG(WARNING) << "[URMA_NEED_CONNECT] CheckConnectionStable failed, remoteAddress=" << requestAddressStr
            << ", remoteWorkerId=" << remoteWorkerId
            << ", remoteInstanceId=" << (req.urma_instance_id().empty() ? "UNKNOWN" : req.urma_instance_id())
            << ", rc=" << rc.ToString();
    }
    return rc;
}

Status WorkerWorkerOCServiceImpl::BatchGetObjectRemote(
    std::shared_ptr<::datasystem::ServerUnaryWriterReader<BatchGetObjectRemoteRspPb, BatchGetObjectRemoteReqPb>>
        serverApi)
{
    ScopedRequestContext ctx;
    Timer timer;
    METRIC_TIMER(metrics::KvMetricId::WORKER_RPC_REMOTE_GET_INBOUND_LATENCY);
    PerfPoint point(PerfKey::WORKER_SERVER_GET_REMOTE);
    BatchGetObjectRemoteReqPb req;
    BatchGetObjectRemoteRspPb rsp;
    std::vector<RpcMessage> payload;
    bool wasRequestRead = false;
    auto access = AccessRecorder::Object(AccessRecorderKey::DS_POSIX_REMOTE_MGET);
    access.ObjectKeyProvider([&req] { return GetBatchRemoteGetObjectKeys(req); }).DataSizeProvider([&rsp] {
        return GetBatchRemoteGetDataSize(rsp);
    });
    RemoteGetRpcExecutionContext executionContext{timer, point, wasRequestRead};
    Status rc = ProcessBatchGetObjectRemoteRpc(serverApi, req, rsp, payload, executionContext);
    access.Count(req.requests_size())
        .TransportType(wasRequestRead ? GetRemoteGetTransportName(req) : "UNKNOWN")
        .Result(rc)
        .Record();
    return rc;
}

Status WorkerWorkerOCServiceImpl::ProcessBatchGetObjectRemoteRpc(
    const std::shared_ptr<
        ::datasystem::ServerUnaryWriterReader<BatchGetObjectRemoteRspPb, BatchGetObjectRemoteReqPb>> &serverApi,
    BatchGetObjectRemoteReqPb &req, BatchGetObjectRemoteRspPb &rsp, std::vector<RpcMessage> &payload,
    RemoteGetRpcExecutionContext &executionContext)
{
    auto &[timer, point, wasRequestRead] = executionContext;
    PerfPoint pointImpl(PerfKey::WORKER_SERVER_GET_REMOTE_READ);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(serverApi->Read(req), "GetObjectRemote read error");
    wasRequestRead = true;
    INJECT_POINT("worker.BatchGetObjectRemote.afterRead");
    pointImpl.RecordAndReset(PerfKey::WORKER_SERVER_GET_REMOTE_IMPL);
    HostPort requestAddress;
    const std::string callerAddress =
        GetRemoteAddressFromBatchGetReq(req, requestAddress).IsOk() ? requestAddress.ToString() : "";
    const auto &firstObjectKey = req.requests_size() > 0 ? req.requests(0).object_key() : "";
    auto realRemainingTime = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTime();
    VLOG(1) << AppendSrcDstForLog(
        FormatString("[Get/RemotePull] Receive, count: %d, remainingTime: %zu", req.requests_size(), realRemainingTime),
        callerAddress, FLAGS_worker_address);
    BatchRh2dContext batchTransportContext;
    std::vector<HitSource> stagedHits;
    auto prepareRc = PrepareBatchGetObjectRemoteReq(req, batchTransportContext);
    if (prepareRc.IsError()) {
        LogBatchGetObjectRemotePrepareFailed(req, callerAddress, firstObjectKey, prepareRc);
        return prepareRc;
    }
    auto config = GetServerLatencyTraceConfig();
    const bool traceEnabled = ShouldCollectLatencyTrace(config);
    if (traceEnabled) {
        Trace::Instance().AddLatencyTick(LatencyTickKey::DATA_REMOTEGET_START);
    }
    RETURN_IF_NOT_OK(BatchGetObjectRemoteImpl(req, rsp, payload, stagedHits, batchTransportContext));
    TryEncodeRemoteGetLatencySummary(config, traceEnabled, rsp);
    AttachPublishedSelfUbHealth(ocClientWorkerSvc_, rsp);
    pointImpl.RecordAndReset(PerfKey::WORKER_SERVER_GET_REMOTE_WRITE);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(serverApi->Write(rsp), "GetObjectRemote write error");
    pointImpl.RecordAndReset(PerfKey::WORKER_SERVER_GET_REMOTE_SENDPAYLOAD);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(serverApi->SendPayload(payload), "GetObjectRemote send payload error");
    CommitPendingHits(rsp, stagedHits);
    pointImpl.Record();
    LogBatchGetObjectRemoteFinish(config, req, payload, firstObjectKey, realRemainingTime, callerAddress, timer);
    point.Record();
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::PrepareBatchGetObjectRemoteReq(BatchGetObjectRemoteReqPb &req,
                                                                 BatchRh2dContext &batchTransportContext)
{
    CHECK_FAIL_RETURN_STATUS(req.requests_size() > 0, K_INVALID, "BatchGetObjectRemote request is empty");
    auto *singleReq = req.mutable_requests(0);
    *(singleReq->mutable_urma_instance_id()) = req.urma_instance_id();
    if (IsUrmaEnabled()) {
        for (const auto &subReq : req.requests()) {
            if (!subReq.has_urma_info()) {
                continue;
            }
            const auto &remoteAddress = subReq.urma_info().request_address();
            auto admissionRc = CheckRemoteGetWriteTarget(ocClientWorkerSvc_->GetUbAdmission(), localAddress_,
                                                         HostPort(remoteAddress.host(), remoteAddress.port()));
            if (admissionRc.IsError()) {
                if (!FLAGS_enable_transport_fallback) {
                    return admissionRc;
                }
                batchTransportContext.urmaTransportMode = BatchRh2dContext::UrmaTransportMode::TCP_FALLBACK;
                batchTransportContext.urmaFallbackStatus = admissionRc;
                batchTransportContext.urmaFallbackName = "UrmaWriteAdmission";
                return Status::OK();
            }
            break;
        }
    }
    return CheckConnectionStable(*singleReq);
}

Status WorkerWorkerOCServiceImpl::BatchGetObjectRemoteImpl(BatchGetObjectRemoteReqPb &req,
                                                           BatchGetObjectRemoteRspPb &rsp,
                                                           std::vector<RpcMessage> &payload,
                                                           std::vector<HitSource> &stagedHits,
                                                           BatchRh2dContext &batchTransportContext)
{
    PerfPoint point(PerfKey::WORKER_SERVER_BATCH_GET_REMOTE);
    batchTransportContext.hixlReader = req.has_hixl_reader() ? &req.hixl_reader() : nullptr;
    if (IsUrmaEnabled() && !batchTransportContext.IsUrmaTcpFallback()) {
        for (const auto &subReq : req.requests()) {
            if (subReq.has_urma_info()) {
                // Acquire before any sub-request starts. This is the only
                // pool acquisition for the whole worker-to-worker Batch Get RPC.
                auto acquireRc = AcquireUrmaSendLane(subReq.urma_info(), batchTransportContext.sendLaneLease);
                if (acquireRc.IsOk()) {
                    batchTransportContext.urmaTransportMode = BatchRh2dContext::UrmaTransportMode::SHARED_LANE;
                    // Test synchronization point after the RPC owns its lane and before any sub-request can post a WR.
                    INJECT_POINT("WorkerWorkerOCServiceImpl.BatchGetAfterAcquireSendLane");
                } else if (FLAGS_enable_transport_fallback) {
                    // Pin the whole RPC to TCP before object processing begins. Propagate the original acquire status
                    // through HandlePayloadFallback so existing fallback accounting and admission control still apply.
                    batchTransportContext.urmaTransportMode = BatchRh2dContext::UrmaTransportMode::TCP_FALLBACK;
                    batchTransportContext.urmaFallbackStatus = acquireRc;
                } else {
                    return acquireRc;
                }
                break;
            }
        }
    }
    bool sendLaneSealed = false;
    auto sealBatchLane = [&]() {
        if (sendLaneSealed || batchTransportContext.sendLaneLease == nullptr) {
            return Status::OK();
        }
        sendLaneSealed = true;
        return SealUrmaSendLaneLease(batchTransportContext.sendLaneLease);
    };
    Raii sealOnExit([&sealBatchLane]() {
        LOG_IF_ERROR(sealBatchLane(), "Failed to seal worker-to-worker Batch Get URMA lane");
    });

    std::vector<ParallelRes> parallelRes;
    const bool isPipelineH2DRequest = OsXprtPipln::IsPiplnH2DRequest(req);
    const bool useParallelBatchGet = object_cache::ShouldUseParallelWorkerBatchGet(
        req.requests_size(), isPipelineH2DRequest, IsFastTransportEnabled());
    if (useParallelBatchGet) {
        RETURN_IF_NOT_OK(ParallelBatchGetObject(req, rsp, parallelRes, batchTransportContext));
    } else {
        uint32_t parallelSize = 1;
        parallelRes.resize(parallelSize);
        PerfPoint loopPoint(PerfKey::WORKER_SERVER_BATCH_GET_REMOTE_IMPL_LOOP_SERIAL);
        BatchRh2dContext batchRh2dContext = batchTransportContext;
        LocalHixlSources sources(localAddress_, parallelRes.front().hixlSources);
        batchRh2dContext.hixlSources = &sources;
        if (req.requests_size() > 0) {
            auto *firstReq = req.mutable_requests(0);
            *(firstReq->mutable_comm_id()) = req.comm_id();
            RETURN_IF_NOT_OK(PrepareBatchRh2dContext(*firstReq, batchRh2dContext));
        }
        for (int i = 0; i < req.requests_size(); i++) {
            auto *subReq = req.mutable_requests(i);
            *(subReq->mutable_comm_id()) = req.comm_id();
            (void)GetObjectRemoteBatchWrite(parallelSize - 1, *subReq, rsp, parallelRes, nullptr, &batchRh2dContext);
        }
        loopPoint.Record();
    }

    // No new WR can be created after the batch processing loops return. Keep
    // completion ownership in the events, and let the shared lease settle only
    // after this single Seal call. Object-level WR failures intentionally do
    // not request retirement; their cleanup follows release semantics.
    RETURN_IF_NOT_OK(sealBatchLane());
    return MergeParallelBatchGetResult(req, parallelRes, rsp, payload, stagedHits);
}

Status WorkerWorkerOCServiceImpl::MergeParallelBatchGetResult(const BatchGetObjectRemoteReqPb &req,
                                                              std::vector<ParallelRes> &parallelRes,
                                                              BatchGetObjectRemoteRspPb &rsp,
                                                              std::vector<RpcMessage> &payload,
                                                              std::vector<HitSource> &stagedHits)
{
    uint64_t index = 0;
    HixlSourceTable sources;
    for (auto &loc : parallelRes) {
        std::vector<uint32_t> sourceIndexes;
        sourceIndexes.reserve(loc.hixlSources.size());
        for (const auto &source : loc.hixlSources) {
            sourceIndexes.push_back(sources.Intern(source, rsp));
        }
        for (auto &resp : loc.respPbs) {
            if (resp.data_source() == DATA_DELAY_TRANSFER && resp.has_hixl_location()) {
                const bool mapped = resp.has_hixl_source_index() && resp.hixl_source_index() < sourceIndexes.size();
                CHECK_FAIL_RETURN_STATUS(mapped, K_INVALID, "Missing partition HIXL source for remote range");
                resp.set_hixl_source_index(sourceIndexes[resp.hixl_source_index()]);
            }
            rsp.add_responses()->Swap(&resp);
        }
        // Same order as the responses swapped above; committed by the RPC layer after delivery.
        stagedHits.insert(stagedHits.end(), loc.pendingHits.begin(), loc.pendingHits.end());

        for (size_t kpIndex = 0; kpIndex < loc.kps.size(); ++kpIndex) {
            auto &kp = loc.kps[kpIndex];
            Status fallbackStatus = kpIndex < loc.fallbackStatuses.size() ? loc.fallbackStatuses[kpIndex] : Status();
            const bool isSingleBatchKp = (loc.kps.size() == 1 && loc.respPbs.size() > 1);
            const uint64_t coveredRespNum = isSingleBatchKp ? static_cast<uint64_t>(loc.respPbs.size()) : 1;
            const bool singleFallback = kp.second.first.empty() && !kp.second.second.empty();
            if (singleFallback) {
                MovePayload(kp.second.second, payload);
                index++;
                continue;
            }

            const bool batchFallback = kp.second.first.empty() && kp.second.second.empty();
            if (batchFallback) {
                if (fallbackStatus.IsError()) {
                    // fallbackStatus is populated only when transport fallback is enabled and the limiter rejects it.
                    LOG(WARNING) << "Worker-to-worker TCP fallback payload rejected: " << fallbackStatus.ToString();
                    rsp.mutable_responses()->at(index).mutable_error()->set_error_code(fallbackStatus.GetCode());
                    rsp.mutable_responses()->at(index).mutable_error()->set_error_msg(fallbackStatus.GetMsg());
                    index += coveredRespNum;
                    continue;
                }
                MovePayload(loc.fallbackPayloads, payload);
                index += coveredRespNum;
                continue;
            }

            BatchWaitContext context{ req, loc, kp, rsp, payload, index, coveredRespNum, fallbackStatus };
            RETURN_IF_NOT_OK(WaitFastTransportAndFallback(context));
        }

        loc.kps.clear();
        loc.fallbackPayloads.clear();
        loc.fallbackStatuses.clear();
    }
    RefreshHixlSourceEpoch(rsp);
    return Status::OK();
}

void WorkerWorkerOCServiceImpl::CommitPendingHits(const BatchGetObjectRemoteRspPb &rsp,
                                                  const std::vector<HitSource> &stagedHits)
{
    if (stagedHits.empty()) {
        return;
    }
    const uint64_t responseCount = static_cast<uint64_t>(rsp.responses_size());
    const uint64_t n = responseCount < stagedHits.size() ? responseCount
                                                         : static_cast<uint64_t>(stagedHits.size());
    for (uint64_t i = 0; i < n; ++i) {
        // Success responses carry error.code = K_OK (set by FillGetObjectRemoteResponse), and a
        // missing error sub-message also reads as 0 = K_OK; check the code, not error presence.
        if (rsp.responses(static_cast<int>(i)).error().error_code() == StatusCode::K_OK) {
            CommitHitInfo(stagedHits[static_cast<size_t>(i)]);
        }
    }
}

void WorkerWorkerOCServiceImpl::SetBatchResponseError(BatchGetObjectRemoteRspPb &rsp, uint64_t begin, uint64_t count,
                                                      const Status &status)
{
    const uint64_t responseCount = static_cast<uint64_t>(rsp.responses_size());
    if (begin >= responseCount) {
        return;
    }
    const uint64_t affectedCount = std::min(count, responseCount - begin);
    for (uint64_t offset = 0; offset < affectedCount; ++offset) {
        auto *error = rsp.mutable_responses(static_cast<int>(begin + offset))->mutable_error();
        error->set_error_code(status.GetCode());
        error->set_error_msg(status.GetMsg());
    }
}

void WorkerWorkerOCServiceImpl::RecordBatchProviderFailure(BatchWaitContext &context, const Status &status,
                                                           const UrmaWriteFailure &failure)
{
    const auto &req = context.req;
    const uint64_t index = context.responseIndex;
    if (index >= static_cast<uint64_t>(req.requests_size()) || !req.requests(index).has_urma_info()) {
        return;
    }
    const uint64_t detailCount = std::min(context.coveredResponseCount,
                                          static_cast<uint64_t>(req.requests_size()) - index);
    for (uint64_t detailIndex = 0; detailIndex < detailCount; ++detailIndex) {
        RecordProviderUbWriteFailure(
            req.requests(index + detailIndex), status, localAddress_,
            *context.rsp.mutable_responses()->Mutable(static_cast<int>(index + detailIndex)), &failure,
            detailIndex == 0 ? ocClientWorkerSvc_->GetUbAdmission() : nullptr);
    }
}

void WorkerWorkerOCServiceImpl::MoveBatchFallbackPayload(BatchWaitContext &context)
{
    auto &eventPayloads = context.eventPayload.second.second;
    if (eventPayloads.empty()) {
        MovePayload(context.parallelResult.fallbackPayloads, context.payload);
        for (uint64_t offset = 0; offset < context.coveredResponseCount; ++offset) {
            context.rsp.mutable_responses()
                ->at(context.responseIndex + offset)
                .set_data_source(DataTransferSource::DATA_IN_PAYLOAD);
        }
        context.parallelResult.fallbackPayloads.clear();
        return;
    }
    MovePayload(eventPayloads, context.payload);
    context.rsp.mutable_responses()
        ->at(context.responseIndex)
        .set_data_source(DataTransferSource::DATA_IN_PAYLOAD);
    eventPayloads.clear();
}

Status WorkerWorkerOCServiceImpl::HandleBatchWaitFailure(BatchWaitContext &context, Status &status,
                                                         const UrmaWriteFailure &failure)
{
    RecordBatchProviderFailure(context, status, failure);
    if (context.fallbackStatus.IsError()) {
        HostPort requestAddress;
        LOG_IF_ERROR(GetRemoteAddressFromBatchGetReq(context.req, requestAddress),
                     "GetRemoteAddressFromBatchGetReq failed");
        LOG(WARNING) << FormatString(
            "Worker-to-worker TCP fallback payload rejected, srcAddress = %s, targetAddress = %s, "
            "wait rc = %s, fallback rc = %s",
            localAddress_.ToString(), requestAddress.ToString(), status.ToString(),
            context.fallbackStatus.ToString());
        auto wrappedStatus = context.fallbackStatus;
        wrappedStatus.AppendMsg(status.GetMsg());
        SetBatchResponseError(context.rsp, context.responseIndex, context.coveredResponseCount, wrappedStatus);
        return wrappedStatus;
    }
    if (!FLAGS_enable_transport_fallback) {
        SetBatchResponseError(context.rsp, context.responseIndex, context.coveredResponseCount, status);
        return status;
    }

    MoveBatchFallbackPayload(context);
    HostPort requestAddress;
    LOG_IF_ERROR(GetRemoteAddressFromBatchGetReq(context.req, requestAddress),
                 "GetRemoteAddressFromBatchGetReq failed");
    LOG(WARNING) << FormatString("fallback to tcp, srcAddress = %s, targetAddress = %s, rc = %s",
        localAddress_.ToString(), requestAddress.ToString(), status.ToString());
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::WaitFastTransportAndFallback(BatchWaitContext &context)
{
    auto remainingTime = []() { return GetRequestContext()->reqTimeoutDuration.CalcRemainingTime(); };
    UrmaWriteFailure failure;
    auto errorHandler = [&context, &failure, this](Status &status) {
        return status.IsError() ? HandleBatchWaitFailure(context, status, failure) : status;
    };
    (void)WaitFastTransportEventWithFailure(context.eventPayload.second.first, remainingTime, errorHandler, &failure);
    context.responseIndex += context.coveredResponseCount;
    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::ParallelBatchGetObject(
    BatchGetObjectRemoteReqPb &req, BatchGetObjectRemoteRspPb &rsp, std::vector<ParallelRes> &parallelRes,
    const BatchRh2dContext &batchTransportContext)
{
    LOG(INFO) << PIPLN_LOG_PREFIX "Enter ParallelBatchGetObject: requestCount=" << req.requests_size()
              << ", parallelNums=" << object_cache::WORKER_BATCH_GET_PARALLELISM;
    tbb::task_arena limited;
    limited.initialize(object_cache::WORKER_BATCH_GET_PARALLELISM);

    AggregateInfo info;
    CHECK_FAIL_RETURN_STATUS(PrepareAggregateMemory(req, info), K_RUNTIME_ERROR, "Prepare Memory failed");
    // An acquire failure selects TCP for the whole RPC. Disable aggregate SGE construction as well as GatherWrite;
    // otherwise the aggregate path would either post URMA or lose the per-object TCP payloads.
    if (batchTransportContext.IsUrmaTcpFallback()) {
        info.canBatchHandler = false;
    }
    uint64_t parallelSize = info.canBatchHandler ? info.batchReqSize.size() : req.requests_size();

    parallelRes.resize(parallelSize);
    limited.execute([&] {
        tbb::parallel_for(tbb::blocked_range<uint64_t>(0, parallelSize), [&](const tbb::blocked_range<uint64_t> &r) {
            PerfPoint totalTime(PerfKey::WORKER_PARALLEL_BATCH_ASYNC_SEND);
            for (uint64_t i = r.begin(); i != r.end(); ++i) {
                uint64_t startPos = info.canBatchHandler ? info.batchStartIndex[i] : i;
                uint64_t endPos = info.canBatchHandler ? startPos + info.batchReqSize[i] : startPos + 1;
                std::shared_ptr<AggregateMemory> batchPtr = nullptr;
                if (info.canBatchHandler) {
                    batchPtr = std::make_shared<AggregateMemory>();
                    batchPtr->localSgeInfos.reserve(endPos - startPos);
                }
                BatchRh2dContext batchRh2dContext = batchTransportContext;
                LocalHixlSources sources(localAddress_, parallelRes[i].hixlSources);
                batchRh2dContext.hixlSources = &sources;
                auto *firstReq = req.mutable_requests(startPos);
                *(firstReq->mutable_comm_id()) = req.comm_id();
                LOG_IF_ERROR(PrepareBatchRh2dContext(*firstReq, batchRh2dContext), "PrepareBatchRh2dContext failed");
                PerfPoint loopPoint(PerfKey::WORKER_SERVER_BATCH_GET_REMOTE_IMPL_LOOP_PARALLEL);
                for (uint64_t j = startPos; j < endPos; ++j) {
                    auto *subReq = req.mutable_requests(j);
                    *(subReq->mutable_comm_id()) = req.comm_id();
                    GetObjectRemoteBatchWrite(i, *subReq, rsp, parallelRes, batchPtr, &batchRh2dContext);
                }
                loopPoint.Record();
                PerfPoint pDo(PerfKey::URMA_GATHER_WRITE_DO);
                LOG_IF_ERROR(GatherWrite(i, info, batchPtr, parallelRes, req, batchTransportContext.sendLaneLease),
                             "gather write error!");
            }
        });
    });

    return Status::OK();
}

Status WorkerWorkerOCServiceImpl::NotifyRemoteGet(const NotifyRemoteGetReqPb &req, NotifyRemoteGetRspPb &rsp)
{
    ScopedRequestContext ctx;
    LOG(INFO) << "[NotifyRemoteGet] Receive request: source=" << req.addr()
              << ", target=" << localAddress_.ToString()
              << ", object_count=" << req.object_keys_size();
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(ocClientWorkerSvc_->NotifyRemoteGet(req, rsp), "NotifyRemoteGet failed");
    LOG(INFO) << "[NotifyRemoteGet] Finished: source=" << req.addr()
              << ", target=" << localAddress_.ToString()
              << ", object_count=" << req.object_keys_size()
              << ", failed_count=" << rsp.failed_object_keys_size()
              << ", skipped_count=" << rsp.skipped_object_keys_size();
    return Status::OK();
}
}  // namespace object_cache
}  // namespace datasystem
