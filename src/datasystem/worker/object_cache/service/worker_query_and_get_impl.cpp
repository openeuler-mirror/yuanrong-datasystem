/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/** Description: Implements Worker-side metadata-affine QueryAndGet processing. */
#include "datasystem/worker/object_cache/service/worker_query_and_get_impl.h"

#include <chrono>
#include <limits>
#include <optional>
#include <unordered_map>
#include <utility>

#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/log/access_recorder.h"
#include "datasystem/common/log/latency_phase.h"
#include "datasystem/common/metrics/kv_metrics.h"
#include "datasystem/common/object_cache/provider_ub_failure_detail.h"
#include "datasystem/common/object_cache/ub_health_summary_codec.h"
#include "datasystem/common/object_cache/shm_guard.h"
#include "datasystem/common/rdma/fast_transport_manager_wrapper.h"
#include "datasystem/common/shared_memory/delayed_release_shm_manager.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/validator.h"
#include "datasystem/worker/client_manager/client_manager.h"
#include "datasystem/common/scheduling/worker_read_bandwidth_tracker.h"
#include "datasystem/worker/object_cache/cache_hit_info.h"
#include "datasystem/worker/object_cache/service/worker_oc_service_append_impl.h"

namespace datasystem {
namespace object_cache {
namespace {
constexpr uint64_t QUERY_AND_GET_MAX_TCP_PAYLOAD_SIZE = 512 * 1024UL;
constexpr double MICROSECONDS_PER_MILLISECOND = 1000.0;

uint64_t GetSteadyTimeUs()
{
    const auto now = std::chrono::steady_clock::now().time_since_epoch();
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(now).count());
}

/** @brief Log one object-level QueryAndGet phase using the configured Worker slow-log threshold. */
void LogQueryAndGetObjectPhase(const char *phase, size_t objectIndex, uint64_t dataSize, uint64_t elapsedUs,
                               const Status &status)
{
    const auto config = GetServerLatencyTraceConfig();
    SLOW_LOG_IF_OR_VLOG(
        INFO, config.processSlowerThanUs > 0 && elapsedUs >= config.processSlowerThanUs, 1,
        "[QUERY_AND_GET_PHASE] phase=" << phase << ", objectIndex=" << objectIndex << ", dataSize=" << dataSize
                                       << ", costUs=" << elapsedUs << ", status=" << status.ToString());
}

void DelayReleaseUbBufferIfNeeded(const std::shared_ptr<ShmUnit> &shmUnit, const Status &status)
{
    if (!NeedDelayReleaseShmUnit(status)) {
        return;
    }
    LOG(WARNING) << "[QUERY_AND_GET_DELAY_RELEASE_ADD] id=" << shmUnit->id
        << ", identity=" << shmUnit->GetIdentity() << ", bytes=" << shmUnit->size
        << ", delayMs=" << DEFAULT_SHM_DELAY_RELEASE_MS << ", reason=" << status;
    DelayedReleaseShmManager::Instance().Add(shmUnit, std::chrono::milliseconds(DEFAULT_SHM_DELAY_RELEASE_MS));
}
}  // namespace

WorkerQueryAndGetImpl::WorkerQueryAndGetImpl(std::shared_ptr<WorkerOcServiceGetImpl> getProc,
                                             std::shared_ptr<SharedMemoryRefTable> memoryRefTable,
                                             HostPort localAddress, std::shared_ptr<PeerUbAdmission> ubAdmission)
    : getProc_(std::move(getProc)),
      memoryRefTable_(std::move(memoryRefTable)),
      localAddress_(std::move(localAddress)),
      ubAdmission_(std::move(ubAdmission))
{
}

Status WorkerQueryAndGetImpl::QueryAndGet(
    std::shared_ptr<ServerUnaryWriterReader<QueryAndGetRspPb, QueryAndGetReqPb>> &serverApi)
{
    RequestState state;
    state.startUs = GetSteadyTimeUs();
    state.lastCheckpointUs = state.startUs;
    auto access = AccessRecorder::Object(AccessRecorderKey::DS_POSIX_QUERY_AND_GET);
    INJECT_POINT("worker.QueryAndGet.Begin");
    AddLatencyTickIfEnabled(ShouldCollectLatencyTrace(GetServerLatencyTraceConfig()), LatencyTickKey::WORKER_GET_START);
    Status rc = ReadAndAuthenticate(serverApi, state.request);
    state.stats.preprocessUs = RecordPhase(state);
    if (rc.IsOk()) {
        access.ObjectKeysRef(state.request.object_keys()).TransportType(GetTransportName(state.request));
        rc = ProcessAndDeliver(serverApi, state);
    }
    const uint64_t totalUs = state.lastCheckpointUs - state.startUs;
    if (Trace::Instance().GetLatencyTickCount() > 0) {
        PhaseDurationResult phases;
        MergeDownstreamPhases(phases);
        if (phases.count > 0 || phases.droppedCount() > 0) {
            access.LatencySummary(FormatLatencySummary(phases));
        }
    }
    access.DataSize(state.stats.dataSize).Result(rc).Record();
    LogCompletion(state, rc, totalUs);
    return rc;
}

Status WorkerQueryAndGetImpl::ReadAndAuthenticate(
    const std::shared_ptr<ServerUnaryWriterReader<QueryAndGetRspPb, QueryAndGetReqPb>> &serverApi,
    QueryAndGetReqPb &request) const
{
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(serverApi->Read(request), "Read QueryAndGet request failed");
    return Status::OK();
}

Status WorkerQueryAndGetImpl::ProcessAndDeliver(
    const std::shared_ptr<ServerUnaryWriterReader<QueryAndGetRspPb, QueryAndGetReqPb>> &serverApi,
    RequestState &state)
{
    Raii rollback([this, &state] {
        if (!state.delivered) {
            RollbackShmRefs(state);
        }
    });
    RETURN_IF_NOT_OK(BuildResponse(state));
    CollectStats(state);
    RETURN_IF_NOT_OK(DeliverResponse(serverApi, state));
    state.delivered = true;
    if (state.pendingMemHits > 0) {
        CacheHitInfo::Instance().IncMemHit(state.pendingMemHits);
    }
    if (state.pendingMisses > 0) {
        CacheHitInfo::Instance().IncMissHit(state.pendingMisses);
    }
    return Status::OK();
}

Status WorkerQueryAndGetImpl::DeliverResponse(
    const std::shared_ptr<ServerUnaryWriterReader<QueryAndGetRspPb, QueryAndGetReqPb>> &serverApi,
    RequestState &state) const
{
    auto provider = std::atomic_load(&ubHealthSummaryProvider_);
    if (provider != nullptr) {
        auto summary = (*provider)();
        if (summary != nullptr) {
            state.response.mutable_ub_health_summary()->CopyFrom(*summary);
        }
    }
    Status deliveryRc = serverApi->Write(state.response);
    if (deliveryRc.IsOk()) {
        deliveryRc = serverApi->SendPayload(state.payloads);
    }
    if (deliveryRc.IsOk()) {
        serverApi->SetRequestComplete();
    }
    state.stats.deliveryUs = RecordPhase(state);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(deliveryRc, "Deliver QueryAndGet response failed");
    return Status::OK();
}

Status WorkerQueryAndGetImpl::BuildResponse(RequestState &state)
{
    Status rc = PrepareLocalResponse(state);
    state.stats.localReadUs = RecordPhase(state);
    RETURN_IF_NOT_OK(rc);
    rc = FillMissLocations(state);
    state.stats.metadataUs = RecordPhase(state);
    return rc;
}

Status WorkerQueryAndGetImpl::PrepareLocalResponse(RequestState &state)
{
    RETURN_IF_NOT_OK(ValidateRequest(state.request));
    RETURN_RUNTIME_ERROR_IF_NULL(getProc_);
    InitializeResponse(state);
    return EncodeLocalHits(state);
}

uint64_t WorkerQueryAndGetImpl::RecordPhase(RequestState &state)
{
    const uint64_t nowUs = GetSteadyTimeUs();
    const uint64_t elapsedUs = nowUs - state.lastCheckpointUs;
    state.lastCheckpointUs = nowUs;
    return elapsedUs;
}

void WorkerQueryAndGetImpl::InitializeResponse(RequestState &state) const
{
    state.response.Clear();
    state.payloads.clear();
    state.misses.clear();
    state.addedShmRefs.clear();
    state.tcpPayloadSize = 0;
    state.misses.reserve(state.request.object_keys_size());
    if (state.request.data_request().has_shm()) {
        state.addedShmRefs.reserve(state.request.object_keys_size());
    }
    state.response.mutable_results()->Reserve(state.request.object_keys_size());
    for (int i = 0; i < state.request.object_keys_size(); ++i) {
        state.response.add_results();
    }
}

void WorkerQueryAndGetImpl::RollbackShmRefs(const RequestState &state) const
{
    if (!state.request.data_request().has_shm() || state.addedShmRefs.empty()) {
        return;
    }
    const auto clientId = ClientKey::Intern(state.request.data_request().shm().client_id());
    for (const auto &shmId : state.addedShmRefs) {
        LOG_IF_ERROR(memoryRefTable_->RemoveShmUnit(clientId, shmId),
                     "Rollback undelivered QueryAndGet SHM reference");
    }
}

void WorkerQueryAndGetImpl::CollectStats(RequestState &state) const
{
    for (const auto &result : state.response.results()) {
        if (result.has_data_result()) {
            ++state.stats.inlineHits;
            state.stats.dataSize += result.location().object_size();
        } else {
            ++state.stats.misses;
        }
    }
}

void WorkerQueryAndGetImpl::LogCompletion(const RequestState &state, const Status &rc, uint64_t totalUs) const
{
    const auto &stats = state.stats;
    const auto config = GetServerLatencyTraceConfig();
    const bool traceEnabled = Trace::Instance().GetLatencyTickCount() > 0;
    const auto &phases = Trace::Instance().GetDownstreamPhases();
    auto tokenWait = [&]() -> std::string {
        for (uint16_t i = 0; traceEnabled && i < phases.count; ++i) {
            if (phases.entries[i].phase == LatencySummaryPhase::URMA_WR_TOKEN_WAIT) {
                return std::to_string(phases.entries[i].durationUs);
            }
        }
        return "NA";
    };
    SLOW_LOG_IF_OR_VLOG(
        INFO, config.processSlowerThanUs > 0 && totalUs >= config.processSlowerThanUs, 1,
        FormatString("QueryAndGet done, keyCnt: %d, inlineHit: %zu, miss: %zu, transport: %s, "
                     "preproc: %.3fms, localRead: %.3fms, metadata: %.3fms, delivery: %.3fms, "
                     "total: %.3fms, wrTokenWaitUs: %s, latencyTraceEnabled: %d, phaseDroppedCount: %u, status: %s",
                     state.request.object_keys_size(), stats.inlineHits, stats.misses, GetTransportName(state.request),
                     static_cast<double>(stats.preprocessUs) / MICROSECONDS_PER_MILLISECOND,
                     static_cast<double>(stats.localReadUs) / MICROSECONDS_PER_MILLISECOND,
                     static_cast<double>(stats.metadataUs) / MICROSECONDS_PER_MILLISECOND,
                     static_cast<double>(stats.deliveryUs) / MICROSECONDS_PER_MILLISECOND,
                     static_cast<double>(totalUs) / MICROSECONDS_PER_MILLISECOND, tokenWait(), traceEnabled,
                     phases.phaseDroppedCount, rc.ToString()));
}

const char *WorkerQueryAndGetImpl::GetTransportName(const QueryAndGetReqPb &request) const
{
    if (!request.has_data_request()) {
        return "NONE";
    }
    if (request.data_request().has_shm()) {
        return "SHM";
    }
    if (request.data_request().has_ub()) {
        return "UB";
    }
    if (request.data_request().has_tcp()) {
        return "TCP";
    }
    return "UNKNOWN";
}

Status WorkerQueryAndGetImpl::ValidateRequest(const QueryAndGetReqPb &request) const
{
    CHECK_FAIL_RETURN_STATUS(Validator::IsBatchSizeUnderLimit(request.object_keys_size()), K_INVALID,
                             "QueryAndGet batch size is invalid");
    CHECK_FAIL_RETURN_STATUS(request.object_keys_size() > 0, K_INVALID, "QueryAndGet object keys are empty");
    for (const auto &objectKey : request.object_keys()) {
        CHECK_FAIL_RETURN_STATUS(!objectKey.empty(), K_INVALID, "QueryAndGet object key is empty");
    }
    if (!request.has_data_request()) {
        return Status::OK();
    }
    const auto &dataRequest = request.data_request();
    CHECK_FAIL_RETURN_STATUS(dataRequest.has_tcp() || dataRequest.has_ub() || dataRequest.has_shm(), K_INVALID,
                             "QueryAndGet data transport is not set");
    if (dataRequest.has_shm()) {
        RETURN_RUNTIME_ERROR_IF_NULL(memoryRefTable_);
        CHECK_FAIL_RETURN_STATUS(!dataRequest.shm().client_id().empty(), K_INVALID,
                                 "QueryAndGet SHM client ID is empty");
        const auto clientId = ClientKey::Intern(dataRequest.shm().client_id());
        CHECK_FAIL_RETURN_STATUS(worker::ClientManager::Instance().ClientShmEnabled(clientId), K_NOT_SUPPORTED,
                                 "QueryAndGet SHM session is unavailable");
    }
    if (!dataRequest.has_ub()) {
        return Status::OK();
    }
    const auto &ub = dataRequest.ub();
    CHECK_FAIL_RETURN_STATUS(ub.buffer_size() > 0 && !ub.urma_instance_id().empty(), K_INVALID,
                             "QueryAndGet UB buffer is invalid");
    CHECK_FAIL_RETURN_STATUS(ub.buffer_infos_size() == request.object_keys_size(), K_INVALID,
                             "QueryAndGet UB buffer count does not match object key count");
    CHECK_FAIL_RETURN_STATUS(IsUrmaEnabled(), K_URMA_NEED_CONNECT, "Worker URMA is unavailable");
    const auto &remote = ub.buffer_infos(0);
    HostPort remoteAddress(remote.request_address().host(), remote.request_address().port());
    const bool hasClientId = !remote.client_id().empty();
    const std::string remoteAddressStr = remoteAddress.ToString();
    const std::string connectionId = hasClientId ? remote.client_id() : remoteAddressStr;
    // A handshake registered before the client id was known lives under the peer address; fall back to it so
    // a usable connection is not rejected with K_URMA_NEED_CONNECT. Only materialise that fallback when it
    // can differ from the request key: with no client id the key already is the peer address, so passing it
    // again would build a string that CheckUrmaConnectionStable's `fallbackAddress != hostAddress` guard
    // discards. This is the per-request hot path, so skip the extra allocation.
    const std::string fallbackAddress = hasClientId ? remoteAddressStr : std::string();
    const auto connectionStartUs = GetSteadyTimeUs();
    auto rc = CheckTransportConnectionStable(connectionId, ub.urma_instance_id(), fallbackAddress);
    const auto connectionUs = GetSteadyTimeUs() - connectionStartUs;
    const auto config = GetServerLatencyTraceConfig();
    SLOW_LOG_IF_OR_VLOG(
        INFO, config.processSlowerThanUs > 0 && connectionUs >= config.processSlowerThanUs, 1,
        "[QUERY_AND_GET_PHASE] phase=checkTransportConnection, scope=request, bufferSize="
            << ub.buffer_size() << ", costUs=" << connectionUs << ", status=" << rc.ToString());
    RETURN_IF_NOT_OK(rc);
    return Status::OK();
}

Status WorkerQueryAndGetImpl::EncodeLocalHits(RequestState &state)
{
    const auto &request = state.request;
    uint64_t shmBytes = 0;
    for (int i = 0; i < request.object_keys_size(); ++i) {
        const auto &objectKey = request.object_keys(i);
        if (!request.has_data_request()) {
            state.misses.emplace_back(objectKey);
            continue;
        }
        std::unique_ptr<GetObjEntryParams> params;
        const auto acquireStartUs = GetSteadyTimeUs();
        auto rc = getProc_->TryAcquireLocalObject(objectKey, params);
        LogQueryAndGetObjectPhase("acquireLocalObject", static_cast<size_t>(i),
                                  params == nullptr ? 0 : params->dataSize, GetSteadyTimeUs() - acquireStartUs, rc);
        RETURN_IF_NOT_OK(rc);
        if (params == nullptr) {
            state.misses.emplace_back(objectKey);
            continue;
        }
        const size_t payloadCount = state.payloads.size();
        const uint64_t tcpPayloadSize = state.tcpPayloadSize;
        bool encoded = false;
        const auto encodeStartUs = GetSteadyTimeUs();
        rc = EncodeLocalHit(state, static_cast<size_t>(i), *params, encoded, shmBytes);
        LogQueryAndGetObjectPhase("encodeLocalHitTotal", static_cast<size_t>(i), params->dataSize,
                                  GetSteadyTimeUs() - encodeStartUs, rc);
        if (rc.IsError() || !encoded) {
            state.payloads.resize(payloadCount);
            state.tcpPayloadSize = tcpPayloadSize;
            auto *result = state.response.mutable_results(i);
            result->clear_data_result();
            if (rc.IsError() && !params->isAppend) {
                // An Append primary stays readable in phase two even when its inline encoding failed.
                result->clear_location();
                state.misses.emplace_back(objectKey);
            }
            VLOG_IF(1, rc.IsError()) << "[ObjectKey " << objectKey
                                     << "] QueryAndGet inline data fallback: " << rc.ToString();
        } else {
            // A locally-resident key served inline is a memory hit; encode-failed keys fall to the
            // replica-read phase and are counted there, so one logical Get increments exactly once.
            // Staged until the response is delivered: a mid-request failure (miss metadata query or
            // delivery) must not leave counts for keys the client never received.
            ++state.pendingMemHits;
        }
    }
    if (shmBytes > 0) {
        METRIC_ADD(metrics::KvMetricId::WORKER_TO_CLIENT_GET_SHM_TOTAL_BYTES, shmBytes);
    }
    return Status::OK();
}

Status WorkerQueryAndGetImpl::EncodeLocalHit(RequestState &state, size_t index,
                                             const GetObjEntryParams &params, bool &encoded, uint64_t &shmBytes)
{
    const auto &request = state.request;
    auto &result = *state.response.mutable_results(static_cast<int>(index));
    // A complete local object remains readable in phase two when the inline buffer is too small or the
    // inline encoding fails. The Append primary is needed there in both cases.
    auto *location = result.mutable_location();
    location->set_object_key(request.object_keys(static_cast<int>(index)));
    location->add_object_locations(localAddress_.ToString());
    location->set_object_size(params.dataSize);
    location->set_is_append(params.isAppend);
    INJECT_POINT("worker.QueryAndGet.EncodeLocalHitFailure");
    if (request.data_request().has_tcp()) {
        RETURN_IF_NOT_OK(EncodeTcp(params, *result.mutable_data_result(), state, encoded));
    } else if (request.data_request().has_ub()) {
        RETURN_IF_NOT_OK(EncodeUb(request.data_request().ub(), index, params, result, encoded));
        if (encoded) {
            result.mutable_data_result();
        }
    } else {
        EncodeShm(request.data_request().shm(), index, params, *result.mutable_data_result(), state, shmBytes);
        encoded = true;
    }
    return Status::OK();
}

Status WorkerQueryAndGetImpl::EncodeTcp(const GetObjEntryParams &params, QueryAndGetDataResultPb &result,
                                        RequestState &state, bool &encoded) const
{
    encoded = false;
    if (state.tcpPayloadSize > QUERY_AND_GET_MAX_TCP_PAYLOAD_SIZE
        || params.dataSize > QUERY_AND_GET_MAX_TCP_PAYLOAD_SIZE - state.tcpPayloadSize) {
        return Status::OK();
    }
    const size_t firstIndex = state.payloads.size();
    if (params.isAppend) {
        RpcMessage payload;
        RETURN_IF_NOT_OK(WorkerOcServiceAppendImpl::BuildTcpPayload(params, payload));
        state.payloads.emplace_back(std::move(payload));
    } else {
        ShmGuard shmGuard(params.shmUnit, params.dataSize, params.metaSize);
        if (WorkerOcServiceCrudCommonApi::ShmEnable()) {
            RETURN_IF_NOT_OK(shmGuard.TryRLatch());
        }
        RETURN_IF_NOT_OK(shmGuard.TransferTo(state.payloads, 0, params.dataSize));
    }
    for (size_t i = firstIndex; i < state.payloads.size(); ++i) {
        CHECK_FAIL_RETURN_STATUS(i <= std::numeric_limits<uint32_t>::max(), K_RUNTIME_ERROR,
                                 "QueryAndGet TCP payload index exceeds protocol limits");
        result.add_payload_indexes(static_cast<uint32_t>(i));
    }
    state.tcpPayloadSize += params.dataSize;
    METRIC_ADD(metrics::KvMetricId::WORKER_TO_CLIENT_GET_TCP_TOTAL_BYTES, params.dataSize);
    encoded = true;
    INJECT_POINT_NO_RETURN("worker.QueryAndGet.EncodeTcp");
    return Status::OK();
}

namespace {
Status LatchInlineRead(const GetObjEntryParams &params, size_t index, std::optional<ShmGuard> &guard)
{
    if (params.isAppend || !WorkerOcServiceCrudCommonApi::ShmEnable()) {
        return Status::OK();
    }
    guard.emplace(params.shmUnit, params.dataSize, params.metaSize);
    const auto start = GetSteadyTimeUs();
    auto rc = guard->TryRLatch();
    LogQueryAndGetObjectPhase("shmReadLatch", index, params.dataSize, GetSteadyTimeUs() - start, rc);
    return rc;
}

Status WriteInlineUb(const GetObjEntryParams &params, const UrmaRemoteAddrPb &remote,
                     UrmaWriteFailure &failure, const std::optional<UrmaLateCompletionContext> &lateCompletionContext)
{
    if (params.isAppend) {
        uint64_t bytesWritten = 0;
        return WorkerOcServiceAppendImpl::WriteToUb(params, remote, params.dataSize, bytesWritten, &failure,
                                                   lateCompletionContext);
    }
    const uint64_t base = reinterpret_cast<uint64_t>(params.shmUnit->GetPointer());
    uint64_t segmentAddress = 0;
    uint64_t segmentSize = 0;
    GetSegmentInfoFromShmUnit(params.shmUnit, base, segmentAddress, segmentSize);
    const uint8_t srcChipId = NumaIdToChipId(params.shmUnit->GetNumaId());
    const uint8_t dstChipId = remote.has_chip_id() ? static_cast<uint8_t>(remote.chip_id()) : INVALID_CHIP_ID;
    std::vector<uint64_t> eventKeys;
    return UrmaWritePayload(remote, segmentAddress, segmentSize, base, 0, params.dataSize, params.metaSize,
                            srcChipId, dstChipId, true, eventKeys, nullptr, &failure, lateCompletionContext,
                            params.shmUnit);
}
}  // namespace

Status WorkerQueryAndGetImpl::EncodeUb(const QueryAndGetUbDataReqPb &request, size_t index,
                                       const GetObjEntryParams &params, QueryAndGetResultPb &result,
                                       bool &encoded) const
{
    encoded = false;
    if (params.dataSize > request.buffer_size()) {
        if (params.isAppend) {
            // The client enlarges its receive buffer once, to the reported length, and reads again.
            result.mutable_status()->set_error_code(K_OC_REMOTE_GET_NOT_ENOUGH);
        }
        return Status::OK();
    }
    if (ubAdmission_ != nullptr) {
        RETURN_IF_NOT_OK(ubAdmission_->CheckWriteTarget(localAddress_, UbOperationKind::CLIENT_GET_WRITEBACK));
    }
    const auto &remote = request.buffer_infos(static_cast<int>(index));
    std::optional<ShmGuard> guard;
    RETURN_IF_NOT_OK(LatchInlineRead(params, index, guard));
    UrmaWriteFailure failure;
    auto lateCompletionContext =
        ubAdmission_ == nullptr
            ? std::nullopt
            : ubAdmission_->BuildLateCompletionContext(UbOperationKind::CLIENT_GET_WRITEBACK);
    auto &readBwTracker = scheduling::WorkerReadBandwidthTracker::Instance();
    auto readBwToken = readBwTracker.BeginRead();
    const auto writeStartUs = GetSteadyTimeUs();
    auto rc = WriteInlineUb(params, remote, failure, lateCompletionContext);
    LogQueryAndGetObjectPhase("urmaWritePayloadTotal", index, params.dataSize, GetSteadyTimeUs() - writeStartUs, rc);
    readBwTracker.CompleteRead(readBwToken, params.dataSize, rc.IsOk());
    if (rc.IsError()) {
        const auto &address = remote.request_address();
        const HostPort failedEndpoint(address.host(), address.port());
        const auto failedIdentity = failedEndpoint.Empty() ? "urma_instance_id=" + request.urma_instance_id()
                                                           : failedEndpoint.ToString();
        FillProviderUbFailureDetail(rc, failedIdentity, localAddress_.ToString(), failure.providerStatus,
                                    failure.cqeStatus, *result.mutable_provider_ub_failure_detail());
        ReportLocalUbOperationFailure(ubAdmission_.get(), localAddress_, failedEndpoint,
                                      UbOperationKind::CLIENT_GET_WRITEBACK, rc, failure.providerStatus,
                                      failure.cqeStatus);
        result.mutable_status()->set_error_code(rc.GetCode());
        result.mutable_status()->set_error_msg(rc.GetMsg());
        if (!params.isAppend) {
            // The Append write keeps the block itself when the transport may still read it.
            DelayReleaseUbBufferIfNeeded(params.shmUnit, rc);
        }
        return rc;
    }
    METRIC_ADD(metrics::KvMetricId::WORKER_TO_CLIENT_GET_URMA_TOTAL_BYTES, params.dataSize);
    encoded = true;
    INJECT_POINT_NO_RETURN("worker.QueryAndGet.EncodeUb");
    return Status::OK();
}

void WorkerQueryAndGetImpl::EncodeShm(const QueryAndGetShmDataReqPb &request, size_t index,
                                      const GetObjEntryParams &params, QueryAndGetDataResultPb &result,
                                      RequestState &state, uint64_t &shmBytes) const
{
    const auto clientId = ClientKey::Intern(request.client_id());
    const auto addReferenceStartUs = GetSteadyTimeUs();
    auto shmUnit = params.shmUnit;
    memoryRefTable_->AddShmUnit(clientId, shmUnit,
                                GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTime());
    LogQueryAndGetObjectPhase("addShmReference", index, params.dataSize, GetSteadyTimeUs() - addReferenceStartUs,
                              Status::OK());
    state.addedShmRefs.emplace_back(params.shmUnit->GetId());
    auto *info = result.mutable_shm_info();
    info->set_store_fd(params.shmUnit->GetFd());
    info->set_offset(static_cast<int64_t>(params.shmUnit->GetOffset()));
    info->set_data_size(static_cast<int64_t>(params.dataSize));
    info->set_metadata_size(static_cast<int64_t>(params.metaSize));
    info->set_mmap_size(static_cast<int64_t>(params.shmUnit->GetMmapSize()));
    info->set_shm_id(params.shmUnit->id.ToString());
    info->set_write_mode(static_cast<uint32_t>(params.objectMode.GetWriteMode()));
    info->set_consistency_type(static_cast<uint32_t>(params.objectMode.GetConsistencyType()));
    if (params.isAppend) {
        // The client copies the fragments in publication order from the block of this object.
        info->mutable_append_record()->Add(params.appendRecords.begin(), params.appendRecords.end());
    }
    shmBytes += params.dataSize;
    INJECT_POINT_NO_RETURN("worker.QueryAndGet.EncodeShm");
}

Status WorkerQueryAndGetImpl::FillMissLocations(RequestState &state) const
{
    if (!state.misses.empty()) {
        INJECT_POINT_NO_RETURN("worker.QueryAndGet.QueryMissMetadata");
    }
    std::unordered_map<std::string, QueryAndGetLocationInfoPb> locations;
    RETURN_IF_NOT_OK(getProc_->QueryObjectLocations(state.misses, locations));
    for (int i = 0; i < state.request.object_keys_size(); ++i) {
        auto *result = state.response.mutable_results(i);
        if (result->has_location()) {
            continue;
        }
        const auto &objectKey = state.request.object_keys(i);
        result->mutable_location()->set_object_key(objectKey);
        auto location = locations.find(objectKey);
        const bool noAliveReplica = location == locations.end() || location->second.object_locations_size() == 0;
        if (location != locations.end()) {
            result->mutable_location()->CopyFrom(location->second);
        }
        if (noAliveReplica && state.request.has_data_request()) {
            ++state.pendingMisses;
        }
    }
    return Status::OK();
}

}  // namespace object_cache
}  // namespace datasystem
