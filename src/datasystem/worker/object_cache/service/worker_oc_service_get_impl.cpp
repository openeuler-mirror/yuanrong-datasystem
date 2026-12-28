/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2024. All rights reserved.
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
 * Description: Defines the worker service Get process.
 */
#include "datasystem/common/util/uuid_generator.h"
#include "datasystem/worker/object_cache/service/worker_oc_service_get_impl.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <bthread/condition_variable.h>
#include <bthread/mutex.h>
#include <cstdint>
#include <ctime>
#include <future>
#include <iterator>
#include <list>
#include <memory>
#include <mutex>
#include <string_view>
#include <unordered_set>
#include <tuple>
#include <utility>

#include <nlohmann/json.hpp>

#include "datasystem/common/device/device_helper.h"
#include "datasystem/common/flags/flags.h"
#include "datasystem/common/iam/tenant_auth_manager.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/l2cache/l2_storage.h"
#include "datasystem/common/log/access_recorder.h"
#include "datasystem/common/log/latency_phase.h"
#include "datasystem/common/log/log.h"
#include "datasystem/common/log/trace.h"
#include "datasystem/common/metrics/kv_metrics.h"
#include "datasystem/common/metrics/metrics.h"
#include "datasystem/common/object_cache/provider_ub_failure_detail.h"
#include "datasystem/common/object_cache/ub_health_summary_codec.h"
#include "datasystem/common/parallel/parallel_for.h"
#include "datasystem/common/perf/perf_manager.h"
#include "datasystem/common/string_intern/string_ref.h"
#include "datasystem/object/object_enum.h"
#include "datasystem/common/rdma/fast_transport_manager_wrapper.h"
#include "datasystem/common/rpc/bthread_utils.h"
#include "datasystem/protos/meta_transport.pb.h"
#include "datasystem/common/rdma/rdma_util.h"
#include "datasystem/common/rpc/api_deadline.h"
#include "datasystem/common/rpc/brpc_status_util.h"
#include "datasystem/common/util/format.h"
#include "datasystem/common/flags/common_flags.h"
#include "datasystem/common/util/deadlock_util.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/rpc_diagnostic.h"
#include "datasystem/common/util/rpc_util.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/strings_util.h"
#include "datasystem/common/util/request_context.h"
#include "datasystem/common/util/thread_local.h"
#include "datasystem/common/util/timer.h"
#include "datasystem/common/util/validator.h"
#include "datasystem/protos/master_object.pb.h"
#include "datasystem/protos/object_posix.pb.h"
#include "datasystem/protos/utils.pb.h"
#include "datasystem/utils/status.h"
#include "datasystem/worker/authenticate.h"
#include "datasystem/common/util/meta_route_tool.h"
#include "datasystem/common/shared_memory/delayed_release_shm_manager.h"
#include "datasystem/worker/object_cache/obj_cache_shm_unit.h"
#include "datasystem/worker/object_cache/object_kv.h"
#include "datasystem/worker/object_cache/service/service_execution_policy.h"
#include "datasystem/worker/object_cache/service/worker_oc_service_append_impl.h"
#include "datasystem/worker/object_cache/spill/worker_oc_spill.h"
#include "datasystem/worker/object_cache/worker_request_manager.h"
#include "datasystem/worker/object_cache/worker_worker_oc_api.h"
#include "datasystem/worker/object_cache/worker_worker_oc_gather_layout.h"

#include "datasystem/common/os_transport_pipeline/os_transport_pipeline_worker_api.h"
#include "datasystem/common/shared_memory/allocator.h"
#include "datasystem/common/shared_memory/arena.h"

DS_DECLARE_bool(enable_transport_fallback);
DS_DECLARE_uint32(data_migrate_rate_limit_mb);
DS_DEFINE_bool(enable_l2_cache_fallback, true, "Control whether enable fallback to L2 cache when worker failed.");
using namespace datasystem::worker;
using namespace datasystem::master;
namespace datasystem {
namespace object_cache {

static constexpr int DEBUG_LOG_LEVEL = 2;
static constexpr int32_t GET_LOCATION_ROLLBACK_MAX_RETRY = 3;
static constexpr double EXIST_LOCAL_CHECK_TIMEOUT_US = 50.0;
static constexpr RemoveMetaReqPb::Cause GET_LOCATION_ROLLBACK_CAUSE = RemoveMetaReqPb::ROLLBACK_UNACK;
static const char *const EXIST_REDIRECTS_FIELD = "exist_redirects";
static const char *const EXIST_REDIRECT_ADDRESS_FIELD = "address";
static const char *const EXIST_REDIRECT_KEYS_FIELD = "keys";
static constexpr char URMA_WARMUP_KEY_PREFIX[] = "_urma_";

static constexpr double US_PER_MS = 1000.0;
static constexpr int64_t REMOTE_GET_CLEANUP_HEADROOM_MS = 100;
static constexpr size_t BATCH_QUERY_META_MAX_THREAD_NUM = 16;
static constexpr size_t BATCH_REMOTE_GET_MAX_THREAD_NUM = 16;
static constexpr std::chrono::milliseconds SPILL_READ_ADMISSION_WAIT{ 200 };
static constexpr size_t MAX_PENDING_SPILL_READS_PER_GET = 192;
static constexpr uint64_t MAX_PENDING_SPILL_BYTES_PER_GET = 24 * 1024 * 1024;

namespace {
void CollectRollbackRetryIds(std::vector<std::string> &failedIds, std::vector<std::string> &needMigrateIds,
                             std::vector<std::string> &needWaitIds, std::vector<std::string> &retryIds)
{
    retryIds.clear();
    retryIds.insert(retryIds.end(), std::make_move_iterator(failedIds.begin()),
                    std::make_move_iterator(failedIds.end()));
    retryIds.insert(retryIds.end(), std::make_move_iterator(needMigrateIds.begin()),
                    std::make_move_iterator(needMigrateIds.end()));
    retryIds.insert(retryIds.end(), std::make_move_iterator(needWaitIds.begin()),
                    std::make_move_iterator(needWaitIds.end()));
    failedIds.clear();
    needMigrateIds.clear();
    needWaitIds.clear();
}

Status ValidateRemoteGetResult(bool workerConnected, const Status &status, SafeObjType &entry,
    const std::string &objectKey, const std::string &address)
{
    if (workerConnected && status.GetCode() == K_NOT_FOUND && entry->GetShmUnit() == nullptr) {
        RETURN_STATUS(K_RUNTIME_ERROR,
                      FormatString("Object %s is not available on metadata location %s.", objectKey, address));
    }
    if (status.IsError()) {
        return status;
    }
    if (entry.Get() == nullptr) {
        RETURN_STATUS(K_NOT_FOUND, FormatString("GetFromRemote failed, object(%s) not exist in worker.", objectKey));
    }
    return Status::OK();
}

void CollectFailedRemoteGetVersions(const std::vector<QueryMetaInfoPb> &queryMetas,
                                    const std::unordered_set<std::string> &failedIds,
                                    std::unordered_map<std::string, uint64_t> &failedKeyVersions,
                                    bool onlyUnacked = false)
{
    if (failedIds.empty()) {
        return;
    }
    failedKeyVersions.reserve(failedKeyVersions.size() + std::min(queryMetas.size(), failedIds.size()));
    for (const auto &queryMeta : queryMetas) {
        const auto &meta = queryMeta.meta();
        if (onlyUnacked && (queryMeta.requester_location_acked() || meta.is_append())) {
            continue;
        }
        if (failedIds.count(meta.object_key()) > 0) {
            failedKeyVersions.insert_or_assign(meta.object_key(), meta.version());
        }
    }
}

void CollectRegisteredRemoteGetCleanupIds(
    const std::set<ReadKey> &candidateIds,
    const std::unordered_map<std::string, uint64_t> &failedKeyVersions,
    std::unordered_set<std::string> &cleanupIds)
{
    cleanupIds.reserve(cleanupIds.size() + std::min(candidateIds.size(), failedKeyVersions.size()));
    for (const auto &readKey : candidateIds) {
        if (failedKeyVersions.count(readKey.objectKey) > 0) {
            cleanupIds.emplace(readKey.objectKey);
        }
    }
}

void CollectFinalRemoteGetCleanupIds(const std::unordered_set<std::string> &attemptFailedIds,
                                     const std::set<ReadKey> &needRetryIds,
                                     std::unordered_set<std::string> &cleanupIds)
{
    for (const auto &objectKey : attemptFailedIds) {
        if (needRetryIds.count(ReadKey(objectKey)) == 0) {
            cleanupIds.emplace(objectKey);
        }
    }
}

std::unordered_map<std::string, uint64_t> FilterFinalFailedRemoteGetVersions(
    const std::unordered_set<std::string> &failedIds,
    const std::unordered_map<std::string, uint64_t> &failedKeyVersions)
{
    std::unordered_map<std::string, uint64_t> finalFailedKeyVersions;
    finalFailedKeyVersions.reserve(std::min(failedIds.size(), failedKeyVersions.size()));
    for (const auto &objectKey : failedIds) {
        auto version = failedKeyVersions.find(objectKey);
        if (version != failedKeyVersions.end()) {
            finalFailedKeyVersions.emplace(objectKey, version->second);
        }
    }
    return finalFailedKeyVersions;
}

}  // namespace

Status WorkerOcServiceGetImpl::ForwardedHixlRead::StageLocation(SafeObjType &entry,
                                                                std::shared_ptr<HixlReadLocationPb> location)
{
    auto *object = SafeObjType::GetDerived<ObjCacheShmUnit>(entry);
    CHECK_FAIL_RETURN_STATUS(reader && object && location, K_INVALID,
                             "HIXL source requires a binary object and reader");
    CHECK_FAIL_RETURN_STATUS(!stagedEntry_ && !object->GetHixlLocationInfo(), K_RUNTIME_ERROR,
                             "A HIXL source is already staged for this read");
    object->SetHixlLocationInfo(std::move(location));
    stagedEntry_ = &entry;
    return Status::OK();
}

WorkerOcServiceGetImpl::ForwardedHixlRead::~ForwardedHixlRead()
{
    if (stagedEntry_) {
        if (auto *object = SafeObjType::GetDerived<ObjCacheShmUnit>(*stagedEntry_)) {
            object->SetHixlLocationInfo(nullptr);
        }
    }
}

const std::unordered_set<StatusCode> &WorkerOcServiceGetImpl::GetRemoteGetRetryCodes(bool fastTransportEnabled)
{
    static const std::unordered_set<StatusCode> fastTransportRetryCodes{
        StatusCode::K_TRY_AGAIN, StatusCode::K_URMA_CONNECT_FAILED
    };
    static const std::unordered_set<StatusCode> rpcPayloadRetryCodes{
        StatusCode::K_TRY_AGAIN, StatusCode::K_RPC_CANCELLED, StatusCode::K_RPC_DEADLINE_EXCEEDED,
        StatusCode::K_RPC_UNAVAILABLE, StatusCode::K_URMA_CONNECT_FAILED, StatusCode::K_URMA_WAIT_TIMEOUT
    };
    return fastTransportEnabled ? fastTransportRetryCodes : rpcPayloadRetryCodes;
}

std::string BuildExistRedirectExtra(const google::protobuf::RepeatedPtrField<RedirectMetaInfo> &infos)
{
    nlohmann::json redirects = nlohmann::json::array();
    std::unordered_set<std::string> seen;
    std::string addressExtra;
    for (const auto &info : infos) {
        const auto &address = info.redirect_meta_address();
        if (address.empty()) {
            continue;
        }
        if (seen.emplace(address).second) {
            if (!addressExtra.empty()) {
                addressExtra.append(",");
            }
            addressExtra.append(address);
        }
        if (info.change_meta_ids().empty()) {
            continue;
        }
        nlohmann::json keys = nlohmann::json::array();
        for (const auto &key : info.change_meta_ids()) {
            keys.emplace_back(key);
        }
        redirects.emplace_back(nlohmann::json{
            { EXIST_REDIRECT_ADDRESS_FIELD, address },
            { EXIST_REDIRECT_KEYS_FIELD, std::move(keys) },
        });
    }
    if (redirects.empty()) {
        return addressExtra;
    }
    return nlohmann::json{ { EXIST_REDIRECTS_FIELD, std::move(redirects) } }.dump();
}

WorkerOcServiceGetImpl::WorkerOcServiceGetImpl(WorkerOcServiceCrudParam &initParam,
                                               std::shared_ptr<ThreadPool> memCpyThreadPool,
                                               std::shared_ptr<ThreadPool> threadPool,
                                               std::shared_ptr<const worker::RequestAuthenticator> requestAuthenticator,
                                               HostPort localAddress,
                                               std::shared_ptr<MigrateDataRateController> rateController,
                                               std::shared_ptr<PeerUbAdmission> ubAdmission)
    : WorkerOcServiceCrudCommonApi(initParam),
      memCpyThreadPool_(std::move(memCpyThreadPool)),
      threadPool_(std::move(threadPool)),
      requestAuthenticator_(std::move(requestAuthenticator)),
      localAddress_(std::move(localAddress)),
      rateController_(std::move(rateController)),
      ubAdmission_(std::move(ubAdmission))
{
    workerBatchQueryMetaThreadPool_ =
        std::make_unique<ThreadPool>(1, BATCH_QUERY_META_MAX_THREAD_NUM, "BatchQueryMeta");
    workerBatchRemoteGetThreadPool_ =
        std::make_unique<ThreadPool>(1, BATCH_REMOTE_GET_MAX_THREAD_NUM, "BatchRemoteGet");
}

WorkerOcServiceGetImpl::~WorkerOcServiceGetImpl()
{
    workerBatchRemoteGetThreadPool_ = nullptr;
    if (asyncUpdateLocationManager_) {
        asyncUpdateLocationManager_->Stop();
        asyncUpdateLocationManager_ = nullptr;
    }
}

Status WorkerOcServiceGetImpl::Get(std::shared_ptr<ServerUnaryWriterReader<GetRspPb, GetReqPb>> &serverApi)
{
    PerfPoint point(PerfKey::WORKER_GET_OBJECT);
    ScopedRequestContext ctx;
    Timer timer;
    const bool traceEnabled = ShouldCollectLatencyTrace(GetServerLatencyTraceConfig());
    if (traceEnabled) {
        Trace::Instance().AddLatencyTick(LatencyTickKey::WORKER_GET_START);
    }
    auto healthProvider = std::atomic_load(&ubHealthSummaryProvider_);
    auto request =
        std::make_shared<GetRequest>(AccessRecorderKey::DS_POSIX_GET, localAddress_, ubAdmission_,
                                     healthProvider == nullptr ? UbHealthSummaryProvider{} : *healthProvider);
    INJECT_POINT("WorkerOCServiceImpl.Get.Retry",
                 [&serverApi]() { return serverApi->SendStatus(Status(K_TRY_AGAIN, "test get retry")); });
    GetReqPb req;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(serverApi->Read(req), "serverApi read request failed");
    auto clientId = ClientKey::Intern(req.client_id());
    auto inflightGauge =
        metrics::GetGauge(static_cast<uint16_t>(metrics::KvMetricId::WORKER_INFLIGHT_REMOTE_GET_REQUEST));
    VLOG(1) << FormatString("[Get] Receive, clientId: %s, serverApiReadCost: %.3fms, inflightRemoteGet: %d", clientId,
                            timer.ElapsedMilliSecond(), inflightGauge.Get());
    std::string tenantId;
    CHECK_FAIL_RETURN_STATUS(!req.routed_hixl_read() || req.has_physical_device_id(), K_INVALID,
                             "Routed HIXL Get requires a physical device");
    auto auth = req.routed_hixl_read()
                    ? worker::AuthenticateRequest(requestAuthenticator_, req, req.tenant_id(), tenantId)
                    : worker::Authenticate(requestAuthenticator_, req, tenantId);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(auth, "Authenticate failed.");

    int64_t subTimeout = req.sub_timeout();
    int64_t remainingUs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs();
    auto dispatchTime = std::chrono::steady_clock::now();
    INJECT_POINT("WorkerOCServiceImpl.Get.Timeout", [&remainingUs](int64_t changedRemainingUs) {
        remainingUs = changedRemainingUs;
        return Status::OK();
    });
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        remainingUs > 0, K_RPC_DEADLINE_EXCEEDED,
        FormatString("RPC deadline exceeded before dispatch, remaining %ld us.", remainingUs));
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(Validator::IsInNonNegativeInt32(subTimeout), K_RUNTIME_ERROR,
                                         "SubTimeout is out of range.");

    PerfPoint p(PerfKey::WORKER_GET_REQUEST_INIT);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(request->Init(tenantId, req, memoryRefTable_, serverApi, threadPool_, clientId),
                                     "GetRequest Init failed");
    p.Record();

    if (serverApi->EnableMsgQ()) {
        const std::chrono::steady_clock::time_point submitToPool = std::chrono::steady_clock::now();
        auto traceContext = Trace::Instance().GetContext();
        auto cost = GetWorkerTimeCost();
        threadPool_->Execute([=]() mutable {
            ScopedRequestContext ctx;
            GetWorkerTimeCost() = cost;
            TraceGuard traceGuard = Trace::Instance().SetTraceContext(traceContext);
            const std::chrono::steady_clock::time_point poolThreadStart = std::chrono::steady_clock::now();
            {
                const uint64_t qUs = static_cast<uint64_t>(
                    std::chrono::duration_cast<std::chrono::microseconds>(poolThreadStart - submitToPool).count());
                metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::WORKER_GET_THREADPOOL_QUEUE_LATENCY))
                    .Observe(qUs);
            }
            auto initRc = InitTimeoutsFromDispatch(remainingUs, dispatchTime);
            if (initRc.IsError()) {
                LOG(ERROR) << initRc.GetMsg();
                LOG_IF_ERROR(serverApi->SendStatus(initRc), "Send status failed");
            } else {
                int64_t currentRemainingUs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs();
                VLOG(1) << FormatString("[Get] Receive, clientId: %s, objects: %s, threadPool: %s, remainingUs: %ld",
                                        clientId, VectorToString(request->GetRawObjectKeys()),
                                        threadPool_->GetStatistics(), currentRemainingUs);
                // subTimeout is the client's subscribe budget; the actual wait is capped by
                // std::min(subTimeout, remainingTimeMs) in ProcessGetObjectRequest.
                auto newSubTimeout = subTimeout > 0 ? subTimeout : 0;
                const std::chrono::steady_clock::time_point processStart = std::chrono::steady_clock::now();
                LOG_IF_ERROR(ProcessGetObjectRequest(newSubTimeout, request), "Process Get failed");
                {
                    const uint64_t execUs = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                                                                      std::chrono::steady_clock::now() - processStart)
                                                                      .count());
                    const uint64_t e2EUs = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                                                                     std::chrono::steady_clock::now() - submitToPool)
                                                                     .count());
                    metrics::GetHistogram(
                        static_cast<uint16_t>(metrics::KvMetricId::WORKER_GET_THREADPOOL_EXEC_LATENCY))
                        .Observe(execUs);
                    metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::WORKER_PROCESS_GET_LATENCY))
                        .Observe(e2EUs);
                }
                auto getElapsedMs = timer.ElapsedMilliSecond();
                GetWorkerTimeCost().Append("ProcessGetObjectRequest", getElapsedMs);
                auto inflightGaugeGet =
                    metrics::GetGauge(static_cast<uint16_t>(metrics::KvMetricId::WORKER_INFLIGHT_REMOTE_GET_REQUEST));
                auto config = GetServerLatencyTraceConfig();
                SLOW_LOG_IF_OR_VLOG(
                    INFO,
                    (config.processSlowerThanUs > 0
                        && static_cast<uint64_t>(getElapsedMs * US_PER_MS) >= config.processSlowerThanUs)
                        || FLAGS_enable_perf_trace_log,
                    1,
                    FormatString("[Get] Done, clientId: %s, objects: %zu, transferPath: %s, totalCost: %.3fms, "
                                 "inflightRemoteGet: %d %s",
                                 clientId, request->GetRawObjectKeys().size(),
                                 IsUrmaEnabled() ? "UB" : (IsUcpEnabled() ? "RDMA" : "TCP"), getElapsedMs,
                                 inflightGauge.Get(), GetWorkerTimeCost().GetInfo()));
            }
        });
    } else {
        int64_t currentRemainingUs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs();
        if (currentRemainingUs <= 0) {
            LOG(ERROR) << "RPC deadline exceeded, remaining " << currentRemainingUs << " us";
            return Status(K_RPC_DEADLINE_EXCEEDED,
                          FormatString("RPC deadline exceeded, remaining %ld us.", currentRemainingUs));
        }
        // subTimeout is the client's subscribe budget; the actual wait is capped by
        // std::min(subTimeout, remainingTimeMs) in ProcessGetObjectRequest.
        auto adjustedSubTimeout = subTimeout > 0 ? subTimeout : 0;
        {
            const std::chrono::steady_clock::time_point t0 = std::chrono::steady_clock::now();
            LOG_IF_ERROR(ProcessGetObjectRequest(adjustedSubTimeout, request), "Process Get failed");
            {
                const uint64_t e2EUs = static_cast<uint64_t>(
                    std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - t0)
                        .count());
                metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::WORKER_GET_THREADPOOL_EXEC_LATENCY))
                    .Observe(e2EUs);
                metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::WORKER_PROCESS_GET_LATENCY))
                    .Observe(e2EUs);
            }
        }
        auto getElapsedMs = timer.ElapsedMilliSecond();
        GetWorkerTimeCost().Append("ProcessGetObjectRequest", getElapsedMs);
        auto inflightGaugeGet =
            metrics::GetGauge(static_cast<uint16_t>(metrics::KvMetricId::WORKER_INFLIGHT_REMOTE_GET_REQUEST));
        auto config = GetServerLatencyTraceConfig();
        SLOW_LOG_IF_OR_VLOG(
            INFO,
            (config.processSlowerThanUs > 0
                && static_cast<uint64_t>(getElapsedMs * US_PER_MS) >= config.processSlowerThanUs)
                || FLAGS_enable_perf_trace_log,
            1,
            FormatString("[Get] Done, clientId: %s, objects: %zu, transferPath: %s, totalCost: %.3fms, "
                         "inflightRemoteGet: %d %s",
                         clientId, request->GetRawObjectKeys().size(),
                         IsUrmaEnabled() ? "UB" : (IsUcpEnabled() ? "RDMA" : "TCP"), getElapsedMs, inflightGauge.Get(),
                         GetWorkerTimeCost().GetInfo()));
    }
    return Status::OK();
}

Status WorkerOcServiceGetImpl::GetObjectFromAnywhere(const ReadKey &readKey, const master::QueryMetaInfoPb &queryMeta,
                                                     std::vector<RpcMessage> &payloads)
{
    const auto readers = workerRequestManager_.GetWaitersForPerReaderFetch(readKey.objectKey);
    if (readers.empty()) {
        return FetchPublishedObject(readKey, queryMeta, payloads, nullptr);
    }
    Status lastError;
    for (const auto &request : readers) {
        Status rc = FetchPublishedObject(readKey, queryMeta, payloads, request);
        if (rc.IsOk() && !request->AlreadyReturn() && request->GetNotReadyCount() == 0) {
            rc = request->ReturnToClient();
        }
        if (rc.IsError()) {
            lastError = std::move(rc);
        }
    }
    return lastError;
}

Status WorkerOcServiceGetImpl::ReplaceGetEntry(const ObjectMetaPb &meta, SafeObjType &entry)
{
    if (entry.Get() == nullptr || !entry->IsSpilled()) {
        return SetObjectEntryAccordingToMeta(meta, GetMetadataSize(), entry);
    }
    CHECK_FAIL_RETURN_STATUS(entry.IsWLockedByCurrentThread(), K_TRY_AGAIN, "Spill replacement requires the write lock");
    SafeObjType replacement;
    RETURN_IF_NOT_OK(SetObjectEntryAccordingToMeta(meta, GetMetadataSize(), replacement));
    RETURN_IF_NOT_OK(WorkerOcSpill::Instance()->RetireForReplacement(meta.object_key(), entry->GetCreateTime()));
    entry.SetRealObject(replacement.Detach());
    return Status::OK();
}

Status WorkerOcServiceGetImpl::FetchPublishedObject(const ReadKey &readKey, const master::QueryMetaInfoPb &queryMeta,
                                                    std::vector<RpcMessage> &payloads,
                                                    const std::shared_ptr<GetRequest> &request)
{
    const auto &meta = queryMeta.meta();
    const auto &address = queryMeta.address();
    const auto &objectKey = meta.object_key();
    VLOG(1) << "Get object from remote, object meta is: " << LogHelper::IgnoreSensitive(meta) << ", addr: " << address;
    INJECT_POINT("worker.GetObjectFromRemote.AfterAttach");

    // Check whether object is already created by other client.
    std::shared_ptr<SafeObjType> entry;
    bool isInsert;
    RETURN_IF_NOT_OK(objectTable_->ReserveGetAndLock(objectKey, entry, isInsert));
    INJECT_POINT("worker.GetObjectFromAnywhere");
    Raii unlock([&entry]() { entry->WUnlock(); });

    if (request && !request->NeedsObject(objectKey)) {
        if (isInsert) {
            (void)objectTable_->Erase(objectKey, *entry);
        }
        return Status::OK();
    }
    if ((entry->Get() != nullptr) && entry->Get()->IsBinary() && !entry->Get()->stateInfo.IsCacheInvalid()
        && (entry->Get()->IsShmUnitExistsAndComplete() || entry->Get()->IsSpilled())) {
        // If a local publish or remote get finished between QueryMeta and ReserveGetAndLock,
        // we will get a valid object here.
        ReadObjectKV objectKV(readKey, *entry);
        if ((*entry)->GetShmUnit() == nullptr && (*entry)->IsSpilled()) {
            LOG(INFO) << FormatString("[ObjectKey %s] Exist on disk", objectKey);
            RETURN_IF_NOT_OK(LoadSpilledObjectToMemory(objectKV, evictionManager_));
        } else {
            const auto &shmUnit = (*entry)->GetShmUnit();
            if (!evictionManager_->TryOnCacheHitWithoutSize(objectKey)) {
                evictionManager_->OnCacheHit(objectKey, shmUnit == nullptr ? 0 : shmUnit->GetMigratableSize());
            }
        }
        return UpdateRequestForSuccess(objectKV, request);
    }

    Status status = ReplaceGetEntry(meta, *entry);
    if (status.IsOk()) {
        ReadObjectKV objectKV(readKey, *entry);
        status = queryMeta.payload_indexs_size() == 0
                     ? GetObjectFromRemoteOnLock(meta, request, address, queryMeta.single_copy(), objectKV)
                     : GetObjectFromQueryMetaResultOnLock(request, queryMeta, payloads, objectKV);
        if (status.IsError()) {
            (void)RemoveLocation(objectKey, meta.version());
        }
    }
    if (status.IsError()) {
        if (isInsert) {
            (void)objectTable_->Erase(objectKey, *entry);
        } else {
            CleanupGetFailureOnLock(entry);
        }
    }
    return status;
}

Status WorkerOcServiceGetImpl::GetDataFromL2CacheForPrimaryCopy(const std::string &objectKey, uint64_t version,
                                                                std::shared_ptr<SafeObjType> &safeEntry)
{
    std::vector<std::string> objectKeys{ objectKey };
    QueryMetadataFromMasterResult result;
    std::vector<master::QueryMetaInfoPb> &queryMetas = result.queryMetas;
    LOG_IF_ERROR(QueryMetadataFromMaster(objectKeys, 0, result), "");
    if (!queryMetas.empty()) {
        const auto &queryMeta = queryMetas.front();
        const auto &meta = queryMeta.meta();
        // An Append object is neither spilled nor written to the L2 cache.
        CHECK_FAIL_RETURN_STATUS(!meta.is_append(), K_NOT_SUPPORTED, "Append objects require an Append read");
        const auto &address = queryMeta.address();
        ObjectKV objectKV(objectKey, *safeEntry);
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(ReplaceGetEntry(meta, *safeEntry),
                                         FormatString("[ObjectKey %s] Set object entry failed", objectKey.c_str()));
        if (meta.primary_address() == localAddress_.ToString()) {
            VLOG(1) << FormatString("[ObjectKey %s] primary copy get data from L2 cache, meta is:%s", objectKey,
                                    LogHelper::IgnoreSensitive(meta));
            Status rc;
            Timer endToEndTimer;
            auto config = GetServerLatencyTraceConfig();
            const bool traceEnabled = ShouldCollectLatencyTrace(config);
            TryGetFromL2CacheWhenNotFoundInWorker(meta, address, true, objectKV, rc, traceEnabled);
            LOG(INFO) << FormatString("object(%s) get from l2 finish, size:%zu, use %f millisecond.", objectKey,
                                      (*safeEntry)->GetDataSize(), endToEndTimer.ElapsedMilliSecond());
            if (rc.IsError() || (*safeEntry)->GetShmUnit() == nullptr) {
                SetEmptyObjectEntry(objectKey, *safeEntry);
                (void)RemoveLocation(objectKey, version);
                return Status(StatusCode::K_NOT_FOUND, "Object not found");
            }
            return rc;
        }
        SetEmptyObjectEntry(objectKey, *safeEntry);
    }
    (void)RemoveLocation(objectKey, version);
    return Status(StatusCode::K_NOT_FOUND, "Object not found");
}

Status WorkerOcServiceGetImpl::ProcessGetObjectRequest(int64_t subTimeout, std::shared_ptr<GetRequest> &request)
{
    int64_t remainingUs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs();
    if (remainingUs <= 0) {
        return Status(K_RPC_DEADLINE_EXCEEDED,
                      FormatString("Get deadline exceeded before "
                                  "ProcessGetObjectRequest, "
                                  "remaining %ld us.", remainingUs));
    }
    PerfPoint all(PerfKey::WORKER_PROCESS_GET_OBJECT);
    auto config = GetServerLatencyTraceConfig();
    INJECT_POINT("worker.Get.asyncGetStart", [](int timeout) {
        GetRequestContext()->reqTimeoutDuration.Init(timeout);
        return Status::OK();
    });
    INJECT_POINT("worker.Get.delay");
    PerfPoint point(PerfKey::WORKER_PROCESS_GET_FROM_LOCAL);
    // Try get from local.
    std::set<ReadKey> remoteObjectKeys;
    INJECT_POINT_NO_RETURN("worker.Get.spillQdSnapshot", [] {
        const auto s = WorkerOcSpill::Instance()->GetAsyncRuntimeSnapshot().ioEngine;
        LOG(INFO) << "SpillGetQdSnapshot read_ops=" << s.readOps << " write_ops=" << s.writeOps
                  << " area_ns=" << s.inflightAreaNs << " observed_ns=" << s.inflightObservedNs
                  << " full_ns=" << s.qdFullNs << " read_errors=" << s.readErrors
                  << " read_cqe_bytes=" << s.readCqeBytes << " process_cpu_ticks=" << std::clock()
                  << " clocks_per_second=" << CLOCKS_PER_SEC;
    });
    Timer localProcessingTimer;
    Status localRc = TryGetObjectFromLocal(request, remoteObjectKeys);
    INJECT_POINT_NO_RETURN("worker.Get.spillQdSnapshot", [] {
        const auto s = WorkerOcSpill::Instance()->GetAsyncRuntimeSnapshot().ioEngine;
        LOG(INFO) << "SpillGetQdSnapshot read_ops=" << s.readOps << " write_ops=" << s.writeOps
                  << " area_ns=" << s.inflightAreaNs << " observed_ns=" << s.inflightObservedNs
                  << " full_ns=" << s.qdFullNs << " read_errors=" << s.readErrors
                  << " read_cqe_bytes=" << s.readCqeBytes << " process_cpu_ticks=" << std::clock()
                  << " clocks_per_second=" << CLOCKS_PER_SEC;
    });
    const auto localProcessingUs = static_cast<uint64_t>(localProcessingTimer.ElapsedMicroSecond());
    SLOW_LOG_IF_OR_VLOG(INFO, config.processSlowerThanUs > 0 && localProcessingUs >= config.processSlowerThanUs, 1,
                        FormatString("[Get] Local processing done, clientId: %s, objects: %zu, remoteObjects: %zu, "
                                     "costUs: %zu, rc: %s",
                                     request->GetClientId(), request->GetRawObjectKeys().size(),
                                     remoteObjectKeys.size(), localProcessingUs, localRc.ToString()));
    RETURN_IF_NOT_OK(localRc);
    RETURN_OK_IF_TRUE(request->AlreadyReturn());

    // Register request for subscribe
    if (subTimeout > 0) {
        point.RecordAndReset(PerfKey::WORKER_PROCESS_GET_FOR_REGISTER);
        request->Register(&workerRequestManager_);
    }

    point.RecordAndReset(PerfKey::WORKER_PROCESS_GET_FROM_REMOTE);
    // Try get from remote worker or L2 cache.
    RETURN_IF_NOT_OK(TryGetObjectFromRemote(subTimeout, request, std::move(remoteObjectKeys)));
    RETURN_OK_IF_TRUE(request->AlreadyReturn());
    int64_t remainingTimeMs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTime();
    if (request->GetNotReadyCount() == 0 || subTimeout == 0 || remainingTimeMs <= 0) {
        point.RecordAndReset(PerfKey::WORKER_PROCESS_GET_RETURN);
        return request->ReturnToClient();
    }

    point.RecordAndReset(PerfKey::WORKER_PROCESS_GET_ADD_TIMER);
    auto timer = std::make_unique<TimerQueue::TimerImpl>();
    auto rpcDeadline = GetRequestContext()->reqTimeoutDuration;
    auto traceContext = Trace::Instance().GetContext();
    auto weakThis = weak_from_this();
    // For exclusive connections: inform parent that an async child is deployed
    request->GetServerApi()->SetRequestInProgress();
    RETURN_IF_NOT_OK(TimerQueue::GetInstance()->AddTimer(
        std::min<int64_t>(subTimeout, remainingTimeMs),
        [weakThis, subTimeout, request, traceContext, remainingTimeMs, rpcDeadline]() {
            ScopedRequestContext context(ScopedRequestContext::IsolatedTask{});
            GetRequestContext()->reqTimeoutDuration = rpcDeadline;
            TraceGuard traceGuard = Trace::Instance().SetTraceContext(traceContext);
            LOG(ERROR) << "The get request times out, the sub timeout: " << subTimeout
                       << ", remainingTimeMs: " << remainingTimeMs << ", clientId: " << request->GetClientId()
                       << ", satisfied num: " << request->GetReadyCount()
                       << ", waiting num: " << request->GetNotReadyCount();
            auto impl = weakThis.lock();
            if (impl == nullptr) {
                return;
            }
            LOG_IF_ERROR(request->ReturnToClient(), "ReturnToClient failed");
        },
        *timer));

    request->SetTimer(std::move(timer));
    point.Record();
    return Status::OK();
}

static Status CheckAndResetStatus(const Status &status, std::set<StatusCode> &bypassCode)
{
    // If the error is RPC error, return them directly, other error would be covered up as RUNTIME_ERROR.
    return (bypassCode.count(status.GetCode()) > 0 || status.GetCode() == K_TRY_AGAIN || IsRetryableRpcError(status)
            || IsNonRetryableRpcError(status))
               ? status
               : Status(K_RUNTIME_ERROR, status.GetMsg());
}

struct WorkerOcServiceGetImpl::PendingLocalSpillRead {
    PendingLocalSpillRead(const std::string &objectKey, GetObjInfo &objectInfo)
        : key(objectKey, objectInfo.offsetInfo), info(objectInfo)
    {
    }
    ~PendingLocalSpillRead()
    {
        if (entry == nullptr) {
            return;
        }
        if (read.allocatedShmUnit != nullptr) {
            read.allocatedShmUnit->SetHardFreeMemory();
            LOG_IF_ERROR((*entry)->FreeResources(), "Rollback unfinished local spill read");
        } else if (read.needsRead) {
            (*entry)->stateInfo.SetIncompleted(true);
            if (submitted) {
                // A late read still writes to its pinned destination. A new Get must allocate another unit.
                LOG_IF_ERROR((*entry)->FreeResources(), "Detach in-flight spill read destination");
            }
        }
        entry->WUnlock();
    }
    PendingLocalSpillRead(const PendingLocalSpillRead &) = delete;
    PendingLocalSpillRead &operator=(const PendingLocalSpillRead &) = delete;

    LocalSpillReadResult Prepare(const std::shared_ptr<WorkerOcEvictionManager> &manager)
    {
        ReadObjectKV object(key, *entry);
        WorkerOcEvictionManager::SpillReadReservation reservation(*manager);
        if ((*entry)->GetShmUnit() == nullptr
            && !reservation.TryAcquire((*entry)->GetDataSize() + (*entry)->GetMetadataSize())) {
            return LocalSpillReadResult::ADMISSION_PRESSURE;
        }
        auto rc = PrepareSpilledObjectRead(object, manager, read, false);
        if (rc.GetCode() == K_OUT_OF_MEMORY) {
            return memory::IsExtentUnavailableOom(rc) ? LocalSpillReadResult::EXTENT_UNAVAILABLE
                                                      : LocalSpillReadResult::ALLOCATION_FAILED;
        }
        return rc.IsOk() && read.needsRead ? LocalSpillReadResult::READY : LocalSpillReadResult::DEFERRED;
    }

    using List = std::list<std::unique_ptr<PendingLocalSpillRead>>;
    List::iterator position;
    ReadKey key;
    GetObjInfo &info;
    std::shared_ptr<SafeObjType> entry;
    PreparedSpillRead read;
    bool submitted = false;
    uint64_t memoryBytes = 0;
};

static bool FitsSpillReadWindow(uint64_t pendingBytes, uint64_t nextBytes)
{
    // A record larger than the window can make progress only as the sole outstanding read.
    if (pendingBytes == 0) {
        return true;
    }
    constexpr uint64_t limit = MAX_PENDING_SPILL_BYTES_PER_GET;
    return pendingBytes < limit && nextBytes <= limit - pendingBytes;
}

static bool NeedsLocalSpillRead(SafeObjType &entry)
{
    return entry.Get() != nullptr && !entry->IsAppend() && entry->IsBinary() && entry->IsPublished()
           && !entry->stateInfo.IsCacheInvalid() && entry->IsSpilled() && !entry->IsShmUnitExistsAndComplete();
}

WorkerOcServiceGetImpl::LocalSpillReadResult WorkerOcServiceGetImpl::TryPrepareLocalGet(
    const std::string &key, GetObjInfo &info, std::unique_ptr<PendingLocalSpillRead> &pending, uint64_t pendingBytes,
    uint64_t &allocationBytes, bool admitted)
{
    std::shared_ptr<SafeObjType> entry;
    INJECT_POINT_NO_RETURN("worker.SpillReadBatch.lookup");
    const auto lookup = objectTable_->Get(key, entry);
    if (lookup.GetCode() == K_NOT_FOUND) {
        return LocalSpillReadResult::MISS;
    }
    if (lookup.IsError() || entry->TryRLock().IsError()) {
        return LocalSpillReadResult::DEFERRED;
    }
    {
        Raii unlock([&entry] { entry->RUnlock(); });
        if (entry->Get() == nullptr || (*entry)->IsAppend()) {
            return LocalSpillReadResult::DEFERRED;
        }
        if ((*entry)->IsBinary() && (*entry)->IsPublished()
            && !(*entry)->stateInfo.IsCacheInvalid() && (*entry)->IsShmUnitExistsAndComplete()) {
            ReadKey readKey(key, info.offsetInfo);
            ReadObjectKV object(readKey, *entry);
            if (object.CheckReadOffset().IsError()) {
                return LocalSpillReadResult::DEFERRED;
            }
            info.params = GetObjEntryParams::Create(key, *entry);
            return LocalSpillReadResult::READY;
        }
    }
    auto read = std::make_unique<PendingLocalSpillRead>(key, info);
    if (entry->TryWLock().IsError()) {
        return LocalSpillReadResult::DEFERRED;
    }
    read->entry = entry;
    if (!NeedsLocalSpillRead(*entry)) {
        return LocalSpillReadResult::DEFERRED;
    }
    if (!admitted) {
        return LocalSpillReadResult::NEEDS_ADMISSION;
    }
    read->memoryBytes = (*entry)->GetDataSize() + (*entry)->GetMetadataSize();
    if (!FitsSpillReadWindow(pendingBytes, read->memoryBytes)) {
        return LocalSpillReadResult::WINDOW_FULL;
    }
    allocationBytes = read->memoryBytes;
    auto result = read->Prepare(evictionManager_);
    if (result != LocalSpillReadResult::READY) {
        return result;
    }
    pending = std::move(read);
    return LocalSpillReadResult::READY;
}

static bool SkipLocalSpillRetry(const Status &rc, const std::string &key, uint64_t version)
{
    return rc.GetCode() == K_OUT_OF_MEMORY
           || (rc.GetCode() == K_IO_ERROR && WorkerOcSpill::Instance()->IsCorrupt(key, version));
}

void WorkerOcServiceGetImpl::FinishLocalSpillRead(PendingLocalSpillRead &pending, Status rc,
                                                  std::set<ReadKey> &remoteObjectKeys)
{
    ReadObjectKV object(pending.key, *pending.entry);
    rc = FinishSpilledObjectRead(object, evictionManager_, pending.read, rc);
    if (rc.IsOk()) {
        CacheHitInfo::Instance().IncDiskHit(1);
        pending.info.params = GetObjEntryParams::Create(pending.key.objectKey, *pending.entry);
    } else if (rc.GetCode() == K_RPC_DEADLINE_EXCEEDED) {
        pending.info.rc = rc;
    } else {
        if (SkipLocalSpillRetry(rc, pending.key.objectKey, (*pending.entry)->GetCreateTime())) {
            pending.key.spillFailure = { (*pending.entry)->GetCreateTime(), rc.GetCode() };
        }
        remoteObjectKeys.emplace(pending.key);
    }
    pending.entry->WUnlock();
    pending.entry.reset();
}

Status WorkerOcServiceGetImpl::ProcessLocalGetObject(const std::shared_ptr<GetRequest> &request,
                                                     const std::string &objectKey, GetObjInfo &objectInfo,
                                                     std::set<ReadKey> &remoteObjectKeys,
                                                     std::vector<EvictionTouch> &needEvictKeys,
                                                     LocalSpillReadBatch *batch)
{
    Status status;
    if (objectInfo.isRollBack) {
        objectInfo.rc = Status(K_NOT_FOUND, FormatString("ObjectKey %s in rollback", objectKey));
    } else {
        ReadKey readKey(objectKey, objectInfo.offsetInfo);
        status = PreProcessGetObject(readKey, objectInfo, remoteObjectKeys, !request->RequiresPerReaderFetch(),
                                     request.get(), batch);
        if (status.IsError()) {
            objectInfo.rc = status;
            LOG(ERROR) << "PreProcessGetObject failed:" << status.GetMsg();
        }
        if (batch == nullptr && objectInfo.params != nullptr) {
            needEvictKeys.emplace_back(objectKey, objectInfo.params->version);
            // submit local pipeline rh2d step2
            if (remoteObjectKeys.find(readKey) == remoteObjectKeys.end()) {
                RETURN_IF_NOT_OK(OsXprtPipln::TriggerLocalPipelineRH2D(
                    request->GetH2DChunkManager(), objectKey, objectInfo.params->shmUnit,
                    readKey.readOffset + objectInfo.params->metaSize, objectInfo.params->dataSize));
            }
        }
    }
    return status;
}

struct WorkerOcServiceGetImpl::LocalSpillReadBatch {
    WorkerOcServiceGetImpl &owner;
    const std::shared_ptr<GetRequest> &request;
    std::set<ReadKey> &remoteObjectKeys;
    std::vector<EvictionTouch> memoryHits;
    std::vector<EvictionTouch> needEvictKeys;
    struct Completions {
        using Result = std::pair<PendingLocalSpillRead *, Status>;
        bthread::Mutex mutex;
        bthread::ConditionVariable changed;
        std::array<Result, MAX_PENDING_SPILL_READS_PER_GET> ready;
        size_t head = 0;
        size_t size = 0;

        void Push(PendingLocalSpillRead *read, Status rc)
        {
            {
                std::lock_guard<bthread::Mutex> lock(mutex);
                ready[(head + size) % ready.size()] = { read, std::move(rc) };
                ++size;
            }
            changed.notify_one();
        }

        Result Pop(bool wait)
        {
            std::unique_lock<bthread::Mutex> lock(mutex);
            while (size == 0 && wait) {
                INJECT_POINT_NO_RETURN("worker.SpillReadBatch.beforeCompletionWait");
                const auto remainingUs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs();
                if (remainingUs <= 0 || changed.wait_for(lock, remainingUs) == ETIMEDOUT) {
                    return {};
                }
            }
            if (size == 0) {
                return {};
            }
            auto result = std::move(ready[head]);
            head = (head + 1) % ready.size();
            --size;
            return result;
        }
    };
    std::shared_ptr<Completions> completions;
    PendingLocalSpillRead::List pendingReads;
    using DeferredRead = std::pair<const std::string *, GetObjInfo *>;
    std::vector<DeferredRead> deferredReads;
    std::vector<DeferredRead> discardedHits;
    std::vector<DeferredRead> capacityRetries;
    size_t reservedSlots = 0;
    uint64_t pendingBytes = 0;
    uint64_t allocationBytes = 0;
    std::chrono::steady_clock::time_point pressureDeadline{};
    Status lastRc;
    bool expired = false;

    LocalSpillReadBatch(WorkerOcServiceGetImpl &impl, const std::shared_ptr<GetRequest> &req,
                       std::set<ReadKey> &remoteKeys)
        : owner(impl), request(req), remoteObjectKeys(remoteKeys)
    {
    }
    ~LocalSpillReadBatch()
    {
        ReleaseSlots();
    }
    void ReleaseSlots();
    void DeferMemoryHits();
    bool Admit(size_t count);
    Status AdmitFallback(const ReadKey &key, std::shared_ptr<SafeObjType> &entry);
    void Expire();
    bool CheckDeadline();
    void Start(std::unique_ptr<PendingLocalSpillRead> read);
    bool FinishOne(bool wait = true);
    static bool IsMemoryPressure(LocalSpillReadResult result)
    {
        return result == LocalSpillReadResult::ADMISSION_PRESSURE || result == LocalSpillReadResult::ALLOCATION_FAILED
               || result == LocalSpillReadResult::EXTENT_UNAVAILABLE;
    }
    LocalSpillReadResult RetryAfterPressure(const std::string &key, GetObjInfo &info,
                                           std::unique_ptr<PendingLocalSpillRead> &read, LocalSpillReadResult result);
    void Process(const std::string &key, GetObjInfo &info);
    void DrainPending();
    void Drain();
};

void WorkerOcServiceGetImpl::WakeNextSpillBatchLocked()
{
    if (!spillBatchWaiters_.empty()) {
        auto *head = spillBatchWaiters_.head()->value();
        if (activeSpillSlots_ <= head->maxActiveSlots) {
            head->changed.notify_one();
        }
    }
}

void WorkerOcServiceGetImpl::LocalSpillReadBatch::ReleaseSlots()
{
    if (reservedSlots == 0) {
        return;
    }
    std::lock_guard<bthread::Mutex> lock(owner.spillBatchMutex_);
    owner.activeSpillSlots_ -= reservedSlots;
    reservedSlots = 0;
    owner.WakeNextSpillBatchLocked();
}

void WorkerOcServiceGetImpl::LocalSpillReadBatch::DeferMemoryHits()
{
    // Only provisional memory hits are replayable. Completed disk and remote reads are already committed.
    auto &objects = request->GetObjects();
    for (const auto &hit : memoryHits) {
        auto it = objects.find(hit.first);
        if (it != objects.end()) {
            it->second.params.reset();
            discardedHits.emplace_back(&it->first, &it->second);
        }
    }
    memoryHits.clear();
}

bool WorkerOcServiceGetImpl::LocalSpillReadBatch::Admit(size_t count)
{
    // Reserve one request window before allocating its first refill. Waiting with partially
    // filled batches can pin all available shared memory before any request can finish.
    const size_t capacity = WorkerOcSpill::Instance()->GetAsyncRequestCapacity();
    const size_t slots = std::min({ capacity, MAX_PENDING_SPILL_READS_PER_GET, count });
    std::unique_lock<bthread::Mutex> lock(owner.spillBatchMutex_);
    auto &waiters = owner.spillBatchWaiters_;
    if (!waiters.empty() || owner.activeSpillSlots_ > capacity - slots) {
        if (!memoryHits.empty()) {
            lock.unlock();
            DeferMemoryHits();
            lock.lock();
        }
        // Waiters live on the calling bthread's stack. Unlink under the same mutex on timeout
        // and success, and pass admission to the next eligible batch without waking the whole queue.
        SpillBatchWaiter waiter(capacity - slots);
        waiters.Append(&waiter);
        while (waiters.head() != &waiter || owner.activeSpillSlots_ > waiter.maxActiveSlots) {
            const auto remainingUs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs();
            if (remainingUs <= 0 || waiter.changed.wait_for(lock, remainingUs) == ETIMEDOUT) {
                waiter.RemoveFromList();
                owner.WakeNextSpillBatchLocked();
                return false;
            }
        }
        waiter.RemoveFromList();
    }
    reservedSlots = slots;
    owner.activeSpillSlots_ += slots;
    owner.WakeNextSpillBatchLocked();
    return true;
}

// A timed bthread rwlock wait can leave reader accounting behind on timeout.
// Retry without registering a waiter so the same object remains lockable after the deadline.
template <typename TryLock>
static Status LockSpillObject(TimeoutDuration &budget, TryLock tryLock)
{
    using Clock = std::chrono::steady_clock;
    using Micros = std::chrono::microseconds;
    const auto start = Clock::now();
    const auto deadline = start + Micros(budget.CalcRealRemainingTimeUs());
    constexpr Micros maxDelay{ 1000 };
    Micros delay{ 50 };
    while (Clock::now() < deadline) {
        auto rc = tryLock();
        if (rc.GetCode() != K_TRY_AGAIN) {
            return rc;
        }
        SleepCurrentFor(std::min(delay, std::chrono::duration_cast<Micros>(deadline - Clock::now())));
        delay = std::min(maxDelay, delay + delay);
    }
    return Status(K_RPC_DEADLINE_EXCEEDED, "Get deadline exceeded waiting for spill object lock");
}

Status WorkerOcServiceGetImpl::LocalSpillReadBatch::AdmitFallback(const ReadKey &key,
                                                                 std::shared_ptr<SafeObjType> &entry)
{
    // Enter and return with the object write locked on success. Never wait for a slot under that lock,
    // or keep a slot while blocking on a concurrent refill of the same key.
    while (NeedsLocalSpillRead(*entry)) {
        entry->WUnlock();
        entry.reset();
        if (!Admit(1)) {
            Expire();
            return lastRc;
        }
        if (!CheckDeadline()) {
            return lastRc;
        }
        RETURN_IF_NOT_OK(owner.objectTable_->Get(key.objectKey, entry));
        if (entry->TryWLock(true).IsOk()) {
            if (!NeedsLocalSpillRead(*entry)) {
                ReleaseSlots();
            }
            return Status::OK();
        }
        ReleaseSlots();
        RETURN_IF_NOT_OK(LockSpillObject(GetRequestContext()->reqTimeoutDuration,
                                         [&entry] { return entry->TryWLock(true); }));
    }
    return Status::OK();
}

void WorkerOcServiceGetImpl::LocalSpillReadBatch::Expire()
{
    expired = true;
    completions.reset();
    pendingReads.clear();
    remoteObjectKeys.clear();
    lastRc = Status(K_RPC_DEADLINE_EXCEEDED, "Get deadline exceeded during local spill read");
    for (auto &object : request->GetObjects()) {
        if (!object.second.params && object.second.rc.IsOk()) {
            object.second.rc = lastRc;
        }
    }
}

bool WorkerOcServiceGetImpl::LocalSpillReadBatch::CheckDeadline()
{
    if (!expired && GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs() <= 0) {
        Expire();
    }
    return !expired;
}

void WorkerOcServiceGetImpl::LocalSpillReadBatch::Start(std::unique_ptr<PendingLocalSpillRead> read)
{
    if (!CheckDeadline()) {
        return;
    }
    if (!completions) {
        completions = std::make_shared<Completions>();
    }
    auto iter = pendingReads.insert(pendingReads.end(), std::move(read));
    auto *item = iter->get();
    item->position = iter;
    auto &dst = item->read;
    item->submitted = true;
    WorkerOcSpill::Instance()->GetAsync(
        item->key.objectKey, dst.buffer, dst.size, dst.offset,
        [queue = std::weak_ptr<Completions>(completions), item, destination = (*item->entry)->GetShmUnit()](Status rc) {
            if (auto ready = queue.lock()) {
                ready->Push(item, std::move(rc));
            }
        });
    pendingBytes += item->memoryBytes;
    for (size_t remaining = pendingReads.size(); remaining > 0; --remaining) {
        if (!FinishOne(false)) {
            break;
        }
    }
}

bool WorkerOcServiceGetImpl::LocalSpillReadBatch::FinishOne(bool wait)
{
    if (wait && !CheckDeadline()) {
        return false;
    }
    auto [item, status] = completions->Pop(wait);
    if (item == nullptr) {
        if (wait) {
            Expire();
        }
        return false;
    }
    auto completed = std::move(*item->position);
    pendingReads.erase(item->position);
    auto &read = *completed;
    read.submitted = false;
    pendingBytes -= read.memoryBytes;
    if (status.GetCode() == K_NOT_SUPPORTED || status.GetCode() == K_TRY_AGAIN) {
        auto &queue = status.GetCode() == K_TRY_AGAIN ? capacityRetries : deferredReads;
        queue.emplace_back(&read.key.objectKey, &read.info);
        return true;
    }
    owner.FinishLocalSpillRead(read, std::move(status), remoteObjectKeys);
    // Pipeline reads bypass this batch. OnRefill already recorded the hit under the object lock;
    // a second asynchronous touch can reinsert the key after its shared memory has been evicted.
    if (read.info.rc.IsError()) {
        lastRc = read.info.rc;
    }
    return true;
}

WorkerOcServiceGetImpl::LocalSpillReadResult WorkerOcServiceGetImpl::LocalSpillReadBatch::RetryAfterPressure(
    const std::string &key, GetObjInfo &info, std::unique_ptr<PendingLocalSpillRead> &read, LocalSpillReadResult result)
{
    using Clock = std::chrono::steady_clock;
    if (pressureDeadline == Clock::time_point{}) {
        pressureDeadline = Clock::now() + SPILL_READ_ADMISSION_WAIT;
    }
    // Eviction can need any object lock held by this batch, including IOs that have already completed.
    while (!pendingReads.empty()) {
        FinishOne();
    }
    bool evictionStarted = false;
    while (IsMemoryPressure(result)) {
        const auto remainingUs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs();
        if (remainingUs <= 0) {
            info.rc = Status(K_RPC_DEADLINE_EXCEEDED, "Get deadline exceeded during spill read admission");
            return LocalSpillReadResult::READY;
        }
        const auto waitBudget = std::chrono::duration_cast<std::chrono::microseconds>(pressureDeadline - Clock::now());
        if (waitBudget.count() <= 0 || (result == LocalSpillReadResult::ADMISSION_PRESSURE
                                        && allocationBytes > memory::Allocator::Instance()->GetMemoryHighWater())) {
            break;
        }
        if (result == LocalSpillReadResult::EXTENT_UNAVAILABLE) {
            owner.evictionManager_->Evict(allocationBytes, true);
            break;
        }
        if (!evictionStarted) {
            owner.evictionManager_->Evict(allocationBytes);
            evictionStarted = true;
        }
        constexpr std::chrono::microseconds retryInterval{ 5000 };
        INJECT_POINT_NO_RETURN("worker.SpillReadAdmission.beforeWait");
        SleepCurrentFor(std::min({ waitBudget, retryInterval, std::chrono::microseconds(remainingUs) }));
        if (GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs() > 0 && Clock::now() < pressureDeadline) {
            result = owner.TryPrepareLocalGet(key, info, read, pendingBytes, allocationBytes, true);
        }
    }
    return result;
}

void WorkerOcServiceGetImpl::LocalSpillReadBatch::Process(const std::string &key, GetObjInfo &info)
{
    if (!CheckDeadline() || (pendingReads.size() >= MAX_PENDING_SPILL_READS_PER_GET && !FinishOne())) {
        return;
    }
    std::unique_ptr<PendingLocalSpillRead> read;
    auto result = LocalSpillReadResult::DEFERRED;
    if (!info.isRollBack) {
        result = owner.TryPrepareLocalGet(key, info, read, pendingBytes, allocationBytes, reservedSlots != 0);
        if (result == LocalSpillReadResult::NEEDS_ADMISSION) {
            if (!Admit(request->GetObjects().size())) {
                Expire();
                return;
            }
            if (!CheckDeadline()) {
                return;
            }
            result = owner.TryPrepareLocalGet(key, info, read, pendingBytes, allocationBytes, true);
        }
        while (result == LocalSpillReadResult::WINDOW_FULL) {
            if (!FinishOne() || !CheckDeadline()) {
                return;
            }
            result = owner.TryPrepareLocalGet(key, info, read, pendingBytes, allocationBytes, true);
        }
    }
    if (IsMemoryPressure(result)) {
        result = RetryAfterPressure(key, info, read, result);
        if (!CheckDeadline()) {
            return;
        }
    }
    if (result == LocalSpillReadResult::MISS) {
        remoteObjectKeys.emplace(key, info.offsetInfo);
        return;
    }
    if (result != LocalSpillReadResult::READY) {
        deferredReads.emplace_back(&key, &info);
        return;
    }
    if (read != nullptr) {
        Start(std::move(read));
        return;
    }
    if (info.params != nullptr) {
        memoryHits.emplace_back(key, info.params->version);
    }
    if (info.rc.IsError()) {
        lastRc = info.rc;
    }
}

void WorkerOcServiceGetImpl::LocalSpillReadBatch::DrainPending()
{
    while (!pendingReads.empty() || !capacityRetries.empty()) {
        const bool hadPending = !pendingReads.empty();
        while (!pendingReads.empty()) {
            FinishOne();
        }
        if (!CheckDeadline() || capacityRetries.empty()) {
            return;
        }
        if (!hadPending) {
            // Only other requests can free capacity now. Yield without any batch-owned object lock.
            constexpr int64_t capacityRetryUs = 500;
            const auto remaining = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs();
            SleepCurrentFor(std::chrono::microseconds(std::min<int64_t>(remaining, capacityRetryUs)));
        }
        auto retry = capacityRetries.back();
        capacityRetries.pop_back();
        Process(*retry.first, *retry.second);
    }
}

void WorkerOcServiceGetImpl::LocalSpillReadBatch::Drain()
{
    DrainPending();
    ReleaseSlots();
    // Finish deferred reads first so multiple contended refills do not repeatedly replay the same hot keys.
    std::reverse(deferredReads.begin(), deferredReads.end());
    while (CheckDeadline() && (!deferredReads.empty() || !discardedHits.empty())) {
        if (deferredReads.empty()) {
            deferredReads.swap(discardedHits);
        }
        const auto [key, info] = deferredReads.back();
        deferredReads.pop_back();
        auto rc = owner.ProcessLocalGetObject(request, *key, *info, remoteObjectKeys, needEvictKeys, this);
        ReleaseSlots();
        lastRc = rc.IsError() ? rc : lastRc;
    }
    if (!memoryHits.empty()) {
        CacheHitInfo::Instance().IncMemHit(memoryHits.size());
        if (needEvictKeys.empty()) {
            needEvictKeys.swap(memoryHits);
        } else {
            needEvictKeys.insert(needEvictKeys.end(), std::make_move_iterator(memoryHits.begin()),
                                 std::make_move_iterator(memoryHits.end()));
        }
    }
}

Status WorkerOcServiceGetImpl::TryGetObjectFromLocal(std::shared_ptr<GetRequest> &request,
                                                     std::set<ReadKey> &remoteObjectKeys)
{
    PerfPoint point(PerfKey::WORKER_PROCESS_GET_FROM_LOCAL_BATCH);
    Status lastRc;
    std::vector<EvictionTouch> touches;
    if (request->GetObjects().size() > 1 && !request->RequiresPerReaderFetch()
        && !OsXprtPipln::IsPiplnH2DRequest(request->GetH2DChunkManager())
        && WorkerOcSpill::Instance()->HasAsyncReadBackend()) {
        LocalSpillReadBatch batch(*this, request, remoteObjectKeys);
        for (auto &[objectKey, objectInfo] : request->GetObjects()) {
            batch.Process(objectKey, objectInfo);
            if (!batch.capacityRetries.empty()) {
                batch.DrainPending();
            }
            if (batch.expired) {
                break;
            }
        }
        batch.Drain();
        lastRc = std::move(batch.lastRc);
        touches = std::move(batch.needEvictKeys);
    } else {
        for (auto &[objectKey, objectInfo] : request->GetObjects()) {
            auto rc = ProcessLocalGetObject(request, objectKey, objectInfo, remoteObjectKeys, touches);
            if (rc.IsError()) {
                lastRc = std::move(rc);
            }
        }
    }
    if (lastRc.IsError()) {
        static std::set<StatusCode> bypassCode{ K_OUT_OF_MEMORY, K_OUT_OF_RANGE, K_NOT_SUPPORTED };
        lastRc = CheckAndResetStatus(lastRc, bypassCode);
    }
    SubmitAsyncAddEvictTask(std::move(touches));
    point.RecordAndReset(PerfKey::WORKER_PROCESS_GET_FROM_LOCAL_UPDATE_REQ);
    return request->UpdateAfterLocalGet(std::move(lastRc), remoteObjectKeys.size());
}

void WorkerOcServiceGetImpl::SubmitAsyncAddEvictTask(std::vector<EvictionTouch> objects, bool isRefill)
{
    if (objects.empty()) {
        return;
    }
    PerfPoint point(PerfKey::ASYNC_EVICT_TASK_ADD);
    static const size_t isAsyncThreshold = 64;
    if (objects.size() > isAsyncThreshold) {
        auto traceContext = Trace::Instance().GetContext();
        threadPool_->Execute([objects = std::move(objects), traceContext, isRefill, this]() {
            TraceGuard traceGuard = Trace::Instance().SetTraceContext(traceContext);
            for (const auto &touch : objects) {
                ApplyEvictionTouch(touch, isRefill);
            }
        });
    } else {
        for (const auto &touch : objects) {
            ApplyEvictionTouch(touch, isRefill);
        }
    }
}

void WorkerOcServiceGetImpl::ApplyEvictionTouch(const EvictionTouch &touch, bool isRefill)
{
    const auto &[objectKey, expectedVersion] = touch;
    const bool appliedClock = isRefill ? evictionManager_->TryOnRefillWithoutSize(objectKey)
                                       : evictionManager_->TryOnCacheHitWithoutSize(objectKey);
    if (appliedClock) {
        return;
    }

    std::shared_ptr<SafeObjType> entry;
    if (objectTable_->Get(objectKey, entry).IsError() || entry == nullptr || entry->TryRLock(true).IsError()) {
        return;
    }
    Raii unlock([&entry]() { entry->RUnlock(); });
    const auto *object = entry->Get();
    if (object == nullptr || object->GetCreateTime() != expectedVersion) {
        return;
    }
    const auto &shmUnit = object->GetShmUnit();
    const uint64_t migratableSize = shmUnit == nullptr ? 0 : shmUnit->GetMigratableSize();
    if (isRefill) {
        evictionManager_->OnRefill(objectKey, migratableSize);
    } else {
        evictionManager_->OnCacheHit(objectKey, migratableSize);
    }
}

void WorkerOcServiceGetImpl::MarkRemoteGetFailure(GetRequest *request, const std::string &key, const Status &status)
{
    if (request == nullptr || status.GetCode() == K_OUT_OF_MEMORY) {
        return;
    }
    // K_NOT_FOUND_IN_L2CACHE: metadata exists but the payload is absent from L2 storage.
    // K_OUT_OF_RANGE: offset exceeds the object size.
    static std::set<StatusCode> bypassCodeRemoteGet{ K_OUT_OF_RANGE, K_IO_ERROR, K_URMA_ERROR,
                                                     K_URMA_DATA_WORKER_UNAVAILABLE, K_URMA_WORKER_UNAVAILABLE };
    auto rc = status.GetCode() == K_NOT_FOUND_IN_L2CACHE
                  ? Status(K_NOT_FOUND, "Cannot get object from worker and l2 cache")
                  : CheckAndResetStatus(status, bypassCodeRemoteGet);
    LOG_IF_ERROR(request->MarkFailed(key, rc), "MarkFailed failed");
}

Status WorkerOcServiceGetImpl::TryGetObjectFromRemote(int64_t subTimeout, std::shared_ptr<GetRequest> &request,
                                                      std::set<ReadKey> remoteObjectKeys)
{
    RETURN_OK_IF_TRUE(remoteObjectKeys.empty());
    auto needRemoteGetIds = std::move(remoteObjectKeys);
    PerfPoint pointRemote(PerfKey::WORKER_PROCESS_GET_OBJECT_REMOTE);
    std::unordered_set<std::string> cleanupIds;
    std::unordered_map<std::string, uint64_t> failedKeyVersions;
    static constexpr int64_t retryDelaysMs[] = { 0, 1, 2, 4, 5 };
    size_t backoffStep = 0;
    Status status;

    do {
        std::set<ReadKey> needRetryIds;
        std::unordered_set<std::string> tmpFailedIds;
        status = ProcessObjectsNotExistInLocal(needRemoteGetIds, subTimeout, tmpFailedIds, needRetryIds,
                                               failedKeyVersions, request);
        CollectFinalRemoteGetCleanupIds(tmpFailedIds, needRetryIds, cleanupIds);
        int64_t remainTimeMs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTime();
        INJECT_POINT_NO_RETURN("TryGetObjectFromRemote.NoRetry", [&remainTimeMs] { remainTimeMs = 0; });
        if (needRetryIds.size() < needRemoteGetIds.size()) {
            backoffStep = 0;
        } else if (status.GetCode() != K_OUT_OF_MEMORY && remainTimeMs > REMOTE_GET_CLEANUP_HEADROOM_MS) {
            // Let invalidations acquire the object locks released by this attempt before retrying the same keys.
            const int64_t delayMs = retryDelaysMs[backoffStep];
            backoffStep = std::min(backoffStep + 1, std::size(retryDelaysMs) - 1);
            if (delayMs > 0) {
                const int64_t budgetMs = remainTimeMs - REMOTE_GET_CLEANUP_HEADROOM_MS;
                INJECT_POINT_NO_RETURN("TryGetObjectFromRemote.BeforeBackoff");
                SleepCurrentFor(std::chrono::milliseconds(std::min(delayMs, budgetMs)));
                remainTimeMs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTime();
            }
        }
        // If we meets OOM, never try get again because there is no space for us to save the objects.
        if (status.GetCode() == K_OUT_OF_MEMORY || remainTimeMs <= REMOTE_GET_CLEANUP_HEADROOM_MS) {
            // Budget exhausted while some keys are still pending retry (remote persistently
            // returned K_WORKER_PULL_OBJECT_NOT_FOUND). Mark them K_NOT_FOUND so the client
            // gets a fast, correct result instead of waiting for the subscribe timer to fire
            // and racing the client-side RPC deadline (which surfaces as K_RPC_UNAVAILABLE).
            // Done here (not at the not-found site) because the parallel path shares lastRc
            // across futures; setting it there could overwrite a parallel OOM lastRc. This
            // runs after f.wait(), so needRetryIds is final and there is no concurrent access.
            // Guarded by !K_OUT_OF_MEMORY so the OOM branch below stays authoritative, and by
            // !needRetryIds.empty() so other transient errors (which set lastRc directly and
            // leave needRetryIds empty) follow the existing status propagation path.
            if (status.GetCode() != K_OUT_OF_MEMORY && !needRetryIds.empty()) {
                Status notFoundRc(K_NOT_FOUND, "Object not found after retry from remote worker");
                std::for_each(needRetryIds.begin(), needRetryIds.end(), [&](const ReadKey &key) {
                    const auto failed = failedKeyVersions.find(key.objectKey);
                    if (failed != failedKeyVersions.end() && HasSpillIoError(key, failed->second)) {
                        MarkRemoteGetFailure(request.get(), key.objectKey, Status(K_IO_ERROR, "Spill retry exhausted"));
                        return;
                    }
                    LOG_IF_ERROR(request->MarkFailed(key.objectKey, notFoundRc), "MarkFailed failed");
                });
            }
            CollectRegisteredRemoteGetCleanupIds(needRetryIds, failedKeyVersions, cleanupIds);
            break;
        }
        needRemoteGetIds.swap(needRetryIds);
        subTimeout = remainTimeMs >= subTimeout ? subTimeout : remainTimeMs > 0 ? subTimeout - remainTimeMs : 0;
    } while (!needRemoteGetIds.empty());
    if (!cleanupIds.empty()) {
        DeleteFailedRemoteGetMetas(cleanupIds, failedKeyVersions);
    }

    pointRemote.Record();
    if (status.GetCode() == K_OUT_OF_MEMORY) {
        LOG(INFO) << "TryGetObjectFromRemote failed, detail: " << status.ToString();
        return request->ReturnToClient(status);
    }

    return Status::OK();
}

void WorkerOcServiceGetImpl::DeleteFailedRemoteGetMetas(
    const std::unordered_set<std::string> &cleanupIds,
    const std::unordered_map<std::string, uint64_t> &failedKeyVersions)
{
    if (cleanupIds.empty() || failedKeyVersions.empty()) {
        return;
    }
    DeleteObjectsMetaUnacked(FilterFinalFailedRemoteGetVersions(cleanupIds, failedKeyVersions));
}

void WorkerOcServiceGetImpl::DeleteObjectsMetaUnacked(
    const std::unordered_map<std::string, uint64_t> &deleteKeyVersions)
{
    if (deleteKeyVersions.empty()) {
        return;
    }
    LOG(INFO) << "delete unacked object meta, size: " << deleteKeyVersions.size();
    int32_t retry = 0;
    std::vector<std::string> objKeys;
    std::vector<std::string> failedIds;
    std::vector<std::string> needMigrateIds;
    std::vector<std::string> needWaitIds;
    std::vector<std::string> noUseNeedL2DataIds;
    objKeys.reserve(deleteKeyVersions.size());
    for (const auto &kv : deleteKeyVersions) {
        objKeys.emplace_back(kv.first);
    }
    while (!objKeys.empty() && retry < GET_LOCATION_ROLLBACK_MAX_RETRY) {
        if (GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTime() <= 0) {
            LOG(WARNING) << "Stop retry delete unacked object meta due to exhausted timeout, remaining size: "
                         << objKeys.size();
            break;
        }
        if (objKeys.size() == 1) {
            auto status =
                RemoveLocation(objKeys.front(), deleteKeyVersions.at(objKeys.front()), GET_LOCATION_ROLLBACK_CAUSE);
            if (status.IsOk()) {
                objKeys.clear();
                break;
            }
            if (IsRollbackUnackCompatibilityStatus(GET_LOCATION_ROLLBACK_CAUSE, status)) {
                LogUnsupportedRollbackUnack(objKeys.size());
                objKeys.clear();
                break;
            }
            retry++;
            continue;
        }
        GroupAndRemoveMeta(objKeys, GET_LOCATION_ROLLBACK_CAUSE, localAddress_.ToString(), deleteKeyVersions,
                           failedIds, needMigrateIds, needWaitIds, noUseNeedL2DataIds);
        if (!failedIds.empty() || !needMigrateIds.empty() || !needWaitIds.empty()) {
            CollectRollbackRetryIds(failedIds, needMigrateIds, needWaitIds, objKeys);
        } else {
            objKeys.clear();
        }
        retry++;
    }
    if (!objKeys.empty()) {
        LOG(WARNING) << "When delete unacked locations, failed to remove meta, objKeys are " << VectorToString(objKeys);
    }
}

Status WorkerOcServiceGetImpl::PreProcessGetObject(const ReadKey &readKey, GetObjInfo &info,
                                                   std::set<ReadKey> &remoteObjectKeys, bool allowPrimaryRefill,
                                                   const GetRequest *request, LocalSpillReadBatch *batch)
{
    INJECT_POINT("worker.PreProcessGetObject.begin");
    // use RLock instead of WLock try get from memory.
    bool objIsValidInMem = true;
    auto preSize = remoteObjectKeys.size();
    auto *deadline = batch == nullptr ? nullptr : &GetRequestContext()->reqTimeoutDuration;
    auto memGetRes = RLockGetObjectFromMem(readKey, info, remoteObjectKeys, objIsValidInMem, false, request, deadline);
    INJECT_POINT("set.objectIsInvalidInmem", [&objIsValidInMem]() {
        objIsValidInMem = false;
        return Status::OK();
    });
    if (objIsValidInMem) {
        RETURN_IF_NOT_OK(memGetRes);
        if (batch != nullptr && info.params != nullptr) {
            batch->memoryHits.emplace_back(readKey.objectKey, info.params->version);
        } else if (remoteObjectKeys.size() == preSize) {
            CacheHitInfo::Instance().IncMemHit(1);
        }
        return Status::OK();
    }
    std::shared_ptr<SafeObjType> entry;
    auto rc = objectTable_->Get(readKey.objectKey, entry);
    if (rc.IsOk()) {
        INJECT_POINT("worker.PreProcessGetObject.afterTableGetBeforeWLock");
        INJECT_POINT("local.get.sleep");
        rc = deadline == nullptr ? entry->WLock(true)
                                 : LockSpillObject(*deadline, [&entry] { return entry->TryWLock(true); });
        if (rc.IsOk() && batch != nullptr) {
            rc = batch->AdmitFallback(readKey, entry);
        }
    }
    RETURN_IF_NOT_OK_EXCEPT(rc, K_NOT_FOUND);
    if (rc.GetCode() == K_NOT_FOUND) {
        (void)remoteObjectKeys.emplace(readKey);
        return Status::OK();
    }
    Raii unlock([&entry]() { entry->WUnlock(); });
    if (entry->Get() != nullptr) {
        INJECT_POINT("worker.PreProcessGetObject.afterWLockBeforeReadObjectKV");
    }
    if (entry->Get() == nullptr || (*entry)->IsAppend()) {
        (void)remoteObjectKeys.emplace(readKey);
        return Status::OK();
    }
    ReadObjectKV objectKV(readKey, *entry);
    INJECT_POINT("set.objectIsInComplete", [&entry]() {
        entry->Get()->stateInfo.SetIncompleted(true);
        return Status::OK();
    });
    CHECK_FAIL_RETURN_STATUS((*entry)->IsBinary(), K_INVALID, "Not a Shm Unit");
    if ((*entry)->IsPublished()) {
        if (!(*entry)->stateInfo.IsCacheInvalid()) {
            RETURN_IF_NOT_OK_PRINT_ERROR_MSG(objectKV.CheckReadOffset(), "Read offset verify failed");
            // case 1: object exist in local node, and it is the latest version.
            if (batch != nullptr && (*entry)->IsShmUnitExistsAndComplete()) {
                info.params = GetObjEntryParams::Create(readKey.objectKey, *entry);
                batch->memoryHits.emplace_back(readKey.objectKey, info.params->version);
                return Status::OK();
            }
            auto res = KeepObjectDataInMemory(objectKV, batch == nullptr);
            if (res.GetCode() == K_RPC_DEADLINE_EXCEEDED) {
                return res;
            }
            if (res.IsError()) {
                // object not found from disk or l2 cache, try get from remote.
                auto miss = readKey;
                if ((*entry)->IsSpilled()
                    && SkipLocalSpillRetry(res, readKey.objectKey, (*entry)->GetCreateTime())) {
                    miss.spillFailure = { (*entry)->GetCreateTime(), res.GetCode() };
                }
                remoteObjectKeys.emplace(miss);
                return Status::OK();
            }
            VLOG(1) << FormatString("[ObjectKey %s] already load to memory", readKey);
        } else {
            // case 2: object exist in local node, but it is the expired version.
            // A direct reader needs a fresh source range, not a refill of this expired local copy.
            if (!allowPrimaryRefill) {
                remoteObjectKeys.emplace(readKey);
                return Status::OK();
            }
            Status status = TryGetObjectsFromPrimaryWorker((*entry)->GetAddress(), (*entry)->GetDataSize(), objectKV,
                                                           remoteObjectKeys);
            if (status.IsError()) {
                return Status::OK();
            }
        }
        info.params = GetObjEntryParams::Create(readKey.objectKey, *entry);
        if (batch != nullptr) {
            batch->needEvictKeys.emplace_back(readKey.objectKey, info.params->version);
        }
    } else {
        // case 3: object didn't exist in local node, is not published yet.
        (void)remoteObjectKeys.emplace(readKey);
    }
    return Status::OK();
}

Status WorkerOcServiceGetImpl::RLockGetObjectFromMem(const ReadKey &readKey, GetObjInfo &info,
                                                     std::set<ReadKey> &remoteObjectKeys, bool &objIsValidInMem,
                                                     bool allowAppend, const GetRequest *request,
                                                     TimeoutDuration *deadline)
{
    std::shared_ptr<SafeObjType> entry;
    auto rc = objectTable_->Get(readKey.objectKey, entry);
    if (rc.IsOk()) {
        rc = deadline == nullptr ? entry->RLock(true)
                                 : LockSpillObject(*deadline, [&entry] { return entry->TryRLock(true); });
    }
    RETURN_IF_NOT_OK_EXCEPT(rc, K_NOT_FOUND);
    if (rc.GetCode() == K_NOT_FOUND) {
        (void)remoteObjectKeys.emplace(readKey);
        return Status::OK();
    }
    const bool isAppend = entry->Get() != nullptr && (*entry)->IsAppend();
    if (isAppend && (allowAppend || (request && request->IsRoutedShmGet(readKey.objectKey)))) {
        WorkerOcServiceAppendImpl::LocalRead read;
        const auto readRc = appendService_->ReadAppendAndUnlock(readKey.objectKey, *entry, read);
        if (readRc.GetCode() == K_NO_AVAILABLE_WORKER || readRc.GetCode() == K_NOT_FOUND) {
            (void)remoteObjectKeys.emplace(readKey);
        } else {
            RETURN_IF_NOT_OK(readRc);
        }
        info.params = std::move(read.snapshot);
        return Status::OK();
    }
    Raii unlock([&entry]() { entry->RUnlock(); });
    if ((*entry).Get() == nullptr) {
        (void)remoteObjectKeys.emplace(readKey);
        return Status::OK();
    }
    CHECK_FAIL_RETURN_STATUS(!isAppend, K_NOT_SUPPORTED, "Append objects require a routed read");
    CHECK_FAIL_RETURN_STATUS((*entry)->IsBinary(), K_INVALID, "Not a Shm Unit");
    if (!(*entry)->IsPublished()) {
        (void)remoteObjectKeys.emplace(readKey);
        return Status::OK();
    }
    if ((*entry)->stateInfo.IsCacheInvalid()) {
        objIsValidInMem = false;
        RETURN_STATUS(K_NOT_FOUND, FormatString("[ObjectKey %s] exists locally but expired.", readKey));
    }
    ReadObjectKV objectKV(readKey, *entry);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(objectKV.CheckReadOffset(), "Read offset verify failed");
    if (!(*entry)->IsShmUnitExistsAndComplete()) {
        objIsValidInMem = false;
        RETURN_STATUS(K_NOT_FOUND, FormatString("[ObjectKey %s] not exist in memory.", readKey));
    }
    info.params = GetObjEntryParams::Create(readKey.objectKey, *entry);
    return Status::OK();
}

Status WorkerOcServiceGetImpl::TryAcquireLocalObject(const std::string &objectKey,
                                                     std::unique_ptr<GetObjEntryParams> &params,
                                                     bool allowAppend)
{
    params.reset();
    GetObjInfo info;
    std::set<ReadKey> misses;
    bool validInMemory = true;
    Status rc = RLockGetObjectFromMem(ReadKey(objectKey), info, misses, validInMemory, allowAppend);
    if (rc.GetCode() == K_NOT_FOUND || !validInMemory || !misses.empty()) {
        return Status::OK();
    }
    RETURN_IF_NOT_OK(rc);
    params = std::move(info.params);
    return Status::OK();
}

Status WorkerOcServiceGetImpl::ProcessObjectsNotExistInLocal(const std::set<ReadKey> &objectsNeedGetRemote,
                                                             int64_t subTimeout,
                                                             std::unordered_set<std::string> &failedIds,
                                                             std::set<ReadKey> &needRetryIds,
                                                             std::unordered_map<std::string, uint64_t>
                                                                 &failedKeyVersions,
                                                             const std::shared_ptr<GetRequest> &request)
{
    auto config = GetServerLatencyTraceConfig();
    const bool traceEnabled = ShouldCollectLatencyTrace(config);
    PerfPoint all(PerfKey::WORKER_PROCESS_NOT_EXISTS_ALL);
    PerfPoint point(PerfKey::WORKER_PROCESS_NOT_EXISTS_ADD_IN_REMOTE_GET);
    VLOG(1) << "Begin to process " << objectsNeedGetRemote.size() << " objects that doesn't exist in local: ["
            << VectorToString(objectsNeedGetRemote) << "]";

    INJECT_POINT("worker.after_add_remote_get_objects");

    // Batch lock objects that need to query from master because location would be published to master in QueryMeta
    // request, to ensure the concurrent timing of the location (e.g. remove location when object was deleted by spill
    // manager), we need to lock here.
    point.RecordAndReset(PerfKey::WORKER_PROCESS_NOT_EXISTS_BATCH_LOCK);
    std::map<ReadKey, LockedEntity> lockedEntries;
    Status lastRc = BatchLockForGet(objectsNeedGetRemote, lockedEntries, failedIds, request.get());
    Raii unlockRaii([this, &failedIds, &lockedEntries]() {
        PerfPoint point(PerfKey::WORKER_PROCESS_NOT_EXISTS_BATCH_UNLOCK);
        BatchUnlockForGet(failedIds, lockedEntries);
    });

    // If a local publish or remote get finished before we lock the object, we will get a valid object here.
    point.RecordAndReset(PerfKey::WORKER_PROCESS_NOT_EXISTS_ATTEMPTE_LOCAL_GET);
    AttemptGetObjectsLocally(request, lockedEntries, failedIds, lastRc);
    if (lockedEntries.empty()) {
        return lastRc;
    }

    point.RecordAndReset(PerfKey::WORKER_PROCESS_NOT_EXISTS_COPY_IDS);
    std::vector<std::string> needRemoteGetObjects;
    std::transform(lockedEntries.begin(), lockedEntries.end(), std::back_inserter(needRemoteGetObjects),
                   [](const auto &kv) { return kv.first.objectKey; });

    point.RecordAndReset(PerfKey::WORKER_PROCESS_NOT_EXISTS_QUERY_META);
    Timer queryMetaTimer;
    QueryMetadataFromMasterResult queryMetaResult;
    std::vector<master::QueryMetaInfoPb> &queryMetas = queryMetaResult.queryMetas;
    std::vector<RpcMessage> &payloads = queryMetaResult.payloads;
    const auto &absentObjectKeys = queryMetaResult.absentObjectKeysWithVersion;
    if (traceEnabled) {
        Trace::Instance().AddLatencyTick(LatencyTickKey::WORKER_QUERYMETA_START);
    }
    const bool skipAddLocation = request && request->RequiresPerReaderFetch();
    Status result = QueryMetadataFromMaster(needRemoteGetObjects, subTimeout, queryMetaResult, skipAddLocation);
    if (traceEnabled) {
        Trace::Instance().AddLatencyTick(LatencyTickKey::WORKER_QUERYMETA_END);
    }
    if (result.IsError()) {
        lastRc = result;
        // Preserve RPC errors in the request when available; callers without a GetRequest need failedIds
        // so their caller can complete each object with the original error.
        const bool isRpcError = result.GetCode() == K_TRY_AGAIN || IsRetryableRpcError(result)
                                || IsNonRetryableRpcError(result);
        if (!isRpcError) {
            lastRc = Status(K_RUNTIME_ERROR, FormatString("Query from master failed : %s", result.ToString()));
        }
        if (request != nullptr) {
            for (const auto &objectKey : needRemoteGetObjects) {
                LOG_IF_ERROR(request->MarkFailed(objectKey, lastRc), "MarkFailed failed");
            }
        }
        failedIds.insert(needRemoteGetObjects.begin(), needRemoteGetObjects.end());
        // Other metadata owners may have registered UNACK locations before this batch failed.
        if (!skipAddLocation) {
            CollectFailedRemoteGetVersions(queryMetas, failedIds, failedKeyVersions, true);
        }
        LOG(ERROR) << FormatString("Query from master failed : %s", result.ToString());
        return lastRc;
    }
    for (const auto &[objectKey, status] : queryMetaResult.routeFailures) {
        MarkRemoteGetFailure(request.get(), objectKey, status);
        failedIds.emplace(objectKey);
        if (lastRc.IsOk()) {
            lastRc = status;
        }
    }
    INJECT_POINT("worker.after_query_meta");
    Timer postQueryMetaPhase;

    point.RecordAndReset(PerfKey::WORKER_PROCESS_NOT_EXISTS_NEEDMETA_UNLOCK);
    if (queryMetas.empty()) {
        failedIds.insert(needRemoteGetObjects.begin(), needRemoteGetObjects.end());
    }
    LOG_IF_ERROR(MarkReferencedAbsentObjectsFailed(absentObjectKeys, request),
                 "[Get] Mark referenced absent objects failed");
    BatchUnlockForGet(absentObjectKeys, lockedEntries);
    point.RecordAndReset(PerfKey::WORKER_PROCESS_NOT_EXISTS_FROM_ANY_WHERE);
    const auto queryMetaUs = static_cast<uint64_t>(queryMetaTimer.ElapsedMicroSecond());
    const double queryMetaMs = static_cast<double>(queryMetaUs) / US_PER_MS;
    SLOW_LOG_IF_OR_VLOG(INFO, config.rpcSlowerThanUs > 0 && queryMetaUs >= config.rpcSlowerThanUs, 1,
                        FormatString("[Get] Master query done, targets: %d, hits: %d, cost: %.3fms",
                                     objectsNeedGetRemote.size(), queryMetas.size(), queryMetaMs));
    auto getRet = GetObjectsFromAnywhere(queryMetas, request, payloads, lockedEntries, failedIds, needRetryIds);
    lastRc = getRet.IsError() ? getRet : lastRc;
    if (request && lastRc.GetCode() != K_OUT_OF_MEMORY) {
        // Compare against the previous attempt before recording this round's versions for UNACK rollback.
        FinishGetsWithMissingSource(queryMetas, failedKeyVersions, needRetryIds, *request,
                                    subTimeout == 0 && !skipAddLocation);
    }
    CollectFailedRemoteGetVersions(queryMetas, failedIds, failedKeyVersions);
    point.Record();
    const uint64_t us = static_cast<uint64_t>(postQueryMetaPhase.ElapsedMicroSecond());
    metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::WORKER_GET_POST_QUERY_META_PHASE_LATENCY))
        .Observe(us);

    VLOG(1) << "Get object data from remote node finish, lastRc:" << lastRc.ToString();
    return lastRc;
}

bool WorkerOcServiceGetImpl::IsSoleSourceAbsent(const master::QueryMetaInfoPb &queryMeta) const
{
    const auto &meta = queryMeta.meta();
    const auto &address = queryMeta.address();
    if (!queryMeta.single_copy() || IsL2BackedWriteMode(WriteMode(meta.config().write_mode()))) {
        return false;
    }
    if (endpointPolicy_ == nullptr || address.empty() || address != meta.primary_address()) {
        return false;
    }
    HostPort primary;
    return primary.ParseString(address).IsOk()
           && endpointPolicy_->CheckEndpoint(primary, false).GetCode() == K_NOT_FOUND;
}

void WorkerOcServiceGetImpl::FinishGetsWithMissingSource(
    const std::vector<master::QueryMetaInfoPb> &queryMetas,
    const std::unordered_map<std::string, uint64_t> &failedKeyVersions, std::set<ReadKey> &needRetryIds,
    GetRequest &request, bool checkSoleSource) const
{
    if (needRetryIds.empty() || failedKeyVersions.empty()) {
        return;
    }
    const bool updateLastRc = request.GetObjects().size() == 1;
    for (const auto &queryMeta : queryMetas) {
        const auto &meta = queryMeta.meta();
        const auto retry = needRetryIds.find(ReadKey(meta.object_key()));
        if (retry == needRetryIds.end()) {
            continue;
        }
        const auto previous = failedKeyVersions.find(meta.object_key());
        const bool sameVersion = previous != failedKeyVersions.end() && previous->second == meta.version();
        if (!sameVersion) {
            continue;
        }
        if (HasSpillIoError(*retry, meta.version())) {
            MarkRemoteGetFailure(&request, meta.object_key(), Status(K_IO_ERROR, "Spill refill missed after retry"));
        } else if (checkSoleSource && IsSoleSourceAbsent(queryMeta)) {
            const Status missing(K_NOT_FOUND, "Primary worker absent from local topology");
            LOG_IF_ERROR(request.MarkFailed(meta.object_key(), missing, updateLastRc), "MarkFailed failed");
        } else {
            continue;
        }
        needRetryIds.erase(retry);
    }
}

Status WorkerOcServiceGetImpl::MarkReferencedAbsentObjectsFailed(
    const std::map<std::string, uint64_t> &absentObjectKeys, const std::shared_ptr<GetRequest> &request)
{
    RETURN_OK_IF_TRUE(request == nullptr || absentObjectKeys.empty());
    std::vector<std::string> objectKeys;
    objectKeys.reserve(absentObjectKeys.size());
    std::unordered_map<std::string, std::string> responseKeyToRequestKey;
    responseKeyToRequestKey.reserve(absentObjectKeys.size());
    for (const auto &item : absentObjectKeys) {
        objectKeys.emplace_back(item.first);
        std::string objectKey;
        TenantAuthManager::Instance()->NamespaceUriToObjectKey(item.first, objectKey);
        responseKeyToRequestKey.emplace(objectKey, item.first);
        responseKeyToRequestKey.emplace(item.first, item.first);
    }
    CHECK_FAIL_RETURN_STATUS(metadataRouteResolver_ != nullptr, K_NOT_READY, "Metadata route resolver is unavailable");
    auto grouped = metadataRouteResolver_->GroupOwners(objectKeys);
    if (!grouped.failures.empty()) {
        LOG(WARNING) << "[Get] Skip global ref check for route failures, count: " << grouped.failures.size();
    }
    std::unordered_set<std::string> referencedRequestKeys;
    for (const auto &item : grouped.groups) {
        RETURN_IF_NOT_OK(
            QueryReferencedRequestKeys(item.first, item.second, responseKeyToRequestKey, referencedRequestKeys));
    }
    if (referencedRequestKeys.empty()) {
        return Status::OK();
    }
    Status rc(K_RUNTIME_ERROR, "Object metadata is unavailable while global reference still exists.");
    for (const auto &objectKey : referencedRequestKeys) {
        LOG_IF_ERROR(request->MarkFailed(objectKey, rc), "MarkFailed failed");
    }
    LOG(WARNING) << "[Get] Object metadata absent but global refs remain, count: " << referencedRequestKeys.size();
    return Status::OK();
}

void WorkerOcServiceGetImpl::CollectReferencedRequestKeys(
    const QueryGlobalRefNumRspCollectionPb &rsp,
    const std::unordered_map<std::string, std::string> &responseKeyToRequestKey,
    std::unordered_set<std::string> &referencedRequestKeys)
{
    for (const auto &workerRsp : rsp.objs_glb_refs()) {
        for (const auto &dist : workerRsp.objs_glb_ref()) {
            if (dist.referred_addr_size() == 0) {
                continue;
            }
            auto iter = responseKeyToRequestKey.find(dist.object_key());
            if (iter != responseKeyToRequestKey.end()) {
                referencedRequestKeys.emplace(iter->second);
            }
        }
    }
}

Status WorkerOcServiceGetImpl::QueryReferencedRequestKeys(
    const HostPort &masterAddr, const std::vector<std::string> &objectKeys,
    const std::unordered_map<std::string, std::string> &responseKeyToRequestKey,
    std::unordered_set<std::string> &referencedRequestKeys)
{
    auto workerMasterApi = workerMasterApiManager_->GetWorkerMasterApi(masterAddr);
    CHECK_FAIL_RETURN_STATUS(workerMasterApi != nullptr, K_RUNTIME_ERROR,
                             "hash master get failed, QueryGlobalRefNum failed");
    QueryGlobalRefNumReqPb req;
    req.set_redirect(true);
    *req.mutable_object_keys() = { objectKeys.begin(), objectKeys.end() };
    constexpr int64_t kRefMovingRetrySleepMs = 200;
    while (true) {
        CHECK_FAIL_RETURN_STATUS(GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTime() > 0,
                                 K_RPC_DEADLINE_EXCEEDED, "Rpc timeout");
        QueryGlobalRefNumRspCollectionPb rsp;
        RETURN_IF_NOT_OK(workerMasterApi->QueryGlobalRefNum(req, rsp));
        if (!rsp.ref_is_moving()) {
            CollectReferencedRequestKeys(rsp, responseKeyToRequestKey, referencedRequestKeys);
            for (const auto &info : rsp.infos()) {
                HostPort redirectMasterAddr;
                RETURN_IF_NOT_OK(redirectMasterAddr.ParseString(info.redirect_meta_address()));
                auto redirectApi = workerMasterApiManager_->GetWorkerMasterApi(redirectMasterAddr);
                CHECK_FAIL_RETURN_STATUS(redirectApi != nullptr, K_RUNTIME_ERROR,
                                         "hash master get failed, QueryGlobalRefNum redirect failed");
                QueryGlobalRefNumReqPb redirectReq;
                redirectReq.set_redirect(false);
                *redirectReq.mutable_object_keys() = { info.change_meta_ids().begin(), info.change_meta_ids().end() };
                QueryGlobalRefNumRspCollectionPb redirectRsp;
                RETURN_IF_NOT_OK(redirectApi->QueryGlobalRefNum(redirectReq, redirectRsp));
                CollectReferencedRequestKeys(redirectRsp, responseKeyToRequestKey, referencedRequestKeys);
            }
            return Status::OK();
        }
        auto remainingTimeMs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTime();
        CHECK_FAIL_RETURN_STATUS(remainingTimeMs > 0, K_RPC_DEADLINE_EXCEEDED, "Rpc timeout");
        SleepForMetaMovingRetry(std::min<int64_t>(kRefMovingRetrySleepMs, remainingTimeMs));
    }
}

Status WorkerOcServiceGetImpl::TryGetObjectsFromPrimaryWorker(const std::string &primaryAddress, uint64_t dataSize,
                                                              ReadObjectKV &objectKV,
                                                              std::set<ReadKey> &objectsNeedGetRemote)
{
    const auto &objectKey = objectKV.GetObjKey();
    LOG(INFO) << FormatString("[ObjectKey %s] exist in local node but expired, remote worker: %s, local worker: %s",
                              objectKey, primaryAddress, localAddress_.ToString());
    Status status = Status(StatusCode::K_RUNTIME_ERROR, "Try to get object from primary worker failed");
    if (!primaryAddress.empty() && (primaryAddress != localAddress_.ToString())) {
        ForwardedHixlRead read;
        status = GetObjectFromRemoteWorkerAndDump(primaryAddress, "", dataSize, objectKV, false, read);
        if (status.IsError()) {
            LOG(INFO) << "Try to Pull from primary worker failed. The system will obtain from other worker or "
                         "l2 cache again. Detail: "
                      << status.ToString();
            objectsNeedGetRemote.emplace(objectKV.ConstructReadKey());
            return status;
        }
        CacheHitInfo::Instance().IncRemoteHit(1);
        RETURN_OK_IF_TRUE(status.IsOk());
    }
    objectsNeedGetRemote.emplace(objectKV.ConstructReadKey());
    return status;
}

Status WorkerOcServiceGetImpl::GetObjectFromRemoteWorkerWithoutDump(const std::string &address,
                                                                    const std::string &primaryAddress,
                                                                    uint64_t dataSize, ReadObjectKV &objectKV,
                                                                    ForwardedHixlRead &read)
{
    // Pull object from remote worker.
    Status status = PullObjectDataFromRemoteWorker(address, dataSize, objectKV, read);
    // If we meets the error when pull data from other copy via address, we have another chance to pull data from
    // primary copy unless the primary copy address is the same as address (we have try it) or it is ourselves (it's
    // obvious we're empty, we can't get anything)
    if (status.IsError() && !primaryAddress.empty() && primaryAddress != address
        && primaryAddress != localAddress_.ToString()) {
        // Remote get may fail if provider can't acquire read latch too many times.
        LOG(INFO) << FormatString("[ObjectKey %s] Object may not exist in %s, try to get from primary copy %s, %s",
                                  objectKV.GetObjKey(), address, primaryAddress, status.ToString());
        status = PullObjectDataFromRemoteWorker(primaryAddress, dataSize, objectKV, read);
    }
    RETURN_IF_NOT_OK(status);
    const auto &shmUnit = objectKV.GetObjEntry()->GetShmUnit();
    if (!evictionManager_->TryOnRefillWithoutSize(objectKV.GetObjKey())) {
        evictionManager_->OnRefill(objectKV.GetObjKey(), shmUnit == nullptr ? 0 : shmUnit->GetMigratableSize());
    }
    objectKV.GetObjEntry()->stateInfo.SetNeedToDelete(true);
    return Status::OK();
}

Status WorkerOcServiceGetImpl::ProcessObjectEntryAndSyncMetadata(ReadObjectKV &objectKV, bool deferLocationUpdate)
{
    auto &entry = objectKV.GetObjEntry();
    uint64_t version = entry->GetCreateTime();
    if (entry->stateInfo.IsIncomplete()) {
        return Status::OK();
    }
    if (entry->GetShmUnit() == nullptr) {
        VLOG(1) << FormatString("[ObjectKey %s] Skip sync copy metadata because local shm data is non-existent.",
                                objectKV.GetObjKey());
        return Status::OK();
    }
    entry->stateInfo.SetNeedToDelete(false);
    const auto &objectKey = objectKV.GetObjKey();
    if (deferLocationUpdate) {
        VLOG(1) << FormatString("[ObjectKey %s] Defer location update until the pull is committed.", objectKey);
        return Status::OK();
    }
    HostPort masterHostAddress;
    // If we can't connect to the master, then we can't update the location to the master so just set the delete flag
    // and return.
    if (metadataRouteResolver_ == nullptr
        || metadataRouteResolver_->ResolveOwner(objectKey, masterHostAddress).IsError()) {
        LOG(WARNING) << "Can't connect with master " << masterHostAddress.ToString()
                     << ". Data will be automatically deleted after it is returned.";
        entry->stateInfo.SetNeedToDelete(true);
        return Status::OK();
    }
    VLOG(1) << "Sync meta data to master as an object data copy provider.";
    UpdateLocationParam param = { objectKey, version, static_cast<uint32_t>(entry->stateInfo.GetDataFormat()),
                                  Trace::Instance().GetTraceID() };
    UpdateLocationTask task = UpdateLocationTask(param);
    RETURN_IF_NOT_OK(asyncUpdateLocationManager_->AddTask(std::move(task)));
    INJECT_POINT("create_copy_meta");
    VLOG(1) << FormatString("[ObjectKey %s] Remote get object data success.", objectKey);
    return Status::OK();
}

Status WorkerOcServiceGetImpl::GetObjectFromRemoteWorkerAndDump(const std::string &address,
                                                                const std::string &primaryAddress, uint64_t dataSize,
                                                                ReadObjectKV &objectKV, bool deferLocationUpdate,
                                                                ForwardedHixlRead &read)
{
    PerfPoint point(PerfKey::WORKER_PULL_REMOTE_DATA_FROM_WORKER);
    RETURN_IF_NOT_OK(GetObjectFromRemoteWorkerWithoutDump(address, primaryAddress, dataSize, objectKV, read));
    return ProcessObjectEntryAndSyncMetadata(objectKV, deferLocationUpdate);
}

template <typename Req>
Status WorkerOcServiceGetImpl::PrepareGetRequestHelper(const std::string &srcIpAddr, uint64_t dataSize,
                                                       ReadObjectKV &objectKV, Req &reqPb, bool &shmUnitAllocated,
                                                       std::shared_ptr<ShmOwner> shmOwner, bool useFastTransport)
{
    if (!useFastTransport) {
        return Status::OK();
    }
    // If fast transport is enabled, or if shmOwner is not nullptr, memory distribution/allocation needs to be
    // processed.
    if (!IsFastTransportEnabled() && shmOwner == nullptr) {
        return Status::OK();
    }
    reqPb.set_data_size(dataSize);
    // Allocate the memory for the remote worker to urma_write.
    // Or early distribute memory for general code path.
    const auto &objectKey = objectKV.GetObjKey();
    if (objectKey.rfind(URMA_WARMUP_KEY_PREFIX, 0) != 0) {
        INJECT_POINT("WorkerOcServiceGetImpl.PrepareGetRequestHelper.changeSize", [&reqPb](uint64_t testDataSize) {
            reqPb.set_data_size(testDataSize);
            return Status::OK();
        });
    }
    auto &entry = objectKV.GetObjEntry();
    auto metaSz = entry->GetMetadataSize();
    auto shmUnit = entry->GetShmUnit();
    uint64_t cap = dataSize + metaSz;
    bool szChanged = (shmUnit == nullptr) || (shmUnit->size != cap);
    // Only create new shm if size changed or not exist.
    if (szChanged) {
        shmUnit = std::make_shared<ShmUnit>();
        bool populate = false;
        if (shmOwner) {
            RETURN_IF_NOT_OK(DistributeMemoryForObject(objectKey, dataSize, metaSz, populate, shmOwner, *shmUnit));
        } else {
            RETURN_IF_NOT_OK(
                AllocateMemoryForObject(objectKey, dataSize, metaSz, populate, evictionManager_, *shmUnit));
        }
        shmUnit->id = ShmKey::Intern(GetStringUuid());
        entry->SetShmUnit(shmUnit);
        shmUnitAllocated = true;
    }
    // Fill in urma info and ucp info
    if (IsUrmaEnabled()) {
        RETURN_IF_NOT_OK(FillRequestUrmaInfo(localAddress_, shmUnit->GetPointer(), shmUnit->GetOffset(), metaSz, reqPb,
                                             shmUnit->GetNumaId()));
    } else if (IsUcpEnabled()) {
        RETURN_IF_NOT_OK(FillRequestUcpInfo(localAddress_, srcIpAddr, shmUnit, metaSz, reqPb));
    }

    return Status::OK();
}

Status WorkerOcServiceGetImpl::TryReconnectRemoteWorker(const std::string &endPoint, Status &lastResult)
{
    if (lastResult.IsOk() || lastResult.GetCode() != K_URMA_NEED_CONNECT) {
        return lastResult;
    }

    std::string remoteWorkerId = "UNKNOWN";
    auto workerId = endpointPolicy_ == nullptr ? "" : endpointPolicy_->GetDiagnosticMemberId(endPoint);
    if (!workerId.empty()) {
        remoteWorkerId = workerId;
    }
    SLOW_LOG(WARNING) << "[URMA_NEED_CONNECT] TryReconnectRemoteWorker triggered, remoteAddress=" << endPoint
        << ", remoteWorkerId=" << remoteWorkerId
        << ", realRemainingTimeMs=" << GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTime()
        << ", lastResult=" << lastResult.ToString();

    HostPort hostAddress;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(hostAddress.ParseString(endPoint), "ParseString failed");
    Timer reconnectTimer;

    std::shared_ptr<WorkerRemoteWorkerTransApi> api;
    RETURN_IF_NOT_OK(GetPeerTransportApi(hostAddress, api));
    UrmaHandshakeRspPb response;
    auto rc = api->ExecOnceParrallelExchange(response);
    CHECK_FAIL_RETURN_STATUS(rc.IsError() || response.has_hand_shake(), K_URMA_PEER_UNSUPPORTED, "Peer now uses TCP");
    auto elapsedMs = reconnectTimer.ElapsedMilliSecond();
    static const int logThresholdMs = 2'000;
    LOG_IF(INFO, elapsedMs > logThresholdMs)
        << "[URMA_NEED_CONNECT] TryReconnectRemoteWorker finished, remoteAddress=" << endPoint
        << ", remoteWorkerId=" << remoteWorkerId << ", elapsed ms: " << elapsedMs
        << ", realRemainingTimeMs=" << GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTime()
        << ", status=" << rc.ToString();
    RETURN_IF_NOT_OK(rc);
    RETURN_STATUS(K_TRY_AGAIN, "Reconnect success");
}

Status WorkerOcServiceGetImpl::AddBatchGetRequest(BatchGetRemoteRequestContext &batch, const GetObjectInfo &info,
                                                  const std::shared_ptr<ShmOwner> &owner, bool &shmUnitAllocated)
{
    auto &entry = *info.entry->safeObj;
    ReadObjectKV objectKV(*info.readKey, entry);
    RETURN_IF_NOT_OK(objectKV.CheckReadOffset());
    GetObjectRemoteReqPb subReq;
    subReq.set_object_key(info.readKey->objectKey);
    subReq.set_version(entry->GetCreateTime());
    subReq.set_read_offset(objectKV.GetReadOffset());
    subReq.set_read_size(objectKV.GetReadSize());
    subReq.set_data_size(entry->GetDataSize());
    RETURN_IF_NOT_OK(PrepareGetRequestHelper(batch.address, subReq.data_size(), objectKV, subReq, shmUnitAllocated,
                                             owner, batch.useFastTransport));
    if (batch.request) {
        OsXprtPipln::TriggerRemotePipelineRH2D(batch.request->GetH2DChunkManager(), objectKV.GetObjKey(),
                                               objectKV.GetReadOffset() + entry->GetMetadataSize(),
                                               objectKV.GetReadSize(), entry->GetShmUnit(), batch.address, subReq);
    }
    batch.reqPb.mutable_requests()->Add(std::move(subReq));
    if (objectKV.IsOffsetRead()) {
        entry->stateInfo.SetIncompleted(true);
    }
    return Status::OK();
}

Status WorkerOcServiceGetImpl::ConstructBatchGetRequest(BatchGetRemoteRequestContext &batch,
                                                        const BatchGetObjectOutput &output)
{
    PerfPoint point(PerfKey::WORKER_CONSTRUCT_BATCH_GET_REQ);
    auto &infos = batch.infos;
    const auto &request = batch.request;
    std::vector<std::shared_ptr<ShmOwner>> shmOwners;
    std::vector<uint32_t> shmIndexMapping(infos.size(), std::numeric_limits<uint32_t>::max());
    if (request && request->HixlReader()) {
        *batch.reqPb.mutable_hixl_reader() = *request->HixlReader();
    } else if (batch.useFastTransport) {
        RETURN_IF_NOT_OK(AggregateAllocateHelper(infos, shmOwners, shmIndexMapping));
    }

    Status lastRc;
    bool allRequestsUseAggregateMemory = true;
    uint32_t objectIndex = 0;
    for (auto it = infos.begin(); it != infos.end(); ++objectIndex) {
        const auto &readKey = *it->readKey;
        // Rebuild the ordinary entry on each retry with the size returned by the previous attempt.
        auto rc = it->entry == nullptr ? Status(K_NOT_FOUND, "Missing locked object entry") :
                                         SetObjectEntryAccordingToMeta(it->queryMeta->meta(), GetMetadataSize(),
                                                                       *it->entry->safeObj);
        if (rc.IsOk()) {
            std::shared_ptr<ShmOwner> owner;
            if (objectIndex < shmIndexMapping.size() && shmIndexMapping[objectIndex] < shmOwners.size()) {
                owner = shmOwners[shmIndexMapping[objectIndex]];
            }
            bool allocated = false;
            rc = AddBatchGetRequest(batch, *it, owner, allocated);
            if (rc.IsOk()) {
                allRequestsUseAggregateMemory = allRequestsUseAggregateMemory && owner != nullptr && allocated;
                ++it;
                continue;
            }
        }
        BatchGetObjectHandleIndividualStatus(rc, readKey, output.successIds, output.needRetryIds, output.failedIds,
                                             request.get());
        it = infos.erase(it);
        UpdateLastBatchError(rc, lastRc);
    }
    CHECK_FAIL_RETURN_STATUS(batch.reqPb.requests_size() > 0, lastRc.GetCode(),
                             FormatString("Request not ready for the remote get request to addr: %s, due to %s",
                                          batch.address, lastRc.GetMsg()));
    SetAggregateGatherAttestation(allRequestsUseAggregateMemory, GetMetadataSize(), batch.reqPb);
    return lastRc;
}

Status WorkerOcServiceGetImpl::ConstructAppendPullRequest(BatchGetRemoteRequestContext &batch,
                                                          std::unordered_set<std::string> &failed, bool &oom)
{
    PerfPoint point(PerfKey::WORKER_CONSTRUCT_BATCH_GET_REQ);
    Status lastRc;
    for (auto it = batch.infos.begin(); it != batch.infos.end();) {
        if (lastRc.GetCode() != K_OUT_OF_MEMORY) {
            bool allocated = false;
            lastRc = AddBatchGetRequest(batch, *it, nullptr, allocated);
            LOG_IF_ERROR(lastRc, FormatString("Failed to prepare Append pull for %s", it->readKey->objectKey));
        }
        if (lastRc.IsError()) {
            failed.insert(it->readKey->objectKey);
            it = batch.infos.erase(it);
        } else {
            ++it;
        }
    }
    oom = oom || lastRc.GetCode() == K_OUT_OF_MEMORY;
    return batch.infos.empty() ? lastRc : Status::OK();
}

Status WorkerOcServiceGetImpl::FinishAppendPull(const std::list<GetObjectInfo> &infos,
                                                const BatchGetObjectRemoteRspPb &rsp,
                                                std::vector<RpcMessage> &payloads,
                                                std::unordered_set<std::string> &failed, bool &oom)
{
    CHECK_FAIL_RETURN_STATUS(rsp.responses_size() == static_cast<int>(infos.size()), K_INVALID,
                             "Incomplete Append pull response");
    uint64_t payloadIndex = 0;
    int i = 0;
    for (const auto &info : infos) {
        const auto &key = info.readKey->objectKey;
        const auto &entry = info.entry->safeObj;
        const auto &item = rsp.responses(i++);
        Status rc(static_cast<StatusCode>(item.error().error_code()), item.error().error_msg());
        if (rc.IsError()) {
            DelayReleaseRemoteGetShmUnit(*entry, rc);
            failed.insert(key);
            continue;
        }
        const auto size = (*entry)->GetDataSize();
        const bool matches = static_cast<uint64_t>(item.create_time()) == (*entry)->GetCreateTime() &&
                             static_cast<uint64_t>(item.data_size()) == size;
        if (item.data_source() == DATA_IN_PAYLOAD) {
            // Each Append fallback yields one logical frame. Consume it even if this key changed generation.
            CHECK_FAIL_RETURN_STATUS(payloadIndex < payloads.size(), K_INVALID, "Missing Append fallback payload");
            const auto next = payloadIndex + 1;
            ReadObjectKV object(ReadKey(key, 0, size), *entry);
            const bool valid = matches && payloads[payloadIndex].Size() == size;
            if (valid) {
                rc = BatchGetRetrieveRemotePayload(size, object, payloads, payloadIndex);
                oom = oom || rc.GetCode() == K_OUT_OF_MEMORY;
            }
            if (!valid || rc.IsError()) {
                failed.insert(key);
            } else {
                INJECT_POINT_NO_RETURN("worker.Append.pulledByTcp");
            }
            payloadIndex = next;
        } else if (matches && item.data_source() == DATA_ALREADY_TRANSFERRED) {
            INJECT_POINT_NO_RETURN("worker.Append.pulledByUb");
        } else {
            failed.insert(key);
        }
    }
    CHECK_FAIL_RETURN_STATUS(payloadIndex == payloads.size(), K_INVALID, "Unexpected Append fallback payload");
    return Status::OK();
}

Status WorkerOcServiceGetImpl::PullObjectDataFromRemoteWorker(const std::string &address, uint64_t dataSize,
                                                              ReadObjectKV &objectKV, ForwardedHixlRead &read)
{
    auto config = GetServerLatencyTraceConfig();
    const bool traceEnabled = ShouldCollectLatencyTrace(config);
    if (traceEnabled) {
        Trace::Instance().AddLatencyTick(LatencyTickKey::WORKER_REMOTEGET_START);
    }
    CHECK_FAIL_RETURN_STATUS(address != localAddress_.ToString(), StatusCode::K_RUNTIME_ERROR,
                             "Remote getting from self address is invalid");
    auto version = objectKV.GetObjEntry()->GetCreateTime();
    const std::string requestId = GetStringUuid();
    LOG(INFO) << AppendSrcDstForLog(
        FormatString("Remote get request:[%s] object:[%s], offset[%lld] size[%lld]", requestId, objectKV.GetObjKey(),
                     objectKV.GetReadOffset(), objectKV.GetReadSize()),
        localAddress_.ToString(), address);
    INJECT_POINT("worker.remote_get_failed");
    bool useFastTransport = IsFastTransportEnabled();
    if (read.reader) {
        useFastTransport = false;
    } else {
        RETURN_IF_NOT_OK(CheckRemoteReadAdmission(address, ReadTransportFallback::ALLOWED, useFastTransport));
    }
    std::shared_ptr<WorkerRemoteWorkerOCApi> workerStub;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(CreateRemoteWorkerApi(address, localAddress_, workerStub),
                                     "Create remote worker api failed.");
    PerfPoint rpcPoint(PerfKey::WORKER_PULL_FROM_REMOTE);
    GetObjectRemoteReqPb reqPb;
    GetObjectRemoteRspPb rspPb;
    reqPb.set_object_key(objectKV.GetObjKey());
    reqPb.set_request_id(requestId);
    reqPb.set_version(version);
    if (read.reader) {
        *reqPb.mutable_hixl_reader() = *read.reader;
        reqPb.set_data_size(dataSize);
    }
    reqPb.set_read_offset(objectKV.GetReadOffset());
    reqPb.set_read_size(objectKV.GetReadSize());
    if (objectKV.IsOffsetRead()) {
        objectKV.GetObjEntry()->stateInfo.SetIncompleted(true);
    }
    std::string transportInstanceId;
    if (useFastTransport && GetLocalTransportInstanceId(transportInstanceId).IsOk()) {
        reqPb.set_urma_instance_id(transportInstanceId);
    }

    bool dataSizeChange;
    Timer remoteGetTimer;
    const int32_t minRetryOnceRpcMs = 1;  // The 1st level of retryIntervalsMs
    std::unique_ptr<ClientUnaryWriterReader<GetObjectRemoteReqPb, GetObjectRemoteRspPb>> clientApi;
    do {
        dataSizeChange = false;
        bool shmUnitAllocated = false;
        // Prepare the protobuf with urma/ucp info for data transfer if applicable.
        RETURN_IF_NOT_OK(
            PrepareGetRequestHelper(address, dataSize, objectKV, reqPb, shmUnitAllocated, nullptr, useFastTransport));
        int64_t timeoutMs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTime();
        INJECT_POINT("worker_oc_service_get_impl.pull_object_data_from_remote_worker.before_get_from_remote");
        const auto &retryCodes = GetRemoteGetRetryCodes(useFastTransport);
        Status rc = RetryOnErrorRepent(
            timeoutMs,
            [&workerStub, &reqPb, &rspPb, &clientApi, &address, this](int32_t) {
                RETURN_IF_NOT_OK(workerStub->GetObjectRemote(&clientApi));
                RETURN_IF_NOT_OK(workerStub->GetObjectRemoteWrite(clientApi, reqPb));

                auto rc = clientApi->Read(rspPb);
                if (rc.IsError()) {
                    rc = WithRpcDiag(rc, "GetObjectRemote", localAddress_, address);
                }
                RETURN_IF_NOT_OK(TryReconnectRemoteWorker(address, rc));
                return Status::OK();
            },
            []() { return Status::OK(); }, retryCodes, minRetryOnceRpcMs);
        // Consume comm before any early return to avoid stash leak across RPCs (issue #862 review).
        Trace::Instance().AddCommPhaseIfEnabled(LatencySummaryPhase::WORKER_RPC_REMOTE_GET, traceEnabled);
        // In case of changed size, error will be returned as part of response PB and urma wont be written any data
        if (rspPb.error().error_code() == K_OC_REMOTE_GET_NOT_ENOUGH) {
            // If this error happens, remote worker should also sent the changed data size
            CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(rspPb.data_size() != 0, K_INVALID,
                                                 "object size should be greater than 0");
            // Update the data size for the next round.
            dataSize = static_cast<uint64_t>(rspPb.data_size());
            dataSizeChange = true;
        } else {
            if (rc.IsError()) {
                DelayReleaseRemoteGetShmUnit(objectKV.GetObjEntry(), rc);
                ReportRemoteReadOutcome(address, rc, "remote_get");
            }
            if (IsFastTransportEnabled() && rc.IsError() && shmUnitAllocated) {
                // memory is allocated but request failed
                // deallocate the memory here
                objectKV.GetObjEntry()->SetShmUnit(nullptr);
            }
            RETURN_IF_NOT_OK(rc);
        }
        auto responseRc = ProcessRemoteReadResponse(address, rspPb, "remote_get_response");
        if (responseRc.IsError()) {
            DelayReleaseRemoteGetShmUnit(objectKV.GetObjEntry(), responseRc);
        }
        RETURN_IF_NOT_OK(responseRc);
    } while (dataSizeChange);
    if (read.reader) {
        CHECK_FAIL_RETURN_STATUS(rspPb.data_source() == DATA_DELAY_TRANSFER && rspPb.hixl_location().has_source(),
                                 K_INVALID, "Data worker did not return a HIXL location");
        auto location = std::make_shared<HixlReadLocationPb>(std::move(*rspPb.mutable_hixl_location()));
        location->mutable_source()->set_worker_address(address);
        return read.StageLocation(objectKV.GetObjEntry(), std::move(location));
    }
    // At this point, we haven't materialized the payload which is still sitting in the tcp/ip buffers.
    // We either receive payload directly into shared memory or fall back to the old behavior to save
    // the payload in the worker's private memory
    if (rspPb.data_source() == DataTransferSource::DATA_IN_PAYLOAD) {
        PerfPoint retrieveRemotePayloadPoint(PerfKey::WORKER_RETRIEVE_REMOTE_PAYLOAD);
        RETURN_IF_NOT_OK(RetrieveRemotePayload(address, objectKV, clientApi, rspPb));
    }

    VLOG(1) << FormatString("Get object from remote worker end:[%s] --(%s)--> object:[%s]", requestId, address,
                            objectKV.GetObjKey());
    if (traceEnabled) {
        Trace::Instance().AddLatencyTick(LatencyTickKey::WORKER_REMOTEGET_END);
    }
    if (traceEnabled && rspPb.latency_phase_us_size() > 0) {
        std::vector<uint32_t> phases(rspPb.latency_phase_us().begin(), rspPb.latency_phase_us().end());
        MergeDecodedPhasesToTrace(phases, rspPb.latency_tick_dropped_count());
    }
    rpcPoint.Record();
    const auto remoteGetUs = static_cast<uint64_t>(remoteGetTimer.ElapsedMicroSecond());
    const double remoteGetMs = static_cast<double>(remoteGetUs) / US_PER_MS;
    SLOW_LOG_IF_OR_VLOG(
        INFO, config.rpcSlowerThanUs > 0 && remoteGetUs >= config.rpcSlowerThanUs, 1,
        AppendSrcDstForLog(
            FormatString("Remote get success, objectKey: %s, path: %s, cost: %.3fms", objectKV.GetObjKey(),
                         useFastTransport ? (IsUrmaEnabled() ? "UB" : "RDMA") : "TCP", remoteGetMs),
            localAddress_.ToString(), address));
    return Status::OK();
}

Status WorkerOcServiceGetImpl::CheckRemoteReadAdmission(const std::string &address, ReadTransportFallback fallback,
                                                        bool &useFastTransport)
{
    const bool allowFallback = fallback == ReadTransportFallback::ALLOWED;
    RETURN_OK_IF_TRUE(allowFallback && !IsUrmaEnabled());
    const bool resolvePeer = endpointPolicy_ != nullptr && useFastTransport && allowFallback;
    RETURN_OK_IF_TRUE(!resolvePeer && ubAdmission_ == nullptr);
    HostPort peer;
    if (resolvePeer) {
        RETURN_IF_NOT_OK(peer.ParseString(address));
        RETURN_IF_NOT_OK(ResolvePeerUrma(peer, useFastTransport));
        RETURN_OK_IF_TRUE(!useFastTransport || ubAdmission_ == nullptr);
    }
    if (IsUrmaEnabled() && !FLAGS_enable_transport_fallback) {
        RETURN_IF_NOT_OK(ubAdmission_->CheckWriteTarget(localAddress_, UbOperationKind::WORKER_REMOTE_GET_WRITEBACK));
    }
    if (!resolvePeer) {
        RETURN_IF_NOT_OK(peer.ParseString(address));
    }
    auto status = ubAdmission_->CheckReadSource(peer);
    if (status.GetCode() == K_URMA_DATA_WORKER_UNAVAILABLE && FLAGS_enable_transport_fallback && allowFallback) {
        // Keep URMA metadata so provider admission selects the existing bounded TCP fallback without posting a WR.
        SLOW_LOG(WARNING) << "[Get] UB read source is unavailable; preserve the UB request context for bounded TCP "
                             "fallback, peer: "
                          << peer.ToString() << ", useFastTransport: " << useFastTransport
                          << ", status: " << status.ToString();
        return Status::OK();
    }
    return status;
}

void WorkerOcServiceGetImpl::ReportRemoteReadOutcome(const std::string &address, const Status &status,
                                                     const std::string &learnedFrom) const
{
    if (ubAdmission_ == nullptr || status.IsOk()) {
        return;
    }
    HostPort peer;
    auto rc = peer.ParseString(address);
    if (rc.IsError()) {
        LOG(WARNING) << FormatString("[Get] Failed to parse remote read peer [%s]: %s", address, rc.ToString());
        return;
    }
    UbOpOutcome outcome{ peer, UbOperationKind::WORKER_REMOTE_GET_WRITEBACK, status };
    outcome.learnedFrom = learnedFrom;
    // Requester-side RPC status has no provider-local CQE evidence. Keep timeout suspicion only;
    // hard isolation is admitted through the trusted structured provider detail overload.
    if (UbFailureClassifier().Classify(outcome) == UbFailureClass::TIMEOUT_SUSPECT) {
        ubAdmission_->ReportOutcome(outcome);
    }
}

void WorkerOcServiceGetImpl::ReportRemoteReadOutcome(const std::string &address, const GetObjectRemoteRspPb &response,
                                                     const std::string &learnedFrom) const
{
    if (ubAdmission_ == nullptr) {
        return;
    }
    HostPort peer;
    auto rc = peer.ParseString(address);
    if (rc.IsError()) {
        LOG(WARNING) << FormatString("[Get] Failed to parse remote read peer [%s]: %s", address, rc.ToString());
        return;
    }
    ReportRemoteReadOutcome(peer, response, learnedFrom);
}

void WorkerOcServiceGetImpl::ReportRemoteReadOutcome(const HostPort &peer, const GetObjectRemoteRspPb &response,
                                                     const std::string &learnedFrom) const
{
    auto observer = std::atomic_load(&remoteUbHealthSummaryObserver_);
    if (response.has_ub_health_summary() && observer != nullptr) {
        UbHealthSummary summary;
        if (DecodeUbHealthSummary(response.ub_health_summary(), summary).IsOk() && summary.worker == peer) {
            (*observer)(summary);
        }
    }
    if (!response.has_provider_ub_failure_detail()) {
        return;
    }
    auto outcome = DecodeProviderUbFailureDetail(response.provider_ub_failure_detail(), peer,
                                                 UbOperationKind::WORKER_REMOTE_GET_WRITEBACK, learnedFrom);
    if (outcome.has_value()) {
        ubAdmission_->ReportOutcome(*outcome);
    }
}

void WorkerOcServiceGetImpl::ReportRemoteReadOutcome(const std::string &address,
                                                     const BatchGetObjectRemoteRspPb &response,
                                                     const std::string &learnedFrom) const
{
    if (ubAdmission_ == nullptr) {
        return;
    }
    HostPort peer;
    auto rc = peer.ParseString(address);
    if (rc.IsError()) {
        LOG(WARNING) << FormatString("[Get] Failed to parse remote read peer [%s]: %s", address, rc.ToString());
        return;
    }
    auto observer = std::atomic_load(&remoteUbHealthSummaryObserver_);
    if (response.has_ub_health_summary() && observer != nullptr) {
        UbHealthSummary summary;
        if (DecodeUbHealthSummary(response.ub_health_summary(), summary).IsOk() && summary.worker == peer) {
            (*observer)(summary);
        }
    }
    for (const auto &item : response.responses()) {
        if (item.has_provider_ub_failure_detail()) {
            ReportRemoteReadOutcome(peer, item, learnedFrom);
        }
    }
}

Status WorkerOcServiceGetImpl::ProcessRemoteReadResponse(const std::string &address,
                                                         const GetObjectRemoteRspPb &response,
                                                         const std::string &learnedFrom) const
{
    ReportRemoteReadOutcome(address, response, learnedFrom);
    const auto code = static_cast<StatusCode>(response.error().error_code());
    // A size mismatch is handled by the caller's resize-and-retry loop.
    if (code == StatusCode::K_OK || code == StatusCode::K_OC_REMOTE_GET_NOT_ENOUGH) {
        return Status::OK();
    }
    return Status(code, response.error().error_msg());
}

Status WorkerOcServiceGetImpl::RetrieveRemotePayload(
    const std::string &address, ReadObjectKV &objectKV,
    std::unique_ptr<ClientUnaryWriterReader<GetObjectRemoteReqPb, GetObjectRemoteRspPb>> &clientApi,
    GetObjectRemoteRspPb &rspPb)
{
    Status status;
    const auto &objectKey = objectKV.GetObjKey();
    auto &entry = objectKV.GetObjEntry();
    uint64_t offset = objectKV.GetReadOffset();
    // Allocate the memory earlier while the payload is still in flight in the background.
    // This will lower the latency.
    auto completeDataSize = static_cast<size_t>(rspPb.data_size());
    auto needReceiveSz = objectKV.GetReadSize();
    auto metaSz = entry->GetMetadataSize();
    uint64_t cap = completeDataSize + metaSz;
    bool szChanged = (entry->GetShmUnit() == nullptr) || (entry->GetShmUnit()->size != cap);
    // Only create new shm if size changed or not exist.
    if (szChanged) {
        auto shmUnit = std::make_shared<ShmUnit>();
        RETURN_IF_NOT_OK(AllocateMemoryForObject(objectKey, completeDataSize, metaSz, false, evictionManager_,
                                                 *shmUnit));
        shmUnit->id = ShmKey::Intern(GetStringUuid());
        entry->SetShmUnit(shmUnit);
    }

    void *rawPtr = entry->GetShmUnit()->GetPointer();
    CHECK_FAIL_RETURN_STATUS(rawPtr != nullptr, K_RUNTIME_ERROR,
                             "ShmUnit pointer is null before receiving remote payload");
    void *dest = reinterpret_cast<uint8_t *>(rawPtr) + metaSz + objectKV.GetReadOffset();
    // Newer version of worker can connect to us using direct tcp connection
    // and is able to write directly into shared memory.
    if (clientApi->IsV2Client()) {
        status = clientApi->ReceivePayload(dest, needReceiveSz);
        if (status.IsError()) {
            status = WithRpcDiag(status, "GetObjectRemote", localAddress_, address);
        }
    } else {
        // Downlevel client.
        auto f = [this, &address, &clientApi, &entry, &needReceiveSz, &metaSz, offset]() {
            std::vector<RpcMessage> payloads;
            auto rc = clientApi->ReceivePayload(payloads);
            if (rc.IsError()) {
                rc = WithRpcDiag(rc, "GetObjectRemote", localAddress_, address);
            }
            RETURN_IF_NOT_OK(rc);
            PerfPoint copyPoint(PerfKey::WORKER_MEMORY_COPY);
            size_t payloadLen = 0;
            std::vector<std::pair<const uint8_t *, uint64_t>> payloadData;
            for (const auto &msg : payloads) {
                payloadLen += msg.Size();
                payloadData.emplace_back(reinterpret_cast<const uint8_t *>(msg.Data()), msg.Size());
            }
            CHECK_FAIL_RETURN_STATUS(!(payloads.empty() || payloadLen == 0), K_INVALID,
                                     "Payload is null or no bytes to write.");
            CHECK_FAIL_RETURN_STATUS(needReceiveSz == payloadLen, K_RUNTIME_ERROR, "Data size does not match.");
            RETURN_IF_NOT_OK(entry->GetShmUnit()->MemoryCopy(payloadData, memCpyThreadPool_, metaSz + offset));
            copyPoint.Record();
            return Status::OK();
        };
        status = f();
    }
    // Test hook: simulate a payload-receive failure after the data transfer branch above. Uses a
    // call() action so it sets status to an error WITHOUT returning early, letting the cleanup
    // block below run and null the ShmUnit pointer. This reproduces the stale-shmUnit state
    // exercised by retry-to-primary (GetObjectFromRemoteWorkerWithoutDump). See issue #783.
    INJECT_POINT("WorkerOcServiceGetImpl.RetrieveRemotePayload.fail_after_transfer", [&status](const std::string &) {
        status = Status(K_RUNTIME_ERROR, "injected payload receive failure");
        return Status::OK();
    });
    // Clean up on error
    if (status.IsError()) {
        entry->GetShmUnit()->SetHardFreeMemory();
        entry->GetShmUnit()->FreeMemory();
        // FreeMemory nulls the ShmUnit pointer but leaves the freed unit on the entry.
        // Drop it so a retry (e.g. retry-to-primary in GetObjectFromRemoteWorkerWithoutDump)
        // reallocates instead of reusing a unit whose pointer is null, which would write to a
        // near-null address and crash the worker. See issue #783.
        entry->SetShmUnit(nullptr);
        LOG(ERROR) << "Fail to operate entry memory copy because of " << status.ToString();
        if (clientApi->IsV2Client()) {
            clientApi->CleanupOnError(status);
        }
        return status;
    }
    entry->SetDataSize(completeDataSize);
    return Status::OK();
}

namespace {
bool CanRecheckLocalObject(const ReadKey &key, const ObjectInterface *object)
{
    if (object == nullptr || !object->IsBinary() || object->stateInfo.IsCacheInvalid()
        || !object->IsGetDataEnablelFromLocal()) {
        return false;
    }
    return key.spillFailure.code == K_OK || !object->IsSpilled() || object->IsShmUnitExistsAndComplete()
           || key.spillFailure.version != object->GetCreateTime();
}

void RejectUnroutedAppend(const std::string &key, const std::shared_ptr<GetRequest> &request,
                          std::unordered_set<std::string> &failedIds, Status &lastRc)
{
    const Status status(K_NOT_SUPPORTED, "Append objects require a routed read");
    if (request != nullptr) {
        LOG_IF_ERROR(request->MarkFailed(key, status), "Mark Append read failed");
    } else {
        failedIds.emplace(key);
        lastRc = status;
    }
}
}  // namespace

void WorkerOcServiceGetImpl::AttemptGetObjectsLocally(const std::shared_ptr<GetRequest> &request,
                                                      std::map<ReadKey, LockedEntity> &lockedEntries,
                                                      std::unordered_set<std::string> &failedIds, Status &lastRc)
{
    auto localGet = [this, &request, &failedIds, &lastRc](const ReadKey &readKey, std::shared_ptr<SafeObjType> &entry) {
        if (entry->Get() != nullptr && entry->Get()->IsAppend()) {
            if (request && request->IsRoutedShmGet(readKey.objectKey)) {
                WorkerOcServiceAppendImpl::LocalRead read;
                RETURN_IF_NOT_OK(WorkerOcServiceAppendImpl::ReadLocalAppendLocked(readKey.objectKey, *entry, read));
                RETURN_IF_NOT_OK(request->MarkSuccess(readKey.objectKey, std::move(read.snapshot)));
                entry->WUnlock();
                return Status::OK();
            }
            entry->WUnlock();
            RejectUnroutedAppend(readKey.objectKey, request, failedIds, lastRc);
            return Status::OK();
        }
        if (CanRecheckLocalObject(readKey, entry->Get())) {
            ReadObjectKV objectKV(readKey, *entry);
            RETURN_IF_NOT_OK(KeepObjectDataInMemory(objectKV));
            RETURN_IF_NOT_OK(UpdateRequestForSuccess(objectKV, request));
            entry->WUnlock();
            return Status::OK();
        }
        return Status(K_NOT_FOUND, "");
    };

    auto it = lockedEntries.begin();
    while (it != lockedEntries.end()) {
        auto &entry = it->second.safeObj;
        const auto &readKey = it->first;
        auto rc = localGet(readKey, entry);
        if (rc.IsOk()) {
            lockedEntries.erase(it++);
        } else if ((rc.GetCode() == K_OUT_OF_MEMORY || rc.GetCode() == K_IO_ERROR) && entry->Get() != nullptr
                   && (*entry)->IsSpilled()) {
            const auto version = (*entry)->GetCreateTime();
            auto node = lockedEntries.extract(it++);
            node.key().spillFailure = { version, rc.GetCode() };
            lockedEntries.insert(it, std::move(node));
        } else {
            it++;
        }
    }
}

Status WorkerOcServiceGetImpl::QueryMetaDataFromMasterImpl(const HostPort &destMasterHostPort, uint64_t subTimeout,
                                                           const std::vector<std::string> &objKeysToQuery,
                                                           datasystem::master::QueryMetaRspPb &rsp,
                                                           std::vector<RpcMessage> &payloads, bool skipAddLocation)
{
    PerfPoint point(PerfKey::WORKER_QUERY_META_IMPL);
    datasystem::master::QueryMetaReqPb req;
    SetQueryMetaInfo(req, objKeysToQuery, destMasterHostPort.ToString(), true, skipAddLocation);
    std::shared_ptr<WorkerMasterOCApi> workerMasterApi =
        workerMasterApiManager_->GetWorkerMasterApi(destMasterHostPort);
    CHECK_FAIL_RETURN_STATUS(workerMasterApi != nullptr, K_RUNTIME_ERROR, "Get masterApi failed, cannot queryMeta");
    std::function<Status(QueryMetaReqPb &, QueryMetaRspPb &, std::vector<RpcMessage> &)> func =
        [this, &workerMasterApi, &subTimeout](QueryMetaReqPb &req, QueryMetaRspPb &rsp,
                                              std::vector<RpcMessage> &payloads) {
            auto observation = BeginMetadataRpcObservation(workerMasterApi);
            Status s = workerMasterApi->QueryMeta(req, subTimeout, rsp, payloads);
            ObserveMetadataRpc(observation, s);
            if (s.IsError()) {
                payloads.clear();
            }
            return s;
    };
    std::vector<RpcMessage> tmpPayloads;
    auto queryStatus = RedirectRetryWhenMetasMoving(req, rsp, tmpPayloads, func);
    RETURN_IF_NOT_OK(queryStatus);
    RETURN_IF_NOT_OK(CorrectQueryMetaResponse(tmpPayloads, rsp, payloads));
    RETURN_IF_NOT_OK(QueryMetadataFromRedirectMaster(rsp, subTimeout, payloads, skipAddLocation));
    return Status::OK();
}

Status WorkerOcServiceGetImpl::ProcessQueryMetadataResults(
    const Status &lastRc, bool traceEnabled, const std::vector<std::string> &objectKeys,
    std::vector<BatchQueryMetaResult> &batchQueryResults, QueryMetadataFromMasterResult &result, PerfPoint &point)
{
    static_cast<void>(objectKeys);
    std::unordered_set<std::string> objectKeysNotExist;
    std::map<std::string, uint64_t> deletingObjectsWithVersion;
    if (auto mergeRc = MergeQueryMetadataResults(batchQueryResults, traceEnabled, result, objectKeysNotExist,
                                                 deletingObjectsWithVersion);
        mergeRc.IsError()) {
        return lastRc.GetCode() == K_RPC_PEER_DEAD ? lastRc : mergeRc;
    }

    if (lastRc.IsError()) {
        return lastRc;
    }

    auto &queryMetas = result.queryMetas;
    static_cast<void>(queryMetas);
    auto &absentObjectKeysWithVersion = result.absentObjectKeysWithVersion;
    INJECT_POINT("worker.get_no_metadata", [&queryMetas, &result, &objectKeys, &absentObjectKeysWithVersion]() {
        queryMetas.clear();
        result.payloads.clear();
        for (const auto &id : objectKeys) {
            (void)absentObjectKeysWithVersion.emplace(id, 0);
        }
        return Status::OK();
    });

    point.RecordAndReset(PerfKey::WORKER_QUERY_META_HANDLE_NOT_FOUND);
    if (auto finalizeRc = FinalizeAbsentQueryMetadata(objectKeysNotExist, absentObjectKeysWithVersion,
                                                      deletingObjectsWithVersion);
        finalizeRc.IsError()) {
        return finalizeRc;
    }
    point.RecordAndReset(PerfKey::WORKER_QUERY_META_OTHER);
    return lastRc;
}

Status WorkerOcServiceGetImpl::QueryMetadataFromMaster(const std::vector<std::string> &objectKeys, uint64_t subTimeout,
                                                       QueryMetadataFromMasterResult &result, bool skipAddLocation)
{
    PerfPoint point(PerfKey::WORKER_QUERY_META_PRE);
    auto config = GetServerLatencyTraceConfig();
    const bool traceEnabled = ShouldCollectLatencyTrace(config);
    std::vector<master::QueryMetaInfoPb> &queryMetas = result.queryMetas;
    INJECT_POINT("worker.before_query_meta");
    // 1. Get map of objectKeys grouped by master
    point.RecordAndReset(PerfKey::WORKER_QUERY_META_ROUTER);
    CHECK_FAIL_RETURN_STATUS(metadataRouteResolver_ != nullptr, K_NOT_READY, "Metadata route resolver is unavailable");
    auto grouped = metadataRouteResolver_->GroupOwners(objectKeys);
    auto &objKeysGrpByMaster = grouped.groups;
    result.routeFailures = std::move(grouped.failures);
    std::vector<BatchQueryMetaResult> batchQueryResults;
    batchQueryResults.resize(objKeysGrpByMaster.size());
    point.RecordAndReset(PerfKey::WORKER_QUERY_META_BATCH_BY_ADDR);
    queryMetas.reserve(queryMetas.size() + objectKeys.size());
    Status lastRc = DispatchQueryMetadataGroups(objKeysGrpByMaster, subTimeout, batchQueryResults, skipAddLocation);
    point.RecordAndReset(PerfKey::WORKER_QUERY_META_HANDLE_RESULT);
    return ProcessQueryMetadataResults(lastRc, traceEnabled, objectKeys, batchQueryResults, result, point);
}

Status WorkerOcServiceGetImpl::FinalizeAbsentQueryMetadata(
    const std::unordered_set<std::string> &objectKeysNotExist,
    std::map<std::string, uint64_t> &absentObjectKeysWithVersion,
    const std::map<std::string, uint64_t> &deletingObjectsWithVersion)
{
    for (const auto &objectKey : objectKeysNotExist) {
        auto iter = deletingObjectsWithVersion.find(objectKey);
        CHECK_FAIL_RETURN_STATUS(iter != deletingObjectsWithVersion.end(), K_RUNTIME_ERROR,
                                 FormatString("Missing deleting version for absent object %s", objectKey));
        absentObjectKeysWithVersion.emplace(objectKey, iter->second);
    }
    return Status::OK();
}

Status WorkerOcServiceGetImpl::DispatchQueryMetadataGroups(
    std::unordered_map<HostPort, std::vector<std::string>> &objectKeysByMaster, uint64_t subTimeout,
    std::vector<BatchQueryMetaResult> &batchQueryResults, bool skipAddLocation)
{
    std::vector<std::future<Status>> futures;
    futures.reserve(objectKeysByMaster.size());
    std::string traceId = Trace::Instance().GetTraceID();
    int64_t remainingUs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs();
    auto dispatchTime = std::chrono::steady_clock::now();
    Status lastRc;
    auto recordError = [&lastRc](const Status &rc) {
        if (rc.IsError() && (lastRc.GetCode() != K_RPC_PEER_DEAD || rc.GetCode() == K_RPC_PEER_DEAD)) {
            lastRc = rc;
        }
    };
    size_t idx = 0;
    const bool useThreadPoolFanout = ShouldUseServiceThreadPoolFanout();
    for (auto &item : objectKeysByMaster) {
        BatchQueryMetaResult &result = batchQueryResults[idx++];
        auto *itemPtr = &item;
        auto query = [&result, remainingUs, subTimeout, itemPtr, &traceId, dispatchTime, skipAddLocation, this]() {
            TraceGuard traceGuard = Trace::Instance().SetTraceNewID(traceId, true);
            RETURN_IF_NOT_OK(InitTimeoutsFromDispatch(remainingUs, dispatchTime));
            Timer queryMetaTimer;
            auto rc =
                QueryMetaDataFromMasterImpl(itemPtr->first, subTimeout, itemPtr->second, result.rsp, result.payloads,
                                            skipAddLocation);
            if (rc.IsError()) {
                LOG(ERROR) << FormatString("Query metadata from master[%s]: %s, elapsed %.3f ms",
                                           itemPtr->first.ToString(), rc.ToString(),
                                           queryMetaTimer.ElapsedMilliSecond());
                result.failedKeys.insert(itemPtr->second.begin(), itemPtr->second.end());
            }
            result.commUs = Trace::Instance().ConsumeLastRpcCommUs();
            return rc;
        };
        if (!useThreadPoolFanout || idx == objectKeysByMaster.size()) {
            auto rc = query();
            recordError(rc);
        } else {
            futures.emplace_back(workerBatchQueryMetaThreadPool_->Submit(std::move(query)));
        }
    }
    for (auto &future : futures) {
        auto rc = future.get();
        recordError(rc);
    }
    return lastRc;
}

Status WorkerOcServiceGetImpl::MergeQueryMetadataResults(std::vector<BatchQueryMetaResult> &batchQueryResults,
                                                         bool traceEnabled, QueryMetadataFromMasterResult &result,
                                                         std::unordered_set<std::string> &objectKeysNotExist,
                                                         std::map<std::string, uint64_t> &deletingObjectsWithVersion)
{
    for (auto &batchResult : batchQueryResults) {
        if (!batchResult.failedKeys.empty()) {
            continue;
        }
        auto &rsp = batchResult.rsp;
        if (traceEnabled && rsp.latency_phase_us_size() > 0) {
            std::vector<uint32_t> phases(rsp.latency_phase_us().begin(), rsp.latency_phase_us().end());
            MergeDecodedPhasesToTrace(phases, rsp.latency_tick_dropped_count());
        }
        RETURN_IF_NOT_OK(CorrectQueryMetaResponse(batchResult.payloads, rsp, result.payloads));
        result.queryMetas.insert(result.queryMetas.end(), rsp.mutable_query_metas()->begin(),
                                 rsp.mutable_query_metas()->end());
        objectKeysNotExist.insert(rsp.not_exist_ids().begin(), rsp.not_exist_ids().end());
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
            rsp.not_exist_ids_size() == rsp.deleting_versions_size(), K_RUNTIME_ERROR,
            FormatString("The size of not_exist_ids %d and deleting_versions %d not match.", rsp.not_exist_ids_size(),
                         rsp.deleting_versions_size()));
        for (int index = 0; index < rsp.not_exist_ids_size(); ++index) {
            deletingObjectsWithVersion.emplace(rsp.not_exist_ids(index), rsp.deleting_versions(index));
        }
    }
    if (traceEnabled) {
        uint64_t maxComm = 0;
        for (const auto &r : batchQueryResults) {
            maxComm = std::max(maxComm, r.commUs);
        }
        Trace::Instance().AddDownstreamPhase(LatencySummaryPhase::WORKER_RPC_QUERY_META, maxComm);
    }
    return Status::OK();
}

Status WorkerOcServiceGetImpl::QueryMetadataFromRedirectMaster(master::QueryMetaRspPb &rsp, uint64_t subTimeout,
                                                               std::vector<RpcMessage> &payloads, bool skipAddLocation)
{
    for (const auto &redirectInfo : rsp.info()) {
        std::vector<RpcMessage> redirectPayloads;
        master::QueryMetaReqPb redirectQueryReq;
        master::QueryMetaRspPb redirectQueryRsp;
        std::vector<std::string> redirectIds = { redirectInfo.change_meta_ids().begin(),
                                                 redirectInfo.change_meta_ids().end() };
        HostPort redirectMasterAddr;
        RETURN_IF_NOT_OK(redirectMasterAddr.ParseString(redirectInfo.redirect_meta_address()));
        SetQueryMetaInfo(redirectQueryReq, redirectIds, redirectMasterAddr.ToString(), false, skipAddLocation);
        std::shared_ptr<WorkerMasterOCApi> redirectWorkerMasterApi =
            workerMasterApiManager_->GetWorkerMasterApi(redirectMasterAddr);
        CHECK_FAIL_RETURN_STATUS(redirectWorkerMasterApi != nullptr, K_RUNTIME_ERROR,
                                 "hash master get failed, QueryMetadataFromMaster failed");
        auto redirectObservation = BeginMetadataRpcObservation(redirectWorkerMasterApi);
        auto queryStatus =
            redirectWorkerMasterApi->QueryMeta(redirectQueryReq, subTimeout, redirectQueryRsp, redirectPayloads);
        ObserveMetadataRpc(redirectObservation, queryStatus);
        RETURN_IF_NOT_OK(queryStatus);
        // save the result to rsp and payload
        RETURN_IF_NOT_OK(CorrectQueryMetaResponse(redirectPayloads, redirectQueryRsp, payloads));
        std::copy(redirectQueryRsp.mutable_query_metas()->begin(), redirectQueryRsp.mutable_query_metas()->end(),
                  RepeatedFieldBackInserter(rsp.mutable_query_metas()));
        std::copy(redirectQueryRsp.mutable_not_exist_ids()->begin(), redirectQueryRsp.mutable_not_exist_ids()->end(),
                  RepeatedFieldBackInserter(rsp.mutable_not_exist_ids()));
        std::copy(redirectQueryRsp.mutable_deleting_versions()->begin(),
                  redirectQueryRsp.mutable_deleting_versions()->end(),
                  RepeatedFieldBackInserter(rsp.mutable_deleting_versions()));
    }
    return Status::OK();
}

void WorkerOcServiceGetImpl::SetQueryMetaInfo(master::QueryMetaReqPb &req, const std::vector<std::string> &objectKeys,
                                              const std::string &masterAddr, bool redirect, bool skipAddLocation)
{
    // Get master addr successfully, query metadata by WorkerMastrOCApi.
    const std::string queryReqId = GetStringUuid();
    int64_t remainingTime = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTime();
    LOG(INFO) << "Query metadata from master: " << masterAddr << ", object_count: " << objectKeys.size()
              << ", request id: " << queryReqId << ", remainingTime: " << remainingTime;
    *req.mutable_ids() = { objectKeys.begin(), objectKeys.end() };
    req.set_request_id(queryReqId);
    req.set_redirect(redirect);
    req.set_address(localAddress_.ToString());
    req.set_skip_add_location(skipAddLocation);
}

Status WorkerOcServiceGetImpl::CorrectQueryMetaResponse(std::vector<RpcMessage> &tmpPayloads,
                                                        master::QueryMetaRspPb &rsp, std::vector<RpcMessage> &payloads)
{
    if (tmpPayloads.empty()) {
        return Status::OK();
    }
    auto payloadSize = payloads.size();
    auto realPayloadSize = static_cast<uint32_t>(payloadSize);
    if (payloadSize != realPayloadSize) {
        RETURN_STATUS(StatusCode::K_RUNTIME_ERROR, "overflow happen");
    }
    bool overflow = false;
    for (auto iter = rsp.mutable_query_metas()->begin(); iter != rsp.mutable_query_metas()->end(); ++iter) {
        auto &queryMeta = *iter;
        std::for_each(queryMeta.mutable_payload_indexs()->begin(), queryMeta.mutable_payload_indexs()->end(),
                      [realPayloadSize, &overflow](uint32_t &idx) {
                          overflow |= (idx > UINT32_MAX - realPayloadSize);
                          idx += realPayloadSize;
                      });
    }
    payloads.insert(payloads.end(), std::make_move_iterator(tmpPayloads.begin()),
                    std::make_move_iterator(tmpPayloads.end()));
    if (overflow) {
        RETURN_STATUS(StatusCode::K_RUNTIME_ERROR, "overflow happen");
    }
    return Status::OK();
}

Status WorkerOcServiceGetImpl::GetObjectsFromAnywhere(std::vector<master::QueryMetaInfoPb> &queryMetas,
                                                      const std::shared_ptr<GetRequest> &request,
                                                      std::vector<RpcMessage> &payloads,
                                                      std::map<ReadKey, LockedEntity> &lockedEntries,
                                                      std::unordered_set<std::string> &failedIds,
                                                      std::set<ReadKey> &needRetryIds)
{
    PerfPoint totalPoint(PerfKey::WORKER_GET_OBJECTS_FROM_ANYWHERE);
    PerfPoint stagePoint(PerfKey::WORKER_GET_OBJECTS_FROM_ANYWHERE_BATCH);
    std::map<std::string, uint64_t> rejected;
    queryMetas.erase(std::remove_if(queryMetas.begin(), queryMetas.end(), [&](const auto &item) {
        const auto &meta = item.meta();
        if (meta.is_append()) {
            rejected.emplace(meta.object_key(), meta.version());
        }
        return meta.is_append();
    }), queryMetas.end());
    BatchUnlockForGet(rejected, lockedEntries);
    Status lastRc;
    for (const auto &[key, version] : rejected) {
        if (request && request->IsRoutedShmGet(key)) {
            const Status status(K_NO_AVAILABLE_WORKER, "Relocate the Append primary");
            // Do not turn another item into a relocation when it relies on last_rc.
            LOG_IF_ERROR(request->MarkFailed(key, status, false), "Mark Append read for relocation");
        } else {
            RejectUnroutedAppend(key, request, failedIds, lastRc);
        }
    }
    RETURN_IF_NOT_OK(
        GetObjectsFromAnywhereBatched(queryMetas, request, payloads, lockedEntries, failedIds, needRetryIds));
    return lastRc;
}

Status WorkerOcServiceGetImpl::GetObjectsFromAnywhereSerially(const std::vector<master::QueryMetaInfoPb> &queryMetas,
                                                              const std::shared_ptr<GetRequest> &request,
                                                              std::vector<RpcMessage> &payloads,
                                                              std::map<ReadKey, LockedEntity> &lockedEntries,
                                                              std::unordered_set<std::string> &failedIds,
                                                              std::set<ReadKey> &needRetryIds)
{
    Status lastRc;
    std::vector<std::string> successIds;
    successIds.reserve(queryMetas.size());
    for (auto queryIt = queryMetas.begin(); queryIt != queryMetas.end(); ++queryIt) {
        const auto &queryMeta = *queryIt;
        const auto &meta = queryMeta.meta();
        const auto dataFormat = static_cast<DataFormat>(queryMeta.meta().config().data_format());
        const auto &objectKey = meta.object_key();
        if (dataFormat != DataFormat::BINARY && dataFormat != DataFormat::HETERO) {
            lastRc = Status(K_INVALID, "object data format not match.");
            MarkRemoteGetFailure(request.get(), objectKey, lastRc);
            failedIds.emplace(objectKey);
            LOG(ERROR) << lastRc;
            continue;
        }
        auto iter = lockedEntries.find(ReadKey(objectKey));
        if (iter == lockedEntries.end()) {
            LOG(ERROR) << FormatString("[ObjectKey %s] QueryMeta exist but lock entry absent, should not happen",
                                       objectKey);
            lastRc = Status(K_UNKNOWN_ERROR, "QueryMeta exist but lock entry absent, should not happen");
            continue;
        }
        const auto &readKey = iter->first;
        Timer getFromRemoteTimer;
        auto status = GetObjectFromAnywhereWithLock(readKey, request, iter->second.safeObj, queryMeta, payloads);
        double remoteElapsed = getFromRemoteTimer.ElapsedMilliSecond();
        if (status.IsOk()) {
            LOG(INFO) << FormatString("[ObjectKey %s] Get from remote success, elapsed %.3f ms.", objectKey,
                                      remoteElapsed);
            successIds.push_back(objectKey);
            continue;
        }
        failedIds.emplace(objectKey);
        if (status.GetCode() == K_WORKER_PULL_OBJECT_NOT_FOUND) {
            LOG(INFO) << FormatString("[ObjectKey %s] Object not found in remote worker, elapsed %.3f ms.", objectKey,
                                      remoteElapsed);
            (void)needRetryIds.emplace(readKey);
        } else if (status.GetCode() == K_OUT_OF_MEMORY) {
            LOG(INFO) << FormatString("[ObjectKey %s] Out of memory, get remote abort, elapsed %.3f ms.", objectKey,
                                      remoteElapsed);
            lastRc = status;
            // QueryMeta may already have created UNACK locations for the unprocessed suffix.
            while (++queryIt != queryMetas.end()) {
                failedIds.emplace(queryIt->meta().object_key());
            }
            break;
        } else {
            LOG(ERROR) << FormatString("[ObjectKey %s] Get from remote failed: %s, elapsed %.3f ms.", objectKey,
                                       status.ToString(), remoteElapsed);
            MarkRemoteGetFailure(request.get(), objectKey, status);
            lastRc = status;
        }
    }

    if (successIds.size() != queryMetas.size()) {
        LOG(ERROR) << "Failed to get object data from remote. " << successIds.size() << " objects pulled success: ["
                   << VectorToString(successIds) << "], meta data num: " << queryMetas.size()
                   << " lastRc: " << lastRc.ToString();
    }
    return lastRc;
}

Status WorkerOcServiceGetImpl::PrepareRemoteGetEntry(const ReadKey &key, const master::QueryMetaInfoPb &queryMeta,
                                                     SafeObjType &entry, std::shared_ptr<SafeObjType> &staged)
{
    const auto &meta = queryMeta.meta();
    if (key.spillFailure.Matches(meta.version()) && entry.Get() != nullptr
        && entry->GetCreateTime() == meta.version() && entry->IsBinary() && entry->IsPublished()
        && !entry->stateInfo.IsCacheInvalid() && entry->IsSpilled()) {
        const bool hasPeer = !queryMeta.address().empty() && queryMeta.address() != localAddress_.ToString();
        const bool hasL2 = FLAGS_enable_l2_cache_fallback && IsSupportL2Storage(supportL2Storage_)
                           && IsL2BackedWriteMode(static_cast<WriteMode>(meta.config().write_mode()));
        const bool hasAlternateSource = hasPeer || queryMeta.payload_indexs_size() != 0 || hasL2;
        CHECK_FAIL_RETURN_STATUS(hasAlternateSource, key.spillFailure.code,
                                 "Local spill refill failed and no alternate source is available");
        // Remote preparation can replace the object more than once, including on a size retry.
        staged = std::make_shared<SafeObjType>();
    }
    return ReplaceGetEntry(meta, staged ? *staged : entry);
}

Status WorkerOcServiceGetImpl::CommitSpillRefill(const master::QueryMetaInfoPb &queryMeta, SafeObjType &entry,
                                                 SafeObjType &staged)
{
    if (staged.Get() == nullptr || !staged->IsBinary() || staged->stateInfo.IsCacheInvalid()
        || staged->stateInfo.IsNeedToDelete()
        || !staged->IsShmUnitExistsAndComplete() || staged->GetCreateTime() != entry->GetCreateTime()
        || staged->GetDataSize() != entry->GetDataSize() || staged->GetMetadataSize() != entry->GetMetadataSize()) {
        return Status::OK();
    }
    const auto unit = staged->GetShmUnit();
    if (!queryMeta.requester_location_acked()) {
        UpdateLocationParam param{ queryMeta.meta().object_key(), entry->GetCreateTime(),
                                   static_cast<uint32_t>(entry->stateInfo.GetDataFormat()),
                                   Trace::Instance().GetTraceID(), std::weak_ptr<ShmUnit>(unit) };
        RETURN_IF_NOT_OK(asyncUpdateLocationManager_->AddTask(UpdateLocationTask(std::move(param))));
    }
    entry->SetShmUnit(unit);
    entry->stateInfo.SetIncompleted(false);
    if (WorkerOcSpill::Instance()->ClearCorruptLocation(queryMeta.meta().object_key(), entry->GetCreateTime())) {
        entry->stateInfo.SetSpillState(false);
    }
    return Status::OK();
}

Status WorkerOcServiceGetImpl::GetObjectFromAnywhereWithLock(const ReadKey &readKey,
                                                             const std::shared_ptr<GetRequest> &request,
                                                             std::shared_ptr<SafeObjType> &entry,
                                                             const master::QueryMetaInfoPb &queryMeta,
                                                             std::vector<RpcMessage> &payloads)
{
    const auto &meta = queryMeta.meta();
    const auto &address = queryMeta.address();
    const auto objectKey = meta.object_key();
    VLOG(1) << "Get object from remote, object meta is: " << LogHelper::IgnoreSensitive(meta) << ", payload_index_size"
            << queryMeta.payload_indexs_size() << ", addr: " << address;
    INJECT_POINT("worker.GetObjectFromAnywhere");

    if (CanRecheckLocalObject(readKey, entry->Get())) {
        // If a local publish or remote get finished between QueryMeta and ReserveGetAndLock,
        // we will get a valid object here.
        ReadObjectKV objectKV(readKey, *entry);
        Status rc = KeepObjectDataInMemory(objectKV);
        if (rc.IsOk()) {
            RETURN_IF_NOT_OK(UpdateRequestForSuccess(objectKV, request));
            return Status::OK();
        } else if (rc.GetCode() != K_NOT_FOUND) {
            return rc;
        }
        // A metadata-only local entry is a cache miss, not a failure of the resolved remote copy.
    }
    std::shared_ptr<SafeObjType> staged;
    RETURN_IF_NOT_OK(PrepareRemoteGetEntry(readKey, queryMeta, *entry, staged));
    auto &target = staged ? staged : entry;
    ReadObjectKV objectKV(readKey, *target);
    const bool deferLocationUpdate = staged != nullptr;
    Status status = queryMeta.payload_indexs_size() == 0
                        ? GetObjectFromRemoteOnLock(meta, request, address, queryMeta.single_copy(), objectKV,
                                                    deferLocationUpdate)
                        : GetObjectFromQueryMetaResultOnLock(request, queryMeta, payloads, objectKV,
                                                             deferLocationUpdate);
    if (status.IsError()) {
        HandleGetFailureHelper(target);
    } else if (staged) {
        return CommitSpillRefill(queryMeta, *entry, *staged);
    }

    return status;
}

void WorkerOcServiceGetImpl::CheckAndReturnPullNotFoundForRetry(const ObjectMetaPb &meta, const std::string &address,
                                                                SafeObjType &entry, Status &checkConnectStatus,
                                                                Status &status)
{
    // If we cannot get data from L2 cache and address is empty, it means that the object may be
    // being deleting or is being cache invalid (so it's location list is empty), so let's return
    // K_WORKER_PULL_OBJECT_NOT_FOUND to let it try get again.
    if (entry->GetShmUnit() == nullptr) {
        if ((address.empty() && !IsNearDeathObject(address, meta)) || checkConnectStatus.GetCode() == K_NOT_FOUND) {
            status = Status(K_WORKER_PULL_OBJECT_NOT_FOUND, "not found");
        }
    }
}

Status WorkerOcServiceGetImpl::GetObjectFromRemoteOnLock(const ObjectMetaPb &meta,
                                                         const std::shared_ptr<GetRequest> &request,
                                                         const std::string &address, bool singleCopy,
                                                         ReadObjectKV &objectKV,
                                                         bool deferLocationUpdate)
{
    PerfPoint point(PerfKey::WORKER_PULL_REMOTE_DATA);
    const bool traceEnabled = ShouldCollectLatencyTrace(GetServerLatencyTraceConfig());
    SafeObjType &entry = objectKV.GetObjEntry();
    const std::string &objKey = meta.object_key();

    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(objectKV.CheckReadOffset(), "Read offset verify failed");
    Status status(K_RUNTIME_ERROR, FormatString("Fail to get object %s from remote worker, addr: %s", objKey, address));
    Timer endToEndTimer;
    Status checkConnectStatus;
    bool ifWorkerConnected = false;
    ForwardedHixlRead read(request ? request->HixlReader() : nullptr);
    if (!address.empty()) {
        HostPort hostAddr;
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(hostAddr.ParseString(address),
                                         FormatString("Parse object %s address %s failed", objKey, address));
        // Step1: Try to get data from local AZ's worker
        CHECK_FAIL_RETURN_STATUS(endpointPolicy_ != nullptr, K_NOT_READY, "Object endpoint policy is unavailable");
        checkConnectStatus = endpointPolicy_->CheckEndpoint(
            hostAddr, ToleranceNotExistNode(singleCopy, meta.config().write_mode()));
        if (checkConnectStatus.IsOk()) {
            ifWorkerConnected = true;
            INJECT_POINT("worker.before_GetObjectFromRemoteWorkerAndDump");
            status = GetObjectFromRemoteWorkerAndDump(address, meta.primary_address(), meta.data_size(), objectKV,
                                                      deferLocationUpdate, read);
            // Peer may die between CheckEndpoint and this RPC (scale-down);
            // L2-backed objects fall through to the L2 fallback below instead of fast-failing.
            // entry.Get() is non-null here: the caller called SetObjectEntryAccordingToMeta before
            // the RPC; the nullptr check below targets CreateCopyMeta failure, not RPC failure.
            const bool l2Backed = IsL2BackedWriteMode(WriteMode(meta.config().write_mode()));
            if (status.GetCode() == K_OUT_OF_MEMORY || status.GetCode() == K_TRY_AGAIN
                || IsRetryableRpcError(status)
                || (IsNonRetryableRpcError(status) && !(l2Backed && FLAGS_enable_l2_cache_fallback))) {
                return status;
            }
            if (entry.Get() == nullptr) {
                // Return error if CreateCopyMeta failed.
                RETURN_STATUS(K_NOT_FOUND, FormatString("Get from remote worker failed, object(%s) not exist in "
                                                        "worker, maybe the object has been deleted.",
                                                        objKey));
            }
        }
    } else {
        status = Status(K_RUNTIME_ERROR,
                        FormatString("Fail to get object %s from remote worker, no object copy exists.", objKey));
    }
    bool isFromL2 = false;
    // Step3: Try to get data from
    if (status.IsError()) {
        Timer timer;
        TryGetFromL2CacheWhenNotFoundInWorker(meta, address, ifWorkerConnected, objectKV, status, traceEnabled);
        LOG(INFO) << "Query from L2 cache use " << timer.ElapsedMilliSecond() << " millisecond, address: " << address
                  << ", ifWorkerConnected: " << ifWorkerConnected;
        CheckAndReturnPullNotFoundForRetry(meta, address, entry, checkConnectStatus, status);
        isFromL2 = true;
    }
    RETURN_IF_NOT_OK(ValidateRemoteGetResult(ifWorkerConnected, status, entry, objKey, address));

    LOG(INFO) << FormatString("object(%s) get from remote finish, size:%zu, use %f millisecond.", objKey,
                              entry->GetDataSize(), endToEndTimer.ElapsedMilliSecond());
    point.Record();

    isFromL2 ? CacheHitInfo::Instance().IncL2Hit(1) : CacheHitInfo::Instance().IncRemoteHit(1);
    return UpdateRequestForSuccess(objectKV, request);
}

void WorkerOcServiceGetImpl::TryGetFromL2CacheWhenNotFoundInWorker(const ObjectMetaPb &meta, const std::string &address,
                                                                   bool ifWorkerConnected, ObjectKV &objectKV,
                                                                   Status &status, bool traceEnabled)
{
    if (!FLAGS_enable_l2_cache_fallback) {
        if (status.GetCode() != K_IO_ERROR) {
            status = Status(K_NOT_FOUND_IN_L2CACHE, status.GetMsg());
        }
        return;
    }
    const ConfigPb &configPb = meta.config();
    bool writeToL2Storage = IsL2BackedWriteMode(WriteMode(configPb.write_mode()));
    // If a copy exists and the worker where the copy is located is disconnected, the data will not be cached locally
    // (the data obtained from L2 cache may be inconsistent with the copy, avoiding consistency issues).
    bool isQueryWithoutCopy = !address.empty() && !ifWorkerConnected;
    // No worker holds the object or got error when pulling from remote worker, pull object from persistence api.
    if (writeToL2Storage && IsSupportL2Storage(supportL2Storage_)) {
        if (traceEnabled) {
            Trace::Instance().AddLatencyTick(LatencyTickKey::WORKER_L2CACHE_READ_START);
        }
        if (isQueryWithoutCopy) {
            status = GetObjectFromPersistenceAndDumpWithoutCopyMeta(objectKV);
        } else {
            status = GetObjectFromPersistenceAndDump(objectKV);
        }
        if (traceEnabled) {
            Trace::Instance().AddLatencyTick(LatencyTickKey::WORKER_L2CACHE_READ_END);
        }
    }
}

Status WorkerOcServiceGetImpl::GetObjectFromPersistenceAndDumpWithoutCopyMeta(ObjectKV &objectKV,
                                                                              bool noVersionAvailable, bool needDelete,
                                                                              uint64_t minVersion)
{
    const auto &objectKey = objectKV.GetObjKey();
    SafeObjType &entry = objectKV.GetObjEntry();
    LOG(INFO) << FormatString("Get object from L2 storage, object key is : %s", objectKey);

    int64_t remainingTime = GetRequestContext()->reqTimeoutDuration.CalcRemainingTime();
    CHECK_FAIL_RETURN_STATUS(remainingTime > 0, K_RPC_DEADLINE_EXCEEDED,
                             FormatString("Request timeout (%ld ms).", -remainingTime));
    CHECK_FAIL_RETURN_STATUS(persistenceApi_ != nullptr, K_RUNTIME_ERROR, "persistenceApi is nullptr");

    std::shared_ptr<std::stringstream> buffer = std::make_shared<std::stringstream>();

    PerfPoint point(PerfKey::WORKER_GET_L2_CACHE);
    Status res;
    if (!noVersionAvailable) {
        res = persistenceApi_->Get(objectKey, entry->GetCreateTime(), remainingTime, buffer);
    } else {
        res = persistenceApi_->GetWithoutVersion(objectKey, remainingTime, minVersion, buffer);
    }
    point.Record();
    if (res.GetCode() == K_NOT_FOUND_IN_L2CACHE && noVersionAvailable) {
        return res;
    }
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(res,
                                     FormatString("Call get object from L2 storage failed. objectKey:%s", objectKey));

    PerfPoint saveLocal(PerfKey::WORKER_L2_CACHE_DATA_SAVE_LOCAL);
    std::string bufferStr = buffer->str();

    std::vector<RpcMessage> payloads;
    payloads.emplace_back();
    auto &ele = payloads.back();
    RETURN_IF_NOT_OK(ele.ZeroCopyBuffer((void *)bufferStr.data(), bufferStr.size()));
    RETURN_IF_NOT_OK(SaveBinaryObjectToMemory(objectKV, payloads, evictionManager_, memCpyThreadPool_));
    const auto &shmUnit = entry->GetShmUnit();
    if (!evictionManager_->TryOnRefillWithoutSize(objectKey)) {
        evictionManager_->OnRefill(objectKey, shmUnit == nullptr ? 0 : shmUnit->GetMigratableSize());
    }
    entry->stateInfo.SetNeedToDelete(needDelete);
    saveLocal.Record();
    return Status::OK();
}

Status WorkerOcServiceGetImpl::GetObjectFromPersistenceAndDump(ObjectKV &objectKV)
{
    return GetObjectFromPersistenceAndDumpWithoutCopyMeta(objectKV);
}

Status WorkerOcServiceGetImpl::GetObjectFromQueryMetaResultOnLock(const std::shared_ptr<GetRequest> &request,
                                                                  const master::QueryMetaInfoPb &queryMeta,
                                                                  std::vector<RpcMessage> &payloads,
                                                                  ReadObjectKV &objectKV,
                                                                  bool deferLocationUpdate)
{
    PerfPoint point(PerfKey::WORKER_PULL_QUERY_DATA);
    const auto &idxs = queryMeta.payload_indexs();
    const auto &objectKey = objectKV.GetObjKey();
    VLOG(1) << FormatString("[ObjectKey %s] Get from query result", objectKey);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(objectKV.CheckReadOffset(), "Read offset verify failed");
    CHECK_FAIL_RETURN_STATUS(
        *idxs.rbegin() < payloads.size(), StatusCode::K_RUNTIME_ERROR,
        FormatString("payload index[%ld] large equal than payloads size[%ld]", *idxs.rbegin(), payloads.size()));
    std::vector<RpcMessage> objDatas;
    objDatas.resize(queryMeta.payload_indexs_size());
    uint32_t i = 0;
    for (auto idx : idxs) {
        CHECK_FAIL_RETURN_STATUS(
            idx < payloads.size(), StatusCode::K_RUNTIME_ERROR,
            FormatString("payload index[%ld] large equal than payloads size[%ld]", idx, payloads.size()));
        objDatas[i++] = std::move(payloads[idx]);
    }
    RETURN_IF_NOT_OK(SaveBinaryObjectToMemory(objectKV, objDatas, evictionManager_, memCpyThreadPool_));
    if (!deferLocationUpdate) {
        UpdateLocationParam param = { objectKey, objectKV.GetObjEntry()->GetCreateTime(),
                                      static_cast<uint32_t>(objectKV.GetObjEntry()->stateInfo.GetDataFormat()),
                                      Trace::Instance().GetTraceID() };
        UpdateLocationTask task = UpdateLocationTask(param);
        RETURN_IF_NOT_OK(asyncUpdateLocationManager_->AddTask(std::move(task)));
    }
    const auto &shmUnit = objectKV.GetObjEntry()->GetShmUnit();
    if (!evictionManager_->TryOnRefillWithoutSize(objectKey)) {
        evictionManager_->OnRefill(objectKey, shmUnit == nullptr ? 0 : shmUnit->GetMigratableSize());
    }
    point.Record();
    CacheHitInfo::Instance().IncRemoteHit(1);
    return UpdateRequestForSuccess(objectKV, request);
}

void WorkerOcServiceGetImpl::AsyncUpdateLocationFunc(UpdateLocationTask &&task)
{
    // The async update location worker thread does not inherit the trace ID from
    // the handler that dispatched the task. Re-establish it from the first param
    // (captured at AddTask time on the handler thread) so this VLOG and the
    // downstream CreateCopyMeta RPC carry the original request's trace ID for
    // correlation. Aggregated/batch tasks may merge params with different trace
    // IDs; we pick the first for the entry log, single-param path restores it
    // before the RPC. Use keep=true so the scope guard does not clear the trace
    // for sibling work on this thread.
    const auto &params = task.GetParams();
    if (!params.empty() && !params.front().traceID.empty()) {
        TraceGuard traceGuard = Trace::Instance().SetTraceNewID(params.front().traceID, true);
        (void)traceGuard;
    }
    VLOG(1) << "AsyncUpdateLocationFunc, the size is " << params.size();
    if (params.empty()) {
        return;
    }
    const int64_t updateLocationTimeoutMs = 3000;
    GetRequestContext()->reqTimeoutDuration.Init(updateLocationTimeoutMs);
    PerfPoint point(PerfKey::WORKER_ASYNC_UPDATE_LOCATION_FUNCTION);
    if (params.size() == 1) {
        return AsyncUpdateSingleLocationFunc(std::move(task));
    }
    return AsyncBatchUpdateLocationFunc(std::move(task));
}

void WorkerOcServiceGetImpl::AsyncUpdateSingleLocationFunc(UpdateLocationTask &&task)
{
    master::CreateCopyMetaReqPb req;
    req.set_object_key(task.GetParams().front().objectKey);
    req.set_address(localAddress_.ToString());
    req.set_data_format(task.GetParams().front().data_format);
    req.set_redirect(true);
    req.set_version(task.GetParams().front().version);
    VLOG(1) << FormatString("Send copy metadata to master req: %s", LogHelper::IgnoreSensitive(req));
    master::CreateCopyMetaRspPb rsp;
    std::shared_ptr<WorkerMasterOCApi> workerMasterApi;
    auto routeRc = workerMasterApiManager_->GetWorkerMasterApi(task.GetParams().front().objectKey, workerMasterApi);
    if (routeRc.IsError()) {
        LOG(ERROR) << "GetWorkerMasterApi failed, objectKey: " << task.GetParams().front().objectKey
                   << ", status: " << routeRc.ToString();
        RollbackLocationUpdates(task.GetParams());
        return;
    }
    std::function<Status(CreateCopyMetaReqPb &, CreateCopyMetaRspPb &)> func =
        [&workerMasterApi](CreateCopyMetaReqPb &req, CreateCopyMetaRspPb &rsp) {
            INJECT_POINT("CreateCopyMeta.skip", []() { return Status::OK(); });
            return workerMasterApi->CreateCopyMeta(req, rsp);
        };
    Status rc = RedirectRetryWhenMetaMoving(req, rsp, workerMasterApi, func);
    if (IsRetryableRpcError(rc) || IsNonRetryableRpcError(rc)) {
        Status status = asyncUpdateLocationManager_->AddTask(std::move(task));
        if (status.IsError()) {
            LOG(WARNING) << FormatString("Add retry task failed: %s", status.ToString());
            RollbackLocationUpdates(task.GetParams());
        }
    } else if (rc.IsOk() && task.GetParams().front().version > 0 && rsp.version() == 0) {
        // The master ignored the registration because the replica version is behind the current meta.
        // The copy would never be registered, notified or invalidated again, so roll it back.
        LOG(INFO) << FormatString("The pulled replica of objectKey(%s) is behind the current meta, roll it back.",
                                  task.GetParams().front().objectKey);
        RollbackLocationUpdates(task.GetParams());
    } else if (rc.IsError()) {
        LOG(INFO) << "Update location info failed, the object key is " << task.GetParams().front().objectKey;
        RollbackLocationUpdates(task.GetParams());
    }
}

void WorkerOcServiceGetImpl::AsyncBatchUpdateLocationFunc(UpdateLocationTask &&task)
{
    std::vector<UpdateLocationParam> retryParams;
    std::vector<UpdateLocationParam> failed;
    std::vector<std::string> objectKeys;
    for (const auto &param : task.GetParams()) {
        objectKeys.emplace_back(param.objectKey);
    }
    // grouped by master address
    auto grouped = metadataRouteResolver_->GroupOwners(objectKeys);
    AppendRouteFailures(grouped);
    auto &objKeysGrpByMaster = grouped.groups;
    std::unordered_map<HostPort, std::vector<UpdateLocationParam>> paramsGroupByAddress;
    paramsGroupByAddress.reserve(objKeysGrpByMaster.size());
    std::vector<UpdateLocationParam> params = task.ExtractParams();
    bool found;
    for (auto param : params) {
        found = false;
        for (auto groupInfo : objKeysGrpByMaster) {
            auto it = std::find(groupInfo.second.begin(), groupInfo.second.end(), param.objectKey);
            if (it != groupInfo.second.end()) {
                paramsGroupByAddress[groupInfo.first].reserve(groupInfo.second.size());
                paramsGroupByAddress[groupInfo.first].emplace_back(param);
                found = true;
                break;
            }
        }
        if (!found) {
            LOG(INFO) << "AsyncUpdateLocation not found the object key " << param.objectKey;
            retryParams.emplace_back(param);
        }
    }
    GroupSendCreateMultiCopyMeta(paramsGroupByAddress, retryParams, failed);
    if (!retryParams.empty()) {
        UpdateLocationTask retryTask = UpdateLocationTask(retryParams);
        Status rc = asyncUpdateLocationManager_->AddTask(std::move(retryTask));
        if (rc.IsError()) {
            LOG(WARNING) << FormatString("Add retry task failed: %s", rc.ToString());
            failed.insert(failed.end(), retryParams.begin(), retryParams.end());
        }
    }
    RollbackLocationUpdates(failed);
}

void WorkerOcServiceGetImpl::GroupSendCreateMultiCopyMeta(
    std::unordered_map<HostPort, std::vector<UpdateLocationParam>> &paramsGroupByAddress,
    std::vector<UpdateLocationParam> &retryParams, std::vector<UpdateLocationParam> &failed)
{
    // grouped send batch request
    for (const auto &group : paramsGroupByAddress) {
        if (group.second.empty()) {
            continue;
        }
        std::shared_ptr<WorkerMasterOCApi> workerMasterApi;
        workerMasterApiManager_->GetWorkerMasterApi(group.first, workerMasterApi);
        if (workerMasterApi == nullptr) {
            retryParams.insert(retryParams.end(), group.second.begin(), group.second.end());
            continue;
        }
        master::CreateMultiCopyMetaReqPb req;
        master::CreateMultiCopyMetaRspPb rsp;
        req.set_address(localAddress_.ToString());
        req.set_redirect(true);
        for (const auto &elem : group.second) {
            auto reqElem = req.add_multi_copy_meta_req_elems();
            reqElem->set_object_key(elem.objectKey);
            reqElem->set_data_format(elem.data_format);
            reqElem->set_version(elem.version);
        }
        std::function<Status(CreateMultiCopyMetaReqPb &, CreateMultiCopyMetaRspPb &)> func =
            [&workerMasterApi](CreateMultiCopyMetaReqPb &multiCopyReq, CreateMultiCopyMetaRspPb &multiCopyRsp) {
                INJECT_POINT("CreateMultiCopyMeta.skip", []() { return Status::OK(); });
                return workerMasterApi->CreateMultiCopyMeta(multiCopyReq, multiCopyRsp);
            };
        Status status = RedirectRetryWhenMetasMoving(req, rsp, func);
        if (status.IsError()) {
            VLOG(1) << "CreateMultiCopyMeta failed, status: " << status.ToString();
            if (IsRetryableRpcError(status) || IsNonRetryableRpcError(status)) {
                retryParams.insert(retryParams.end(), group.second.begin(), group.second.end());
            } else {
                failed.insert(failed.end(), group.second.begin(), group.second.end());
            }
            continue;
        }
        UpdateLocationRedirectKeysToRetry(rsp.info(), group.second, retryParams);
        // if success, deal the failed_object_keys returned by res
        if (rsp.failed_object_keys().empty()) {
            continue;
        }
        const auto &keys = rsp.failed_object_keys();
        const std::unordered_set<std::string> rejected(keys.begin(), keys.end());
        for (const auto &param : group.second) {
            if (rejected.count(param.objectKey) != 0) {
                failed.emplace_back(param);
            }
        }
    }
}

void WorkerOcServiceGetImpl::UpdateLocationRedirectKeysToRetry(
    const google::protobuf::RepeatedPtrField<RedirectMetaInfo> &infos, const std::vector<UpdateLocationParam> &params,
    std::vector<UpdateLocationParam> &retryParams)
{
    if (infos.empty()) {
        return;
    }
    std::unordered_set<std::string> allObjKeySet;
    for (const auto &redirectInfo : infos) {
        const auto &redirectObjKeys = redirectInfo.change_meta_ids();
        allObjKeySet.insert(redirectObjKeys.begin(), redirectObjKeys.end());
    }
    for (const auto &param : params) {
        if (allObjKeySet.find(param.objectKey) != allObjKeySet.end()) {
            retryParams.emplace_back(param);
        }
    }
}

void WorkerOcServiceGetImpl::RollbackLocationUpdates(const std::vector<UpdateLocationParam> &failed)
{
    if (failed.empty()) {
        return;
    }
    std::unordered_map<std::string, uint64_t> versions;
    for (const auto &param : failed) {
        versions.emplace(param.objectKey, param.version);
    }
    DeleteObjectsMetaUnacked(versions);
    int clearCount = 0;
    int failCount = 0;
    for (const auto &param : failed) {
        std::shared_ptr<SafeObjType> entry;
        auto status = objectTable_->Get(param.objectKey, entry);
        if (status.IsError()) {
            if (status.GetCode() == StatusCode::K_NOT_FOUND) {
                continue;
            }
            failCount++;
            continue;
        }
        Status rc = TryLockWithRetry(param.objectKey, entry);
        if (rc.IsError()) {
            failCount++;
            continue;
        }
        Raii unlock([&entry]() { entry->WUnlock(); });
        if (entry->Get() == nullptr || (*entry)->GetCreateTime() != param.version) {
            continue;
        }
        if (param.refillShm) {
            auto unit = param.refillShm->lock();
            if (!unit || (*entry)->GetShmUnit() != unit) {
                continue;
            }
            if ((*entry)->IsSpilled()) {
                LOG_IF_ERROR((*entry)->FreeResources(), "Failed to release unregistered refill");
                continue;
            }
        }
        ObjectKV objectKV(param.objectKey, *entry);
        auto clearRc = ClearObject(objectKV);
        if (clearRc.IsOk()) {
            clearCount++;
        } else {
            LOG(ERROR) << FormatString("Failed to erase object %s from object table, %s", param.objectKey,
                                       clearRc.ToString());
        }
    }
    if (failCount > 0) {
        LOG(WARNING) << FormatString("Clear objects by update location: total %d, cleared %d, failed %d",
                                     static_cast<int>(failed.size()), clearCount, failCount);
    } else if (clearCount > 0) {
        LOG(INFO) << FormatString("Clear objects by update location: total %d, cleared %d",
            static_cast<int>(failed.size()), clearCount);
    }
}

Status WorkerOcServiceGetImpl::RemoveLocation(const std::string &objectKey, uint64_t version,
                                              RemoveMetaReqPb::Cause cause)
{
    INJECT_POINT("worker.remove_location");
    std::shared_ptr<WorkerMasterOCApi> api;
    RETURN_IF_NOT_OK(workerMasterApiManager_->GetWorkerMasterApi(objectKey, api));
    RemoveMetaReqPb req;
    RemoveMetaRspPb rsp;
    req.add_ids(objectKey);
    req.set_address(localAddress_.ToString());
    req.set_cause(cause);
    req.set_version(version);
    req.set_redirect(true);
    if (cause == RemoveMetaReqPb::ROLLBACK_UNACK) {
        auto *objectVersion = req.add_id_with_version();
        objectVersion->set_id(objectKey);
        objectVersion->set_version(version);
    }
    const Status rpcStatus = api->RemoveMeta(req, rsp);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(ValidateRollbackUnackRpcResult(cause, rpcStatus, rsp),
                                     FormatString("[ObjectKey %s] Remove location failed.", objectKey));
    if (rsp.meta_is_moving() || !rsp.info().empty() || !rsp.failed_ids().empty()) {
        RETURN_STATUS(K_TRY_AGAIN, FormatString("[ObjectKey %s] Remove location needs retry.", objectKey));
    }
    if (cause == RemoveMetaReqPb::ROLLBACK_UNACK
        && std::find(rsp.success_ids().begin(), rsp.success_ids().end(), objectKey) == rsp.success_ids().end()) {
        RETURN_STATUS(K_TRY_AGAIN, FormatString("[ObjectKey %s] UNACK rollback was not acknowledged.", objectKey));
    }
    return Status::OK();
}

bool WorkerOcServiceGetImpl::IsNearDeathObject(const std::string &location, const ObjectMetaPb &meta)
{
    // 1. The location is get from master, it is empty means the object's location list is empty.
    // 2. The primary address is empty means the object's primary node has been restart or dead.
    // If 1 and 2 are both true, it means that the object can never be get from datasystem because
    // of the node dead/restart, in this scenario, we say the object is near-death.
    return location.empty() && meta.primary_address().empty();
}

bool WorkerOcServiceGetImpl::IsGetFromL2Storage(bool canNotFindInWorker, bool writeToL2Storage,
                                                datasystem::L2StorageType storageType)
{
    return canNotFindInWorker && writeToL2Storage && TESTFLAG(supportL2Storage_, storageType);
}

Status WorkerOcServiceGetImpl::BatchLockForGet(const std::set<ReadKey> &readKeys,
                                               std::map<ReadKey, LockedEntity> &lockedEntries,
                                               std::unordered_set<std::string> &failObjects, GetRequest *request)
{
    Status lastRc;
    lockedEntries.clear();
    for (const auto &readKey : readKeys) {
        const auto &objectKey = readKey.objectKey;
        std::shared_ptr<SafeObjType> entry;
        bool isInsert;
        Status rc = objectTable_->ReserveGetAndLock(objectKey, entry, isInsert);
        if (rc.IsOk()) {
            if (isInsert) {
                SetEmptyObjectEntry(objectKey, *entry);
            }
            (void)lockedEntries.emplace(readKey, LockedEntity{ .safeObj = std::move(entry), .insert = isInsert });
        } else {
            LOG(ERROR) << FormatString("[ObjectKey %s] GetObjectFromRemote failed: %s.", objectKey, rc.ToString());
            MarkRemoteGetFailure(request, objectKey, rc);
            failObjects.emplace(objectKey);
            lastRc = std::move(rc);
        }
    }
    return lastRc;
}

void WorkerOcServiceGetImpl::BatchUnlockForGet(const std::unordered_set<std::string> &failedObjectKeys,
                                               std::map<ReadKey, LockedEntity> &lockedEntries)
{
    for (auto &entry : lockedEntries) {
        const auto &objectKey = entry.first.objectKey;
        auto &safeObj = entry.second.safeObj;
        if (!safeObj->IsWLockedByCurrentThread()) {
            continue;
        }
        if (failedObjectKeys.find(objectKey) != failedObjectKeys.end() && entry.second.insert) {
            (void)objectTable_->Erase(objectKey, *safeObj);
        }
        safeObj->WUnlock();
    }
}

void WorkerOcServiceGetImpl::BatchUnlockForGet(const std::map<std::string, uint64_t> &objectKeys,
                                               std::map<ReadKey, LockedEntity> &lockedEntries)
{
    for (const auto &kv : objectKeys) {
        auto iter = lockedEntries.find(ReadKey(kv.first));
        if (iter == lockedEntries.end()) {
            continue;
        }
        auto &safeObj = iter->second.safeObj;
        // Not held by the current thread means that the previous process has been cleaned up.
        if (!safeObj->IsWLockedByCurrentThread()) {
            continue;
        }
        if (iter->second.insert) {
            (void)objectTable_->Erase(kv.first, *safeObj);
        }
        safeObj->WUnlock();
        (void)lockedEntries.erase(iter);
    }
}

void WorkerOcServiceGetImpl::FillGetObjMetaInfoRspPb(
    const std::vector<std::string> &objectKeys,
    const std::unordered_map<std::string, master::ObjectLocationInfoPb> &result, GetObjMetaInfoRspPb &resp)
{
    for (const auto &objectKey : objectKeys) {
        auto meta = resp.add_objs_meta_info();
        auto it = result.find(objectKey);
        if (it == result.end()) {
            continue;
        }
        meta->set_obj_size(it->second.object_size());
        for (const auto &loc : it->second.object_locations()) {
            meta->add_location_ids(loc);
        }
    }
}

Status AuthenticateGetMetaUser(const worker::RequestAuthenticator *requestAuthenticator)
{
    CHECK_FAIL_RETURN_STATUS(requestAuthenticator != nullptr, K_INVALID,
                             "Request authenticator has not been initialized.");
    if (!requestAuthenticator->SystemAuthEnabled()) {
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
            !requestAuthenticator->TenantAuthEnabled(), K_NOT_AUTHORIZED,
            "Only the ak/sk client can check the meta info of objects if tenant authorization is enabled.");
    }
    return Status::OK();
}

static void MergeObjectLocations(master::GetObjectLocationsRspPb &masterRsp,
                                 std::unordered_map<std::string, ObjectLocationInfoPb> &result)
{
    for (auto &item : *masterRsp.mutable_location_infos()) {
        // Use operator[] to ensure redirect data (authoritative source) overwrites main query result
        result[item.object_key()] = std::move(item);
    }
}

Status WorkerOcServiceGetImpl::QueryObjectLocationsFromRedirectMaster(
    const google::protobuf::RepeatedPtrField<RedirectMetaInfo> &infos,
    std::unordered_map<std::string, ObjectLocationInfoPb> &result, Status &lastRc)
{
    for (const auto &redirectInfo : infos) {
        HostPort redirectMasterAddr;
        Status rc = redirectMasterAddr.ParseString(redirectInfo.redirect_meta_address());
        if (rc.IsError()) {
            LOG(ERROR) << FormatString("Get redirect master address failed: %s", rc.ToString());
            lastRc = rc;
            continue;
        }
        auto redirectWorkerMasterApi = workerMasterApiManager_->GetWorkerMasterApi(redirectMasterAddr);
        if (redirectWorkerMasterApi == nullptr) {
            LOG(ERROR) << FormatString("Get redirect master api failed, address: %s", redirectMasterAddr.ToString());
            lastRc = Status(K_RUNTIME_ERROR, "redirect master get failed");
            continue;
        }
        master::GetObjectLocationsReqPb redirectReq;
        master::GetObjectLocationsRspPb redirectRsp;
        *redirectReq.mutable_object_keys() = { redirectInfo.change_meta_ids().begin(),
                                               redirectInfo.change_meta_ids().end() };
        redirectReq.set_redirect(false);
        auto redirectObservation = BeginMetadataRpcObservation(redirectWorkerMasterApi);
        rc = redirectWorkerMasterApi->GetObjectLocations(redirectReq, redirectRsp);
        ObserveMetadataRpc(redirectObservation, rc);
        if (rc.IsError()) {
            rc = TranslateMetadataOwnerRpcFailure(redirectWorkerMasterApi, rc, true);
            LOG(ERROR) << FormatString("Query locations from redirect master %s failed: %s",
                                       redirectMasterAddr.ToString(), rc.ToString());
            lastRc = rc;
            continue;
        }
        MergeObjectLocations(redirectRsp, result);
    }
    return Status::OK();
}

Status WorkerOcServiceGetImpl::GetMapOfObjectKeys(const std::vector<std::basic_string<char>> &objectKeys,
                                                  std::unordered_map<std::string, ObjectLocationInfoPb> &result,
                                                  Status &lastRc)
{
    CHECK_FAIL_RETURN_STATUS(metadataRouteResolver_ != nullptr, K_NOT_READY, "Metadata route resolver is unavailable");
    auto grouped = metadataRouteResolver_->GroupOwners(objectKeys);
    auto &objKeysGrpByMaster = grouped.groups;
    for (auto &[master, objs] : objKeysGrpByMaster) {
        HostPort workerAddr = master;
        master::GetObjectLocationsReqPb masterReq;
        master::GetObjectLocationsRspPb masterRsp;
        *masterReq.mutable_object_keys() = { objs.begin(), objs.end() };
        masterReq.set_redirect(true);
        auto workerMasterApi = workerMasterApiManager_->GetWorkerMasterApi(workerAddr);
        CHECK_FAIL_RETURN_STATUS(workerMasterApi != nullptr, K_RUNTIME_ERROR,
                                 "hash master get failed, GetObjMetaInfo failed");
        bool metadataRpcFailed = false;
        std::function<Status(master::GetObjectLocationsReqPb &, master::GetObjectLocationsRspPb &)> func =
            [this, &workerMasterApi, &metadataRpcFailed](master::GetObjectLocationsReqPb &req,
                                                         master::GetObjectLocationsRspPb &rsp) {
                auto observation = BeginMetadataRpcObservation(workerMasterApi);
                auto status = workerMasterApi->GetObjectLocations(req, rsp);
                ObserveMetadataRpc(observation, status);
                metadataRpcFailed = status.IsError();
                return status;
            };
        auto status = RedirectRetryWhenMetasMoving(masterReq, masterRsp, func);
        if (status.IsError()) {
            status = TranslateMetadataOwnerRpcFailure(workerMasterApi, status, metadataRpcFailed);
            LOG(ERROR) << FormatString("Query locations from %s of %s failed. %s", workerAddr.ToString(),
                                       VectorToString(objs), status.ToString());
            lastRc = status;
            continue;
        }
        MergeObjectLocations(masterRsp, result);
        QueryObjectLocationsFromRedirectMaster(masterRsp.info(), result, lastRc);
    }
    if (lastRc.IsError()) {
        for (const auto &objectKey : objectKeys) {
            if (result.find(objectKey) == result.end()) {
                return lastRc;
            }
        }
    }
    if (result.empty()) {
        return lastRc;
    }
    return Status::OK();
}

Status WorkerOcServiceGetImpl::QueryObjectLocations(
    const std::vector<std::string> &objectKeys,
    std::unordered_map<std::string, QueryAndGetLocationInfoPb> &locations)
{
    locations.clear();
    if (objectKeys.empty()) {
        return Status::OK();
    }
    CHECK_FAIL_RETURN_STATUS(metadataRouteResolver_ != nullptr, K_NOT_READY, "Metadata route resolver is unavailable");
    auto grouped = metadataRouteResolver_->GroupOwners(objectKeys);
    if (!grouped.failures.empty()) {
        return grouped.failures.begin()->second;
    }
    std::vector<master::QueryMetaInfoPb> queryMetas;
    queryMetas.reserve(objectKeys.size());
    for (const auto &[masterAddress, keys] : grouped.groups) {
        RETURN_IF_NOT_OK(QueryPureMetadataGroup(masterAddress, keys, queryMetas));
    }
    locations.reserve(objectKeys.size());
    const std::unordered_set<std::string> requestedKeys(objectKeys.begin(), objectKeys.end());
    for (const auto &queryMeta : queryMetas) {
        const auto &meta = queryMeta.meta();
        CHECK_FAIL_RETURN_STATUS(requestedKeys.find(meta.object_key()) != requestedKeys.end(), K_RUNTIME_ERROR,
                                 "PureQueryMeta returned an unexpected object key");
        QueryAndGetLocationInfoPb location;
        location.set_object_key(meta.object_key());
        location.set_object_size(meta.is_append() ? 0 : meta.data_size());
        location.set_topology_version(queryMeta.topology_version());
        location.set_is_append(meta.is_append());
        if (!meta.primary_address().empty()) {
            location.add_object_locations(meta.primary_address());
        }
        // An Append object is read on its primary Worker only.
        if (!meta.is_append() && !queryMeta.address().empty() && queryMeta.address() != meta.primary_address()) {
            location.add_object_locations(queryMeta.address());
        }
        locations[meta.object_key()] = std::move(location);
    }

    if (std::any_of(queryMetas.begin(), queryMetas.end(), [](const auto &meta) { return meta.meta().is_append(); })) {
        std::unordered_map<std::string, uint64_t> exactSizes;
        (void)appendService_->QuerySizes(queryMetas, exactSizes);
        for (const auto &[key, size] : exactSizes) {
            auto &location = locations.at(key);
            if (location.is_append()) {
                location.set_object_size(size);
            }
        }
    }
    return Status::OK();
}

Status WorkerOcServiceGetImpl::QueryPureMetadataGroup(const HostPort &masterAddress,
                                                      const std::vector<std::string> &objectKeys,
                                                      std::vector<master::QueryMetaInfoPb> &queryMetas)
{
    auto workerMasterApi = workerMasterApiManager_->GetWorkerMasterApi(masterAddress);
    CHECK_FAIL_RETURN_STATUS(workerMasterApi != nullptr, K_RUNTIME_ERROR,
                             "Get master API failed for PureQueryMeta");
    master::PureQueryMetaReqPb request;
    request.set_redirect(true);
    request.set_address(localAddress_.ToString());
    request.mutable_object_keys()->Add(objectKeys.begin(), objectKeys.end());
    master::PureQueryMetaRspPb response;
    bool metadataRpcFailed = false;
    std::function<Status(master::PureQueryMetaReqPb &, master::PureQueryMetaRspPb &)> query =
        [this, &workerMasterApi, &metadataRpcFailed](master::PureQueryMetaReqPb &req,
                                                     master::PureQueryMetaRspPb &rsp) {
            auto observation = BeginMetadataRpcObservation(workerMasterApi);
            auto rc = workerMasterApi->PureQueryMeta(req, rsp);
            ObserveMetadataRpc(observation, rc);
            metadataRpcFailed = rc.IsError();
            return rc;
        };
    auto rc = RedirectRetryWhenMetasMoving(request, response, query);
    RETURN_IF_NOT_OK(TranslateMetadataOwnerRpcFailure(workerMasterApi, rc, metadataRpcFailed));
    for (auto &queryMeta : *response.mutable_query_metas()) {
        queryMetas.emplace_back(std::move(queryMeta));
    }
    return QueryPureMetadataRedirects(response.info(), queryMetas);
}

Status WorkerOcServiceGetImpl::QueryPureMetadataRedirects(
    const google::protobuf::RepeatedPtrField<RedirectMetaInfo> &redirects,
    std::vector<master::QueryMetaInfoPb> &queryMetas)
{
    for (const auto &redirect : redirects) {
        HostPort masterAddress;
        RETURN_IF_NOT_OK(masterAddress.ParseString(redirect.redirect_meta_address()));
        auto workerMasterApi = workerMasterApiManager_->GetWorkerMasterApi(masterAddress);
        CHECK_FAIL_RETURN_STATUS(workerMasterApi != nullptr, K_RUNTIME_ERROR,
                                 "Get redirect master API failed for PureQueryMeta");
        master::PureQueryMetaReqPb request;
        request.set_redirect(false);
        request.set_address(localAddress_.ToString());
        request.mutable_object_keys()->Add(redirect.change_meta_ids().begin(), redirect.change_meta_ids().end());
        master::PureQueryMetaRspPb response;
        bool metadataRpcFailed = false;
        std::function<Status(master::PureQueryMetaReqPb &, master::PureQueryMetaRspPb &)> query =
            [this, &workerMasterApi, &metadataRpcFailed](master::PureQueryMetaReqPb &req,
                                                         master::PureQueryMetaRspPb &rsp) {
                auto observation = BeginMetadataRpcObservation(workerMasterApi);
                auto rc = workerMasterApi->PureQueryMeta(req, rsp);
                ObserveMetadataRpc(observation, rc);
                metadataRpcFailed = rc.IsError();
                return rc;
            };
        auto rc = RedirectRetryWhenMetasMoving(request, response, query);
        RETURN_IF_NOT_OK(TranslateMetadataOwnerRpcFailure(workerMasterApi, rc, metadataRpcFailed));
        for (auto &queryMeta : *response.mutable_query_metas()) {
            queryMetas.emplace_back(std::move(queryMeta));
        }
    }
    return Status::OK();
}

Status WorkerOcServiceGetImpl::FillLocalObjectLocations(
    const std::vector<std::string> &objectKeys,
    std::unordered_map<std::string, master::ObjectLocationInfoPb> &result, std::vector<std::string> &misses)
{
    misses.clear();
    misses.reserve(objectKeys.size());
    for (const auto &objectKey : objectKeys) {
        std::unique_ptr<GetObjEntryParams> params;
        RETURN_IF_NOT_OK(TryAcquireLocalObject(objectKey, params, false));
        if (params == nullptr) {
            misses.emplace_back(objectKey);
            continue;
        }
        auto &location = result[objectKey];
        location.set_object_key(objectKey);
        location.set_object_size(params->dataSize);
        location.add_object_locations(localAddress_.ToString());
    }
    return Status::OK();
}

Status WorkerOcServiceGetImpl::GetObjMetaInfo(const GetObjMetaInfoReqPb &req, GetObjMetaInfoRspPb &resp)
{
    ScopedRequestContext ctx;
    INJECT_POINT("worker.GetObjMetaInfo");
    RETURN_IF_NOT_OK(AuthenticateGetMetaUser(requestAuthenticator_.get()));
    // construct objectKey by the input tenantId
    auto objectKeys = TenantAuthManager::ConstructNamespaceUriWithTenantId(req.tenantid(), req.object_keys());
    Status lastRc;
    std::unordered_map<std::string, ObjectLocationInfoPb> result;
    auto rc = GetMapOfObjectKeys(objectKeys, result, lastRc);
    if (rc.IsError()) {
        RETURN_IF_NOT_OK_EXCEPT(rc, K_METADATA_OWNER_UNAVAILABLE);
        std::vector<std::string> localMisses;
        std::unordered_map<std::string, ObjectLocationInfoPb> localResult;
        RETURN_IF_NOT_OK(FillLocalObjectLocations(objectKeys, localResult, localMisses));
        if (!localMisses.empty()) {
            return rc;
        }
        result = std::move(localResult);
    }
    FillGetObjMetaInfoRspPb(objectKeys, result, resp);
    return Status::OK();
}

Status WorkerOcServiceGetImpl::QuerySize(const QuerySizeReqPb &req, QuerySizeRspPb &rsp)
{
    ScopedRequestContext ctx;
    Timer timer;
    auto clientId = ClientKey::Intern(req.client_id());
    LOG(INFO) << "QuerySize start from client:" << clientId;
    std::string tenantId;
    Status authRc = req.is_routed() ? worker::AuthenticateRequest(requestAuthenticator_, req, req.tenant_id(), tenantId)
                                    : worker::Authenticate(requestAuthenticator_, req, tenantId);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(authRc, "Authenticate failed.");
    auto objectKeys = TenantAuthManager::ConstructNamespaceUriWithTenantId(tenantId, req.object_keys());
    std::unordered_map<std::string, uint64_t> result;
    const auto unresolvedKeys = appendService_->CollectLocalSizes(objectKeys, result);
    QueryMetadataFromMasterResult queryMetaResult;
    auto lastRc = unresolvedKeys.empty() ? Status::OK() : QueryMetadataFromMaster(unresolvedKeys, 0, queryMetaResult);
    const auto appendSizesRc = appendService_->QuerySizes(queryMetaResult.queryMetas, result);
    if (appendSizesRc.IsError()) {
        lastRc = appendSizesRc;
    }

    for (const auto &objectKey : objectKeys) {
        const auto it = result.find(objectKey);
        rsp.add_sizes(it == result.end() ? 0 : it->second);
    }

    rsp.mutable_last_rc()->set_error_code(lastRc.GetCode());
    rsp.mutable_last_rc()->set_error_msg(lastRc.GetMsg());
    return Status::OK();
}

Status WorkerOcServiceGetImpl::CollectBatchExistsResults(const master::BatchExistsReqPb &req,
                                                         const master::BatchExistsRspPb &rsp,
                                                         std::unordered_set<std::string> &existKeys)
{
    CHECK_FAIL_RETURN_STATUS(!rsp.meta_is_moving(), K_TRY_AGAIN, "BatchExists metadata is moving");
    std::vector<bool> exists(req.object_keys_size(), true);
    int64_t previousIndex = -1;
    for (auto index : rsp.not_exist_indices()) {
        CHECK_FAIL_RETURN_STATUS(index < static_cast<uint32_t>(req.object_keys_size()) && index > previousIndex,
                                 K_INVALID, "Invalid BatchExists missing index");
        exists[index] = false;
        previousIndex = index;
    }
    std::unordered_set<std::string_view> redirectedKeys;
    if (!rsp.info().empty()) {
        std::unordered_set<std::string_view> requestedKeys(req.object_keys().begin(), req.object_keys().end());
        for (const auto &info : rsp.info()) {
            CHECK_FAIL_RETURN_STATUS(!info.redirect_meta_address().empty() && !info.change_meta_ids().empty(),
                                     K_INVALID, "Invalid BatchExists redirect");
            for (const auto &key : info.change_meta_ids()) {
                CHECK_FAIL_RETURN_STATUS(requestedKeys.count(key) != 0, K_INVALID,
                                         "BatchExists redirected an unexpected key");
                redirectedKeys.emplace(key);
            }
        }
        for (auto index : rsp.not_exist_indices()) {
            CHECK_FAIL_RETURN_STATUS(redirectedKeys.count(req.object_keys(index)) == 0, K_INVALID,
                                     "BatchExists key is both missing and redirected");
        }
    }
    for (int index = 0; index < req.object_keys_size(); ++index) {
        if (exists[index] && redirectedKeys.count(req.object_keys(index)) == 0) {
            existKeys.emplace(req.object_keys(index));
        }
    }
    return Status::OK();
}

Status WorkerOcServiceGetImpl::QueryBatchExists(const std::shared_ptr<WorkerMasterOCApi> &api,
                                                master::BatchExistsReqPb &req, master::BatchExistsRspPb &rsp)
{
    std::function<Status(master::BatchExistsReqPb &, master::BatchExistsRspPb &)> query =
        [&api](master::BatchExistsReqPb &request, master::BatchExistsRspPb &response) {
            return api->BatchExists(request, response);
        };
    return RedirectRetryWhenMetasMoving(req, rsp, query);
}

Status WorkerOcServiceGetImpl::QueryExistMetadata(const std::vector<std::string> &objectKeys,
                                                  std::unordered_set<std::string> &existKeys)
{
    if (objectKeys.empty()) {
        return Status::OK();
    }
    CHECK_FAIL_RETURN_STATUS(metadataRouteResolver_ != nullptr, K_NOT_READY, "Metadata route resolver is unavailable");
    PerfPoint groupPoint(PerfKey::WORKER_EXIST_GROUP_OWNERS);
    auto grouped = metadataRouteResolver_->GroupOwners(objectKeys);
    groupPoint.Record();
    if (!grouped.failures.empty()) {
        return grouped.failures.begin()->second;
    }
    std::vector<std::unordered_set<std::string>> results(grouped.groups.size());
    RETURN_IF_NOT_OK(DispatchExistsGroups(grouped.groups, results));
    for (auto &result : results) {
        existKeys.merge(result);
    }
    return Status::OK();
}

Status WorkerOcServiceGetImpl::DispatchExistsGroups(
    const std::unordered_map<HostPort, std::vector<std::string>> &groups,
    std::vector<std::unordered_set<std::string>> &results)
{
    const auto traceContext = Trace::Instance().GetContext();
    const auto remainingUs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs();
    const auto dispatchTime = std::chrono::steady_clock::now();
    std::vector<Status> statuses(groups.size());
    std::vector<bthread_t> tasks;
    tasks.reserve(groups.size());
    {
        // Join before any captured group/result storage is released, including submission exceptions.
        Raii joinTasks([&tasks]() {
            for (auto task : tasks) {
                bthread_join(task, nullptr);
            }
        });
        size_t index = 0;
        for (const auto &group : groups) {
            auto *groupPtr = &group;
            auto query = [this, groupPtr, &results, &statuses, index, traceContext, remainingUs, dispatchTime]() {
                ScopedRequestContext context;
                TraceGuard traceGuard = Trace::Instance().SetTraceContext(traceContext, true);
                auto &status = statuses[index];
                status = InitTimeoutsFromDispatch(remainingUs, dispatchTime);
                if (status.IsOk()) {
                    results[index].reserve(groupPtr->second.size());
                    status = QueryExistMetadataGroup(groupPtr->first, groupPtr->second, results[index]);
                }
            };
            if (++index == groups.size()) {
                query();
            } else {
                bthread_t task;
                if (StartBackgroundTask(&task, query) == 0) {
                    tasks.emplace_back(task);
                } else {
                    query();
                }
            }
        }
    }
    for (const auto &status : statuses) {
        RETURN_IF_NOT_OK(status);
    }
    return Status::OK();
}

Status WorkerOcServiceGetImpl::QueryExistMetadataGroup(const HostPort &masterAddress,
                                                       const std::vector<std::string> &objectKeys,
                                                       std::unordered_set<std::string> &existKeys)
{
    auto workerMasterApi = workerMasterApiManager_->GetWorkerMasterApi(masterAddress);
    CHECK_FAIL_RETURN_STATUS(workerMasterApi != nullptr, K_RUNTIME_ERROR, "Get master API failed for BatchExists");
    master::BatchExistsReqPb req;
    req.set_redirect(true);
    req.set_source_worker(localAddress_.ToString());
    req.mutable_object_keys()->Add(objectKeys.begin(), objectKeys.end());
    master::BatchExistsRspPb rsp;
    RETURN_IF_NOT_OK(QueryBatchExists(workerMasterApi, req, rsp));
    RETURN_IF_NOT_OK(CollectBatchExistsResults(req, rsp, existKeys));
    for (const auto &redirectInfo : rsp.info()) {
        HostPort redirectMasterAddr;
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(redirectMasterAddr.ParseString(redirectInfo.redirect_meta_address()),
                                         "Parse Exist redirect master address failed");
        auto redirectWorkerMasterApi = workerMasterApiManager_->GetWorkerMasterApi(redirectMasterAddr);
        CHECK_FAIL_RETURN_STATUS(
            redirectWorkerMasterApi != nullptr, K_RUNTIME_ERROR,
            FormatString("Get redirect master api failed, address: %s", redirectMasterAddr.ToString()));
        master::BatchExistsReqPb redirectReq;
        master::BatchExistsRspPb redirectRsp;
        redirectReq.set_redirect(false);
        redirectReq.set_source_worker(req.source_worker());
        redirectReq.mutable_object_keys()->Add(redirectInfo.change_meta_ids().begin(),
                                               redirectInfo.change_meta_ids().end());
        RETURN_IF_NOT_OK(QueryBatchExists(redirectWorkerMasterApi, redirectReq, redirectRsp));
        CHECK_FAIL_RETURN_STATUS(redirectRsp.info().empty(), K_TRY_AGAIN, "BatchExists redirect target changed");
        RETURN_IF_NOT_OK(CollectBatchExistsResults(redirectReq, redirectRsp, existKeys));
    }
    return Status::OK();
}

bool WorkerOcServiceGetImpl::IsLocalObject(const std::string &key)
{
    std::shared_ptr<SafeObjType> entry;
    if (objectTable_->Get(key, entry).IsOk() && entry->TryRLock(false).IsOk()) {
        Raii unlock([&entry]() { entry->RUnlock(); });
        return (*entry)->IsBinary() && !(*entry)->IsInvalid();
    }
    return false;
}

Status WorkerOcServiceGetImpl::Exist(const ExistReqPb &req, ExistRspPb &rsp)
{
    ScopedRequestContext ctx;
    Timer timer;
    PerfPoint point(PerfKey::WORKER_EXIST_PRE_PROCESS);
    auto config = GetServerLatencyTraceConfig();
    const bool traceEnabled = ShouldCollectLatencyTrace(config);
    if (traceEnabled) {
        Trace::Instance().AddLatencyTick(LatencyTickKey::WORKER_EXIST_START);
    }
    auto access = AccessRecorder::Object(AccessRecorderKey::DS_POSIX_EXIST);
    access.ObjectKeysRef(req.object_keys());
    INJECT_POINT("Exist.Sleep");
    auto clientId = ClientKey::Intern(req.client_id());
    VLOG(1) << "Exist start from client:" << clientId;
    std::string tenantId;
    Status authRc = req.is_routed() ? worker::AuthenticateRequest(requestAuthenticator_, req, req.tenant_id(), tenantId)
                                    : worker::Authenticate(requestAuthenticator_, req, tenantId);
    if (authRc.IsError()) {
        LOG(ERROR) << "Authenticate failed. Detail: " << authRc.ToString();
        access.Result(authRc).Record();
        return authRc;
    }
    if (!Validator::IsExistBatchSizeUnderLimit(req.object_keys_size())) {
        LOG(ERROR) << "invalid object size";
        Status rc(StatusCode::K_INVALID, __LINE__, __FILE__, "invalid object size");
        access.Result(rc).Record();
        return rc;
    }
    auto keys = TenantAuthManager::ConstructNamespaceUriWithTenantId(tenantId, req.object_keys());

    point.RecordAndReset(PerfKey::WORKER_EXIST_LOCAL_CHECK);
    std::unordered_set<std::string> existKeys;
    std::vector<std::string> nonLocalKeys;
    existKeys.reserve(keys.size());
    nonLocalKeys.reserve(keys.size());
    Timer localCheckTimer;
    for (auto it = keys.begin(); it != keys.end(); ++it) {
        if (localCheckTimer.ElapsedMicroSecond() >= EXIST_LOCAL_CHECK_TIMEOUT_US) {
            nonLocalKeys.insert(nonLocalKeys.end(), it, keys.end());
            break;
        }
        const auto &key = *it;
        if (!IsLocalObject(key)) {
            nonLocalKeys.emplace_back(key);
            continue;
        }
        evictionManager_->Add(key);
        existKeys.emplace(key);
        INJECT_POINT("worker.Exist.after_local_check");
    }

    Status rc;
    if (!req.is_local() && !nonLocalKeys.empty()) {
        point.RecordAndReset(PerfKey::WORKER_EXIST_QUERY_MASTER);
        if (traceEnabled) {
            Trace::Instance().AddLatencyTick(LatencyTickKey::WORKER_EXIST_QUERYMETA_START);
        }
        INJECT_POINT("worker.before_query_meta");
        rc = QueryExistMetadata(nonLocalKeys, existKeys);
        if (traceEnabled) {
            Trace::Instance().AddLatencyTick(LatencyTickKey::WORKER_EXIST_QUERYMETA_END);
        }
        if (rc.IsError()) {
            if (rc.GetCode() == K_NOT_OWNER) {
                rsp.set_redirect_extra(rc.GetExtra());
                access.Discard();
            } else {
                access.Result(rc).Record();
            }
            return rc;
        }
    }

    point.RecordAndReset(PerfKey::WORKER_EXIST_BUILD_RSP);
    uint64_t existCount = 0;
    for (const auto &key : keys) {
        const bool exists = existKeys.count(key) != 0;
        rsp.add_exists(exists);
        existCount += exists;
    }

    if (traceEnabled) {
        Trace::Instance().AddLatencyTick(LatencyTickKey::WORKER_EXIST_END);
    }
    const auto totalExistUs = static_cast<uint64_t>(timer.ElapsedMicroSecond());
    if (ShouldPrintLatencySummary(totalExistUs, config)) {
        auto result =
            ComputePhaseDurations(Trace::Instance().GetLatencyTicks(), Trace::Instance().GetLatencyTickCount(),
                                  Trace::Instance().GetLatencyTickDroppedCount());
        auto &downstream = Trace::Instance().GetDownstreamPhases();
        bool hasDownstream = downstream.count > 0;
        if (hasDownstream) {
            for (uint16_t di = 0; di < downstream.count; ++di) {
                result.Add(downstream.entries[di].phase, downstream.entries[di].durationUs);
            }
            result.tickDroppedCount += downstream.tickDroppedCount;
            result.phaseDroppedCount += downstream.phaseDroppedCount;
        }
        bool gateHit = CheckPhaseGate(result, config);
        if (gateHit) {
            Trace::Instance().SetLatencySummary(FormatLatencySummary(result));
        }
        bool shouldEncodeProto = gateHit || hasDownstream;
        if (shouldEncodeProto) {
            auto *phases = rsp.mutable_latency_phase_us();
            for (uint16_t i = 0; i < result.count; ++i) {
                phases->Add(static_cast<unsigned int>(result.entries[i].phase));
                phases->Add(static_cast<unsigned int>(result.entries[i].durationUs));
            }
            if (result.droppedCount() > 0) {
                rsp.set_latency_tick_dropped_count(static_cast<uint32_t>(result.droppedCount()));
            }
        }
    }
    access.ExistCount(existCount).Result(rc).Record();
    const double totalExistMs = static_cast<double>(totalExistUs) / US_PER_MS;
    GetWorkerTimeCost().Append("Total Exist", totalExistMs);
    SLOW_LOG_IF_OR_VLOG(INFO, config.processSlowerThanUs > 0 && totalExistUs >= config.processSlowerThanUs, 1,
                        FormatString("Exist done, cost: %.3fms, %s", totalExistMs, GetWorkerTimeCost().GetInfo()));
    return rc;
}

Status WorkerOcServiceGetImpl::GetMetaInfo(const GetMetaInfoReqPb &req, GetMetaInfoRspPb &rsp)
{
    Timer timer;
    auto clientId = ClientKey::Intern(req.client_id());
    LOG(INFO) << "GetMetaInfo start from client:" << clientId;
    std::string tenantId;
    Status authRc = req.is_routed() ? worker::AuthenticateRequest(requestAuthenticator_, req, req.tenant_id(), tenantId)
                                    : worker::Authenticate(requestAuthenticator_, req, tenantId);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(authRc, "Authenticate failed.");
    auto objectKeys = TenantAuthManager::ConstructNamespaceUriWithTenantId(tenantId, req.object_keys());
    if (!req.is_dev_key()) {
        QueryMetadataFromMasterResult queryResult;
        auto rc = QueryMetadataFromMaster(objectKeys, 0, queryResult);
        std::vector<master::QueryMetaInfoPb> &queryMetas = queryResult.queryMetas;
        std::map<std::string, const ::google::protobuf::RepeatedField<::uint64_t>> mp;
        for (const auto &queryMeta : queryMetas) {
            auto &meta = queryMeta.meta();
            mp.insert({ meta.object_key(), std::move(meta.device_info().blob_sizes()) });
        }
        for (const auto &key : objectKeys) {
            auto devMetaInfos = rsp.add_dev_meta_infos();
            if (mp.find(key) != mp.end()) {
                devMetaInfos->mutable_blob_sizes()->Add(mp[key].begin(), mp[key].end());
            } else {
                *(devMetaInfos->mutable_blob_sizes()) = {};
            }
        }
        return Status::OK();
    }
    std::shared_ptr<WorkerMasterOCApi> workerMasterApi;
    RETURN_IF_NOT_OK(workerMasterApiManager_->GetWorkerMasterApi(P2P_DEFAULT_MASTER, workerMasterApi));
    auto reqCopy = req;
    return workerMasterApi->GetMetaInfo(reqCopy, rsp);
}
Status WorkerOcServiceGetImpl::KeepObjectDataInMemory(ReadObjectKV &objectKV, bool retrySpillAllocation)
{
    const auto &objectKey = objectKV.GetObjKey();
    auto &entry = objectKV.GetObjEntry();
    if (entry->IsShmUnitExistsAndComplete()) {
        const auto &shmUnit = entry->GetShmUnit();
        if (!evictionManager_->TryOnCacheHitWithoutSize(objectKey)) {
            evictionManager_->OnCacheHit(objectKey, shmUnit == nullptr ? 0 : shmUnit->GetMigratableSize());
        }
        CacheHitInfo::Instance().IncMemHit(1);
    } else if (entry->IsSpilled()) {
        RETURN_IF_NOT_OK(LoadSpilledObjectToMemory(objectKV, evictionManager_, retrySpillAllocation));
        CacheHitInfo::Instance().IncDiskHit(1);
    } else if (entry->HasL2Cache() && FLAGS_enable_l2_cache_fallback) {
        RETURN_IF_NOT_OK(GetObjectFromPersistenceAndDumpWithoutCopyMeta(objectKV, false, false));
        CacheHitInfo::Instance().IncL2Hit(1);
    } else {
        return Status(K_NOT_FOUND, "object not found in local");
    }
    return Status::OK();
}

bool WorkerOcServiceGetImpl::ToleranceNotExistNode(bool singleCopy, uint32_t writeMode)
{
    bool writeToL2Storage = IsL2BackedWriteMode(WriteMode(writeMode));
    return singleCopy && !writeToL2Storage;
}

std::string WorkerOcServiceGetImpl::GetHitInfo()
{
    return CacheHitInfo::Instance().GetHitInfo();
}

WorkerOcServiceGetImpl::MigratedObjectIdentities WorkerOcServiceGetImpl::PrepareMigratedObjectFinalization(
    const std::vector<std::string> &successIds, std::map<ReadKey, LockedEntity> &lockedEntries, bool isSpill)
{
    MigratedObjectIdentities identities;
    identities.reserve(successIds.size());
    for (const auto &objectKey : successIds) {
        auto entry = lockedEntries.find(ReadKey(objectKey));
        if (entry == lockedEntries.end() || entry->second.safeObj == nullptr) {
            continue;
        }
        identities.emplace(objectKey, entry->second.safeObj->Get());
        if (isSpill && entry->second.safeObj->IsWLockedByCurrentThread()) {
            entry->second.safeObj->WUnlock();
        }
    }
    return identities;
}

void WorkerOcServiceGetImpl::LogNotifyRemoteGetPullResult(const std::vector<std::string> &successIds,
                                                          size_t metadataCount, const Status &lastStatus)
{
    if (successIds.size() != metadataCount) {
        LOG(ERROR) << "Failed to get object data from remote. " << successIds.size() << " objects pulled success: ["
                   << VectorToString(successIds) << "], meta data num: " << metadataCount
                   << " lastRc: " << lastStatus.ToString();
    }
}

void WorkerOcServiceGetImpl::PostProcessRemoteGetInNotificationImpl(
    std::map<ReadKey, LockedEntity> &lockedEntries,
    const std::unordered_map<std::string, std::list<std::pair<std::list<GetObjectInfo>, uint64_t>>>
        &groupedQueryMetas,
    std::vector<std::vector<std::string>> &tempSuccessIds, std::vector<std::vector<ReadKey>> &tempNeedRetryIds,
    std::vector<std::unordered_set<std::string>> &tempFailedIds, std::set<ReadKey> &objectsNeedGetRemote,
    Status &lastRc, NotifyRemoteGetRspPb &rsp, const QueryMetaMap &queryMetas, uint64_t &migratedBytes,
    std::map<std::string, uint64_t> &unconfirmedObjectVersions,
    std::unordered_set<std::string> &failedConfirmationOwners,
    bool isSpill)
{
    std::vector<std::string> successIds;
    successIds.reserve(lockedEntries.size());
    std::set<ReadKey> needRetryIds;
    for (uint64_t i = 0; i < tempSuccessIds.size(); ++i) {
        if (i < groupedQueryMetas.size()) {
            for (const auto &objectKey : tempSuccessIds[i]) {
                auto metaIt = queryMetas.find(objectKey);
                if (metaIt != queryMetas.end()) {
                    migratedBytes += metaIt->second.meta().data_size();
                }
            }
        }
        successIds.insert(successIds.end(), std::make_move_iterator(tempSuccessIds[i].begin()),
                          std::make_move_iterator(tempSuccessIds[i].end()));
        if (!tempNeedRetryIds[i].empty()) {
            needRetryIds.insert(std::make_move_iterator(tempNeedRetryIds[i].begin()),
                                std::make_move_iterator(tempNeedRetryIds[i].end()));
        }
        if (!tempFailedIds[i].empty()) {
            rsp.mutable_failed_object_keys()->Add(tempFailedIds[i].begin(), tempFailedIds[i].end());
        }
    }
    objectsNeedGetRemote.swap(needRetryIds);
    LogNotifyRemoteGetPullResult(successIds, lockedEntries.size(), lastRc);
    const auto dataSuccessIds = successIds;
    std::unordered_set<std::string> unconfirmedIds;
    std::vector<std::string> confirmedIds;
    ConfirmCopyMetaForNotifyRemoteGet(dataSuccessIds, queryMetas, confirmedIds, unconfirmedIds,
                                      failedConfirmationOwners, isSpill);
    rsp.mutable_failed_object_keys()->Add(unconfirmedIds.begin(), unconfirmedIds.end());
    CollectUnconfirmedVersions(unconfirmedIds, lockedEntries, unconfirmedObjectVersions);
    successIds = std::move(confirmedIds);
    const auto objectIdentities = PrepareMigratedObjectFinalization(successIds, lockedEntries, isSpill);
    ReplacePrimaryAndPruneFailed(successIds, queryMetas, rsp, lockedEntries, objectIdentities, isSpill);
    ClearNeedDeleteForMigratedObjects(successIds, lockedEntries, objectIdentities, queryMetas, isSpill);
}

void WorkerOcServiceGetImpl::CollectUnconfirmedVersions(
    const std::unordered_set<std::string> &unconfirmedIds,
    std::map<ReadKey, LockedEntity> &lockedEntries,
    std::map<std::string, uint64_t> &unconfirmedObjectVersions)
{
    for (const auto &objectKey : unconfirmedIds) {
        auto entryIt = lockedEntries.find(ReadKey(objectKey));
        if (entryIt != lockedEntries.end() && entryIt->second.insert && entryIt->second.safeObj != nullptr
            && entryIt->second.safeObj->Get() != nullptr) {
            unconfirmedObjectVersions.emplace(objectKey, entryIt->second.safeObj->Get()->GetCreateTime());
        }
    }
}

void WorkerOcServiceGetImpl::ConfirmCopyMetaForNotifyRemoteGet(
    const std::vector<std::string> &dataSuccessIds, const QueryMetaMap &queryMetas,
    std::vector<std::string> &confirmedIds, std::unordered_set<std::string> &failedIds,
    std::unordered_set<std::string> &failedConfirmationOwners, bool isSpill)
{
    constexpr int64_t confirmationTimeoutMs = 1000;
    if (isSpill) {
        confirmedIds = dataSuccessIds;
        return;
    }
    auto grouped = metadataRouteResolver_->GroupOwners(dataSuccessIds);
    AppendRouteFailures(grouped);
    for (const auto &[masterAddr, objectKeys] : grouped.groups) {
        const auto masterKey = masterAddr.ToString();
        if (failedConfirmationOwners.count(masterKey) != 0) {
            failedIds.insert(objectKeys.begin(), objectKeys.end());
            continue;
        }
        std::shared_ptr<WorkerMasterOCApi> api;
        if (workerMasterApiManager_->GetWorkerMasterApi(masterAddr, api).IsError() || api == nullptr) {
            failedIds.insert(objectKeys.begin(), objectKeys.end());
            failedConfirmationOwners.emplace(masterKey);
            continue;
        }
        master::CreateMultiCopyMetaReqPb req;
        master::CreateMultiCopyMetaRspPb rsp;
        req.set_address(localAddress_.ToString());
        req.set_redirect(true);
        for (const auto &objectKey : objectKeys) {
            const auto &meta = queryMetas.at(objectKey).meta();
            auto *elem = req.add_multi_copy_meta_req_elems();
            elem->set_object_key(objectKey);
            elem->set_version(meta.version());
            elem->set_data_format(meta.config().data_format());
        }
        std::function<Status(const std::shared_ptr<WorkerMasterOCApi> &, master::CreateMultiCopyMetaReqPb &,
                             master::CreateMultiCopyMetaRspPb &)> func =
            [](const std::shared_ptr<WorkerMasterOCApi> &targetApi, master::CreateMultiCopyMetaReqPb &request,
               master::CreateMultiCopyMetaRspPb &response) {
                return targetApi->CreateMultiCopyMeta(request, response);
            };
        const auto remainingMs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTime();
        ScopedRequestContext confirmationContext;
        GetRequestContext()->reqTimeoutDuration.Init(std::min(confirmationTimeoutMs, remainingMs));
        Status status = RedirectRetryForMultiCopyMeta(req, rsp, api, func);
        if (!ClassifyCopyMetaConfirmationResult(rsp, status, objectKeys, confirmedIds, failedIds)) {
            failedConfirmationOwners.emplace(masterKey);
            LOG(WARNING) << "CopyMetaConfirmation failed, master : " << masterKey
                         << ", rsp info size: " << rsp.info().size() << ", meta_is_moving: " << rsp.meta_is_moving()
                         << ", status: " << status << ", failed count: " << failedIds.size();
        }
    }
}

WorkerOcServiceGetImpl::ReplacePrimaryOutcome WorkerOcServiceGetImpl::ReplacePrimaryForNotifyRemoteGet(
    const std::vector<std::string> &successIds, const QueryMetaMap &queryMetas, NotifyRemoteGetRspPb &rsp)
{
    ReplacePrimaryOutcome outcome;
    if (successIds.empty()) {
        return outcome;
    }
    std::string sourceAddr;
    for (const auto &objectKey : successIds) {
        auto metaIt = queryMetas.find(objectKey);
        if (metaIt != queryMetas.end() && !metaIt->second.address().empty()) {
            sourceAddr = metaIt->second.address();
            break;
        }
    }
    if (sourceAddr.empty()) {
        LOG(WARNING) << "[NotifyRemoteGet] Cannot determine source address from queryMetas for "
                     << successIds.size() << " objects, skip ReplacePrimary";
        outcome.failedIds.insert(successIds.begin(), successIds.end());
        rsp.mutable_failed_object_keys()->Add(successIds.begin(), successIds.end());
        return outcome;
    }
    INJECT_POINT_NO_RETURN("worker.NotifyRemoteGet.ReplacePrimary");
    auto grouped = metadataRouteResolver_->GroupOwners(successIds);
    [[maybe_unused]] auto overrideOwner = [&grouped](const std::string &address) {
        HostPort owner;
        if (owner.ParseString(address).IsError()) {
            return false;
        }
        std::vector<std::string> objectKeys;
        for (auto &[currentOwner, keys] : grouped.groups) {
            (void)currentOwner;
            objectKeys.insert(objectKeys.end(), keys.begin(), keys.end());
        }
        grouped.groups.clear();
        grouped.groups.emplace(std::move(owner), std::move(objectKeys));
        return true;
    };
    INJECT_POINT_NO_RETURN("worker.NotifyRemoteGet.ReplacePrimary.overrideOwner", overrideOwner);
    AppendRouteFailures(grouped);
    for (const auto &[masterAddr, objectKeys] : grouped.groups) {
        ReplacePrimaryForMasterGroup(masterAddr, objectKeys, sourceAddr, queryMetas, outcome, true);
    }
    for (const auto &objectKey : successIds) {
        if (outcome.confirmedIds.count(objectKey) == 0) {
            outcome.failedIds.emplace(objectKey);
            rsp.add_failed_object_keys(objectKey);
        }
    }
    return outcome;
}

void WorkerOcServiceGetImpl::ReplacePrimaryAndPruneFailed(std::vector<std::string> &successIds,
                                                          const QueryMetaMap &queryMetas, NotifyRemoteGetRspPb &rsp,
                                                          std::map<ReadKey, LockedEntity> &lockedEntries,
                                                          const MigratedObjectIdentities &objectIdentities,
                                                          bool isSpill)
{
    if (!isSpill || successIds.empty()) {
        return;
    }
    const auto outcome = ReplacePrimaryForNotifyRemoteGet(successIds, queryMetas, rsp);
    const auto &failedSet = outcome.failedIds;
    for (const auto &objectKey : successIds) {
        if (failedSet.count(objectKey) == 0) {
            continue;
        }
        auto entryIt = lockedEntries.find(ReadKey(objectKey));
        auto identityIt = objectIdentities.find(objectKey);
        auto metaIt = queryMetas.find(objectKey);
        if (entryIt == lockedEntries.end() || identityIt == objectIdentities.end() || metaIt == queryMetas.end()
            || entryIt->second.safeObj == nullptr) {
            continue;
        }
        const auto &entry = entryIt->second.safeObj;
        const bool alreadyLocked = entry->IsWLockedByCurrentThread();
        if (!alreadyLocked && entry->WLock().IsError()) {
            continue;
        }
        Raii unlock([&entry, alreadyLocked] {
            if (!alreadyLocked) {
                entry->WUnlock();
            }
        });
        if (entry->Get() == nullptr) {
            continue;
        }
        auto *object = entry->Get();
        const bool identityChanged = object != identityIt->second;
        const auto &meta = metaIt->second.meta();
        if (object->GetCreateTime() == meta.version() && object->GetDataSize() == meta.data_size()) {
            if (outcome.expiredIds.count(objectKey) != 0) {
                object->stateInfo.SetMigrationExpired(true);
            } else if (identityChanged || object->HasCompleteMigrationPayload()) {
                object->stateInfo.SetMigrationUnconfirmed(true);
            }
        }
    }
    successIds.erase(std::remove_if(successIds.begin(), successIds.end(),
        [&](const std::string &key) { return failedSet.count(key) > 0; }),
        successIds.end());
}

master::ReplacePrimaryReqPb WorkerOcServiceGetImpl::BuildReplacePrimaryReq(
    const std::vector<std::string> &objectKeys, const std::string &sourceAddr,
    const QueryMetaMap &queryMetas, bool allowRedirect)
{
    master::ReplacePrimaryReqPb req;
    req.set_redirect(allowRedirect);
    req.set_origin_primary_addr(sourceAddr);
    req.set_new_primary_addr(localAddress_.ToString());
    req.set_remove_location(true);
    for (const auto &objectKey : objectKeys) {
        auto metaIt = queryMetas.find(objectKey);
        if (metaIt == queryMetas.end()) {
            continue;  // not in queryMetas, caller will report as failed
        }
        auto *info = req.add_object_infos();
        info->set_object_key(objectKey);
        info->set_version(metaIt->second.meta().version());
    }
    return req;
}

bool WorkerOcServiceGetImpl::IsReplacePrimaryRedirectAdmitted(const HostPort &masterAddr, bool allowRedirect) const
{
    if (allowRedirect) {
        return true;
    }
    const bool admitted = endpointPolicy_ != nullptr && endpointPolicy_->CheckEndpoint(masterAddr, false).IsOk();
    LOG_IF(WARNING, !admitted) << "[NotifyRemoteGet] ReplacePrimary: redirect endpoint is not admitted "
                               << masterAddr.ToString();
    return admitted;
}

void WorkerOcServiceGetImpl::ReplacePrimaryForMasterGroup(const HostPort &masterAddr,
                                                          const std::vector<std::string> &objectKeys,
                                                          const std::string &sourceAddr, const QueryMetaMap &queryMetas,
                                                          ReplacePrimaryOutcome &outcome, bool allowRedirect)
{
    const auto masterKey = masterAddr.ToString();
    if (!IsReplacePrimaryRedirectAdmitted(masterAddr, allowRedirect)) {
        return;
    }
    std::shared_ptr<WorkerMasterOCApi> api;
    if (workerMasterApiManager_->GetWorkerMasterApi(masterAddr, api).IsError() || api == nullptr) {
        LOG(WARNING) << "[NotifyRemoteGet] ReplacePrimary: cannot get master API for " << masterKey;
        return;
    }
    auto req = BuildReplacePrimaryReq(objectKeys, sourceAddr, queryMetas, allowRedirect);
    if (req.object_infos_size() == 0) {
        return;
    }
    master::ReplacePrimaryRspPb replaceRsp;
    std::function<Status(master::ReplacePrimaryReqPb &, master::ReplacePrimaryRspPb &)> func =
        [&api](master::ReplacePrimaryReqPb &request, master::ReplacePrimaryRspPb &response) {
            return api->ReplacePrimary(request, response);
        };
    constexpr int64_t replacePrimaryTimeoutMs = 1000;
    const auto remainingMs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTime();
    ScopedRequestContext replacePrimaryContext;
    GetRequestContext()->reqTimeoutDuration.Init(std::min(replacePrimaryTimeoutMs, remainingMs));
    Status status = WorkerOcServiceCrudCommonApi::RedirectRetryWhenMetasMoving(req, replaceRsp, func);
    if (status.IsError()) {
        LOG(WARNING) << "[NotifyRemoteGet] ReplacePrimary RPC failed for master " << masterKey
                     << ": " << status.ToString();
        return;
    }

    outcome.confirmedIds.insert(replaceRsp.success_ids().begin(), replaceRsp.success_ids().end());
    outcome.expiredIds.insert(replaceRsp.expired_ids().begin(), replaceRsp.expired_ids().end());
    outcome.failedIds.insert(replaceRsp.failed_ids().begin(), replaceRsp.failed_ids().end());
    if (allowRedirect) {
        if (replaceRsp.info_size() > 0) {
            INJECT_POINT_NO_RETURN("worker.NotifyRemoteGet.ReplacePrimary.redirectObserved");
        }
        for (const auto &redirectInfo : replaceRsp.info()) {
            HostPort redirectMaster;
            if (redirectMaster.ParseString(redirectInfo.redirect_meta_address()).IsError()) {
                continue;
            }
            std::vector<std::string> redirectKeys(redirectInfo.change_meta_ids().begin(),
                                                  redirectInfo.change_meta_ids().end());
            ReplacePrimaryForMasterGroup(redirectMaster, redirectKeys, sourceAddr, queryMetas, outcome, false);
        }
    } else if (replaceRsp.info_size() > 0) {
        LOG(WARNING) << "[NotifyRemoteGet] ReplacePrimary received a second redirect from " << masterKey;
    }
    VLOG(1) << "[NotifyRemoteGet] ReplacePrimary confirmed " << outcome.confirmedIds.size() << ", expired "
            << outcome.expiredIds.size() << ", failed " << outcome.failedIds.size() << "/" << objectKeys.size()
            << " objects for master " << masterKey;
}

bool WorkerOcServiceGetImpl::ClassifyCopyMetaConfirmationResult(
    const master::CreateMultiCopyMetaRspPb &rsp, const Status &status, const std::vector<std::string> &objectKeys,
    std::vector<std::string> &confirmedIds, std::unordered_set<std::string> &failedIds)
{
    if (status.IsError() || !rsp.info().empty() || rsp.meta_is_moving()) {
        failedIds.insert(objectKeys.begin(), objectKeys.end());
        return false;
    }
    std::unordered_set<std::string> confirmed(rsp.confirmed_object_keys().begin(), rsp.confirmed_object_keys().end());
    for (const auto &objectKey : objectKeys) {
        if (confirmed.count(objectKey) != 0) {
            confirmedIds.emplace_back(objectKey);
        } else {
            failedIds.emplace(objectKey);
        }
    }
    return true;
}

void WorkerOcServiceGetImpl::FreeAndUnlockUnconfirmedNotifyRemoteGetObjects(
    const std::map<std::string, uint64_t> &objectVersions, std::map<ReadKey, LockedEntity> &lockedEntries)
{
    for (const auto &[objectKey, version] : objectVersions) {
        auto it = lockedEntries.find(ReadKey(objectKey));
        if (it != lockedEntries.end() && it->second.safeObj != nullptr && it->second.safeObj->Get() != nullptr
            && it->second.safeObj->Get()->GetCreateTime() == version) {
            LOG_IF_ERROR(it->second.safeObj->Get()->FreeResources(),
                         FormatString("[NotifyRemoteGet] Free unconfirmed object %s failed", objectKey));
        }
    }
    BatchUnlockForGet(objectVersions, lockedEntries);
}

void WorkerOcServiceGetImpl::CleanupFailedRemoteGetMetas(
    const std::vector<std::list<GetObjectInfo>> &failedMetas,
    std::unordered_map<std::string, uint64_t> &failedKeyVersions)
{
    for (const auto &failedMetaGroup : failedMetas) {
        for (const auto &failedMeta : failedMetaGroup) {
            auto &objectKey = failedMeta.queryMeta->meta().object_key();
            auto &lockedEntry = *failedMeta.entry;
            failedKeyVersions.emplace(objectKey, failedMeta.queryMeta->meta().version());
            CleanupGetFailureOnLock(lockedEntry.safeObj);
        }
    }
}

void WorkerOcServiceGetImpl::ClearNeedDeleteForMigratedObjects(const std::vector<std::string> &successIds,
                                                               std::map<ReadKey, LockedEntity> &lockedEntries,
                                                               const MigratedObjectIdentities &objectIdentities,
                                                               const QueryMetaMap &queryMetas, bool isSpill)
{
    if (!successIds.empty() && isSpill) {
        VLOG(1) << FormatString("[NotifyRemoteGet] clear needDelete for %zu migrated objects", successIds.size());
        for (const auto &objectKey : successIds) {
            auto entryIt = lockedEntries.find(ReadKey(objectKey));
            auto identityIt = objectIdentities.find(objectKey);
            auto metaIt = queryMetas.find(objectKey);
            if (entryIt == lockedEntries.end() || identityIt == objectIdentities.end() || metaIt == queryMetas.end()
                || entryIt->second.safeObj == nullptr) {
                continue;
            }
            const auto &entry = entryIt->second.safeObj;
            const bool alreadyLocked = entry->IsWLockedByCurrentThread();
            if (!alreadyLocked && entry->WLock().IsError()) {
                continue;
            }
            Raii unlock([&entry, alreadyLocked] {
                if (!alreadyLocked) {
                    entry->WUnlock();
                }
            });
            if (entry->Get() == nullptr || entry->Get() != identityIt->second) {
                continue;
            }
            auto *object = entry->Get();
            const auto &meta = metaIt->second.meta();
            if (object->GetCreateTime() != meta.version() || object->GetDataSize() != meta.data_size()
                || object->stateInfo.IsMigrationExpired()) {
                continue;
            }
            VLOG(1) << FormatString("[NotifyRemoteGet] clear needDelete for object %s", objectKey);
            object->stateInfo.SetMigrationUnconfirmed(false);
            object->stateInfo.SetNeedToDelete(false);
            object->stateInfo.SetPrimaryCopy(true);
        }
    }
}

Status WorkerOcServiceGetImpl::FetchNotifyRemoteGetGroup(const std::string &address,
    std::list<std::pair<std::list<GetObjectInfo>, uint64_t>> &infoList, BatchGetObjectOutput output)
{
    Status lastRc;
    const std::shared_ptr<GetRequest> fakeRequest = nullptr;
    for (auto &infoPair : infoList) {
        auto rc = BatchGetObjectFromRemoteOnLock(address, infoPair.first, fakeRequest, output, false);
        RecordBatchGetObjectError(std::move(rc), lastRc);
    }
    return lastRc;
}

Status WorkerOcServiceGetImpl::ProcessRemoteGetInNotificationImpl(NotifyRemoteGetProcessContext &context)
{
    Status lastRc;
    auto epochsBefore = CaptureRemoteUbEpochs(context.groups);
    std::vector<std::future<Status>> futures;
    std::vector<std::list<GetObjectInfo>> tempFailedMetas(context.groups.size());
    std::vector<std::vector<std::string>> tempSuccessIds(context.groups.size());
    std::vector<std::vector<ReadKey>> tempNeedRetryIds(context.groups.size());
    std::vector<std::unordered_set<std::string>> tempFailedIds(context.groups.size());
    std::vector<std::optional<ProviderUbFailureDetailPb>> tempUbFailureDetails(context.groups.size());
    size_t index = 0;
    auto traceContext = Trace::Instance().GetContext();
    int64_t remainingUs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs();
    auto dispatchTime = std::chrono::steady_clock::now();
    for (auto queryMeta = context.groups.begin(); queryMeta != context.groups.end(); ++queryMeta, ++index) {
        auto &address = queryMeta->first;
        auto &infoList = queryMeta->second;
        auto func = [this, address, &infoList, &tempSuccessIds, &tempNeedRetryIds, &tempFailedIds,
                     &tempFailedMetas, &tempUbFailureDetails, index, traceContext, remainingUs, dispatchTime] {
            RETURN_IF_NOT_OK(InitTimeoutsFromDispatch(remainingUs, dispatchTime));
            TraceGuard traceGuard = Trace::Instance().SetTraceContext(traceContext, true);
            return FetchNotifyRemoteGetGroup(address, infoList,
                { tempSuccessIds[index], tempNeedRetryIds[index], tempFailedIds[index], tempFailedMetas[index],
                  &tempUbFailureDetails[index] });
        };
        if (!ShouldUseServiceThreadPoolFanout() || index + 1 == context.groups.size()) {
            auto rc = func();
            RecordBatchGetObjectError(std::move(rc), lastRc);
        } else {
            futures.emplace_back(workerBatchRemoteGetThreadPool_->Submit(std::move(func)));
        }
    }
    CollectRemoteGetFutureResults(futures, lastRc);
    CopyFirstNotifyRemoteGetUbFailure(tempUbFailureDetails, context.response);
    AttachNotifyRemoteGetUbFailure(epochsBefore, context.response);
    CleanupFailedRemoteGetMetas(tempFailedMetas, context.failedKeyVersions);
    if (!context.reusedPayloadIds.empty()) {
        tempSuccessIds.emplace_back(context.reusedPayloadIds);
        tempNeedRetryIds.emplace_back();
        tempFailedIds.emplace_back();
    }
    PostProcessRemoteGetInNotificationImpl(
        context.lockedEntries, context.groups, tempSuccessIds, tempNeedRetryIds, tempFailedIds,
        context.pendingObjects, lastRc, context.response, context.queryMetas, context.migratedBytes,
        context.unconfirmedVersions, context.failedConfirmationOwners, context.isSpill);
    return lastRc;
}

void WorkerOcServiceGetImpl::RecordBatchGetObjectError(Status status, Status &lastStatus)
{
    if (status.IsError()) {
        LOG(WARNING) << "BatchGetObjectFromRemoteOnLock failed, rc: " << status.ToString();
        lastStatus = std::move(status);
    }
}

void WorkerOcServiceGetImpl::CopyFirstNotifyRemoteGetUbFailure(
    const std::vector<std::optional<ProviderUbFailureDetailPb>> &failureDetails, NotifyRemoteGetRspPb &rsp)
{
    for (const auto &detail : failureDetails) {
        if (detail.has_value()) {
            rsp.mutable_provider_ub_failure_detail()->CopyFrom(*detail);
            return;
        }
    }
}

std::unordered_map<std::string, uint64_t> WorkerOcServiceGetImpl::CaptureRemoteUbEpochs(
    const std::unordered_map<std::string, std::list<std::pair<std::list<GetObjectInfo>, uint64_t>>>
        &groupedQueryMetas) const
{
    std::unordered_map<std::string, uint64_t> epochs;
    for (const auto &[address, groups] : groupedQueryMetas) {
        (void)groups;
        HostPort peer;
        auto state = peer.ParseString(address).IsOk() && ubAdmission_ != nullptr
                         ? ubAdmission_->GetState(peer)
                         : std::nullopt;
        epochs.emplace(address, state.has_value() ? state->epoch : 0);
    }
    return epochs;
}

void WorkerOcServiceGetImpl::CollectRemoteGetFutureResults(std::vector<std::future<Status>> &futures,
                                                           Status &lastStatus)
{
    for (auto &future : futures) {
        auto status = future.get();
        if (status.IsError()) {
            LOG(WARNING) << "BatchGetObjectFromRemoteOnLock failed, rc: " << status.ToString();
            lastStatus = std::move(status);
        }
    }
}

void WorkerOcServiceGetImpl::AttachNotifyRemoteGetUbFailure(
    const std::unordered_map<std::string, uint64_t> &epochsBefore, NotifyRemoteGetRspPb &rsp) const
{
    if (rsp.has_provider_ub_failure_detail() || ubAdmission_ == nullptr) {
        return;
    }
    for (const auto &[address, epochBefore] : epochsBefore) {
        HostPort provider;
        if (provider.ParseString(address).IsError()) {
            continue;
        }
        auto state = ubAdmission_->GetState(provider);
        if (!state.has_value() || state->epoch <= epochBefore
            || state->lastFailureClass != UbFailureClass::PORT_UNAVAILABLE_ERROR4) {
            continue;
        }
        FillProviderUbFailureDetail(state->lastStatus, localAddress_.ToString(), provider.ToString(),
                                    state->providerStatus, state->cqeStatus,
                                    *rsp.mutable_provider_ub_failure_detail());
        return;
    }
}

bool WorkerOcServiceGetImpl::CanReuseUnconfirmedMigrationPayload(const ObjectMetaPb &meta, const LockedEntity &entry,
                                                                 bool isSpill)
{
    if (!isSpill || entry.safeObj == nullptr || entry.safeObj->Get() == nullptr) {
        return false;
    }
    const auto &object = *entry.safeObj->Get();
    return object.HasCompleteUnconfirmedPayload() && object.GetCreateTime() == meta.version()
           && object.GetDataSize() == meta.data_size();
}

Status WorkerOcServiceGetImpl::PrepareNotifyRemoteGetGroups(
    const NotifyRemoteGetReqPb &req, const std::set<ReadKey> &pendingObjects,
    std::map<ReadKey, LockedEntity> &lockedEntries, QueryMetaMap &queryMetas,
    std::unordered_map<std::string, std::list<std::pair<std::list<GetObjectInfo>, uint64_t>>> &groups,
    std::vector<std::string> &reusedPayloadIds)
{
    for (const auto &obj : pendingObjects) {
        auto iter = lockedEntries.find(obj);
        if (iter == lockedEntries.end()) {
            continue;
        }
        // Pull data from the leaving Worker while retaining the current metadata version.
        auto &queryMeta = queryMetas[obj.objectKey];
        queryMeta.set_address(req.addr());
        if (CanReuseUnconfirmedMigrationPayload(queryMeta.meta(), iter->second, req.is_spill())) {
            reusedPayloadIds.emplace_back(obj.objectKey);
            continue;
        }
        GetObjectInfo info;
        info.entry = &(iter->second);
        info.readKey = &(iter->first);
        info.queryMeta = &(queryMeta);
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
            ReplaceGetEntry(queryMeta.meta(), *iter->second.safeObj),
            FormatString("[ObjectKey %s] Set object entry failed", obj.objectKey.c_str()));
        GroupQueryMeta(info, groups);
    }
    if (!reusedPayloadIds.empty()) {
        LOG(INFO) << "[NotifyRemoteGet] Reuse complete unconfirmed migration payloads, object size: "
                  << reusedPayloadIds.size();
    }
    return Status::OK();
}

Status WorkerOcServiceGetImpl::ProcessRemoteGetInNotification(const NotifyRemoteGetReqPb &req,
                                                              std::set<ReadKey> objectsNeedGetRemote,
                                                              QueryMetaMap &queryMetas, NotifyRemoteGetRspPb &rsp,
                                                              uint64_t &migratedBytes)
{
    Status lastRc;
    std::unordered_set<std::string> failedConfirmationOwners;
    do {
        std::unordered_map<std::string, uint64_t> failedKeyVersions;
        {
            std::unordered_set<std::string> lockfailedIds;
            std::map<ReadKey, LockedEntity> lockedEntries;
            std::map<std::string, uint64_t> unconfirmedObjectVersions;
            auto lockRc = BatchLockForGet(objectsNeedGetRemote, lockedEntries, lockfailedIds);
            if (lockRc.IsError()) {
                lastRc = std::move(lockRc);
            }
            rsp.mutable_failed_object_keys()->Add(lockfailedIds.begin(), lockfailedIds.end());
            Raii unlockRaii([this, &lockfailedIds, &unconfirmedObjectVersions, &lockedEntries]() {
                FreeAndUnlockUnconfirmedNotifyRemoteGetObjects(unconfirmedObjectVersions, lockedEntries);
                BatchUnlockForGet(lockfailedIds, lockedEntries);
            });

            std::unordered_map<std::string, std::list<std::pair<std::list<GetObjectInfo>, uint64_t>>> groupedQueryMetas;
            std::vector<std::string> reusedPayloadIds;
            auto prepareRc = PrepareNotifyRemoteGetGroups(req, objectsNeedGetRemote, lockedEntries, queryMetas,
                                                          groupedQueryMetas, reusedPayloadIds);
            if (prepareRc.IsError()) {
                for (const auto &[key, entry] : lockedEntries) {
                    // The source releases every key not reported as failed or skipped.
                    rsp.add_failed_object_keys(key.objectKey);
                    if (entry.insert) {
                        lockfailedIds.emplace(key.objectKey);
                    }
                }
                return prepareRc;
            }
            NotifyRemoteGetProcessContext processContext{
                groupedQueryMetas, reusedPayloadIds, lockedEntries, rsp, objectsNeedGetRemote, queryMetas,
                migratedBytes, unconfirmedObjectVersions, failedConfirmationOwners, failedKeyVersions,
                req.is_spill() };
            auto remoteGetRc = ProcessRemoteGetInNotificationImpl(processContext);
            if (remoteGetRc.IsError()) {
                LOG(WARNING) << "ProcessRemoteGetInNotificationImpl failed, rc: " << remoteGetRc.ToString();
                lastRc = std::move(remoteGetRc);
            }
            for (const auto &failedKeyVersion : failedKeyVersions) {
                lockfailedIds.emplace(failedKeyVersion.first);
            }
        }
        // Do not hold the batch's object write locks while issuing metadata RPCs.
        DeleteObjectsMetaUnacked(failedKeyVersions);
    } while (!objectsNeedGetRemote.empty() && GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTime() > 0);
    for (const auto &obj : objectsNeedGetRemote) {
        rsp.add_failed_object_keys(obj.objectKey);
    }
    return lastRc;
}

void WorkerOcServiceGetImpl::UpdateNotifyRemoteGetRateLimit(const std::string &workerAddr, uint64_t migratedBytes,
                                                            NotifyRemoteGetRspPb &rsp)
{
    rateController_->SlidingWindowUpdateRate(migratedBytes);
    rsp.set_limit_rate(rateController_->CalculateNewRate(workerAddr));
}

void WorkerOcServiceGetImpl::ReportUnattemptedObjects(const NotifyRemoteGetReqPb &req,
                                                      const std::unordered_set<std::string> &attemptedObjectKeys,
                                                      NotifyRemoteGetRspPb &rsp)
{
    if (!req.is_spill()) {
        return;
    }
    const auto &failedKeys = rsp.failed_object_keys();
    const auto &skippedKeys = rsp.skipped_object_keys();
    std::unordered_set<std::string> failedSet(failedKeys.begin(), failedKeys.end());
    std::unordered_set<std::string> skippedSet(skippedKeys.begin(), skippedKeys.end());
    for (const auto &key : req.object_keys()) {
        if (attemptedObjectKeys.find(key) == attemptedObjectKeys.end()
            && failedSet.find(key) == failedSet.end()
            && skippedSet.find(key) == skippedSet.end()) {
            rsp.add_skipped_object_keys(key);
        }
    }
}

Status WorkerOcServiceGetImpl::NotifyRemoteGet(const NotifyRemoteGetReqPb &req, QueryMetaMap queryMetas,
                                               NotifyRemoteGetRspPb &rsp)
{
    std::unordered_map<std::string, uint64_t> object2VersionInLeavingWorker;
    for (int i = 0; i < req.object_keys_size(); ++i) {
        object2VersionInLeavingWorker[req.object_keys(i)] = req.versions(i);
    }

    // Check version consistency and build ReadKey set.
    // If Master's version differs from the leaving worker's version, the object has been
    // modified and the leaving worker's data is stale. Mark it as success (no need to migrate).
    std::set<ReadKey> batchObjects;
    // Tracks every object that entered batchObjects across all batches. Objects in
    // req.object_keys but NOT here were silent-skipped (version mismatch, master has
    // no metadata, or meta_is_moving) and must be reported as failed so the source
    // does not treat them as success and release its local copy.
    std::unordered_set<std::string> attemptedObjectKeys;
    Status lastRc;
    uint64_t migratedBytes = 0;
    for (const auto &kv : queryMetas) {
        const auto &objectKey = kv.first;
        const auto &meta = kv.second;
        auto versionIt = object2VersionInLeavingWorker.find(objectKey);
        // Fixme: add verification of location info.
        if (versionIt != object2VersionInLeavingWorker.end() && meta.meta().version() != versionIt->second) {
            LOG(INFO) << "[NotifyRemoteGet] Object " << objectKey
                      << " version mismatch, master version: " << meta.meta().version()
                      << ", leaving worker version: " << versionIt->second << ", skip migration";
            continue;
        }
        ReadKey readKey(objectKey, 0, meta.meta().data_size());
        batchObjects.insert(readKey);
        attemptedObjectKeys.insert(objectKey);

        if (batchObjects.size() >= MIGRATION_GET_BATCH_SIZE) {
            Status rc = ProcessRemoteGetInNotification(req, std::move(batchObjects), queryMetas, rsp, migratedBytes);
            if (rc.IsError()) {
                lastRc = rc;
            }
            batchObjects.clear();
        }
    }

    // Process remaining objects in the last batch
    if (!batchObjects.empty()) {
        Status rc = ProcessRemoteGetInNotification(req, std::move(batchObjects), queryMetas, rsp, migratedBytes);
        if (rc.IsError()) {
            lastRc = rc;
        }
    }
    // Catch-all: objects in req.object_keys but not attempted (silent skipped due to version
    // mismatch, meta_is_moving, or master has no metadata) must be reported so the source does
    // not treat them as success and release.
    // Spill migration reports unattempted objects as skipped so the source keeps its data.
    ReportUnattemptedObjects(req, attemptedObjectKeys, rsp);
    UpdateNotifyRemoteGetRateLimit(req.addr(), migratedBytes, rsp);
    rsp.set_remain_bytes(memory::Allocator::Instance()->GetMemoryAvailToHighWater());
    return lastRc;
}

void WorkerOcServiceGetImpl::RetirePeerTransport(const HostPort &peer, const std::string &memberId)
{
    const auto endpoint = peer.ToString();
    const auto incarnation = BytesUuidToString(memberId);
    TbbTransportStubTable::accessor accessor;
    if (transportApiTable_.find(accessor, endpoint) && accessor->second.api != nullptr
        && accessor->second.api->Incarnation() == incarnation
        && (endpointPolicy_ == nullptr || endpointPolicy_->GetDiagnosticMemberId(endpoint) != incarnation)) {
        transportApiTable_.erase(accessor);
        VLOG(1) << "Retired peer transport for " << peer << ", member ID=" << incarnation;
    }
}

Status WorkerOcServiceGetImpl::GetPeerTransportApi(const HostPort &peer,
                                                   std::shared_ptr<WorkerRemoteWorkerTransApi> &api)
{
    const auto endpoint = peer.ToString();
    const auto topology = endpointPolicy_ == nullptr ? nullptr : endpointPolicy_->TransportTopology();
    CHECK_FAIL_RETURN_STATUS(endpointPolicy_ == nullptr || topology != nullptr, K_NOT_READY,
                             "Peer topology is unavailable");
    {
        TbbTransportStubTable::const_accessor accessor;
        if (transportApiTable_.find(accessor, endpoint) && accessor->second.api != nullptr
            && accessor->second.topology.lock() == topology) {
            api = accessor->second.api;
            return Status::OK();
        }
    }

    const auto current = [this, &topology] {
        return endpointPolicy_ == nullptr || endpointPolicy_->TransportTopology() == topology;
    };
    std::string incarnation;
    if (endpointPolicy_ != nullptr) {
        const cluster::Member *member = nullptr;
        CHECK_FAIL_RETURN_STATUS(topology->FindMemberByAddress(endpoint, member).IsOk(), K_NOT_READY,
                                 "Peer is absent from the topology");
        incarnation = BytesUuidToString(member->identity.id);
    }
    {
        TbbTransportStubTable::accessor accessor;
        if (transportApiTable_.find(accessor, endpoint) && accessor->second.api != nullptr
            && accessor->second.api->Incarnation() == incarnation && current()) {
            accessor->second.topology = topology;
            api = accessor->second.api;
            return Status::OK();
        }
    }
    auto finalize = [this, endpoint, incarnation](uint64_t, const UrmaHandshakeRspPb &response) {
        CHECK_FAIL_RETURN_STATUS(endpointPolicy_ == nullptr
                                     || endpointPolicy_->GetDiagnosticMemberId(endpoint) == incarnation,
                                 K_NOT_READY, "Peer changed before URMA import");
        return response.has_hand_shake() ? FinalizeOutboundConnection(response) : Status::OK();
    };
    auto candidate = std::make_shared<WorkerRemoteWorkerTransApi>(peer, "", incarnation, nullptr, std::move(finalize));
    RETURN_IF_NOT_OK(candidate->Init());
    TbbTransportStubTable::accessor accessor;
    CHECK_FAIL_RETURN_STATUS(current(), K_NOT_READY, "Peer changed before transport setup");
    const bool inserted = transportApiTable_.insert(accessor, endpoint);
    if (!current()) {
        if (inserted) {
            transportApiTable_.erase(accessor);
        }
        return Status(K_NOT_READY, "Peer changed during transport setup");
    }
    auto &entry = accessor->second;
    if (entry.api == nullptr || entry.api->Incarnation() != incarnation) {
        entry.api = std::move(candidate);
    }
    entry.topology = topology;
    api = entry.api;
    return Status::OK();
}

void WorkerOcServiceGetImpl::ObserveInboundPeerTransport(
    const HostPort &peer, const std::shared_ptr<const cluster::TopologySnapshot> &topology, TransportMode mode)
{
    if (peer == localAddress_ || endpointPolicy_ == nullptr || endpointPolicy_->TransportTopology() != topology) {
        return;
    }
    std::shared_ptr<WorkerRemoteWorkerTransApi> api;
    if (GetPeerTransportApi(peer, api).IsError() || endpointPolicy_->TransportTopology() != topology) {
        return;
    }
    api->ObserveTransportMode(mode);
}

Status WorkerOcServiceGetImpl::ResolvePeerUrma(const HostPort &peer, bool &useUrma)
{
    if (peer == localAddress_) {
        useUrma = false;
        return Status::OK();
    }
    useUrma = IsUrmaEnabled();
    RETURN_OK_IF_TRUE(!useUrma);
    std::shared_ptr<WorkerRemoteWorkerTransApi> api;
    RETURN_IF_NOT_OK(GetPeerTransportApi(peer, api));
    auto mode = api->GetTransportMode();
    if (mode == TransportMode::UNKNOWN) {
        UrmaHandshakeRspPb response;
        RETURN_IF_NOT_OK(api->ExecOnceParrallelExchange(response, true));
        CHECK_FAIL_RETURN_STATUS(endpointPolicy_ == nullptr
                                     || endpointPolicy_->GetDiagnosticMemberId(peer.ToString()) == api->Incarnation(),
                                 K_NOT_READY, "Peer changed during URMA handshake");
        mode = api->GetTransportMode();
    }
    useUrma = mode == TransportMode::UB;
    return Status::OK();
}

Status WorkerOcServiceGetImpl::ProbeUbConnectionToPeer(const HostPort &peerAddr, UrmaWriteFailure *failure)
{
    std::shared_ptr<WorkerRemoteWorkerTransApi> api;
    RETURN_IF_NOT_OK(GetPeerTransportApi(peerAddr, api));
    UrmaHandshakeRspPb response;
    RETURN_IF_NOT_OK(api->ExecOnceParrallelExchange(response));
    CHECK_FAIL_RETURN_STATUS(response.has_hand_shake(), K_NOT_SUPPORTED, "Peer did not advertise URMA");
    return ProbeUbDataPlane(response, failure);
}

Status WorkerOcServiceGetImpl::QueryPeerUbPortHealth(const HostPort &peerAddr,
                                                     const std::string &expectedIncarnation,
                                                     int32_t timeoutMs, UbHealthSummary &summary)
{
    summary = UbHealthSummary{};
    std::shared_ptr<WorkerRemoteWorkerOCApi> workerApi;
    RETURN_IF_NOT_OK(CreateRemoteWorkerApi(peerAddr.ToString(), localAddress_, workerApi));
    QueryUbPortHealthRspPb rsp;
    RETURN_IF_NOT_OK(workerApi->QueryUbPortHealth(expectedIncarnation, timeoutMs, rsp));
    CHECK_FAIL_RETURN_STATUS(rsp.has_health_summary(), K_INVALID,
                             "Worker UB port health query response has no summary");
    RETURN_IF_NOT_OK(DecodeUbHealthSummary(rsp.health_summary(), summary));
    CHECK_FAIL_RETURN_STATUS(summary.worker == peerAddr, K_INVALID,
                             "Worker UB port health query response endpoint mismatch");
    CHECK_FAIL_RETURN_STATUS(summary.incarnation == expectedIncarnation, K_NOT_READY,
                             "Worker UB port health query response incarnation mismatch");
    return Status::OK();
}
}  // namespace object_cache
}  // namespace datasystem
