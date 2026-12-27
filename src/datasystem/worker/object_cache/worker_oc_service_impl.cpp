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
 * Description: Defines the worker service processing main class.
 */
#include "datasystem/worker/object_cache/worker_oc_service_impl.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <linux/futex.h>
#include <functional>
#include <future>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <sstream>
#include <string>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <bthread/bthread.h>
#include "datasystem/cluster/executor/key_filter.h"
#include "datasystem/common/constants.h"
#include "datasystem/common/eventloop/timer_queue.h"
#include "datasystem/common/flags/common_flags.h"
#include "datasystem/common/flags/ascend_transfer_config.h"
#include "datasystem/common/flags/flags.h"
#include "datasystem/common/iam/tenant_auth_manager.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/log/access_recorder.h"
#include "datasystem/common/log/log.h"
#include "datasystem/common/log/log_helper.h"
#include "datasystem/common/log/trace.h"
#include "datasystem/common/metrics/kv_metrics.h"
#include "datasystem/common/object_cache/lock.h"
#include "datasystem/common/object_cache/object_base.h"
#include "datasystem/common/object_cache/object_bitmap.h"
#include "datasystem/common/object_cache/ub_health_summary_codec.h"
#include "datasystem/common/object_cache/safe_object.h"
#include "datasystem/common/parallel/parallel_for.h"
#include "datasystem/common/rpc/rpc_auth_key_manager.h"
#include "datasystem/common/rpc/rpc_stub_cache_mgr.h"
#include "datasystem/common/rpc/api_deadline.h"
#include "datasystem/common/shared_memory/allocator.h"
#include "datasystem/common/shared_memory/delayed_release_shm_manager.h"
#include "datasystem/common/string_intern/string_ref.h"
#include "datasystem/common/util/deadlock_util.h"
#include "datasystem/common/util/format.h"
#include "datasystem/common/util/hash_algorithm.h"
#include "datasystem/common/util/meta_route_tool.h"
#include "datasystem/common/util/memory.h"
#include "datasystem/common/util/net_util.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/rpc_util.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/strings_util.h"
#include "datasystem/common/util/request_context.h"
#include "datasystem/common/util/thread_local.h"
#include "datasystem/common/util/timer.h"
#include "datasystem/common/util/uuid_generator.h"
#include "datasystem/common/util/validator.h"
#include "datasystem/worker/object_cache/data_migrator/data_migrator.h"
#include "datasystem/worker/object_cache/data_migrator/handler/migrate_data_handler.h"
#include "datasystem/master/object_cache/oc_metadata_manager.h"
#include "datasystem/master/object_cache/store/object_meta_store.h"
#include "datasystem/protos/master_object.pb.h"
#include "datasystem/protos/master_object.service.rpc.pb.h"
#include "datasystem/protos/cluster_topology.pb.h"
#include "datasystem/common/rdma/fast_transport_manager_wrapper.h"
#ifdef USE_URMA
#include "datasystem/common/rdma/urma_manager.h"
#endif
#include "datasystem/protos/object_posix.pb.h"
#include "datasystem/protos/p2p_subscribe.pb.h"
#include "datasystem/protos/worker_object.pb.h"
#include "datasystem/utils/status.h"
#include "datasystem/worker/client_manager/client_manager.h"
#include "datasystem/worker/cluster_event_type.h"
#include "datasystem/worker/object_cache/async_update_location_manager.h"
#include "datasystem/worker/object_cache/data_migrator/handler/async_resource_releaser.h"
#include "datasystem/worker/object_cache/data_migrator/strategy/node_selector.h"
#include "datasystem/worker/object_cache/data_migrator/strategy/scale_down_node_selector.h"
#include "datasystem/worker/object_cache/device/worker_device_oc_manager.h"
#include "datasystem/worker/object_cache/get_hash_ring_response.h"
#include "datasystem/worker/object_cache/kv_event/kv_event_publisher.h"
#include "datasystem/worker/object_cache/metadata_recovery_manager.h"
#include "datasystem/worker/object_cache/metadata_recovery_selector.h"
#include "datasystem/worker/object_cache/obj_cache_shm_unit.h"
#include "datasystem/worker/object_cache/object_kv.h"
#include "datasystem/worker/object_cache/service/worker_oc_service_clear_data_flow.h"
#include "datasystem/worker/object_cache/service/worker_oc_service_crud_common_api.h"
#include "datasystem/worker/object_cache/spill/worker_oc_spill.h"
#include "datasystem/worker/worker_health_check.h"

DS_DEFINE_int32(oc_thread_num, 32, "Thread number of worker service");
DS_DEFINE_validator(oc_thread_num, &Validator::ValidateThreadNum);
DS_DEFINE_uint32_dynamic(client_reconnect_wait_s, 10, "Client reconnect wait seconds, default is 10.");
DS_DEFINE_validator(client_reconnect_wait_s, &Validator::ValidateUint32);
DS_DEFINE_bool(enable_reconciliation, false, "Whether to enable reconciliation, default is false");
DS_DECLARE_string(l2_cache_type);
DS_DECLARE_uint32(data_migrate_rate_limit_mb);
DS_DECLARE_uint32(max_client_num);
DS_DECLARE_string(worker_address);
DS_DECLARE_string(cluster_name);
DS_DECLARE_uint32(memory_alignment);
DS_DECLARE_string(kv_events_config);

using namespace datasystem::master;
using namespace datasystem::worker;
namespace datasystem {
namespace object_cache {
WorkerOCServiceImpl::UbHealthCallbackState::UbHealthCallbackState(WorkerOCServiceImpl *service) : service_(service)
{
}

void WorkerOCServiceImpl::UbHealthCallbackState::Detach()
{
    std::unique_lock<bthread::Mutex> lock(mutex_);
    service_ = nullptr;
    while (activeCallbacks_ != 0) {
        drained_.wait(lock);
    }
}

WorkerOCServiceImpl::UbHealthCallbackState::Lease WorkerOCServiceImpl::UbHealthCallbackState::Acquire()
{
    std::lock_guard<bthread::Mutex> lock(mutex_);
    if (service_ != nullptr) {
        ++activeCallbacks_;
    }
    return Lease(this, service_);
}

WorkerOCServiceImpl::UbHealthCallbackState::Lease::~Lease()
{
    if (service_ != nullptr) {
        std::lock_guard<bthread::Mutex> lock(owner_->mutex_);
        if (--owner_->activeCallbacks_ == 0) {
            owner_->drained_.notify_all();
        }
    }
}

void WorkerOCServiceImpl::UbHealthCallbackState::RequestVerification(const HostPort &peer)
{
    auto lease = Acquire();
    if (lease) {
        lease.service_->RequestPeerUbPortHealthVerification(peer);
    }
}

void WorkerOCServiceImpl::UbHealthCallbackState::ObserveSummary(const UbHealthSummary &summary)
{
    auto lease = Acquire();
    if (lease) {
        lease.service_->ObservePeerUbHealthSummary(summary);
    }
}

bool WorkerOCServiceImpl::UbHealthCallbackState::ApplyVerifiedPortHealth(
    const cluster::RemoteUbQueryTicket &ticket, const UbPortHealthSummary &summary)
{
    auto lease = Acquire();
    if (!lease) {
        return false;
    }
    cluster::MemberEndpoint current;
    if (lease.service_->membership_.ResolveByAddress(ticket.peer.ToString(), current).IsError()
        || current.identity.id != ticket.incarnation) {
        return false;
    }
    return lease.service_->ubAdmission_->ApplyPortHealth(
        ticket.peer, summary, UbPortHealthEvidenceSource::QUERY_RESPONSE);
}

void WorkerOCServiceImpl::UbHealthCallbackState::ScheduleVerification()
{
    auto lease = Acquire();
    if (lease) {
        lease.service_->SchedulePeerUbPortHealthVerification();
    }
}

bool WorkerOCServiceImpl::UbHealthCallbackState::IsAttached() const
{
    std::lock_guard<bthread::Mutex> lock(mutex_);
    return service_ != nullptr;
}

Status WorkerOCServiceImpl::UbHealthCallbackState::QueryPortHealth(
    const cluster::RemoteUbQueryTicket &ticket, UbHealthSummary &summary)
{
    auto lease = Acquire();
    CHECK_FAIL_RETURN_STATUS(lease && lease.service_->getProc_ != nullptr, K_SHUTTING_DOWN,
                             "Worker UB health query owner is detached");
    return lease.service_->getProc_->QueryPeerUbPortHealth(
        ticket.peer, ticket.incarnation, static_cast<int32_t>(UB_REMOTE_PORT_HEALTH_RPC_TIMEOUT.count()), summary);
}

namespace {
constexpr char CLUSTER_TOPOLOGY_SCHEMA_VERSION[] = "2";
constexpr char TOPOLOGY_READINESS_PROBE_KEY[] = "topology-readiness-probe";
constexpr int STARTUP_HEALTH_LOG_EVERY_COUNT = 100;

bool IsTopologyPending(const Status &status)
{
    return status.GetCode() == K_NOT_READY || status.GetCode() == K_NOT_FOUND;
}

Status ToTopologyChangeTypePb(cluster::TopologyChangeType type, ::datasystem::TypePb &typePb)
{
    switch (type) {
        case cluster::TopologyChangeType::SCALE_OUT:
            typePb = ::datasystem::SCALE_OUT;
            return Status::OK();
        case cluster::TopologyChangeType::SCALE_IN:
            typePb = ::datasystem::SCALE_IN;
            return Status::OK();
        case cluster::TopologyChangeType::FAILURE:
            typePb = ::datasystem::FAILURE;
            return Status::OK();
    }
    RETURN_STATUS(K_INVALID, "Invalid cluster topology change type");
}

Status BuildClusterTopologyPb(const cluster::TopologySnapshot &snapshot, ::datasystem::ClusterTopologyPb &topologyPb)
{
    topologyPb.set_cluster_has_init(snapshot.ClusterHasInit());
    topologyPb.set_version(snapshot.Version());
    topologyPb.set_schema_version(CLUSTER_TOPOLOGY_SCHEMA_VERSION);
    topologyPb.set_tokens_per_member(snapshot.TokensPerMember());
    for (const auto &member : snapshot.Members()) {
        auto &memberPb = (*topologyPb.mutable_members())[member.identity.address];
        memberPb.set_id(member.identity.id);
        memberPb.set_state(static_cast<::datasystem::MembershipPb::StatePb>(member.state));
        for (const auto &tokenSeedOverride : member.tokenSeedOverrides) {
            auto *overridePb = memberPb.add_token_seed_overrides();
            overridePb->set_token_index(tokenSeedOverride.tokenIndex);
            overridePb->set_token_seed(tokenSeedOverride.tokenSeed);
        }
    }
    if (snapshot.GetActiveBatch().has_value()) {
        ::datasystem::TypePb typePb = ::datasystem::SCALE_OUT;
        RETURN_IF_NOT_OK(ToTopologyChangeTypePb(snapshot.GetActiveBatch()->type, typePb));
        topologyPb.mutable_active_batch()->set_type(typePb);
        topologyPb.mutable_active_batch()->set_epoch(snapshot.GetActiveBatch()->epoch);
    }
    return Status::OK();
}

}  // namespace

namespace {
template <typename Response>
void AttachPublishedSelfUbHealth(const WorkerOCServiceImpl &service, Response &rsp)
{
    auto summary = service.GetPublishedSelfUbHealthProto();
    if (summary != nullptr) {
        rsp.mutable_ub_health_summary()->CopyFrom(*summary);
    }
}

void CompletePeerUbPortHealthVerification(
    const std::shared_ptr<cluster::RemoteUbPortHealthVerifier> &verifier,
    const std::shared_ptr<WorkerOCServiceImpl::UbHealthCallbackState> &callbackState,
    const cluster::RemoteUbQueryTicket &ticket) noexcept
{
    UbHealthSummary summary;
    Status rc;
    try {
        rc = callbackState->QueryPortHealth(ticket, summary);
    } catch (const std::exception &error) {
        rc = Status(K_RUNTIME_ERROR, error.what());
    } catch (...) {
        rc = Status(K_RUNTIME_ERROR, "Worker UB port-health query threw");
    }
    std::optional<UbHealthSummary> response;
    if (rc.IsOk()) {
        response = summary;
    }
    auto completion = verifier->Complete(
        ticket, response, rc, static_cast<uint64_t>(GetSteadyClockTimeStampMs()));
    if (completion.evidenceAccepted && response.has_value() && response->portHealth.has_value()) {
        try {
            (void)callbackState->ApplyVerifiedPortHealth(ticket, *response->portHealth);
        } catch (const std::exception &error) {
            LOG(ERROR) << "Failed to apply verified Worker UB port-health response: " << error.what();
        } catch (...) {
            LOG(ERROR) << "Failed to apply verified Worker UB port-health response";
        }
    }
}

struct PeerUbPortHealthVerificationContext {
    std::shared_ptr<cluster::RemoteUbPortHealthVerifier> verifier;
    std::shared_ptr<std::atomic<bool>> scheduled;
    std::shared_ptr<PeerUbAdmission> admission;
    std::weak_ptr<ThreadPool> queryPool;
    std::shared_ptr<WorkerOCServiceImpl::UbHealthCallbackState> callbackState;
    std::shared_ptr<std::atomic<size_t>> inFlight;
};

std::vector<cluster::RemoteUbQueryTicket> CollectDuePeerUbPortHealthQueries(
    const PeerUbPortHealthVerificationContext &context)
{
    std::vector<cluster::RemoteUbQueryTicket> tickets;
    tickets.reserve(cluster::REMOTE_UB_PORT_HEALTH_MAX_CONCURRENT_QUERIES);
    const auto queryStartMs = static_cast<uint64_t>(GetSteadyClockTimeStampMs());
    constexpr auto maxQueries = cluster::REMOTE_UB_PORT_HEALTH_MAX_CONCURRENT_QUERIES;
    while (tickets.size() < maxQueries && context.inFlight->load(std::memory_order_acquire) < maxQueries) {
        auto ticket = context.verifier->TryBeginDue(queryStartMs);
        if (!ticket.has_value()) {
            break;
        }
        tickets.emplace_back(std::move(*ticket));
        context.inFlight->fetch_add(1, std::memory_order_acq_rel);
    }
    return tickets;
}

void DispatchPeerUbPortHealthQueries(const PeerUbPortHealthVerificationContext &context,
                                     const std::vector<cluster::RemoteUbQueryTicket> &tickets)
{
    for (const auto &ticket : tickets) {
        std::shared_ptr<std::atomic<bool>> unclaimed;
        try {
            auto queryPool = context.queryPool.lock();
            if (queryPool == nullptr) {
                context.inFlight->fetch_sub(1, std::memory_order_acq_rel);
                (void)context.verifier->Complete(
                    ticket, std::nullopt, Status(K_SHUTTING_DOWN, "Worker UB port-health query pool is closed"),
                    static_cast<uint64_t>(GetSteadyClockTimeStampMs()));
                continue;
            }
            unclaimed = std::make_shared<std::atomic<bool>>(true);
            INJECT_POINT_NO_RETURN("WorkerOCServiceImpl.DispatchUbPortHealthQuery", [] {
                throw std::runtime_error("Injected query dispatch failure");
            });
            (void)queryPool->Submit([verifier = context.verifier,
                                     callbackState = context.callbackState, inFlight = context.inFlight,
                                     ticket, unclaimed] {
                if (unclaimed->exchange(false)) {
                    CompletePeerUbPortHealthVerification(verifier, callbackState, ticket);
                    inFlight->fetch_sub(1, std::memory_order_acq_rel);
                    callbackState->ScheduleVerification();
                }
            });
        } catch (const std::exception &error) {
            if (unclaimed != nullptr && !unclaimed->exchange(false)) {
                continue;
            }
            context.inFlight->fetch_sub(1, std::memory_order_acq_rel);
            LOG(ERROR) << "Failed to dispatch Worker UB port-health query: " << error.what();
            (void)context.verifier->Complete(
                ticket, std::nullopt, Status(K_RUNTIME_ERROR, error.what()),
                static_cast<uint64_t>(GetSteadyClockTimeStampMs()));
        } catch (...) {
            if (unclaimed != nullptr && !unclaimed->exchange(false)) {
                continue;
            }
            context.inFlight->fetch_sub(1, std::memory_order_acq_rel);
            LOG(ERROR) << "Failed to dispatch Worker UB port-health query";
            (void)context.verifier->Complete(
                ticket, std::nullopt, Status(K_RUNTIME_ERROR, "Failed to dispatch Worker UB port-health query"),
                static_cast<uint64_t>(GetSteadyClockTimeStampMs()));
        }
    }
}

bool PrepareNextPeerUbPortHealthQuery(const PeerUbPortHealthVerificationContext &context)
{
    context.scheduled->store(false, std::memory_order_release);
    if (context.inFlight->load(std::memory_order_acquire) >=
        cluster::REMOTE_UB_PORT_HEALTH_MAX_CONCURRENT_QUERIES) {
        return false;
    }
    auto next = context.verifier->NextQueryDeadlineMs();
    const auto nowMs = static_cast<uint64_t>(GetSteadyClockTimeStampMs());
    bool expected = false;
    if (!next.has_value()) {
        return false;
    }
    if (*next <= nowMs) {
        return context.scheduled->compare_exchange_strong(expected, true);
    }
    std::weak_ptr<WorkerOCServiceImpl::UbHealthCallbackState> weakCallbackState(context.callbackState);
    TimerQueue::TimerImpl timer;
    auto rc = TimerQueue::GetInstance()->AddTimer(
        *next - nowMs,
        [weakCallbackState] {
            if (auto state = weakCallbackState.lock()) {
                state->ScheduleVerification();
            }
        },
        timer);
    LOG_IF_ERROR(rc, "Failed to schedule delayed Worker UB port health verification");
    if (rc.IsOk() || !context.scheduled->compare_exchange_strong(expected, true)) {
        return false;
    }
    const auto retryDelayMs = std::min<uint64_t>(
        *next - nowMs, static_cast<uint64_t>(UB_REMOTE_PORT_HEALTH_QUERY_INTERVAL.count()));
    std::this_thread::sleep_for(std::chrono::milliseconds(retryDelayMs));
    return true;
}

void RunPeerUbPortHealthVerification(const PeerUbPortHealthVerificationContext &context)
{
    if (context.verifier == nullptr || context.scheduled == nullptr ||
        context.admission == nullptr || context.queryPool.expired() || context.callbackState == nullptr) {
        if (context.scheduled != nullptr) {
            context.scheduled->store(false, std::memory_order_release);
        }
        return;
    }
    while (context.callbackState->IsAttached()) {
        auto tickets = CollectDuePeerUbPortHealthQueries(context);
        if (!tickets.empty()) {
            DispatchPeerUbPortHealthQueries(context, tickets);
        }
        if (!PrepareNextPeerUbPortHealthQuery(context)) {
            return;
        }
    }
    context.scheduled->store(false, std::memory_order_release);
}

}  // namespace

Status BuildGetHashRingResponse(const cluster::TopologySnapshot &snapshot, uint64_t requestedVersion,
                                GetHashRingRspPb &rsp, const std::string &requestedHostIdsDigest)
{
    rsp.Clear();
    CHECK_FAIL_RETURN_STATUS(snapshot.HostIdsKnown(), K_NOT_READY,
                             "GetHashRing membership host IDs are not ready");
    rsp.set_version(snapshot.Version());
    rsp.set_host_ids_digest(snapshot.HostIdsDigest());
    if (requestedVersion != 0 && requestedVersion == snapshot.Version()
        && (requestedHostIdsDigest.empty() || requestedHostIdsDigest == snapshot.HostIdsDigest())) {
        rsp.set_hash_ring_changed(false);
        return Status::OK();
    }

    rsp.set_hash_ring_changed(true);
    RETURN_IF_NOT_OK(BuildClusterTopologyPb(snapshot, *rsp.mutable_hash_ring()));
    const auto &hostIds = snapshot.HostIds();
    rsp.mutable_host_id_map()->insert(hostIds.begin(), hostIds.end());
    return Status::OK();
}

static constexpr int DEBUG_LOG_LEVEL = 2;
static constexpr size_t MAX_TOPOLOGY_SCALE_IN_CLEANUP_STATES = 1'024;
static constexpr int ORDINARY_RPC_DRAIN_POLL_INTERVAL_MS = 10;
static constexpr auto CLIENT_WRITE_DRAIN_POLL_INTERVAL = std::chrono::milliseconds(100);
static constexpr int MS_TO_US = 1000;
static constexpr int64_t ORDINARY_RECONCILIATION_LOCK_TIMEOUT_MS = 500;
static constexpr int64_t REJOIN_RECONCILIATION_LOCK_TIMEOUT_MS = 10'000;
uint64_t PayloadBytes(const std::vector<RpcMessage> &payloads)
{
    uint64_t bytes = 0;
    for (const auto &payload : payloads) {
        bytes += payload.Size();
    }
    return bytes;
}

void RecordMultiPublishTransportMetrics(const MultiPublishReqPb &req, uint64_t payloadBytes, bool clientShmEnabled)
{
    const bool shmEnabled = WorkerOcServiceCrudCommonApi::ShmEnable();
    uint64_t shmBytes = 0;
    uint64_t urmaBytes = 0;
    bool hasNonShmObject = false;
    for (const auto &info : req.object_info()) {
        if (info.shm_id().empty()) {
            hasNonShmObject = true;
            continue;
        }
        if (shmEnabled && clientShmEnabled) {
            shmBytes += static_cast<uint64_t>(info.data_size());
        } else {
            urmaBytes += static_cast<uint64_t>(info.data_size());
        }
    }
    if (hasNonShmObject && payloadBytes > 0) {
        const auto metricId = clientShmEnabled ? metrics::KvMetricId::WORKER_FROM_CLIENT_PUBLISH_LOCAL_TOTAL_BYTES
                                               : metrics::KvMetricId::WORKER_FROM_CLIENT_PUBLISH_TCP_TOTAL_BYTES;
        METRIC_ADD(metricId, payloadBytes);
    }
    METRIC_ADD(metrics::KvMetricId::WORKER_FROM_CLIENT_PUBLISH_SHM_TOTAL_BYTES, shmBytes);
    METRIC_ADD(metrics::KvMetricId::WORKER_FROM_CLIENT_PUBLISH_URMA_TOTAL_BYTES, urmaBytes);
}

void ObserveMetadataRpcOnTopology(cluster::TopologyEngine *topologyEngine, const HostPort &target,
                                  const std::string &initiatedMemberId, const Status &status)
{
    if (topologyEngine == nullptr) {
        return;
    }
    topologyEngine->ObservePeerRpcResult(target, initiatedMemberId, status);
}

std::function<void(const HostPort &, const std::string &, const Status &)> BuildMetadataRpcObserver(
    cluster::TopologyEngine *topologyEngine, const std::atomic<bool> *exitRequested,
    const std::shared_ptr<std::atomic_bool> &observerAlive)
{
    return [topologyEngine, exitRequested, observerAlive = std::weak_ptr<std::atomic_bool>(observerAlive)](
               const HostPort &target, const std::string &initiatedMemberId, const Status &status) {
        auto alive = observerAlive.lock();
        if (alive == nullptr || !alive->load(std::memory_order_acquire)
            || (exitRequested != nullptr && exitRequested->load(std::memory_order_acquire))) {
            return;
        }
        ObserveMetadataRpcOnTopology(topologyEngine, target, initiatedMemberId, status);
    };
}

std::function<std::string(const HostPort &)> BuildMetadataRpcMemberIdResolver(
    cluster::TopologyEngine *topologyEngine, const std::atomic<bool> *exitRequested,
    const std::shared_ptr<std::atomic_bool> &observerAlive)
{
    return [topologyEngine, exitRequested, observerAlive = std::weak_ptr<std::atomic_bool>(observerAlive)](
               const HostPort &target) -> std::string {
        auto alive = observerAlive.lock();
        if (alive == nullptr || !alive->load(std::memory_order_acquire)
            || (exitRequested != nullptr && exitRequested->load(std::memory_order_acquire))) {
            return {};
        }
        return topologyEngine == nullptr ? std::string{} : topologyEngine->ResolveMemberId(target);
    };
}

std::function<bool(const HostPort &)> BuildMetadataRpcFailureReported(cluster::TopologyEngine *topologyEngine)
{
    return [topologyEngine](const HostPort &target) {
        return topologyEngine != nullptr && topologyEngine->IsPeerRpcFailureReported(target);
    };
}

static constexpr int OLD_VERSION_DEL_THREAD_MIN_NUM = 0;
static constexpr int OLD_VERSION_DEL_THREAD_MAX_NUM = 1;
static constexpr uint32_t SHM_QUEUE_SLOT_NUM = 32;
static const std::string WORKER_OC_SERVICE_IMPL = "WorkerOCServiceImpl";
constexpr auto TOPOLOGY_HEALTH_RETRY_INTERVAL = std::chrono::seconds(1);

WorkerOCServiceImpl::WorkerOCServiceImpl(
    HostPort serverAddr, HostPort masterAddr, std::shared_ptr<ObjectTable> objectTable,
    std::shared_ptr<const worker::RequestAuthenticator> requestAuthenticator,
    std::shared_ptr<WorkerOcEvictionManager> evictionManager, std::shared_ptr<PersistenceApi> persistApi,
    MasterOCServiceImpl *masterOCService, cluster::TopologyEngine *topologyEngine,
    const worker::MetadataRouteResolver &metadataRoute, const cluster::MembershipEndpointView &membership,
    const std::atomic<bool> *exitRequested, bool isRestart, bool controlBackendAvailableAtStartup)
    : WorkerOCService(std::move(serverAddr)),
      localMasterAddress_(std::move(masterAddr)),
      persistenceApi_(persistApi),
      objectTable_(std::move(objectTable)),
      evictionManager_(std::move(evictionManager)),
      topologyEngine_(topologyEngine),
      metadataRoute_(metadataRoute),
      membership_(membership),
      endpointPolicy_(metadataRoute, membership),
      exitRequested_(exitRequested),
      isRestart_(isRestart),
      controlBackendAvailableAtStartup_(controlBackendAvailableAtStartup),
      requestAuthenticator_(std::move(requestAuthenticator))
{
    reconciliationReady_.store(!isRestart_ || !controlBackendAvailableAtStartup_ || !FLAGS_enable_reconciliation,
                               std::memory_order_relaxed);
    initOkFuture_ = initOk_.get_future();
    workerMasterApiManager_ =
        std::make_shared<WorkerMasterOcApiManager>(localAddress_, metadataRoute_, masterOCService);
    memoryRefTable_ = std::make_shared<SharedMemoryRefTable>();
    globalRefTable_ = std::make_shared<ObjectGlobalRefTable<ClientKey>>();
    asyncSendManager_ = std::make_shared<AsyncSendManager>(persistApi, evictionManager_);
    exitFlag_ = std::make_shared<std::atomic_bool>(false);

    // Set async send manager and persistence api to eviction manager
    evictionManager_->SetAsyncSendManager(asyncSendManager_);
    // Identify the local Worker so its own lease echo cannot fence recovery of a directly
    // observed local UB failure.
    ubAdmission_->SetSelfWorker(localAddress_);
    ubHealthCallbackState_ = std::make_shared<UbHealthCallbackState>(this);
}

WorkerOCServiceImpl::~WorkerOCServiceImpl()
{
    if (ubHealthCallbackState_ != nullptr) {
        ubHealthCallbackState_->Detach();
    }
    remoteUbPortHealthQueryPool_.reset();
    ubAdmission_->SetRemotePortHealthVerificationTrigger({});
    if (getProc_ != nullptr) {
        getProc_->SetRemoteUbHealthSummaryObserver({});
    }
    LOG(INFO) << "WorkerOCServiceImpl exit";
    selfPortHealth_->Stop();
    StopTopologyHealthCoordinator();
    metadataRpcObserverAlive_->store(false, std::memory_order_release);
    // Ensure that initOk_.set_value() is called to avoid suspension when MasterLocalWorkerOCApi inits.
    if (!setValue_) {
        initOk_.set_value(Status(K_RUNTIME_ERROR, "WorkerOCServiceImpl init fail"));
        setValue_ = true;
    }
    clearDataFlow_.reset();
    NodeRestartEvent::GetInstance().RemoveSubscriber(WORKER_OC_SERVICE_IMPL);
    EraseFailedNodeApiEvent::GetInstance().RemoveSubscriber(WORKER_OC_SERVICE_IMPL);
    StartNodeCheckEvent::GetInstance().RemoveSubscriber(WORKER_OC_SERVICE_IMPL);
    AsyncResourceReleaser::Instance().Shutdown();
    NodeSelector::Instance().Shutdown();
    exitFlag_->store(true);
    {
        // Avoid read data while modifying the vector.
        std::lock_guard<std::mutex> lock(circularQueueMutex_);
        for (const auto &decreaseRPCQ : circularQueueManager_) {
            // Some test use WorkerOCServiceImpl without init.
            if (decreaseRPCQ != nullptr) {
                decreaseRPCQ->WakeUpQueueProcessAndFinish();
            }
        }
    }
    gcThreadPool_ = nullptr;
    decThreadPool_ = nullptr;
    for (auto &s : TenantAuthManager::Instance()->clientTokenTimer_) {
        TimerQueue::GetInstance()->Cancel(s.second);
    }
}

Status WorkerOCServiceImpl::InitL2Cache()
{
    supportL2Storage_ = GetCurrentStorageType();
    if (persistenceApi_) {
        // only cloud storage need clear old object version
        oldVerDelAsyncPool_ = std::make_shared<ThreadPool>(OLD_VERSION_DEL_THREAD_MIN_NUM,
                                                           OLD_VERSION_DEL_THREAD_MAX_NUM, "DelOldVesrion");
        oldVerDelAsyncPool_->SetWarnLevel(ThreadPool::WarnLevel::LOW);
        asyncPersistenceDelManager_ =
            std::make_shared<AsyncPersistenceDelManager>(oldVerDelAsyncPool_, persistenceApi_);
    }
    if (IsSupportL2Storage(supportL2Storage_)) {
        RETURN_IF_NOT_OK(asyncSendManager_->Init());
    }
    return Status::OK();
}

void WorkerOCServiceImpl::ObserveMetadataRpc(const HostPort &target, const std::string &initiatedMemberId,
                                             const Status &status)
{
    ObserveMetadataRpcOnTopology(topologyEngine_, target, initiatedMemberId, status);
}

void WorkerOCServiceImpl::InitServiceImpl()
{
    WorkerOcServiceCrudParam param{
        .workerMasterApiManager = workerMasterApiManager_,
        .workerRequestManager = workerRequestManager_,
        .memoryRefTable = memoryRefTable_,
        .objectTable = objectTable_,
        .evictionManager = evictionManager_,
        .workerDevOcManager = workerDevOcManager_,
        .asyncPersistenceDelManager = asyncPersistenceDelManager_,
        .asyncSendManager = asyncSendManager_,
        .kvEventPublisher = kvEventPublisher_,
        .metadataSize = metadataSize_,
        .persistenceApi = persistenceApi_,
        .metadataRouteResolver = &metadataRoute_,
        .endpointPolicy = &endpointPolicy_,
        .exitRequested = exitRequested_,
        .ubAdmission = ubAdmission_.get(),
        .metadataRpcObserver = BuildMetadataRpcObserver(topologyEngine_, exitRequested_, metadataRpcObserverAlive_),
        .metadataRpcMemberIdResolver =
            BuildMetadataRpcMemberIdResolver(topologyEngine_, exitRequested_, metadataRpcObserverAlive_),
        .allowDirectoryLag = false,
        .metadataRpcFailureReported = BuildMetadataRpcFailureReported(topologyEngine_),
    };
    createProc_ = std::make_shared<WorkerOcServiceCreateImpl>(param, requestAuthenticator_, localAddress_);

    publishProc_ =
        std::make_shared<WorkerOcServicePublishImpl>(param, memCpyThreadPool_, requestAuthenticator_, localAddress_);

    appendProc_ = std::make_unique<WorkerOcServiceAppendImpl>(param, localAddress_);
    createProc_->SetAppendService(*appendProc_);
    publishProc_->SetAppendService(*appendProc_);

    multiPublishProc_ = std::make_shared<WorkerOcServiceMultiPublishImpl>(param, memCpyThreadPool_, threadPool_,
                                                                          requestAuthenticator_, localAddress_);

    migrateRateController_ =
        std::make_shared<MigrateDataRateController>(FLAGS_data_migrate_rate_limit_mb * 1024ul * 1024ul);
    getProc_ = std::make_shared<WorkerOcServiceGetImpl>(param, memCpyThreadPool_, threadPool_, requestAuthenticator_,
                                                        localAddress_, migrateRateController_, ubAdmission_);
    getProc_->SetAppendService(*appendProc_);
    ConfigurePeerUbHealthCallbacks();
    queryAndGetProc_ = std::make_shared<WorkerQueryAndGetImpl>(getProc_, memoryRefTable_, localAddress_, ubAdmission_);
    if (auto provider = std::atomic_load(&selfUbHealthSummaryProvider_)) {
        getProc_->SetUbHealthSummaryProvider(*provider);
        queryAndGetProc_->SetUbHealthSummaryProvider(*provider);
    }

    deleteProc_ = std::make_shared<WorkerOcServiceDeleteImpl>(param, requestAuthenticator_, localAddress_, getProc_);

    gRefProc_ = std::make_shared<WorkerOcServiceGlobalReferenceImpl>(param, globalRefTable_, requestAuthenticator_,
                                                                     localAddress_);

    gMigrateProc_ = std::make_shared<WorkerOcServiceMigrateImpl>(
        param, memCpyThreadPool_, GetLocalAddr().ToString(), migrateRateController_, appendProc_.get());

    expireProc_ = std::make_shared<WorkerOcServiceExpireImpl>(param, requestAuthenticator_);
    initOk_.set_value(Status::OK());
    setValue_ = true;
}

void WorkerOCServiceImpl::ConfigurePeerUbHealthCallbacks()
{
    auto callbackState = ubHealthCallbackState_;
    ubAdmission_->SetRemotePortHealthVerificationTrigger(
        [callbackState](const HostPort &peer) { callbackState->RequestVerification(peer); });
    getProc_->SetRemoteUbHealthSummaryObserver(
        [callbackState](const UbHealthSummary &summary) { callbackState->ObserveSummary(summary); });
}

Status WorkerOCServiceImpl::ResolveMigrationPeerUrma(const HostPort &peer, bool &useUrma)
{
    RETURN_RUNTIME_ERROR_IF_NULL(getProc_);
    return getProc_->ResolvePeerUrma(peer, useUrma);
}

void WorkerOCServiceImpl::ObserveInboundPeerTransport(
    const HostPort &peer, const std::shared_ptr<const cluster::TopologySnapshot> &topology, TransportMode mode)
{
    if (getProc_ != nullptr) {
        getProc_->ObserveInboundPeerTransport(peer, topology, mode);
    }
}

void WorkerOCServiceImpl::RetirePeerTransport(const HostPort &peer, const std::string &memberId)
{
    if (getProc_ != nullptr) {
        getProc_->RetirePeerTransport(peer, memberId);
    }
}

void WorkerOCServiceImpl::ConfigureDataMigrator(DataMigrator &migrator)
{
    migrator.SetUbAdmission(ubAdmission_.get());
    migrator.SetPeerUrmaResolver([getProc = getProc_](const HostPort &peer, bool &useUrma) {
        return getProc->ResolvePeerUrma(peer, useUrma);
    });
    auto callbackState = ubHealthCallbackState_;
    migrator.SetUbHealthSummaryObserver(
        [callbackState](const UbHealthSummary &summary) { callbackState->ObserveSummary(summary); });
}

Status WorkerOCServiceImpl::Init()
{
    InitMetaSize();
    SetUnhealthy();
    RETURN_IF_NOT_OK(StartTopologyHealthCoordinator());
    auto workerMasterApi = workerMasterApiManager_->GetWorkerMasterApi(localMasterAddress_);
    CHECK_FAIL_RETURN_STATUS(workerMasterApi != nullptr, K_RUNTIME_ERROR, "get worker master api failed, Init failed");
    RETURN_IF_NOT_OK(InitThreadResources());
    RETURN_IF_NOT_OK(evictionManager_->Init(globalRefTable_));
    RETURN_IF_NOT_OK(InitL2Cache());
    WorkerRequestManager::SetDeleteObjectsFunc([this](const std::string &objectKey, uint64_t version) -> Status {
        return DeleteObject(objectKey, version, DeleteEligibility::DEFERRED_GET_CLEANUP);
    });
    workerDevOcManager_ = std::make_shared<WorkerDeviceOcManager>(this);
    lastReconTime_ = GetSteadyClockTimeStampMs();  // Record current timestamp in case we need reconciliation.
    if (WorkerOcServiceCrudCommonApi::ShmEnable()) {
        RETURN_IF_NOT_OK(StartDecreaseReferenceProcess());
    }
    auto kvEventConfig = BuildKvEventConfigFromJsonString(FLAGS_kv_events_config);
    if (kvEventConfig.enabled) {
        kvEventPublisher_ = std::make_shared<KvEventPublisher>(std::move(kvEventConfig));
        if (!kvEventPublisher_->Enabled()) {
            kvEventPublisher_.reset();
        }
    }
    evictionManager_->SetKvEventPublisher(kvEventPublisher_);
    RETURN_IF_NOT_OK(InitRecoveryServices());
    return Status::OK();
}

Status WorkerOCServiceImpl::InitThreadResources()
{
    RETURN_IF_EXCEPTION_OCCURS(threadPool_ = std::make_shared<ThreadPool>(FLAGS_oc_thread_num, 0, "OcGetThread"));
    RETURN_IF_EXCEPTION_OCCURS(memCpyThreadPool_ = std::make_shared<ThreadPool>(MEMCOPY_THREAD_NUM));
    datasystem::Parallel::InitParallelThreadPool(PARALLEL_THREAD_NUM, FLAGS_oc_thread_num);
    constexpr uint32_t gcThrdNum = 4;
    RETURN_IF_EXCEPTION_OCCURS(gcThreadPool_ = std::make_unique<ThreadPool>(gcThrdNum, 0, "OcCleanClient"));

#ifndef BUILD_HETERO
    // Worker's thread to handler the requests coming up from hetero client.
    constexpr uint32_t devRpcMangerNum = 1;
    // Worker threads that send hetero request to master, and do not take up devRpcManger thread.
    constexpr uint32_t devThrdNum = 1;
#else
    constexpr uint32_t devRpcMangerNum = 16;
    constexpr uint32_t devThrdNum = 1;
#endif

    RETURN_IF_EXCEPTION_OCCURS(asyncRpcManager_ = std::make_shared<AsyncRpcRequestManager>(devThrdNum));
    RETURN_IF_EXCEPTION_OCCURS(devThreadPool_ = std::make_unique<ThreadPool>(devRpcMangerNum, 0, "devThread"));
    uint32_t decThreadMinNum = 1;
    uint32_t decThreadMaxNum = FLAGS_max_client_num / SHM_QUEUE_SLOT_NUM + 1;  // Keeping in sync with lockId
    RETURN_IF_EXCEPTION_OCCURS(decThreadPool_ =
                                   std::make_unique<ThreadPool>(decThreadMinNum, decThreadMaxNum, "OcDecRef"));
    return Status::OK();
}

Status WorkerOCServiceImpl::InitRecoveryServices()
{
    MetaDataRecoveryManager::ClusterAccess clusterAccess;
    clusterAccess.checkConnection = [this](const HostPort &addr) {
        return endpointPolicy_.CheckEndpoint(addr, false);
    };
    metadataRecoveryManager_ =
        std::make_unique<MetaDataRecoveryManager>(localAddress_, objectTable_, std::move(clusterAccess),
                                                  workerMasterApiManager_, metadataRoute_, metadataSize_,
                                                  evictionManager_, memCpyThreadPool_);
    std::weak_ptr<WorkerOcEvictionManager> weakEvictionManager = evictionManager_;
    AsyncResourceReleaser::PostReleaseCleanup postReleaseCleanup = [weakEvictionManager](
                                                                        const ImmutableString &objectKey) {
        auto manager = weakEvictionManager.lock();
        if (manager != nullptr) {
            manager->Erase(objectKey);
        }
    };
    AsyncResourceReleaser::Instance().Init(objectTable_, std::move(postReleaseCleanup));
    InitServiceImpl();
    NodeSelector::Instance().Init(localAddress_.ToString(), membership_, exitRequested_, workerMasterApiManager_);
    getProc_->Init();
    clearDataFlow_ = std::make_unique<WorkerOcServiceClearDataFlow>(
        objectTable_, globalRefTable_, workerMasterApiManager_, gRefProc_, deleteProc_, metadataRoute_, endpointPolicy_,
        localAddress_.ToString());
    NodeRestartEvent::GetInstance().AddSubscriber(
        WORKER_OC_SERVICE_IMPL, [this](const std::map<std::string, int64_t> &restartFacts, bool sync) {
            return HandleNodeRestartEvent(restartFacts, sync);
        });
    EraseFailedNodeApiEvent::GetInstance().AddSubscriber(WORKER_OC_SERVICE_IMPL,
                                                         [this](HostPort &node) { EraseFailedWorkerMasterApi(node); });
    StartNodeCheckEvent::GetInstance().AddSubscriber(WORKER_OC_SERVICE_IMPL, [this] { return GiveUpReconciliation(); });
    return Status::OK();
}

Status WorkerOCServiceImpl::HealthCheck(const HealthCheckRequestPb &req, HealthCheckReplyPb &resp)
{
    INJECT_POINT("worker.HealthCheck.begin");
    BthreadReadGuard noRecon;
    auto rc = ValidateWorkerState(noRecon, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime());
    if (rc.IsError()) {
        LOG(WARNING) << rc;
        return rc;
    }
    if (not req.client_id().empty()) {
        std::string tenantId;
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(worker::Authenticate(requestAuthenticator_, req, tenantId),
                                         "Authenticate failed.");
    }
    (void)resp;
    const bool exitRequested = exitRequested_ != nullptr && exitRequested_->load(std::memory_order_acquire);
    if (exitRequested || shutdownRequested_.load(std::memory_order_acquire)) {
        constexpr int logInterval = 60;
        LOG_EVERY_T(INFO, logInterval) << "[HealthCheck] Worker is exiting now";
        RETURN_STATUS(StatusCode::K_SCALE_DOWN, "Worker is exiting now");
    }
    return Status::OK();
}

Status WorkerOCServiceImpl::AcquireClientWriteAdmission()
{
    uint64_t current = clientWriteAdmission_.load(std::memory_order_acquire);
    while ((current & CLIENT_WRITE_ADMISSION_CLOSED) == 0) {
        if (clientWriteAdmission_.compare_exchange_weak(current, current + 1, std::memory_order_acq_rel,
                                                        std::memory_order_acquire)) {
            return Status::OK();
        }
    }
    RETURN_STATUS(StatusCode::K_SCALE_DOWN, "Worker is exiting now");
}

void WorkerOCServiceImpl::ReleaseClientWriteAdmission()
{
    const auto previous = clientWriteAdmission_.fetch_sub(1, std::memory_order_acq_rel);
    if (previous == (CLIENT_WRITE_ADMISSION_CLOSED | 1)) {
        std::lock_guard<std::mutex> lock(clientWriteDrainMutex_);
        clientWriteDrainCv_.notify_all();
    }
}

template <typename Request, typename Response>
Status WorkerOCServiceImpl::AdmitSingleWrite(const Request &req, Response &resp, std::optional<Raii> &admission)
{
    auto rc = AcquireClientWriteAdmission();
    if (rc.IsOk()) {
        admission.emplace([this] { ReleaseClientWriteAdmission(); });
        return Status::OK();
    }
    if (rc.GetCode() != K_SCALE_DOWN || !req.is_routed()) {
        return rc;
    }
    // Routed Append checks the key or an existing reservation after authentication.
    RETURN_OK_IF_TRUE(req.is_append());
    if (!membership_.SupportsWriteRedirect()) {
        return rc;
    }
    std::string tenantId;
    RETURN_IF_NOT_OK(worker::AuthenticateRequest(requestAuthenticator_, req, req.tenant_id(), tenantId));
    FillWorkerRedirect(req.object_key(), *resp.mutable_worker_redirect());
    return Status::OK();
}

void WorkerOCServiceImpl::CloseClientWriteAdmission()
{
    appendProc_->BeginScaleIn(membership_);
    clientWriteAdmission_.fetch_or(CLIENT_WRITE_ADMISSION_CLOSED, std::memory_order_acq_rel);
}

bool WorkerOCServiceImpl::IsClientWriteAdmissionDrained() const
{
    return clientWriteAdmission_.load(std::memory_order_acquire) == CLIENT_WRITE_ADMISSION_CLOSED;
}

uint64_t WorkerOCServiceImpl::GetAdmittedClientWriteCount() const
{
    return clientWriteAdmission_.load(std::memory_order_acquire) & CLIENT_WRITE_ADMISSION_COUNT_MASK;
}

Status WorkerOCServiceImpl::WaitClientWritesDrained(std::chrono::steady_clock::time_point deadline,
                                                    const cluster::CancellationToken &cancellation)
{
    CloseClientWriteAdmission();
    auto admittedWrites = GetAdmittedClientWriteCount();
    if (admittedWrites > 0) {
        LOG(INFO) << "[Graceful exit] Waiting for " << admittedWrites
                  << " admitted client write request(s) to finish.";
    }
    std::unique_lock<std::mutex> lock(clientWriteDrainMutex_);
    while ((admittedWrites = GetAdmittedClientWriteCount()) > 0) {
        if (cancellation.IsCancelled()) {
            LOG(WARNING) << "[Graceful exit] Client write drain cancelled with " << admittedWrites
                         << " request(s) still running; admission remains closed.";
            RETURN_STATUS(K_NOT_READY, "topology ScaleIn client write drain cancelled");
        }
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline) {
            LOG(ERROR) << "[Graceful exit] Timed out with " << admittedWrites
                       << " client write request(s) still running; admission remains closed.";
            RETURN_STATUS(K_RPC_DEADLINE_EXCEEDED, "Timed out waiting for admitted client writes to finish");
        }
        const auto wake = std::min(deadline, now + CLIENT_WRITE_DRAIN_POLL_INTERVAL);
        (void)clientWriteDrainCv_.wait_until(lock, wake, [this, &cancellation] {
            return GetAdmittedClientWriteCount() == 0 || cancellation.IsCancelled();
        });
    }
    return Status::OK();
}

void WorkerOCServiceImpl::FillWorkerRedirect(const std::string &selectionKey, WorkerRedirectPb &redirect) const
{
    constexpr size_t REDIRECT_CANDIDATE_LIMIT = 3;
    redirect.set_request_not_executed(true);
    for (auto &address :
         membership_.GetWriteCandidates(localAddress_.ToString(), selectionKey, REDIRECT_CANDIDATE_LIMIT)) {
        redirect.add_candidate_addresses(std::move(address));
    }
}

Status WorkerOCServiceImpl::IncNestedRef(const std::vector<std::string> &nestedObjectKeys)
{
    return gRefProc_->IncNestedRef(nestedObjectKeys);
}

Status WorkerOCServiceImpl::DecNestedRef(const std::vector<std::string> &nestedObjectKeys)
{
    std::vector<std::string> unAliveIds;
    gRefProc_->DecNestedRef(nestedObjectKeys, unAliveIds);

    LOG(INFO) << FormatString("Delete unalive objects %s", VectorToString(unAliveIds));
    for (const auto &objectKey : unAliveIds) {
        Status rc = DeleteObject(objectKey);  // Delete the object if it exists locally
        if (rc.IsError()) {
            LOG(ERROR) << FormatString("[ObjectKey %s] DeleteObject failed, error: %s.", objectKey, rc.ToString());
        }
    }
    return Status::OK();
}

size_t WorkerOCServiceImpl::GetTotalObjectSize() const
{
    memory::ShmMemStat stat;
    memory::Allocator::Instance()->GetMemStat(stat);
    return stat.objectMemoryUsage;
}

std::string WorkerOCServiceImpl::GetHitInfo() const
{
    return getProc_->GetHitInfo();
}

Status WorkerOCServiceImpl::Publish(const PublishReqPb &req, PublishRspPb &resp, std::vector<RpcMessage> payloads)
{
    ScopedRequestContext ctx;
    Raii attachHealth([this, &resp] { AttachPublishedSelfUbHealth(*this, resp); });
    METRIC_TIMER(metrics::KvMetricId::WORKER_PROCESS_PUBLISH_LATENCY);
    uint64_t payloadBytes = PayloadBytes(payloads);
    int64_t remainingUs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        remainingUs > 0, K_RPC_DEADLINE_EXCEEDED,
        FormatString("RPC deadline exceeded before Publish dispatch, remaining %ld us.", remainingUs));
    std::optional<Raii> admission;
    RETURN_IF_NOT_OK(AdmitSingleWrite(req, resp, admission));
    RETURN_OK_IF_TRUE(resp.has_worker_redirect());
    BthreadReadGuard noRecon;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        ValidateWorkerStateForRequest(noRecon, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime()),
        "validate worker state failed");
    Status rc = publishProc_->Publish(req, resp, payloads);
    if (rc.IsOk() && !resp.has_worker_redirect()) {
        auto clientId = ClientKey::Intern(req.client_id());
        const bool clientShmEnabled = WorkerOcServiceCrudCommonApi::ClientShmEnabled(clientId);
        if (!req.shm_id().empty()) {
            if (WorkerOcServiceCrudCommonApi::ShmEnable() && clientShmEnabled) {
                METRIC_ADD(metrics::KvMetricId::WORKER_FROM_CLIENT_PUBLISH_SHM_TOTAL_BYTES,
                           static_cast<uint64_t>(req.data_size()));
            } else {
                METRIC_ADD(metrics::KvMetricId::WORKER_FROM_CLIENT_PUBLISH_URMA_TOTAL_BYTES,
                           static_cast<uint64_t>(req.data_size()));
            }
        } else if (payloadBytes > 0) {
            if (clientShmEnabled) {
                METRIC_ADD(metrics::KvMetricId::WORKER_FROM_CLIENT_PUBLISH_LOCAL_TOTAL_BYTES, payloadBytes);
            } else {
                METRIC_ADD(metrics::KvMetricId::WORKER_FROM_CLIENT_PUBLISH_TCP_TOTAL_BYTES, payloadBytes);
            }
        }
    }
    return rc;
}

Status WorkerOCServiceImpl::MultiPublish(const MultiPublishReqPb &req, MultiPublishRspPb &resp,
                                         std::vector<RpcMessage> payloads)
{
    ScopedRequestContext ctx;
    Raii attachHealth([this, &resp] { AttachPublishedSelfUbHealth(*this, resp); });
    METRIC_TIMER(metrics::KvMetricId::WORKER_PROCESS_PUBLISH_LATENCY);
    uint64_t payloadBytes = PayloadBytes(payloads);
    RETURN_IF_NOT_OK(AcquireClientWriteAdmission());
    Raii releaseAdmission([this] { ReleaseClientWriteAdmission(); });
    BthreadReadGuard noRecon;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        ValidateWorkerStateForRequest(noRecon, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime()),
        "validate worker state failed");
    auto clientId = ClientKey::Intern(req.client_id());
    RETURN_IF_NOT_OK(multiPublishProc_->MultiPublish(req, resp, payloads, clientId));
    // HiXL counts completed DMA bytes at the engine. Shared-memory IDs here carry no URMA/TCP payload.
    RETURN_OK_IF_TRUE(req.hixl_write_complete());
    const bool clientShmEnabled = WorkerOcServiceCrudCommonApi::ClientShmEnabled(clientId);
    RecordMultiPublishTransportMetrics(req, payloadBytes, clientShmEnabled);
    if (req.auto_release_memory_ref()) {
        std::set<std::string> failedSet{ resp.failed_object_keys().begin(), resp.failed_object_keys().end() };
        std::vector<ShmKey> shmIds;
        shmIds.reserve(req.object_info_size());
        for (auto &info : req.object_info()) {
            if (failedSet.find(info.object_key()) != failedSet.end()) {
                continue;
            }
            shmIds.emplace_back(ShmKey::Intern(info.shm_id()));
        }
        VLOG(1) << "auto release ref " << VectorToString(shmIds);
        return DecreaseMemoryRef(clientId, shmIds);
    }
    return Status::OK();
}

Status WorkerOCServiceImpl::GetPrimaryReplicaAddr(const std::string &srcAddr, HostPort &destAddr)
{
    return destAddr.ParseString(srcAddr);
}

void WorkerOCServiceImpl::RegisterAsyncTasksDoneChecker(AsyncTasksDoneChecker checker)
{
    asyncTasksDoneChecker_ = std::move(checker);
}

void WorkerOCServiceImpl::RegisterLocalMetadataCleanupForRejoin(std::function<Status()> cleanup)
{
    localMetadataCleanupForRejoin_ = std::move(cleanup);
}

Status WorkerOCServiceImpl::SelectTopologyScaleInObjects(std::vector<std::string> &copies,
                                                         std::vector<std::string> &primaries,
                                                         std::vector<std::string> &appends) const
{
    size_t skippedEmptyObjects = 0;
    for (const auto &entryPair : *objectTable_) {
        const auto &entry = entryPair.second;
        RETURN_IF_NOT_OK_APPEND_MSG(entry->TryRLock(true), "member-wide object selection needs retry");
        Raii unlock([&entry]() { entry->RUnlock(); });
        if (entry->Get() == nullptr) {
            ++skippedEmptyObjects;
            continue;
        }
        if ((*entry)->IsAppend()) {
            appends.emplace_back(entryPair.first);
            continue;
        }
        auto &destination = (*entry)->stateInfo.IsPrimaryCopy() ? primaries : copies;
        destination.emplace_back(entryPair.first);
    }
    LOG_IF(WARNING, skippedEmptyObjects > 0)
        << "CLUSTER_SCALE_IN action=skip_empty_local_objects count=" << skippedEmptyObjects;
    return Status::OK();
}

Status WorkerOCServiceImpl::PrepareTopologyScaleInData(const std::vector<std::string> &copies,
                                                       const std::vector<std::string> &primaries,
                                                       std::vector<std::string> &migrateIds,
                                                       std::vector<std::string> &waitIds,
                                                       std::vector<std::string> &l2Ids,
                                                       const std::string &businessOperationId,
                                                       std::chrono::steady_clock::time_point deadline,
                                                       const cluster::CancellationToken &cancellation)
{
    std::vector<std::string> copyFailures;
    GroupAndRemoveMeta(copies, master::RemoveMetaReqPb::NORMAL, copyFailures, migrateIds, waitIds, l2Ids,
                       businessOperationId);
    std::vector<std::string> primaryFailures;
    std::unordered_map<std::string, uint64_t> versions;
    RETURN_IF_NOT_OK(CollectScaleInObjectVersions(primaries, versions, deadline, cancellation));
    getProc_->GroupAndRemoveMeta(primaries, master::RemoveMetaReqPb::GIVEUP_PRIMARY, localAddress_.ToString(),
                                 versions, primaryFailures, migrateIds, waitIds, l2Ids, businessOperationId);

    const int intervalMs = 500;
    int retryTime = 0;
    while (true) {
        CHECK_FAIL_RETURN_STATUS(!cancellation.IsCancelled(), K_NOT_READY, "topology ScaleIn cancelled");
        CHECK_FAIL_RETURN_STATUS(std::chrono::steady_clock::now() < deadline, K_RPC_DEADLINE_EXCEEDED,
                                 "topology ScaleIn deadline exceeded");
        if (!primaryFailures.empty()) {
            LOG(WARNING) << "CLUSTER_SCALE_IN action=give_up_primary_fallback"
                         << " operation_prefix=" << businessOperationId.substr(0, 12)
                         << " retry_count=" << retryTime
                         << " fallback_count=" << primaryFailures.size()
                         << " policy=immediate_data_migration";
            migrateIds.insert(migrateIds.end(), primaryFailures.begin(), primaryFailures.end());
            primaryFailures.clear();
        }
        if (copyFailures.empty()) {
            break;
        }
        std::vector<std::string> retryCopies = std::move(copyFailures);
        copyFailures.clear();
        if (!retryCopies.empty()) {
            GroupAndRemoveMeta(retryCopies, master::RemoveMetaReqPb::NORMAL, copyFailures, migrateIds, waitIds, l2Ids,
                               businessOperationId);
        }
        const auto retryDeadline = std::min(
            deadline, std::chrono::steady_clock::now() + std::chrono::milliseconds(intervalMs));
        CHECK_FAIL_RETURN_STATUS(!cancellation.WaitUntil(retryDeadline), K_NOT_READY, "topology ScaleIn cancelled");
        retryTime++;
    }
    return Status::OK();
}

Status WorkerOCServiceImpl::DrainTopologyScaleInData(const cluster::TopologyPhaseAction &action,
                                                     const std::string &businessOperationId,
                                                     std::chrono::steady_clock::time_point deadline,
                                                     const cluster::CancellationToken &cancellation)
{
    CHECK_FAIL_RETURN_STATUS(!action.taskId.empty(), K_INVALID, "ScaleIn callback lacks task id");
    CHECK_FAIL_RETURN_STATUS(!businessOperationId.empty(), K_INVALID, "empty topology business operation id");
    CHECK_FAIL_RETURN_STATUS(!cancellation.IsCancelled(), K_NOT_READY, "topology ScaleIn cancelled");
    CHECK_FAIL_RETURN_STATUS(!scaleInMigrationStopRequested_.load(std::memory_order_acquire), K_RPC_DEADLINE_EXCEEDED,
                             "Worker graceful exit timed out before ScaleIn migration");
    CHECK_FAIL_RETURN_STATUS(std::chrono::steady_clock::now() < deadline, K_RPC_DEADLINE_EXCEEDED,
                             "topology ScaleIn deadline exceeded");
    RETURN_IF_NOT_OK(WaitClientWritesDrained(deadline, cancellation));
    if (asyncTasksDoneChecker_ != nullptr) {
        RETURN_IF_NOT_OK(asyncTasksDoneChecker_(action.taskId, deadline, cancellation));
    }
    topologyScaleInDataDrainStarted_.store(true, std::memory_order_release);
    RETURN_IF_NOT_OK(CloseIncomingMigrationAdmissionAndWait(deadline));
    INJECT_POINT_NO_RETURN("WorkerOCServiceImpl.DrainTopologyScaleInData.beforeSnapshot");
    std::vector<std::string> copies;
    std::vector<std::string> primaries;
    std::vector<std::string> migrateIds;
    std::vector<std::string> waitIds;
    std::vector<std::string> l2Ids;
    std::vector<std::string> appends;
    RETURN_IF_NOT_OK(SelectTopologyScaleInObjects(copies, primaries, appends));
    RETURN_IF_NOT_OK(PrepareTopologyScaleInData(copies, primaries, migrateIds, waitIds, l2Ids, businessOperationId,
                                                deadline, cancellation));

    LOG(INFO) << "CLUSTER_SCALE_IN prepare data, source=" << localAddress_.ToString()
              << " task_id=" << action.taskId << " operation_id=" << businessOperationId
              << " copy_count=" << copies.size() << " primary_count=" << primaries.size()
              << " migrate_count=" << migrateIds.size() << " wait_clear_count=" << waitIds.size()
              << " l2_count=" << l2Ids.size();
    RETURN_IF_NOT_OK(MigrateData(migrateIds, action.taskId, deadline, cancellation));
    RETURN_IF_NOT_OK(CompleteScaleInPrimaryHandoff(migrateIds, waitIds, l2Ids, businessOperationId, deadline,
                                                   cancellation));
    {
        std::lock_guard<SharedMutex> lock(clearIdsMutex_);
        voluntaryScaleDownClearIds_ = std::move(waitIds);
    }
    RETURN_IF_NOT_OK(MigrateData(l2Ids, action.taskId, deadline, cancellation));
    RETURN_IF_NOT_OK(MigrateAppendData(appends, action.taskId, deadline, cancellation));
    CHECK_FAIL_RETURN_STATUS(!cancellation.IsCancelled(), K_NOT_READY, "topology ScaleIn cancelled");
    return Status::OK();
}

Status WorkerOCServiceImpl::MigrateAppendData(const std::vector<std::string> &keys, const std::string &taskId,
                                              std::chrono::steady_clock::time_point deadline,
                                              const cluster::CancellationToken &cancellation)
{
    RETURN_OK_IF_TRUE(keys.empty());
    RETURN_IF_NOT_OK(appendProc_->WaitForMigrationGrace(deadline, cancellation));

    DataMigrator migrator(MigrateType::SCALE_DOWN, metadataRoute_, membership_, endpointPolicy_,
                          exitRequested_, localAddress_, objectTable_, taskId,
                          DataMigrator::UNLIMITED_RETRY_COUNT, deadline, &cancellation);
    ConfigureDataMigrator(migrator);
    migrator.SetScaleInStopSignal(&scaleInMigrationStopRequested_);
    migrator.SetAppendHandoff([this, deadline, &cancellation](const std::vector<std::string> &batch,
                                                              WorkerRemoteWorkerOCApi &api, bool useUb,
                                                              NotifyRemoteGetRspPb &rsp) {
        return appendProc_->Migrate(batch, api, useUb, rsp, deadline, cancellation);
    });
    migrator.Init();
    return migrator.Migrate(keys, {});
}

Status WorkerOCServiceImpl::CollectScaleInObjectVersions(
    const std::vector<std::string> &objectKeys, std::unordered_map<std::string, uint64_t> &versions,
    std::chrono::steady_clock::time_point deadline, const cluster::CancellationToken &cancellation)
{
    versions.reserve(objectKeys.size());
    for (const auto &key : objectKeys) {
        CHECK_FAIL_RETURN_STATUS(!cancellation.IsCancelled(), K_NOT_READY, "ScaleIn primary handoff cancelled");
        CHECK_FAIL_RETURN_STATUS(std::chrono::steady_clock::now() < deadline, K_RPC_DEADLINE_EXCEEDED,
                                 "ScaleIn primary handoff deadline exceeded");
        std::shared_ptr<SafeObjType> entry;
        if (objectTable_->Get(key, entry).IsError() || entry == nullptr || entry->TryRLock(true).IsError()) {
            RETURN_STATUS(K_TRY_AGAIN, "ScaleIn primary handoff needs a local object snapshot retry");
        }
        Raii unlock([&entry] { entry->RUnlock(); });
        if (entry->Get() == nullptr) {
            RETURN_STATUS(K_TRY_AGAIN, "ScaleIn primary handoff needs a local object snapshot retry");
        }
        versions.emplace(key, (*entry)->GetCreateTime());
    }
    return Status::OK();
}

Status WorkerOCServiceImpl::CompleteScaleInPrimaryHandoff(
    const std::vector<std::string> &objectKeys, std::vector<std::string> &waitIds, std::vector<std::string> &l2Ids,
    const std::string &operationId, std::chrono::steady_clock::time_point deadline,
    const cluster::CancellationToken &cancellation)
{
    std::unordered_map<std::string, uint64_t> versions;
    RETURN_IF_NOT_OK(CollectScaleInObjectVersions(objectKeys, versions, deadline, cancellation));
    std::vector<std::string> failed;
    std::vector<std::string> needMigrate;
    getProc_->GroupAndRemoveMeta(objectKeys, master::RemoveMetaReqPb::GIVEUP_PRIMARY, localAddress_.ToString(),
                                 versions, failed, needMigrate, waitIds, l2Ids, operationId);
    CHECK_FAIL_RETURN_STATUS(needMigrate.empty(), K_TRY_AGAIN,
                             FormatString("ScaleIn primary handoff needs data migration retry, need_migrate_count=%zu",
                                          needMigrate.size()));
    CHECK_FAIL_RETURN_STATUS(failed.empty(), K_TRY_AGAIN,
                             FormatString("ScaleIn primary handoff needs retry, failed_handoff_count=%zu",
                                          failed.size()));
    CHECK_FAIL_RETURN_STATUS(!cancellation.IsCancelled(), K_NOT_READY, "ScaleIn primary handoff cancelled");
    CHECK_FAIL_RETURN_STATUS(std::chrono::steady_clock::now() < deadline, K_RPC_DEADLINE_EXCEEDED,
                             "ScaleIn primary handoff deadline exceeded");
    return Status::OK();
}

Status WorkerOCServiceImpl::GetOrCreateTopologyScaleInCleanupState(
    const cluster::IKeyFilter &filter, const std::string &businessOperationId,
    std::shared_ptr<PreparedScaleInCleanupState> &state)
{
    {
        std::lock_guard<std::mutex> lock(topologyScaleInCleanupMutex_);
        const auto iter = topologyScaleInCleanupByOperation_.find(businessOperationId);
        if (iter != topologyScaleInCleanupByOperation_.end()) {
            state = iter->second.lock();
            if (state != nullptr) {
                return Status::OK();
            }
        }
    }
    auto candidate = std::make_shared<PreparedScaleInCleanupState>();
    for (const auto &entry : *objectTable_) {
        if (filter.Contains(entry.first)) {
            candidate->objectIds.emplace_back(entry.first);
        }
    }
    std::lock_guard<std::mutex> lock(topologyScaleInCleanupMutex_);
    const auto existing = topologyScaleInCleanupByOperation_.find(businessOperationId);
    if (existing != topologyScaleInCleanupByOperation_.end()) {
        state = existing->second.lock();
        if (state != nullptr) {
            return Status::OK();
        }
    }
    for (auto iter = topologyScaleInCleanupByOperation_.begin(); iter != topologyScaleInCleanupByOperation_.end();) {
        iter = iter->second.expired() ? topologyScaleInCleanupByOperation_.erase(iter) : std::next(iter);
    }
    CHECK_FAIL_RETURN_STATUS(topologyScaleInCleanupByOperation_.size() < MAX_TOPOLOGY_SCALE_IN_CLEANUP_STATES,
                             K_TRY_AGAIN, "topology ScaleIn cleanup state capacity reached");
    state = std::move(candidate);
    topologyScaleInCleanupByOperation_.emplace(businessOperationId, state);
    return Status::OK();
}

Status WorkerOCServiceImpl::AuthorizeTopologyScaleInCleanup(
    const std::shared_ptr<PreparedScaleInCleanupState> &state)
{
    std::lock_guard<std::mutex> lock(topologyScaleInCleanupMutex_);
    state->authorized = true;
    return Status::OK();
}

Status WorkerOCServiceImpl::ApplyTopologyCleanupEffects(const std::vector<std::string> &objectIds,
                                                        const std::string &businessOperationId)
{
    std::vector<std::string> failures;
    std::vector<std::string> migrateIds;
    std::vector<std::string> waitIds;
    std::vector<std::string> l2Ids;
    GroupAndRemoveMeta(objectIds, master::RemoveMetaReqPb::NORMAL, failures, migrateIds, waitIds, l2Ids,
                       businessOperationId);
    CHECK_FAIL_RETURN_STATUS(failures.empty() && migrateIds.empty() && waitIds.empty() && l2Ids.empty(), K_TRY_AGAIN,
                             "task-scoped source cleanup is not ready");
    return Status::OK();
}

Status WorkerOCServiceImpl::ApplyTopologyScaleInCleanup(
    const std::string &businessOperationId, const std::shared_ptr<PreparedScaleInCleanupState> &state,
    std::chrono::steady_clock::time_point deadline, const cluster::CancellationToken &cancellation)
{
    CHECK_FAIL_RETURN_STATUS(!cancellation.IsCancelled(), K_NOT_READY, "topology cleanup cancelled");
    CHECK_FAIL_RETURN_STATUS(std::chrono::steady_clock::now() < deadline, K_RPC_DEADLINE_EXCEEDED,
                             "topology cleanup deadline exceeded");
    {
        std::lock_guard<std::mutex> lock(topologyScaleInCleanupMutex_);
        CHECK_FAIL_RETURN_STATUS(state->authorized, K_INVALID, "topology ScaleIn cleanup is not authorized");
        if (state->applied) {
            return Status::OK();
        }
    }
    const auto remainingUs =
        std::chrono::duration_cast<std::chrono::microseconds>(deadline - std::chrono::steady_clock::now()).count();
    ApiDeadlineGuard deadlineGuard(remainingUs, InUs{});
    RETURN_IF_NOT_OK(ApplyTopologyCleanupEffects(state->objectIds, businessOperationId));
    CHECK_FAIL_RETURN_STATUS(!cancellation.IsCancelled(), K_NOT_READY, "topology cleanup cancelled");
    CHECK_FAIL_RETURN_STATUS(std::chrono::steady_clock::now() < deadline, K_RPC_DEADLINE_EXCEEDED,
                             "topology cleanup deadline exceeded");
    std::lock_guard<std::mutex> lock(topologyScaleInCleanupMutex_);
    state->applied = true;
    topologyScaleInCleanupByOperation_.erase(businessOperationId);
    return Status::OK();
}

Status WorkerOCServiceImpl::PrepareTopologyScaleInCleanup(const cluster::TopologyPhaseAction &action,
                                                          const cluster::IKeyFilter &filter,
                                                          const std::string &businessOperationId,
                                                          std::chrono::steady_clock::time_point deadline,
                                                          const cluster::CancellationToken &cancellation,
                                                          std::function<Status()> &authorize,
                                                          cluster::TopologyCleanupEffect &apply)
{
    CHECK_FAIL_RETURN_STATUS(!action.taskId.empty(), K_INVALID, "ScaleIn cleanup lacks task id");
    CHECK_FAIL_RETURN_STATUS(!businessOperationId.empty(), K_INVALID, "empty topology cleanup operation id");
    CHECK_FAIL_RETURN_STATUS(!cancellation.IsCancelled(), K_NOT_READY, "topology cleanup cancelled");
    CHECK_FAIL_RETURN_STATUS(std::chrono::steady_clock::now() < deadline, K_RPC_DEADLINE_EXCEEDED,
                             "topology cleanup deadline exceeded");
    std::shared_ptr<PreparedScaleInCleanupState> state;
    RETURN_IF_NOT_OK(GetOrCreateTopologyScaleInCleanupState(filter, businessOperationId, state));
    CHECK_FAIL_RETURN_STATUS(!cancellation.IsCancelled(), K_NOT_READY, "topology cleanup cancelled");
    CHECK_FAIL_RETURN_STATUS(std::chrono::steady_clock::now() < deadline, K_RPC_DEADLINE_EXCEEDED,
                             "topology cleanup deadline exceeded");
    authorize = [this, state] {
        return AuthorizeTopologyScaleInCleanup(state);
    };
    apply = [this, businessOperationId, state](std::chrono::steady_clock::time_point applyDeadline,
                                               const cluster::CancellationToken &applyCancellation) {
        return ApplyTopologyScaleInCleanup(businessOperationId, state, applyDeadline, applyCancellation);
    };
    return Status::OK();
}

Status WorkerOCServiceImpl::SubmitTopologyFailureCleanup(
    const cluster::TopologyPhaseAction &action, const cluster::IKeyFilter &filter,
    const std::string &businessOperationId, std::chrono::steady_clock::time_point deadline,
    const cluster::CancellationToken &cancellation)
{
    CHECK_FAIL_RETURN_STATUS(clearDataFlow_ != nullptr, K_NOT_READY, "clear-data flow is not initialized");
    return clearDataFlow_->SubmitTopologyFailureCleanup(action, filter, businessOperationId, deadline, cancellation);
}

Status WorkerOCServiceImpl::CleanupLocalStateForRejoin(std::chrono::steady_clock::time_point deadline)
{
    LOG(INFO) << "Clean up local state for rejoining.";
    CHECK_FAIL_RETURN_STATUS(clearDataFlow_ != nullptr, K_NOT_READY, "clear-data flow is not initialized");
    RETURN_IF_NOT_OK(CloseIncomingMigrationAdmissionAndWait(deadline));
    CHECK_FAIL_RETURN_STATUS(std::chrono::steady_clock::now() < deadline, K_RPC_DEADLINE_EXCEEDED,
                             "rejoin cleanup deadline exceeded");
    BthreadWriteGuard ordinaryRpcDrain;
    ordinaryRpcDrain.Assign(&reconFlag_);
    while (!ordinaryRpcDrain.TryLockIfUnlocked()) {
        CHECK_FAIL_RETURN_STATUS(std::chrono::steady_clock::now() < deadline, K_RPC_DEADLINE_EXCEEDED,
                                 "rejoin cleanup waits for ordinary RPC drain timed out");
        (void)bthread_usleep(ORDINARY_RPC_DRAIN_POLL_INTERVAL_MS * MS_TO_US);
    }
    if (localMetadataCleanupForRejoin_ != nullptr) {
        RETURN_IF_NOT_OK(localMetadataCleanupForRejoin_());
        CHECK_FAIL_RETURN_STATUS(std::chrono::steady_clock::now() < deadline, K_RPC_DEADLINE_EXCEEDED,
                                 "rejoin cleanup deadline exceeded");
    }
    return clearDataFlow_->ClearLocalObjectsForRejoin();
}

Status WorkerOCServiceImpl::RemoveWriteBackIdsLocation()
{
    {
        std::shared_lock<SharedMutex> l(clearIdsMutex_);
        if (voluntaryScaleDownClearIds_.empty()) {
            LOG(INFO) << "RemoveWriteBackIdsLocation: voluntaryScaleDownClearIds_ is empty, skip";
            return Status::OK();
        }
    }

    LOG(INFO) << "RemoveWriteBackIdsLocation begin, WriteBackIds size: " << voluntaryScaleDownClearIds_.size();
    std::vector<std::string> clearIds;
    {
        std::lock_guard<SharedMutex> l(clearIdsMutex_);
        clearIds = std::move(voluntaryScaleDownClearIds_);
    }
    std::vector<std::string> removeFailedIds;
    std::vector<std::string> needMigrateDataIds;
    std::vector<std::string> needWaitIds;
    std::vector<std::string> unUseNeedMigrateL2DataIds;
    GroupAndRemoveMeta(clearIds, master::RemoveMetaReqPb::NORMAL, removeFailedIds, needMigrateDataIds, needWaitIds,
                       unUseNeedMigrateL2DataIds);

    // if all worker exist, this voluntary sacle down node not exit, remove meta cant success, so we try 10 times for
    // removemeta here
    const int intervalMs = 500;
    const int maxRetryTime = 10;
    int retryNum = 0;
    while (maxRetryTime > retryNum++) {
        std::this_thread::sleep_for(std::chrono::milliseconds(intervalMs));
        if (removeFailedIds.empty()) {
            break;
        }
        clearIds = removeFailedIds;
        removeFailedIds.clear();
        if (!clearIds.empty()) {
            GroupAndRemoveMeta(clearIds, master::RemoveMetaReqPb::NORMAL, removeFailedIds, needMigrateDataIds,
                               needWaitIds, unUseNeedMigrateL2DataIds);
        }
    }
    LOG(INFO) << "RemoveWriteBackIdsLocation finished, removeFailedIds :" << VectorToString(removeFailedIds);
    CHECK_FAIL_RETURN_STATUS(removeFailedIds.empty(), K_RUNTIME_ERROR, "RemoveWriteBackIdsLocation failed");
    return Status::OK();
}

Status WorkerOCServiceImpl::MigrateData(const MigrateDataReqPb &req, MigrateDataRspPb &rsp,
                                        std::vector<RpcMessage> payloads)
{
    ScopedRequestContext ctx;
    Raii attachHealth([this, &rsp] { AttachPublishedSelfUbHealth(*this, rsp); });
    return gMigrateProc_->MigrateData(req, rsp, std::move(payloads));
}

Status WorkerOCServiceImpl::CloseIncomingMigrationAdmissionAndWait(std::chrono::steady_clock::time_point deadline)
{
    RETURN_OK_IF_TRUE(gMigrateProc_ == nullptr);
    return gMigrateProc_->CloseIncomingMigrationAdmissionAndWait(deadline);
}

bool WorkerOCServiceImpl::HasPendingRejoinCleanup() const
{
    const bool localExiting = exitRequested_ != nullptr && exitRequested_->load(std::memory_order_acquire);
    return gMigrateProc_ != nullptr && gMigrateProc_->IsIncomingMigrationAdmissionClosed()
           && !localExiting && !shutdownRequested_.load(std::memory_order_acquire)
           && !topologyScaleInDataDrainStarted_.load(std::memory_order_acquire);
}

void WorkerOCServiceImpl::ReopenIncomingMigrationAdmissionAfterRejoin()
{
    if (gMigrateProc_ != nullptr) {
        gMigrateProc_->ReopenIncomingMigrationAdmissionAfterRejoin(
            topologyScaleInDataDrainStarted_, shutdownRequested_);
    }
}

Status WorkerOCServiceImpl::PauseIncomingMigrationAdmissionAndCheckDrained()
{
    RETURN_OK_IF_TRUE(gMigrateProc_ == nullptr);
    return gMigrateProc_->PauseIncomingMigrationAdmissionAndCheckDrained();
}

void WorkerOCServiceImpl::ResumeIncomingMigrationAdmission()
{
    if (gMigrateProc_ != nullptr) {
        gMigrateProc_->ResumeIncomingMigrationAdmission();
    }
}

Status WorkerOCServiceImpl::MigrateData(const std::vector<std::string> &objectKeys, const std::string &taskId)
{
    DataMigrator migrator(MigrateType::SCALE_DOWN, metadataRoute_, membership_, endpointPolicy_,
                          exitRequested_, localAddress_, objectTable_, taskId);
    ConfigureDataMigrator(migrator);
    migrator.Init();
    return migrator.Migrate(objectKeys, {});
}

Status WorkerOCServiceImpl::MigrateData(const std::vector<std::string> &objectKeys, const std::string &taskId,
                                        std::chrono::steady_clock::time_point deadline,
                                        const cluster::CancellationToken &cancellation)
{
    DataMigrator migrator(MigrateType::SCALE_DOWN, metadataRoute_, membership_, endpointPolicy_,
                          exitRequested_, localAddress_, objectTable_, taskId,
                          DataMigrator::UNLIMITED_RETRY_COUNT, deadline, &cancellation);
    ConfigureDataMigrator(migrator);
    migrator.SetScaleInStopSignal(&scaleInMigrationStopRequested_);
    migrator.Init();
    return migrator.Migrate(objectKeys, {});
}

void WorkerOCServiceImpl::FindObjectKeyNotInRsp(std::vector<master::QueryMetaInfoPb> &queryMetas,
                                                std::vector<std::string> &currentIds,
                                                std::vector<std::string> &objectKeysNotInRsp)
{
    std::set<std::string> objectKeysReceivedMeta;
    for (auto &queryMeta : queryMetas) {
        (void)objectKeysReceivedMeta.emplace(queryMeta.meta().object_key());
    }
    for (auto &objKey : currentIds) {
        if (objectKeysReceivedMeta.find(objKey) == objectKeysReceivedMeta.end()) {
            VLOG(1) << "objKey " << objKey << " not in rsp";
            objectKeysNotInRsp.emplace_back(std::move(objKey));
        }
    }
}

Status WorkerOCServiceImpl::FillRequestMetaByMaster(const RequestMetaFromWorkerReqPb &req,
                                                    RequestMetaFromWorkerRspPb &rsp)
{
    const auto &masterAddress = req.address();
    HostPort masterAddr;
    RETURN_IF_NOT_OK(masterAddr.ParseString(masterAddress));
    std::vector<std::string> objectKeys;
    GetAllObjectKeys(objectKeys);
    rsp.set_address(localAddress_.ToString());
    ObjectMetaPb *metadata = rsp.add_metas();
    bool isFill = false;
    for (const auto &objectKey : objectKeys) {
        FillMetadata(objectKey, masterAddr, metadata, isFill);
        if (isFill) {
            metadata = rsp.add_metas();
            isFill = false;
        }
    }
    if (!isFill) {
        rsp.mutable_metas()->RemoveLast();
    }

    std::vector<std::string> objKeys;
    FillRefData(masterAddr, objKeys);
    *rsp.mutable_gref_object_keys() = { objKeys.begin(), objKeys.end() };
    return Status::OK();
}

void WorkerOCServiceImpl::GetAllObjectKeys(std::vector<std::string> &objectKeys)
{
    LOG(INFO) << "GetAllObjectKeys";
    for (const auto &kv : *objectTable_) {
        objectKeys.emplace_back(kv.first);
    }
    LOG(INFO) << "GetAllObjectKeys finished, objectKeys size:" << objectKeys.size();
}

void WorkerOCServiceImpl::FillMetadata(const std::string &objectKey, const HostPort &targetMasterAddr,
                                       ObjectMetaPb *metadata, bool &isFill)
{
    HostPort masterAddr;
    Status status = metadataRoute_.ResolveOwner(objectKey, masterAddr);
    if (status.IsError()) {
        LOG(ERROR) << FormatString("[ObjectKey %s] FillMetadata may failed, status: %s", objectKey, status.ToString());
        return;
    }
    if (masterAddr != targetMasterAddr) {
        return;
    }

    std::shared_ptr<SafeObjType> currSafeObj;
    if (objectTable_->Get(objectKey, currSafeObj).IsError()) {
        LOG(ERROR) << FormatString("[ObjectKey %s] FillMetadata Get object failed.", objectKey);
        return;
    }
    if (currSafeObj->RLock().IsError()) {  // lock the object
        LOG(ERROR) << FormatString("[ObjectKey %s] FillMetadata lock object failed.", objectKey);
        return;
    }
    Raii unLockRaii([&currSafeObj]() { currSafeObj->RUnlock(); });
    if ((*currSafeObj)->IsBinary() && (*currSafeObj)->IsInvalid()) {
        // Objects that have not been published do not need to be updated
        return;
    }
    if (const auto *append = (*currSafeObj)->GetAppendState()) {
        if (!MetaDataRecoveryManager::CanReportAppendMeta(**currSafeObj, *append)) {
            return;
        }
        metadata->set_is_append(true);
        metadata->set_primary_address(localAddress_.ToString());
    }
    if ((*currSafeObj)->IsBinary()) {
        SetObjectMetaFields(metadata, objectKey, *currSafeObj);
    }
    ConfigPb *configPb = metadata->mutable_config();
    configPb->set_write_mode(static_cast<uint32_t>((*currSafeObj)->modeInfo.GetWriteMode()));
    configPb->set_data_format(static_cast<uint32_t>((*currSafeObj)->stateInfo.GetDataFormat()));
    configPb->set_consistency_type(static_cast<uint32_t>((*currSafeObj)->modeInfo.GetConsistencyType()));
    configPb->set_is_replica(!(*currSafeObj)->stateInfo.IsPrimaryCopy());
    isFill = true;
}

Status WorkerOCServiceImpl::FillObjData(master::PushMetaToMasterReqPb &req, const HostPort &masterAddr)
{
    INJECT_POINT("worker.FillObjData.Start");
    req.set_address(localAddress_.ToString());
    std::vector<std::string> objectKeys;
    GetAllObjectKeys(objectKeys);
    ObjectMetaPb *metadata = req.add_metas();
    bool isFill = false;
    for (const auto &objectKey : objectKeys) {
        FillMetadata(objectKey, masterAddr, metadata, isFill);
        if (isFill) {
            metadata = req.add_metas();
            isFill = false;
        }
    }
    if (!isFill) {
        req.mutable_metas()->RemoveLast();
    }
    return Status::OK();
}

void WorkerOCServiceImpl::FillRefData(const HostPort &targetMasterAddr, std::vector<std::string> &objectKeys)
{
    LOG(INFO) << "Filling Ref data for master address:" << targetMasterAddr.ToString();
    std::unordered_map<std::string, std::unordered_set<ClientKey>> refTable;
    globalRefTable_->GetAllRef(refTable);
    if (!refTable.empty()) {
        std::vector<std::string> ids;
        std::transform(refTable.begin(), refTable.end(), std::back_inserter(ids), [](auto &kv) { return kv.first; });

        auto filter = [targetMasterAddr, this](const std::string &objectKey) {
            HostPort masterAddr;
            Status status = metadataRoute_.ResolveOwner(objectKey, masterAddr);
            if (status.IsError()) {
                LOG(ERROR) << FormatString("[ObjectKey %s] Get meta address failed: %s", objectKey, status.ToString());
                return true;
            }
            return targetMasterAddr != masterAddr;
        };
        // we only need objectKeys with masterAddr as master
        (void)ids.erase(std::remove_if(ids.begin(), ids.end(), filter), ids.end());

        objectKeys = std::move(ids);
    }
}

Status WorkerOCServiceImpl::RecoverMetadataOfData(const std::vector<std::string> &objectKeys,
                                                  std::vector<std::string> &failedIds, std::string standbyWorker)
{
    if (metadataRecoveryManager_ == nullptr) {
        failedIds = objectKeys;
        return Status(K_RUNTIME_ERROR, "metadataRecoveryManager is null");
    }
    auto summary = metadataRecoveryManager_->RecoverMetadataWithSummary(objectKeys, standbyWorker);
    failedIds = std::move(summary.failedIds);
    return summary.status;
}

Status WorkerOCServiceImpl::RecoverMetadataOfRestartedWorkers(
    const std::map<std::string, int64_t> &restartFacts)
{
    const auto firstFact = restartFacts.begin();
    const std::string firstAddress = firstFact == restartFacts.end() ? std::string() : firstFact->first;
    const int64_t firstTimestamp = firstFact == restartFacts.end() ? 0 : firstFact->second;
    std::unordered_set<HostPort> restartedAddresses;
    for (const auto &[workerAddr, timestamp] : restartFacts) {
        (void)timestamp;
        if (workerAddr.empty() || workerAddr == localAddress_.ToString()) {
            continue;
        }
        HostPort restartedAddress;
        RETURN_IF_NOT_OK(restartedAddress.ParseString(workerAddr));
        restartedAddresses.emplace(std::move(restartedAddress));
    }
    RETURN_OK_IF_TRUE(restartedAddresses.empty());
    CHECK_FAIL_RETURN_STATUS(topologyEngine_ != nullptr, K_RUNTIME_ERROR, "topologyEngine is null");
    CHECK_FAIL_RETURN_STATUS(metadataRecoveryManager_ != nullptr, K_RUNTIME_ERROR, "metadataRecoveryManager is null");

    Timer timer;
    MetadataRecoverySelector selector(objectTable_);
    std::vector<std::string> matchObjIds;
    selector.SelectAll(
        [this, &restartedAddresses](const std::string &objectKey) {
            HostPort metadataOwner;
            return metadataRoute_.ResolveOwner(objectKey, metadataOwner).IsOk()
                   && restartedAddresses.count(metadataOwner) > 0;
        },
        matchObjIds);
    RETURN_OK_IF_TRUE(matchObjIds.empty());

    std::vector<std::string> failedIds;
    std::string standbyWorker;
    auto rc = RecoverMetadataOfData(matchObjIds, failedIds, standbyWorker);
    if (rc.IsOk() && !failedIds.empty()) {
        rc = Status(K_TRY_AGAIN, "restarted-worker metadata recovery is incomplete");
    }
    LOG_IF(WARNING, rc.IsError())
        << "CLUSTER_RESTART_NOTIFY action=worker_batch_failed"
        << " cluster=" << FLAGS_cluster_name << " local_address=" << localAddress_.ToString()
        << " fact_count=" << restartedAddresses.size() << " first_address=" << firstAddress
        << " first_timestamp=" << firstTimestamp
        << " selected_object_count=" << matchObjIds.size() << " failed_object_count=" << failedIds.size()
        << " elapsed_ms=" << timer.ElapsedMilliSecond() << " status=" << rc.ToString();
    VLOG_IF(DEBUG_LOG_LEVEL, rc.IsOk())
        << "CLUSTER_RESTART_NOTIFY action=worker_batch_completed"
        << " cluster=" << FLAGS_cluster_name << " local_address=" << localAddress_.ToString()
        << " fact_count=" << restartedAddresses.size() << " first_address=" << firstAddress
        << " first_timestamp=" << firstTimestamp
        << " selected_object_count=" << matchObjIds.size() << " elapsed_ms=" << timer.ElapsedMilliSecond();
    return rc;
}

Status WorkerOCServiceImpl::ClearObject(const ClearDataReqPb &req)
{
    clearDataFlow_->SubmitClearDataAsync(req);
    return Status::OK();
}

Status WorkerOCServiceImpl::HandleNodeRestartEvent(const std::map<std::string, int64_t> &restartFacts, bool sync)
{
    // Restart recovery is required even when failure-time metadata recovery is disabled. A restarted metadata owner
    // cannot rely on persisted metadata in the target architecture, so surviving workers always rebuild it best-effort.
    if (sync || threadPool_ == nullptr) {
        return RecoverMetadataOfRestartedWorkers(restartFacts);
    }
    auto restartTraceID = Trace::Instance().GetTraceID();
    try {
        threadPool_->Execute([this, restartFacts, restartTraceID]() {
            TraceGuard traceGuard = restartTraceID.empty() ? Trace::Instance().SetTraceUUID()
                                                           : Trace::Instance().SetTraceNewID(restartTraceID, true);
            const auto rc = RecoverMetadataOfRestartedWorkers(restartFacts);
            const auto firstFact = restartFacts.begin();
            const std::string firstAddress = firstFact == restartFacts.end() ? std::string() : firstFact->first;
            const int64_t firstTimestamp = firstFact == restartFacts.end() ? 0 : firstFact->second;
            LOG_IF(ERROR, rc.IsError()) << "CLUSTER_RESTART_NOTIFY action=worker_async_batch_failed"
                                       << " cluster=" << FLAGS_cluster_name
                                       << " local_address=" << localAddress_.ToString()
                                       << " fact_count=" << restartFacts.size() << " first_address=" << firstAddress
                                       << " first_timestamp=" << firstTimestamp << " status=" << rc.ToString();
        });
    } catch (const std::exception &error) {
        const auto message = std::string("enqueue restarted-worker metadata recovery failed: ") + error.what();
        RETURN_STATUS(K_RUNTIME_ERROR, message);
    }
    return Status::OK();
}

Status WorkerOCServiceImpl::ValidateWorkerState(BthreadReadGuard &noRecon, int reqTimeoutMs)
{
    if (!IsHealthy()) {
        if (exitRequested_ != nullptr && exitRequested_->load(std::memory_order_acquire)) {
            RETURN_STATUS(K_NOT_READY, "Worker is draining for ScaleIn");
        }
        if (IsStartupReconciling()) {
            RETURN_STATUS(K_TRY_AGAIN, "Worker is starting up and reconciliation in progress, please retry");
        }
        RETURN_STATUS(K_NOT_READY, "Worker not ready");
    }
    RETURN_IF_NOT_OK(ValidateWorkerStateForRequest(noRecon, reqTimeoutMs));
    CHECK_FAIL_RETURN_STATUS(IsHealthy(), K_NOT_READY, "Worker not ready");
    return Status::OK();
}

Status WorkerOCServiceImpl::ValidateWorkerStateForRequest(BthreadReadGuard &noRecon, int reqTimeoutMs)
{
    Timer timer;
    if (!IsHealthy()) {
        if (exitRequested_ != nullptr && exitRequested_->load(std::memory_order_acquire)) {
            RETURN_STATUS(K_NOT_READY, "Worker is draining for ScaleIn");
        }
        if (IsStartupReconciling()) {
            RETURN_STATUS(K_TRY_AGAIN,
                          "Worker is starting up and reconciliation in progress, please retry");
        }
        const bool joiningReady = healthStateUpdatesEnabled_.load(std::memory_order_acquire)
                                  && reconciliationReady_.load(std::memory_order_acquire)
                                  && !shutdownRequested_.load(std::memory_order_acquire) && !HasPendingRejoinCleanup()
                                  && topologyEngine_ != nullptr && topologyEngine_->IsLocalJoiningOnlyNotReady();
        if (!joiningReady) {
            RETURN_STATUS(K_NOT_READY, "Worker not ready");
        }
    }
    static const int SEC_TO_MS = 1000;
    const int totalWaitTimeMs = std::min(30 * SEC_TO_MS, reqTimeoutMs);
    static const int INTERVAL_MS = 10;
    auto start = GetSteadyClockTimeStampMs();

    noRecon.Assign(&reconFlag_);
    bool rc = noRecon.TryLockIfUnlocked();
    bool hasLoggedBeforeWait = false;
    while (!rc && GetSteadyClockTimeStampMs() - start < static_cast<int64_t>(totalWaitTimeMs)) {
        if (!hasLoggedBeforeWait) {
            LOG(INFO) << "Waiting for the reconFlag...";
            hasLoggedBeforeWait = true;
        }
        (void)bthread_usleep(INTERVAL_MS * MS_TO_US);
        rc = noRecon.TryLockIfUnlocked();
    }
    if (!rc) {
        RETURN_STATUS_LOG_ERROR(K_NOT_READY, "Worker not ready");
    }
    if (hasLoggedBeforeWait) {
        int reconciliationCount = 0;
        {
            std::lock_guard<bthread::Mutex> lock(reconciliationMutex_);
            reconciliationCount = numRecon_;
        }
        LOG(INFO) << "Finished waiting for the reconFlag, elapsed ms: " << timer.ElapsedMilliSecond()
                  << ", startupHealthy: " << startupHealthy_.load() << ", numRecon: " << reconciliationCount;
    }
    GetWorkerTimeCost().Append("ValidateWorkerState", timer.ElapsedMilliSecond());
    return Status::OK();
}

bool WorkerOCServiceImpl::IsStartupReconciling() const
{
    return isRestart_ && !reconciliationReady_.load(std::memory_order_acquire);
}

Status WorkerOCServiceImpl::Create(const CreateReqPb &req, CreateRspPb &resp)
{
    ScopedRequestContext ctx;
    Raii attachHealth([this, &resp] { AttachPublishedSelfUbHealth(*this, resp); });
    METRIC_TIMER(metrics::KvMetricId::WORKER_PROCESS_CREATE_LATENCY);
    std::optional<Raii> admission;
    RETURN_IF_NOT_OK(AdmitSingleWrite(req, resp, admission));
    RETURN_OK_IF_TRUE(resp.has_worker_redirect());
    BthreadReadGuard noRecon;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        ValidateWorkerStateForRequest(noRecon, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime()),
        "validate worker state failed");
    Status rc = createProc_->Create(req, resp);
    if (rc.IsOk() && !resp.has_worker_redirect()) {
        METRIC_ADD(metrics::KvMetricId::WORKER_CREATE_ALLOCATED_BYTES,
                   static_cast<uint64_t>(req.data_size()) + resp.metadata_size());
    }
    return rc;
}

Status WorkerOCServiceImpl::MultiCreate(const MultiCreateReqPb &req, MultiCreateRspPb &resp)
{
    ScopedRequestContext ctx;
    Raii attachHealth([this, &resp] { AttachPublishedSelfUbHealth(*this, resp); });
    METRIC_TIMER(metrics::KvMetricId::WORKER_PROCESS_CREATE_LATENCY);
    Status returnStatus;
    auto access = AccessRecorder::Object(AccessRecorderKey::DS_POSIX_MULTI_CREATE);
    access.ObjectKeysRef(req.object_key());
    Raii raii([&returnStatus, &access]() { access.Result(returnStatus).Record(); });
    returnStatus = AcquireClientWriteAdmission();
    if (returnStatus.IsError()) {
        return returnStatus;
    }
    Raii releaseAdmission([this] { ReleaseClientWriteAdmission(); });
    BthreadReadGuard noRecon;
    returnStatus = ValidateWorkerStateForRequest(noRecon, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime());
    if (returnStatus.IsError()) {
        LOG(ERROR) << "validate worker state failed:" << returnStatus.ToString();
        return returnStatus;
    }
    returnStatus = createProc_->MultiCreate(req, resp);
    if (returnStatus.IsOk()) {
        uint64_t totalBytes = 0;
        const int resultCount = resp.results_size();
        for (int i = 0; i < resultCount; ++i) {
            const auto &result = resp.results(i);
            if (result.shm_id().empty()) {
                // existence/NX skip: no memory allocated for this object
                continue;
            }
            const uint64_t dataSize = (i < req.data_size_size()) ? static_cast<uint64_t>(req.data_size(i)) : 0;
            totalBytes += dataSize + static_cast<uint64_t>(result.metadata_size());
        }
        METRIC_ADD(metrics::KvMetricId::WORKER_CREATE_ALLOCATED_BYTES, totalBytes);
    }
    return returnStatus;
}

Status WorkerOCServiceImpl::PrepareRestartReconciliation(const PushMetaToWorkerReqPb &req)
{
    if (!req.is_restart()) {
        return Status::OK();
    }
    lastReconTime_ = GetSteadyClockTimeStampMs();
    INJECT_POINT("WorkerOCServiceImpl.Reconciliation.SkipWait", [this]() {
        waited_ = true;
        return Status::OK();
    });
    if (!waited_) {
        constexpr size_t SECONDS_TO_MILLISECONDS = 1'000;
        clientReconnectPost_.WaitFor(FLAGS_client_reconnect_wait_s * SECONDS_TO_MILLISECONDS);
        waited_ = true;
    }
    ClearDisconnectedClientRefsForReconciliation();
    return Status::OK();
}

Status WorkerOCServiceImpl::LockReconciliationIfWorkerUnhealthy(BthreadWriteGuard &haveRecon,
                                                                bool isRestartReconciliation)
{
    if (IsHealthy()) {
        return Status::OK();
    }
    Timer timer;
    auto lockTimeoutMs =
        isRestartReconciliation ? REJOIN_RECONCILIATION_LOCK_TIMEOUT_MS : ORDINARY_RECONCILIATION_LOCK_TIMEOUT_MS;
    INJECT_POINT_NO_RETURN("WorkerOCServiceImpl.Reconciliation.ExpireLockWait",
                           [&lockTimeoutMs] { lockTimeoutMs = 0; });
    haveRecon.Assign(&reconFlag_);
    while (!haveRecon.TryLockIfUnlocked()) {
        // The first restart push can hold reconFlag_ for the full client reconnect window.
        // No state has changed yet, so let the master retry the same restart push.
        CHECK_FAIL_RETURN_STATUS(timer.ElapsedMilliSecond() < lockTimeoutMs,
                                 isRestartReconciliation ? K_TRY_AGAIN : K_NOT_READY,
                                 "Reconciliation lock is busy during restart or rejoin cleanup");
        (void)bthread_usleep(ORDINARY_RPC_DRAIN_POLL_INTERVAL_MS * MS_TO_US);
    }
    if (timer.ElapsedMilliSecond() > 0) {
        LOG(INFO) << "Reconciliation waited for reconFlag, elapsed ms: " << timer.ElapsedMilliSecond();
    }
    return Status::OK();
}

Status WorkerOCServiceImpl::Reconciliation(const PushMetaToWorkerReqPb &req)
{
    ScopedRequestContext ctx;
    INJECT_POINT("Reconciliation.before");
    GetRequestContext()->reqTimeoutDuration.Init(RPC_TIMEOUT);
    ApiDeadline::Instance().Reset();
    LOG(INFO) << "Reconciliation called between worker: " << localAddress_.ToString()
              << " and master: " << req.source_address();
    if (req.event_timestamp() <= 0) {
        LOG(WARNING) << "timestamp should be greater than 0";
    }
    BthreadWriteGuard haveRecon;
    RETURN_IF_NOT_OK(LockReconciliationIfWorkerUnhealthy(haveRecon, req.is_restart()));
    std::lock_guard<bthread::Mutex> reconciliationLock(reconciliationMutex_);
    Status rc;
    if (req.event_timestamp() > timestamp_) {
        numRecon_ = 0;
        reconciledSources_.clear();
        timestamp_ = req.event_timestamp();
    } else if (req.event_timestamp() < timestamp_) {
        LOG(WARNING) << "The request is out of date. Reconciling for later event. Timestamp: " << timestamp_;
        return Status::OK();
    }
    RETURN_IF_NOT_OK(PrepareRestartReconciliation(req));
    std::unordered_map<std::string, std::unordered_set<ClientKey>> refTable;
    std::vector<std::string> needDelGrefIds;
    globalRefTable_->GetAllRef(refTable);
    for (const auto &id : req.gref_object_keys()) {
        if (refTable.find(id) == refTable.end()) {
            needDelGrefIds.emplace_back(id);
        }
    }
    if (FLAGS_enable_reconciliation && !req.source_address().empty()) {
        RETURN_IF_NOT_OK(ReconcileGlobalRefsWithSourceMaster(req, refTable, needDelGrefIds));
    } else if (FLAGS_enable_reconciliation && (req.is_restart() || !req.gref_object_keys().empty())) {
        RETURN_STATUS(K_INVALID, "Reconciliation request missing source master address.");
    }
    if (!req.source_address().empty()) {
        reconciledSources_.emplace(req.source_address());
        numRecon_ = static_cast<int>(reconciledSources_.size());
    }
    LOG(INFO) << "Reconciliation with master " << req.source_address() << " is done.";
    RETURN_IF_NOT_OK(GetReadyToWork(req));

    return Status::OK();
}

Status WorkerOCServiceImpl::GetReadyToWork(const PushMetaToWorkerReqPb &req)
{
    ScopedRequestContext ctx;
    int hashWorkerNum = 0;
    RETURN_IF_NOT_OK(GetExpectedReconciliationCount(hashWorkerNum));
    if ((hashWorkerNum > 0 && numRecon_ >= hashWorkerNum) || (hashWorkerNum < 0 && numRecon_ >= 1)) {
        LOG(INFO) << "Reconciliation with all masters is done.";
        if (req.is_restart()) {
            LOG(INFO) << "WORKER_STARTUP state=WAITING gate=topology reason=reconciliation_complete completed="
                      << numRecon_ << " expected=" << hashWorkerNum
                      << " startup_healthy=" << (startupHealthy_.load(std::memory_order_acquire) ? "true" : "false");
            if (!topologyEngine_->HasEstablishedMemberLease() && controlBackendAvailableAtStartup_) {
                RETURN_STATUS(K_NOT_READY, "Worker cannot become healthy before its first lease is established");
            }
        }
        if (exitRequested_ != nullptr && exitRequested_->load()) {
            INJECT_POINT("recover.toexiting.delay");
            RETURN_IF_NOT_OK(topologyEngine_->MarkExiting());
        } else {
            RETURN_IF_NOT_OK(topologyEngine_->NotifyReconciliationDone());
            reconciliationReady_.store(true, std::memory_order_release);
        }
    } else {
        LOG(INFO) << "WORKER_STARTUP state=WAITING gate=reconciliation completed=" << numRecon_
                  << " expected=" << hashWorkerNum
                  << " startup_healthy=" << (startupHealthy_.load(std::memory_order_acquire) ? "true" : "false");
    }
    INJECT_POINT("WorkerOCServiceImpl.Reconciliation.expectedReconNum", [this](int expectedReconNum) {
        if (!startupHealthy_.load() && expectedReconNum > 0 && numRecon_ >= expectedReconNum) {
            RETURN_IF_NOT_OK(UpdateLocalNodeReady());
            reconciliationReady_.store(true, std::memory_order_release);
        }
        return Status::OK();
    });

    return Status::OK();
}

Status WorkerOCServiceImpl::ReconciliationDecrRef(const HostPort &sourceMasterAddr,
                                                  const std::vector<std::string> &objectKeys)
{
    auto func = [this, &objectKeys, &sourceMasterAddr](int32_t) {
        std::unordered_set<std::string> unAliveIds;
        std::vector<std::string> failDecIds;
        auto workerMasterApi = workerMasterApiManager_->GetWorkerMasterApi(sourceMasterAddr);
        CHECK_FAIL_RETURN_STATUS(workerMasterApi != nullptr, K_RUNTIME_ERROR,
                                 "hash master get failed, Reconciliation failed");
        return workerMasterApi->GDecreaseMasterRef(objectKeys, unAliveIds, failDecIds);
    };
    constexpr int32_t timeoutMs = 1000 * 60;
    Status rc = RetryOnError(
        timeoutMs, func, []() { return Status::OK(); },
        { StatusCode::K_RPC_CANCELLED, StatusCode::K_RPC_DEADLINE_EXCEEDED, StatusCode::K_RPC_UNAVAILABLE });
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(rc, "Push need deleted metadata to master failed: " + rc.ToString());
    return Status::OK();
}

Status WorkerOCServiceImpl::ReconciliationIncrRef(const HostPort &sourceMasterAddr,
                                                  const std::vector<std::string> &objectKeys)
{
    RETURN_OK_IF_TRUE(objectKeys.empty());
    std::vector<std::string> failedIds;
    auto func = [this, &sourceMasterAddr, &objectKeys, &failedIds](int32_t) {
        failedIds.clear();
        return gRefProc_->GIncreaseMasterRefWithLock(sourceMasterAddr, objectKeys, failedIds);
    };
    constexpr int32_t timeoutMs = 1000 * 60;
    Status rc = RetryOnError(
        timeoutMs, func, []() { return Status::OK(); },
        { StatusCode::K_RPC_CANCELLED, StatusCode::K_RPC_DEADLINE_EXCEEDED, StatusCode::K_RPC_UNAVAILABLE });
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(rc, "Restore missing gref in master failed: " + rc.ToString());
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        failedIds.empty(), K_RUNTIME_ERROR,
        "Restore missing gref in master failed object size: " + std::to_string(failedIds.size()));
    return Status::OK();
}

Status WorkerOCServiceImpl::ReconcileGlobalRefsWithSourceMaster(
    const PushMetaToWorkerReqPb &req,
    const std::unordered_map<std::string, std::unordered_set<ClientKey>> &refTable,
    const std::vector<std::string> &needDelGrefIds)
{
    HostPort sourceMasterAddr;
    RETURN_IF_NOT_OK(sourceMasterAddr.ParseString(req.source_address()));
    std::unordered_set<std::string> sourceMasterRefIds(req.gref_object_keys().begin(), req.gref_object_keys().end());
    auto needIncGrefIds = CollectMissingSourceMasterRefs(sourceMasterAddr, refTable, sourceMasterRefIds);
    if (!needDelGrefIds.empty()) {
        Status result = ReconciliationDecrRef(sourceMasterAddr, needDelGrefIds);
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(result, "Decrease gref in master failed. Error: " + result.ToString());
    }
    if (!needIncGrefIds.empty()) {
        Status result = ReconciliationIncrRef(sourceMasterAddr, needIncGrefIds);
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(result, "Increase gref in master failed. Error: " + result.ToString());
    }
    return Status::OK();
}

Status WorkerOCServiceImpl::Get(std::shared_ptr<::datasystem::ServerUnaryWriterReader<GetRspPb, GetReqPb>> serverApi)
{
    ScopedRequestContext ctx;
    BthreadReadGuard noRecon;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        ValidateWorkerStateForRequest(noRecon, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime()),
        "validate worker state failed");
    return getProc_->Get(serverApi);
}

Status WorkerOCServiceImpl::QueryAndGet(
    std::shared_ptr<ServerUnaryWriterReader<QueryAndGetRspPb, QueryAndGetReqPb>> serverApi)
{
    ScopedRequestContext ctx;
    BthreadReadGuard noRecon;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        ValidateWorkerStateForRequest(noRecon, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime()),
        "validate worker state failed");
    RETURN_RUNTIME_ERROR_IF_NULL(queryAndGetProc_);
    return queryAndGetProc_->QueryAndGet(serverApi);
}

Status WorkerOCServiceImpl::RefreshMeta(const ClientKey &clientId)
{
    LOG(INFO) << "[RefreshMeta] clear memory reference count for client:" << clientId;
    std::shared_ptr<ClientInfo> clientInfo;
    clientInfo = ClientManager::Instance().GetClientInfo(clientId);
    if (clientInfo == nullptr) {
        LOG(INFO) << FormatString("client id: %s not exist", clientId);
        return Status::OK();
    }
    // Release the queue lock form client.
    uint32_t lockId;
    const bool holdsLockId = clientInfo->GetLockId(lockId).IsOk();
    if (holdsLockId && !clientInfo->Auxiliary()) {
        LOG_IF_ERROR(TryUnShmQueueLatch(lockId), "Failed to clear locked id");
    }
    // 0th: Release the object buffer resource
    std::vector<ShmKey> shmIds;
    memoryRefTable_->GetClientRefIds(clientId, shmIds);
    for (const auto &shmId : shmIds) {
        std::shared_ptr<ShmUnit> shmUnit;
        auto stat = memoryRefTable_->GetShmUnit(shmId, shmUnit);
        if (stat.IsOk()) {
            if (metadataSize_ > 0 && holdsLockId) {
                TryUnlatch(shmUnit->pointer, lockId);
            }
        }
    }
    // 1st: Cleanup Shm.
    auto status = memoryRefTable_->RemoveClient(clientId);
    if (status.IsError()) {
        LOG(ERROR) << status.ToString();
    }

    // 2nd: Cleanup GRef.
    if (gcThreadPool_ != nullptr) {
        auto traceId = Trace::Instance().GetTraceID();
        gcThreadPool_->Execute([this, clientId, traceId] {
            auto traceGuard = Trace::Instance().SetTraceNewID(traceId);
            AsyncClearClientRef(clientId);
        });
    }

    // 3rd: Clean up directory metadata
    Status rc = ClearDeviceMetaData(clientId);
    LOG(INFO) << "release metadata " << clientId;

#ifdef USE_URMA
    // 4th: Clean up client urma info, assuming there is only one client in the process.
    LOG_IF_ERROR_EXCEPT(RemoveRemoteFastTransportClient(clientId), "", K_NOT_FOUND);
#endif
    return rc;
}

Status WorkerOCServiceImpl::ClearDeviceMetaData(const ClientKey &clientId)
{
    if (gcThreadPool_ != nullptr) {
        auto traceId = Trace::Instance().GetTraceID();
        gcThreadPool_->Execute([this, clientId, traceId] {
            auto traceGuard = Trace::Instance().SetTraceNewID(traceId);
            std::shared_ptr<WorkerMasterOCApi> workerMasterApi;
            auto rc = workerMasterApiManager_->GetWorkerMasterApi(P2P_DEFAULT_MASTER, workerMasterApi);
            if (rc.IsError()) {
                LOG(ERROR) << "hash master get failed, GetP2P meta failed: " << rc;
                return;
            }
            ReleaseMetaDataReqPb req;
            req.set_client_id(clientId);
            req.set_worker_address(localAddress_.ToString());
            ReleaseMetaDataRspPb res;
            LOG_IF_ERROR(workerMasterApi->ReleaseMetaData(req, res), "ReleaseMetaData have error in send");
        });
    } else {
        RETURN_STATUS_LOG_ERROR(K_RUNTIME_ERROR, "gcThreadPool or workerMasterApi is nullptr in RefreshMeta");
    }
    return Status::OK();
}

void WorkerOCServiceImpl::AsyncClearClientRef(const ClientKey &clientId, uint64_t retryTimes)
{
    std::vector<std::string> objectKeys;
    globalRefTable_->GetClientRefIds(clientId, objectKeys);
    if (objectKeys.empty()) {
        return;
    }
    LOG(INFO) << "[Ref] AsyncClearClientRef for client id: " << clientId << ", total object count:" << objectKeys.size()
              << ", retryTimes:" << retryTimes;

    auto decRefFunc = [this, &clientId](const std::vector<std::string> &objectKeys) {
        std::vector<std::string> failedIds;
        LOG(INFO) << "[Ref] AsyncClearClientRef for client id: " << clientId
                  << ", objects: " << VectorToString(objectKeys);
        GetRequestContext()->reqTimeoutDuration.Init();
        ApiDeadline::Instance().Reset();
        LOG_IF_ERROR(gRefProc_->GDecreaseRefWithLock(objectKeys, clientId, failedIds), "GDecreaseRef failed.");
        return failedIds.empty();
    };
    bool needRetry = false;
    uint32_t objectBatch = 10000;  // The objects need to be sent in batches if there are millions of objects.
    std::vector<std::string> needDecRefObjectKeys;
    for (auto &objectKey : objectKeys) {
        needDecRefObjectKeys.emplace_back(objectKey);
        if (needDecRefObjectKeys.size() >= objectBatch) {
            if (!decRefFunc(needDecRefObjectKeys)) {
                needRetry = true;
            }
            needDecRefObjectKeys.clear();
        }
    }
    if (needDecRefObjectKeys.size() > 0 && !decRefFunc(needDecRefObjectKeys)) {
        needRetry = true;
    }
    if (needRetry && gcThreadPool_ != nullptr) {
        auto traceId = Trace::Instance().GetTraceID();
        static std::vector<uint64_t> retryDelaySec = { 1, 2, 4, 8, 16, 32, 64 };
        const uint64_t secToMs = 1000;
        uint64_t delaySec = retryTimes < retryDelaySec.size() ? retryDelaySec[retryTimes] : retryDelaySec.back();
        auto delayTask = [this, traceId, clientId, retryTimes, exitFlag = exitFlag_] {
            if (exitFlag->load()) {
                return;
            }
            gcThreadPool_->Execute([this, clientId, retryTimes, traceId] {
                TraceGuard traceGuard = Trace::Instance().SetTraceNewID(traceId);
                AsyncClearClientRef(clientId, retryTimes + 1);
            });
        };
        TimerQueue::TimerImpl timer;
        TimerQueue::GetInstance()->AddTimer(delaySec * secToMs, delayTask, timer);
    } else {
        LOG(INFO) << "[Ref] AsyncClearClientRef finish for client id: " << clientId;
    }
}

std::vector<ClientKey> WorkerOCServiceImpl::CollectDisconnectedClientRefIds() const
{
    std::unordered_map<ClientKey, std::vector<std::string>> refTable;
    globalRefTable_->GetAllClientRef(refTable);

    std::vector<ClientKey> disconnectedClientIds;
    for (const auto &clientRefs : refTable) {
        const auto &clientId = clientRefs.first;
        if (ClientManager::Instance().GetClientInfo(clientId) == nullptr) {
            disconnectedClientIds.emplace_back(clientId);
        }
    }
    return disconnectedClientIds;
}

void WorkerOCServiceImpl::ClearDisconnectedClientRefsForReconciliation()
{
    auto disconnectedClientIds = CollectDisconnectedClientRefIds();
    if (disconnectedClientIds.empty()) {
        return;
    }
    LOG(INFO) << "[Ref] Clear disconnected client refs during restart reconciliation, client count: "
              << disconnectedClientIds.size();
    for (const auto &clientId : disconnectedClientIds) {
        AsyncClearClientRef(clientId);
    }
}

std::vector<std::string> WorkerOCServiceImpl::CollectMissingSourceMasterRefs(
    const HostPort &sourceMasterAddr,
    const std::unordered_map<std::string, std::unordered_set<ClientKey>> &localRefTable,
    const std::unordered_set<std::string> &sourceMasterRefIds) const
{
    std::vector<std::string> missingIds;
    for (const auto &localRef : localRefTable) {
        const auto &objectKey = localRef.first;
        if (sourceMasterRefIds.count(objectKey) != 0) {
            continue;
        }
        HostPort masterAddr;
        Status rc = metadataRoute_.ResolveOwner(objectKey, masterAddr);
        if (rc.IsError()) {
            LOG(WARNING) << "[Ref] Skip restoring missing source master ref for " << objectKey
                         << ", failed to locate meta owner: " << rc.ToString();
            continue;
        }
        if (masterAddr == sourceMasterAddr) {
            missingIds.emplace_back(objectKey);
        }
    }
    if (!missingIds.empty()) {
        LOG(INFO) << "[Ref] Restore missing source master refs during reconciliation, source master: "
                  << sourceMasterAddr.ToString() << ", object count: " << missingIds.size();
    }
    return missingIds;
}

Status WorkerOCServiceImpl::GetObjectFromAnywhere(const ReadKey &readKey, const master::QueryMetaInfoPb &queryMeta,
                                                  std::vector<RpcMessage> &payloads)
{
    return getProc_->GetObjectFromAnywhere(readKey, queryMeta, payloads);
}

Status WorkerOCServiceImpl::GetDataFromL2CacheForPrimaryCopy(const std::string &objectKey, uint64_t version,
                                                             std::shared_ptr<SafeObjType> &safeEntry)
{
    return getProc_->GetDataFromL2CacheForPrimaryCopy(objectKey, version, safeEntry);
}

void WorkerOCServiceImpl::EraseFailedWorkerMasterApi(HostPort &masterAddr)
{
    workerMasterApiManager_->EraseFailedWorkerMasterApi(masterAddr, StubType::WORKER_MASTER_OC_SVC);
}

Status WorkerOCServiceImpl::WarmupWorkerMasterRpc(const HostPort &masterAddr)
{
    static constexpr int64_t MASTER_RPC_WARMUP_TIMEOUT_MS = 500;
    CHECK_FAIL_RETURN_STATUS(!masterAddr.Empty(), K_INVALID, "Master address is empty.");
    Timer timer;
    auto workerMasterApi = workerMasterApiManager_->GetWorkerMasterApi(masterAddr);
    CHECK_FAIL_RETURN_STATUS(workerMasterApi != nullptr, K_RUNTIME_ERROR, "GetWorkerMasterApi failed.");

    master::GetObjectLocationsReqPb req;
    master::GetObjectLocationsRspPb rsp;
    auto rc = workerMasterApi->GetObjectLocations(req, rsp, MASTER_RPC_WARMUP_TIMEOUT_MS);
    auto elapsedMs = timer.ElapsedMilliSecond();
    if (rc.IsOk()) {
        LOG(INFO) << FormatString("[MASTER_RPC_WARMUP] success, master=%s, elapsed=%.3f ms", masterAddr.ToString(),
                                  elapsedMs);
    } else {
        LOG(WARNING) << FormatString("[MASTER_RPC_WARMUP] failed, master=%s, elapsed=%.3f ms, status=%s",
                                     masterAddr.ToString(), elapsedMs, rc.ToString());
    }
    return rc;
}

Status WorkerOCServiceImpl::GetShmQueueUnit(uint32_t lockId, int &fd, uint64_t &mmapSize, ptrdiff_t &offset, ShmKey &id)
{
    size_t index = lockId / SHM_QUEUE_SLOT_NUM;
    std::shared_ptr<ShmCircularQueue> circularQueue;
    {
        constexpr static uint32_t halfData = 2;
        //  Protect circularQueueMutex_ emplace_back and avoid creating two pools at once in case of concurrency.
        std::lock_guard<std::mutex> lock(circularQueueMutex_);
        auto queueSize = circularQueueManager_.size();
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(queueSize > 0, K_RUNTIME_ERROR, "Can not find any queue in use.");
        while ((queueSize * SHM_QUEUE_SLOT_NUM - SHM_QUEUE_SLOT_NUM / halfData) < lockId) {
            LOG(INFO) << "DecreaseReference queue count:" << queueSize << ", cap:" << circularQueueManager_.capacity();
            RETURN_IF_NOT_OK(StartDecreaseReferenceProcess());
            queueSize = circularQueueManager_.size();
        }
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
            index < queueSize, K_RUNTIME_ERROR,
            FormatString("The index out of range, queueSize %zu, index %zu", queueSize, index));
        circularQueue = circularQueueManager_[index];
    }
    RETURN_RUNTIME_ERROR_IF_NULL(circularQueue);
    VLOG(1) << FormatString("Get queue index is : %d", index);
    return circularQueue->GetQueueShmUnit(fd, mmapSize, offset, id);
}

void WorkerOCServiceImpl::DecreaseHandlerForShmQueue(uint8_t *element)
{
    constexpr static uint32_t waitNum = 1;
    uint32_t *flag = (uint32_t *)element;
    if (*flag != waitNum) {
        LOG(ERROR) << "Client is not ready, get flag is 0!";
        return;
    }
    std::string byteShmId((char *)element + sizeof(uint32_t), UUID_SIZE);
    auto shmId = ShmKey::Intern(BytesUuidToString(byteShmId));
    std::string byteClientId((char *)element + sizeof(uint32_t) + UUID_SIZE, UUID_SIZE);
    auto clientId = ClientKey::Intern(BytesUuidToString(byteClientId));
    // to do clear all client ref with the shmId;
    VLOG(1) << FormatString("Worker get dec [clientId <-> shmId] : [%s<->%s]", clientId, shmId);
    // continue and wake up client process.
    LOG_IF_ERROR(DecreaseMemoryRef(clientId, { shmId }), "Failed to decrease shm ref.");
    *flag = 0;  // reset and notify client wakeup.
    uint8_t retryTime = 3;
    do {
        uint32_t result = Lock::FutexWake(flag);
        VLOG(1) << FormatString("The wake up result is : %d", result);
        if (result == waitNum) {
            break;  // Only one client can hold this flag, waitNum must equal to 1;
        }
        if (result > waitNum) {
            LOG(WARNING) << FormatString("To many client. [shmId : %s] [clientId : %s]", shmId, clientId);
            break;
        }
        if (retryTime < waitNum) {
            LOG(WARNING) << FormatString("Failed to wake up any client[shmId : %s] [clientId : %s]", shmId, clientId);
            break;
        }
        retryTime--;
    } while (retryTime > 0);
}

Status WorkerOCServiceImpl::InitShmCircularQueue(std::shared_ptr<ShmCircularQueue> &decreaseRPCQ)
{
    QueueInfo defaultMeta;
    // struct is : | Flag | lockId | QueueSize | HeadPos | elementSize * n |;
    uint32_t elementSize = defaultMeta.elementFlagSize + defaultMeta.elementDataSize + defaultMeta.elementDataSize;
    uint32_t memorySize = sizeof(uint64_t) + sizeof(uint32_t) + sizeof(uint32_t) + defaultMeta.capacity * elementSize;
    auto shmUnit = std::make_shared<ShmUnit>();
    shmUnit->id = ShmKey::Intern(GetStringUuid());
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(shmUnit->AllocateMemory(DEFAULT_TENANT_ID, memorySize, true),
                                     "Allocate memory failed");
    auto result = memset_s(shmUnit->pointer, memorySize, 0, memorySize);
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(result == EOK, K_RUNTIME_ERROR,
                                         FormatString("Memory set failed, the memset_s return: %d: ", result));
    uint32_t queueSize = defaultMeta.elementFlagSize + defaultMeta.elementDataSize + defaultMeta.elementDataSize;
    decreaseRPCQ = std::make_shared<ShmCircularQueue>(defaultMeta.capacity, queueSize, shmUnit);
    circularQueueManager_.emplace_back(decreaseRPCQ);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(decreaseRPCQ->Init(), "Failed to init the shared memory queue");
    decreaseRPCQ->Clear();
    RETURN_IF_NOT_OK(decreaseRPCQ->SetGetDataHandler(
        std::bind(&WorkerOCServiceImpl::DecreaseHandlerForShmQueue, this, std::placeholders::_1)));
    return Status::OK();
}

Status WorkerOCServiceImpl::StartDecreaseReferenceProcess()
{
    std::shared_ptr<ShmCircularQueue> decreaseRPCQ;
    RETURN_IF_NOT_OK(InitShmCircularQueue(decreaseRPCQ));
    decreaseRPCQ->UpdateQueueMeta();
    auto dfxTestFunc = []() -> Status {
        INJECT_POINT("worker.Decrease_Reference_Deadlock");
        return Status::OK();
    };
    auto decTraceID = Trace::Instance().GetTraceID();
    decThreadPool_->Execute([this, &dfxTestFunc, decreaseRPCQ, decTraceID]() {
        TraceGuard traceGuard = Trace::Instance().SetTraceNewID(decTraceID);
        constexpr int timeKilo = 1000;
        const struct timespec timeoutStruct = { .tv_sec = static_cast<long int>(RPC_TIMEOUT / timeKilo), .tv_nsec = 0 };
        while (!exitFlag_->load()) {
            auto futexRc = decreaseRPCQ->WaitForQueueEmpty(timeoutStruct);
            if (exitFlag_->load()) {
                return;
            }
            if (futexRc.IsError()) {
                if (futexRc.GetCode() == K_UNKNOWN_ERROR) {
                    LOG(ERROR) << "Get result from wait queue empty : " << futexRc.ToString();
                } else {
                    VLOG(DEBUG_LOG_LEVEL) << "Futex wait timeout, no client sending decrease in 60s !";
                }
                continue;  // if wait time out it also need to retry del data.
            }
            auto writeRc = decreaseRPCQ->WriteLock();
            if (dfxTestFunc().IsError()) {
                return;  // deadlock test.
            }
            if (writeRc.IsError()) {
                LOG_IF_ERROR(writeRc, "Failed to add write lock");
                continue;
            }
            {  // Auto release queue write lock.
                Raii unlockAll([decreaseRPCQ]() { decreaseRPCQ->WriteUnlock(); });
                decreaseRPCQ->UpdateQueueMeta();
                if (decreaseRPCQ->Length() == 0) {
                    continue;
                }
                int popSize = decreaseRPCQ->GetAndPopAll();
                if (popSize <= 0) {
                    LOG(ERROR) << "Decrease handler got some error.";
                    continue;
                }
            }
            decreaseRPCQ->NotifyQueueNotFull();
        }
    });
    return Status::OK();
}

Status WorkerOCServiceImpl::DecreaseMemoryRef(const ClientKey &clientId, const std::vector<ShmKey> &shmIds,
                                              bool delayRelease)
{
    ScopedRequestContext ctx;
    Timer timer;
    BthreadReadGuard noRecon;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        ValidateWorkerStateForRequest(noRecon, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime()),
        "validate worker state failed");
    Status decResult = Status::OK();
    for (const auto &shmId : shmIds) {
        std::shared_ptr<ShmUnit> shmUnit;
        Status rc = memoryRefTable_->RemoveShmUnit(clientId, shmId, delayRelease ? &shmUnit : nullptr);
        if (rc.IsError()) {
            LOG(WARNING) << FormatString("[shmId %s] DoDecrease failed, error: %s", shmId, rc.ToString());
            decResult = rc;
        } else if (delayRelease) {
            if (shmUnit != nullptr) {
                LOG(WARNING) << "[DECREASE_REF_DELAY_RELEASE_ADD] id=" << shmUnit->id
                    << ", identity=" << shmUnit->GetIdentity() << ", bytes=" << shmUnit->size
                    << ", delayMs=" << DEFAULT_SHM_DELAY_RELEASE_MS << ", clientId=" << clientId;
            }
            DelayedReleaseShmManager::Instance().Add(
                shmUnit, std::chrono::milliseconds(DEFAULT_SHM_DELAY_RELEASE_MS));
        }
    }
    return decResult;
}

Status WorkerOCServiceImpl::DecreaseReference(const DecreaseReferenceRequest &req, DecreaseReferenceResponse &resp)
{
    ScopedRequestContext ctx;
    Timer timer;
    std::string tenantId;
    Status authRc = req.is_routed() ? worker::AuthenticateRequest(requestAuthenticator_, req, req.tenant_id(), tenantId)
                                    : worker::Authenticate(requestAuthenticator_, req, tenantId);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(authRc, "Authenticate failed.");
    if (req.object_keys_size() > 0) {
        VLOG(1) << FormatString("[shmId %s] [client: %s] DoDecrease", req.object_keys(0), req.client_id());
    }
    std::vector<ShmKey> shmIds;
    // Although the field in pb is called object key, its content is actually shmId, which is very misleading.
    shmIds.reserve(req.object_keys().size());
    std::transform(req.object_keys().begin(), req.object_keys().end(), std::back_inserter(shmIds),
                   [](const auto &key) { return ShmKey::Intern(key); });
    if (req.release_hixl_write()) {
        BthreadReadGuard noRecon;
        RETURN_IF_NOT_OK(ValidateWorkerStateForRequest(
            noRecon, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime()));
        return memoryRefTable_->CompleteHixlWrites(tenantId, ClientKey::Intern(req.client_id()), shmIds, {},
                                                   req.delay_release());
    }
    auto rc = DecreaseMemoryRef(ClientKey::Intern(req.client_id()), shmIds, req.delay_release());
    if (rc.IsError()) {
        resp.mutable_error()->set_error_code(rc.GetCode());
        resp.mutable_error()->set_error_msg(rc.GetMsg());
    }
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(resp.error().error_code() == 0,
                                         static_cast<StatusCode>(resp.error().error_code()),
                                         "Decrease reference failed");
    GetWorkerTimeCost().Append("DecreaseReference", timer.ElapsedMilliSecond());
    VLOG(1) << FormatString("[Ref] DecreaseReference finish. The operations of worker DecreaseReference %s",
                            GetWorkerTimeCost().GetInfo());
    return Status::OK();
}

Status WorkerOCServiceImpl::ReconcileShmRef(const ReconcileShmRefReqPb &req, ReconcileShmRefRspPb &resp)
{
    ScopedRequestContext ctx;
    Timer timer;
    std::string tenantId;
    bool exist;
    auto clientId = ClientKey::Intern(req.client_id());
    std::string authTenantId = worker::ClientManager::Instance().GetAuthTenantIdByClientId(clientId, exist);
    CHECK_FAIL_RETURN_STATUS(exist, K_INVALID, FormatString("Client %s not found", req.client_id()));
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(AuthenticateRequest(requestAuthenticator_, req, authTenantId, tenantId),
                                     "Authenticate failed");
    BthreadReadGuard noRecon;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        ValidateWorkerState(noRecon, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime()),
        "validate worker state failed");

    std::vector<ShmKey> confirmedExpiredShmIds;
    confirmedExpiredShmIds.reserve(req.confirmed_expired_shm_ids_size());
    std::transform(req.confirmed_expired_shm_ids().begin(), req.confirmed_expired_shm_ids().end(),
                   std::back_inserter(confirmedExpiredShmIds), [](const auto &shmId) { return ShmKey::Intern(shmId); });
    std::vector<ShmKey> maybeExpiredShmIds;
    if (!confirmedExpiredShmIds.empty() && transfer::UsesHixl(transfer::WorkerAscendType())) {
        CHECK_FAIL_RETURN_STATUS(tenantId == authTenantId, K_NOT_AUTHORIZED,
                                 "HIXL reconciliation requires the registered tenant");
        memoryRefTable_->ReleaseConfirmedHixlWrites(clientId, confirmedExpiredShmIds);
    }
    memoryRefTable_->ReconcileClientShmRefs(clientId, confirmedExpiredShmIds, maybeExpiredShmIds);
    for (const auto &shmId : maybeExpiredShmIds) {
        resp.add_maybe_expired_shm_ids(shmId);
    }
    GetWorkerTimeCost().Append("ReconcileShmRef", timer.ElapsedMilliSecond());
    return Status::OK();
}

Status WorkerOCServiceImpl::ReleaseGRefs(const ReleaseGRefsReqPb &req, ReleaseGRefsRspPb &resp)
{
    ScopedRequestContext ctx;
    BthreadReadGuard noRecon;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        ValidateWorkerState(noRecon, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime()),
        "validate worker state failed");

    return gRefProc_->ReleaseGRefs(req, resp);
}

Status WorkerOCServiceImpl::GIncreaseRef(const GIncreaseReqPb &req, GIncreaseRspPb &resp)
{
    ScopedRequestContext ctx;
    BthreadReadGuard noRecon;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        ValidateWorkerState(noRecon, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime()),
        "validate worker state failed");

    return gRefProc_->GIncreaseRef(req, resp);
}

Status WorkerOCServiceImpl::GDecreaseRef(const GDecreaseReqPb &req, GDecreaseRspPb &resp)
{
    ScopedRequestContext ctx;
    BthreadReadGuard noRecon;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        ValidateWorkerState(noRecon, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime()),
        "validate worker state failed");

    return gRefProc_->GDecreaseRef(req, resp);
}

Status WorkerOCServiceImpl::RemoveMetaFromMaster(const std::list<std::string> &objectKeysRemove,
                                                 master::RemoveMetaReqPb::Cause removeCause)
{
    VLOG(1) << "RemoveMetaFromMaster start. object list:" << VectorToString(objectKeysRemove)
            << ", removeCause:" << removeCause;
    PerfPoint pointMeta(PerfKey::WORKER_REMOVE_META);

    // Group ObjectKeys by master
    std::vector<std::string> objectKeys(objectKeysRemove.begin(), objectKeysRemove.end());
    auto grouped = metadataRoute_.GroupOwners(objectKeys);
    AppendRouteFailures(grouped);
    auto &objKeysGrpByMaster = grouped.groups;

    // Send requests for each master
    for (auto &item : objKeysGrpByMaster) {
        const HostPort &masterAddr = item.first;
        std::vector<std::string> &currentObjectKeysRemove = item.second;
        std::shared_ptr<WorkerMasterOCApi> workerMasterApi = workerMasterApiManager_->GetWorkerMasterApi(masterAddr);
        if (workerMasterApi == nullptr) {
            LOG(WARNING) << "get master api failed. masterAddr=" << masterAddr.ToString();
            continue;
        }
        RemoveMetaReqPb req;
        req.set_version(UINT64_MAX);
        req.set_address(localAddress_.ToString());
        req.set_cause(removeCause);
        *req.mutable_ids() = { currentObjectKeysRemove.begin(), currentObjectKeysRemove.end() };
        RemoveMetaRspPb rsp;
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(workerMasterApi->RemoveMeta(req, rsp), "RemoveMeta failed.");
    }
    pointMeta.Record();
    VLOG(1) << "RemoveMetaFromMaster end";
    return Status::OK();
}

Status WorkerOCServiceImpl::DeleteAllCopy(const DeleteAllCopyReqPb &req, DeleteAllCopyRspPb &resp)
{
    ScopedRequestContext ctx;
    BthreadReadGuard noRecon;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        ValidateWorkerState(noRecon, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime()),
        "validate worker state failed");
    PerfPoint point(PerfKey::WORKER_DELETE_OBJECT);
    if (req.are_device_objects()) {
        return DeleteDevObjects(req, resp);
    }
    return deleteProc_->DeleteAllCopy(req, resp);
}

Status WorkerOCServiceImpl::DeleteCopyNotification(const DeleteObjectReqPb &req, DeleteObjectRspPb &rsp)
{
    ScopedRequestContext ctx;
    return deleteProc_->DeleteCopyNotification(req, rsp);
}

Status WorkerOCServiceImpl::InvalidateBuffer(const InvalidateBufferReqPb &req, InvalidateBufferRspPb &rsp)
{
    ScopedRequestContext ctx;
    Timer timer;
    BthreadReadGuard noRecon;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        ValidateWorkerState(noRecon, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime()),
        "validate worker state failed");
    std::string tenantId;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(worker::Authenticate(requestAuthenticator_, req, tenantId),
                                     "Authenticate failed.");
    LOG(INFO) << FormatString("InvalidateBuffer begin, cliendId: %s, objectKey: %s", req.client_id(), req.object_key());
    (void)rsp;
    std::string namespaceUri = TenantAuthManager::ConstructNamespaceUriWithTenantId(tenantId, req.object_key());

    std::shared_ptr<SafeObjType> entry;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(objectTable_->Get(namespaceUri, entry), "worker objecttable get entry failed");
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(entry->WLock(true), "entry wlock failed");
    Raii unlock([&entry]() { entry->WUnlock(); });
    if (entry->Get() == nullptr) {
        LOG(WARNING) << FormatString("The memory of object %s has been removed, cannot invalidate.", namespaceUri);
        return Status::OK();
    }
    entry->Get()->stateInfo.SetCacheInvalid(true);
    if (entry->Get()->stateInfo.IsPrimaryCopy()) {
        std::list<std::string> objectKeysRemove{ namespaceUri };
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
            RemoveMetaFromMaster(objectKeysRemove, master::RemoveMetaReqPb::INVALID_BUFFER), "remove meta failed");
    }
    GetWorkerTimeCost().Append("Total InvalidateBuffer", timer.ElapsedMilliSecond());
    LOG(INFO) << FormatString("InvalidateBuffer end, clientId: %s. The operations of worker InvalidateBuffer %s",
                              req.client_id(), GetWorkerTimeCost().GetInfo());
    return Status::OK();
}

Status WorkerOCServiceImpl::QueryGlobalRefNum(const QueryGlobalRefNumReqPb &req, QueryGlobalRefNumRspCollectionPb &rsp)
{
    ScopedRequestContext ctx;
    BthreadReadGuard noRecon;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        ValidateWorkerState(noRecon, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime()),
        "validate worker state failed");

    return gRefProc_->QueryGlobalRefNum(req, rsp);
}

Status WorkerOCServiceImpl::RecoveryClient(const ClientKey &clientId, const std::string &tenantId,
                                           const std::string &reqToken,
                                           const google::protobuf::RepeatedPtrField<google::protobuf::Any> &req)
{
    bool needConstructObjUri = !reqToken.empty() && TenantAuthManager::Instance()->AuthEnabled();
    for (const ::google::protobuf::Any &ext : req) {
        // Recovery the global reference info.
        if (ext.Is<GRefRecoveryPb>()) {
            GRefRecoveryPb gRefInfos;
            ext.UnpackTo(&gRefInfos);
            std::vector<std::string> objectKeys;
            objectKeys.reserve(gRefInfos.object_keys_size());
            for (const auto &objKey : gRefInfos.object_keys()) {
                // client ref table obj key contain tenantId.
                std::string objNameSpaceUri = objKey;
                if (needConstructObjUri) {
                    objNameSpaceUri = TenantAuthManager::ConstructNamespaceUriWithTenantId(tenantId, objKey);
                }
                objectKeys.emplace_back(std::move(objNameSpaceUri));
            }
            std::vector<std::string> failedIncIds;
            std::vector<std::string> firstIncIds;
            RETURN_IF_NOT_OK(globalRefTable_->GIncreaseRef(clientId, objectKeys, failedIncIds, firstIncIds));
        }
    }
    return Status::OK();
}

Status WorkerOCServiceImpl::DeleteObject(const std::string &objectKey, uint64_t version, DeleteEligibility eligibility)
{
    std::shared_ptr<SafeObjType> entry;
    RETURN_IF_NOT_OK(objectTable_->Get(objectKey, entry));
    ObjectKV objectKV(objectKey, *entry);
    auto func = [this, &objectKV, version, eligibility] {
        uint64_t currentVersion = objectKV.GetObjEntry()->GetCreateTime();
        if (version > 0 && version != currentVersion) {
            LOG(WARNING) << FormatString(
                "[ObjectKey %s] version not match, try delete version is %zu but current version is %zu, skip "
                "delete",
                objectKV.GetObjKey(), version, currentVersion);
            return Status::OK();
        }
        const auto &state = objectKV.GetObjEntry()->stateInfo;
        // A queued Get cleanup can outlive migration confirmation without a version change.
        if (eligibility == DeleteEligibility::DEFERRED_GET_CLEANUP && !state.IsEligibleForDeferredGetCleanup()) {
            VLOG(1) << "[ObjectKey " << objectKV.GetObjKey() << "] Skip obsolete Get cleanup, version: "
                    << currentVersion;
            return Status::OK();
        }
        return deleteProc_->ClearObject(objectKV);
    };
    if (entry->IsWLockedByCurrentThread()) {
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(func(),
                                         FormatString("[ObjectKey %s] ClearObjectAndDelL2cache failed.", objectKey));
    } else {
        RETURN_IF_NOT_OK(entry->WLock());
        Raii unlock([&entry]() { entry->WUnlock(); });
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(func(),
                                         FormatString("[ObjectKey %s] ClearObjectAndDelL2cache failed.", objectKey));
    }
    return Status::OK();
}

void WorkerOCServiceImpl::BatchLock(const std::vector<std::string> &objectKeys,
                                    std::map<std::string, std::shared_ptr<SafeObjType>> &lockedEntries)
{
    std::set<std::string> needLock{ objectKeys.begin(), objectKeys.end() };
    for (const auto &objectKey : needLock) {
        std::shared_ptr<SafeObjType> entry;
        if (objectTable_->Get(objectKey, entry).IsOk() && entry->WLock().IsOk()) {
            (void)lockedEntries.emplace(objectKey, std::move(entry));
        }
    }
}

namespace {
constexpr int NO_LOCK_NUM = 0;
constexpr int WRITE_LOCK_NUM = 1;
constexpr int READ_LOCK_NUM = 2;

/**
 * @brief Wake up the waiting lock.
 * @param[in] pointer Shared memory pointer.
 * @return O means success.
 */
long FutexWake(uint32_t *pointer)
{
    return syscall(SYS_futex, pointer, FUTEX_WAKE, INT_MAX, nullptr, nullptr, 0);
}
}  // namespace

Status WorkerOCServiceImpl::TryUnShmQueueLatch(uint32_t lockId)
{
    VLOG(1) << FormatString("Try to unlock lockId : %u", lockId);
    std::shared_ptr<ShmCircularQueue> circularQueue;
    {
        size_t index = static_cast<size_t>(lockId) / SHM_QUEUE_SLOT_NUM;
        std::lock_guard<std::mutex> lock(circularQueueMutex_);
        auto queueSize = circularQueueManager_.size();
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(queueSize > 0, K_RUNTIME_ERROR, "Can not find any queue in use.");
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
            index < queueSize, K_RUNTIME_ERROR,
            FormatString("The index out of range, queueSize %zu, index %zu", queueSize, index));
        circularQueue = circularQueueManager_[index];
    }
    RETURN_RUNTIME_ERROR_IF_NULL(circularQueue);
    circularQueue->TrySharedUnlockByLockId(lockId % SHM_QUEUE_SLOT_NUM);
    return Status::OK();
}

void WorkerOCServiceImpl::TryUnlatch(void *pointer, int lockId)
{
    constexpr uint32_t BYTES = 0x8;
    uint32_t *flag = (uint32_t *)pointer;
    uint8_t *recorder = (uint8_t *)pointer + sizeof(uint32_t) + (lockId / BYTES);
    uint8_t addMask = 1 << (lockId % BYTES);
    uint8_t subMask = 0xFF ^ addMask;

    if (__atomic_fetch_and(recorder, subMask, __ATOMIC_SEQ_CST) & addMask) {
        uint32_t lockVal = __atomic_load_n(flag, __ATOMIC_RELAXED);
        if (lockVal == WRITE_LOCK_NUM) {
            uint32_t expectedVal = WRITE_LOCK_NUM;
            __atomic_compare_exchange_n(flag, &expectedVal, NO_LOCK_NUM, true, __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST);
            FutexWake(flag);
        } else {
            if (__atomic_sub_fetch(flag, READ_LOCK_NUM, __ATOMIC_SEQ_CST) == NO_LOCK_NUM) {
                FutexWake(flag);
            }
        }
    }
}

void WorkerOCServiceImpl::InitMetaSize()
{
    if (transfer::WorkerAscendType() == transfer::AscendTransferType::HCCS_FABRIC_MEM) {
        metadataSize_ = 0;
        return;
    }
    constexpr int alignment = 0x8;
    const uint32_t maxLockId = ClientManager::Instance().GetMaxShmLockId();
    metadataSize_ = maxLockId == 0 ? 0 : maxLockId / alignment + 1;
    metadataSize_ += sizeof(uint32_t) + sizeof(char);
    auto alignCeiling = [](uintptr_t addr, uintptr_t alignment) { return (addr + alignment - 1) & ~(alignment - 1); };
    metadataSize_ = alignCeiling(metadataSize_, FLAGS_memory_alignment);
}

size_t WorkerOCServiceImpl::GetMetadataSize() const
{
    return metadataSize_;
}

Status WorkerOCServiceImpl::GetCommittedMemberAddresses(std::vector<std::string> &addresses) const
{
    std::shared_ptr<const cluster::TopologySnapshot> snapshot;
    RETURN_IF_NOT_OK(membership_.GetSnapshot(snapshot));
    std::vector<std::string> candidate;
    candidate.reserve(snapshot->CommittedMembers().size());
    for (const auto *member : snapshot->CommittedMembers()) {
        candidate.emplace_back(member->identity.address);
    }
    addresses = std::move(candidate);
    return Status::OK();
}

Status WorkerOCServiceImpl::GetExpectedReconciliationCount(int &expectedCount) const
{
    std::vector<std::string> addresses;
    RETURN_IF_NOT_OK(GetCommittedMemberAddresses(addresses));
    expectedCount = static_cast<int>(addresses.size());
    return Status::OK();
}

Status WorkerOCServiceImpl::RevokeStartupHealth()
{
    startupHealthy_.store(false, std::memory_order_release);
    SetUnhealthy();
    return Status::OK();
}

Status WorkerOCServiceImpl::HandleTopologyServingFailure(const Status &failure)
{
    auto rollbackRc = RevokeStartupHealth();
    if (rollbackRc.IsError()) {
        return Status(rollbackRc.GetCode(), rollbackRc.GetMsg() + "; topology failure: " + failure.ToString());
    }
    if (IsTopologyPending(failure)) {
        LOG_EVERY_N(INFO, STARTUP_HEALTH_LOG_EVERY_COUNT)
            << "WORKER_STARTUP state=BLOCKED gate=topology reason=placement_pending detail=" << failure.ToString();
        return Status::OK();
    }
    return failure;
}

Status WorkerOCServiceImpl::StartTopologyHealthCoordinator()
{
    std::lock_guard<std::mutex> lock(topologyHealthMutex_);
    if (topologyHealthThread_ != nullptr) {
        return Status::OK();
    }
    topologyHealthStopping_ = false;
    RETURN_IF_EXCEPTION_OCCURS(
        topologyHealthThread_ = std::make_unique<Thread>([this] { RunTopologyHealthCoordinator(); }));
    topologyHealthThread_->set_name("TopologyHealth");
    return Status::OK();
}

void WorkerOCServiceImpl::StopTopologyHealthCoordinator()
{
    {
        std::lock_guard<std::mutex> lock(topologyHealthMutex_);
        topologyHealthStopping_ = true;
    }
    topologyHealthCv_.notify_all();
    if (topologyHealthThread_ != nullptr && topologyHealthThread_->joinable()) {
        topologyHealthThread_->join();
    }
    topologyHealthThread_.reset();
}

void WorkerOCServiceImpl::NotifyTopologyAvailability(bool allowBusiness)
{
    LOG(INFO) << "Notify topology availability: " << allowBusiness;
    {
        std::lock_guard<std::mutex> lock(topologyHealthMutex_);
        if (topologyHealthAvailabilityObserved_ && topologyHealthDesiredAdmission_ == allowBusiness) {
            if (!allowBusiness) {
                SetTopologyServingAdmission(false);
                SetUnhealthy();
            }
            return;
        }
        topologyHealthAvailabilityObserved_ = true;
        topologyHealthDesiredAdmission_ = allowBusiness;
        ++topologyHealthGeneration_;
        topologyHealthRefreshPending_ = true;
        if (!allowBusiness) {
            // Isolation must reject new RPCs before the asynchronous health-state refresh starts. On recovery the
            // admission bit stays closed until the coordinator has revalidated health. An initial or
            // duplicate serving notification must not transiently close an already healthy Worker.
            SetTopologyServingAdmission(false);
            startupHealthy_.store(false, std::memory_order_release);
            SetUnhealthy();
        }
    }
    topologyHealthCv_.notify_all();
}

void WorkerOCServiceImpl::RunTopologyHealthCoordinator()
{
    std::unique_lock<std::mutex> stateLock(topologyHealthMutex_);
    while (!topologyHealthStopping_) {
        topologyHealthCv_.wait(stateLock,
                               [this] { return topologyHealthStopping_ || topologyHealthRefreshPending_; });
        if (topologyHealthStopping_) {
            break;
        }
        const auto generation = topologyHealthGeneration_;
        const bool allowBusiness = topologyHealthDesiredAdmission_;
        topologyHealthRefreshPending_ = false;
        stateLock.unlock();

        Status rc;
        bool reconciled = false;
        if (allowBusiness) {
            rc = RefreshStartupHealth();
            reconciled = rc.IsOk() && startupHealthy_.load(std::memory_order_acquire);
        } else {
            std::lock_guard<std::mutex> publicationLock(healthStateMutex_);
            rc = RevokeStartupHealth();
            reconciled = rc.IsOk();
        }

        stateLock.lock();
        if (topologyHealthStopping_) {
            break;
        }
        if (generation != topologyHealthGeneration_) {
            continue;
        }
        if (allowBusiness && reconciled) {
            // The generation lock makes the final admission commit atomic with respect to a newer Engine callback.
            SetTopologyServingAdmission(true);
        }
        topologyHealthProcessedGeneration_ = generation;
        if (!reconciled) {
            LOG_EVERY_N(WARNING, STARTUP_HEALTH_LOG_EVERY_COUNT)
                << "Topology health coordination retrying, detail: " << rc.ToString();
        }
        if (!allowBusiness && reconciled) {
            continue;
        }
        topologyHealthCv_.wait_for(stateLock, TOPOLOGY_HEALTH_RETRY_INTERVAL, [this, generation] {
            return topologyHealthStopping_ || generation != topologyHealthGeneration_;
        });
        if (!topologyHealthStopping_ && generation == topologyHealthGeneration_) {
            // Keep validating local membership and placement after startup; these can change without an availability
            // level transition and must still close in-process health and admission.
            topologyHealthRefreshPending_ = true;
        }
    }
}

Status WorkerOCServiceImpl::RefreshStartupHealth()
{
    std::lock_guard<std::mutex> lock(healthStateMutex_);
    if (!healthStateUpdatesEnabled_.load(std::memory_order_acquire)) {
        return Status::OK();
    }
    if (!reconciliationReady_.load(std::memory_order_acquire)) {
        LOG_EVERY_N(INFO, STARTUP_HEALTH_LOG_EVERY_COUNT)
            << "WORKER_STARTUP state=BLOCKED gate=reconciliation reason=incomplete startup_healthy="
            << (startupHealthy_.load(std::memory_order_acquire) ? "true" : "false");
        return Status::OK();
    }
    auto rc = topologyEngine_->CheckLocalServingReady(TOPOLOGY_READINESS_PROBE_KEY);
    if (rc.IsError()) {
        return HandleTopologyServingFailure(rc);
    }
    if (startupHealthy_.load(std::memory_order_acquire)) {
        return Status::OK();
    }

    RETURN_IF_NOT_OK(SetHealthy());
    rc = topologyEngine_->CheckLocalServingReady(TOPOLOGY_READINESS_PROBE_KEY);
    if (rc.IsError()) {
        return HandleTopologyServingFailure(rc);
    }
    startupHealthy_.store(true, std::memory_order_release);
    LOG(INFO) << "WORKER_STARTUP state=READY reconciliation_ready=true topology_ready=true startup_healthy=true";
    return Status::OK();
}

Status WorkerOCServiceImpl::ReconcileMembershipChange()
{
    std::set<std::string> masterAddresses;
    std::vector<std::string> committedAddresses;
    RETURN_IF_NOT_OK(GetCommittedMemberAddresses(committedAddresses));
    masterAddresses.insert(committedAddresses.begin(), committedAddresses.end());
    // The local metadata master still participates while this member is transitioning through restart admission.
    masterAddresses.emplace(localAddress_.ToString());
    CHECK_FAIL_RETURN_STATUS(!masterAddresses.empty(), K_NOT_READY,
                             "No committed metadata owner is available for restart reconciliation");
    const int64_t eventTimestamp = std::chrono::system_clock::now().time_since_epoch().count();
    for (const auto &masterAddress : masterAddresses) {
        LOG_IF_ERROR(ScheduleReconciliationRequest(masterAddress, eventTimestamp),
                     "Failed to schedule restart reconciliation with metadata owner " + masterAddress);
    }
    return Status::OK();
}

Status WorkerOCServiceImpl::ScheduleReconciliationRequest(const std::string &masterAddress, int64_t eventTimestamp)
{
    CHECK_FAIL_RETURN_STATUS(threadPool_ != nullptr && workerMasterApiManager_ != nullptr, K_NOT_READY,
                             "Reconciliation runtime is unavailable");
    HostPort address;
    RETURN_IF_NOT_OK(address.ParseString(masterAddress));
    auto api = workerMasterApiManager_->GetWorkerMasterApi(address);
    CHECK_FAIL_RETURN_STATUS(api != nullptr, K_NOT_READY, "Getting metadata owner API failed: " + masterAddress);
    auto traceId = Trace::Instance().GetTraceID();
    RETURN_IF_EXCEPTION_OCCURS(threadPool_->Execute([api = std::move(api), eventTimestamp, traceId, masterAddress] {
        TraceGuard traceGuard = Trace::Instance().SetTraceNewID(traceId);
        ReconciliationQueryPb req;
        ReconciliationRspPb rsp;
        req.set_event_timestamp(eventTimestamp);
        LOG_IF_ERROR(api->ReconcileMembershipChange(req, rsp),
                     FormatString("WORKER_STARTUP state=BLOCKED gate=reconciliation peer=%s reason=request_failed",
                                  masterAddress));
    }));
    return Status::OK();
}

bool WorkerOCServiceImpl::HaveAsyncTasksRunning()
{
    if (asyncSendManager_ == nullptr) {
        return false;
    }
    return !asyncSendManager_->IsAsyncTasksQueueEmpty();
}

bool WorkerOCServiceImpl::AsyncTaskHealth()
{
    if (asyncSendManager_ == nullptr) {
        return true;
    }
    return asyncSendManager_->CheckHealth();
}

void WorkerOCServiceImpl::RemoveAsyncTasks(const std::vector<std::string> &objectKeys)
{
    if (asyncSendManager_ == nullptr) {
        return;
    }
    for (const auto &objectKey : objectKeys) {
        asyncSendManager_->Remove(objectKey);
    }
}

std::vector<std::string> WorkerOCServiceImpl::StopAndGetAllUnfinishedObjects()
{
    if (asyncSendManager_ == nullptr) {
        return {};
    }
    asyncSendManager_->Stop();
    return asyncSendManager_->GetAllUnfinishedObjects();
}

Status WorkerOCServiceImpl::WhetherNonRestart()
{
    LOG(INFO) << "WORKER_STARTUP action=select_reconciliation"
              << " local_address=" << localAddress_.ToString()
              << " is_restart=" << isRestart_
              << " control_backend_available=" << controlBackendAvailableAtStartup_
              << " enable_reconciliation=" << FLAGS_enable_reconciliation;
    healthStateUpdatesEnabled_.store(true, std::memory_order_release);
    const bool isRestart = isRestart_;
    if (!isRestart || !controlBackendAvailableAtStartup_ || !FLAGS_enable_reconciliation) {
        LOG(INFO) << "WORKER_STARTUP action=skip_reconciliation"
                  << " reason=startup_conditions_do_not_require_reconciliation";
        reconciliationReady_.store(true, std::memory_order_release);
        RETURN_IF_NOT_OK(RefreshStartupHealth());
    } else {
        LOG(INFO) << "WORKER_STARTUP action=start_reconciliation";
        RETURN_IF_NOT_OK(ReconcileMembershipChange());
    }
    return Status::OK();
}

Status WorkerOCServiceImpl::ProbeUrmaConnectionToPeer(const HostPort &peerAddr, UrmaWriteFailure *failure)
{
    CHECK_FAIL_RETURN_STATUS(getProc_ != nullptr, K_NOT_READY, "Object cache get service is not ready.");
    ScopedRequestContext context;
    constexpr int64_t probeRpcTimeoutMs = 2'000;
    GetRequestContext()->reqTimeoutDuration.Init(probeRpcTimeoutMs);
    ApiDeadline::Instance().Reset();
    return getProc_->ProbeUbConnectionToPeer(peerAddr, failure);
}

Status WorkerOCServiceImpl::GiveUpReconciliation()
{
    RETURN_OK_IF_TRUE(startupHealthy_.load());
    if (reconciliationReady_.load(std::memory_order_acquire)) {
        return Status::OK();
    }
    const bool isRestart = isRestart_;
    if (!isRestart || !controlBackendAvailableAtStartup_) {
        return Status::OK();
    }
    if (!FLAGS_enable_reconciliation) {
        LOG_FIRST_N(INFO, 1) << "enable_reconciliation is false, set worker healthy";
        return Status::OK();
    }

    static const int64_t MAX_WAIT_TIME_SEC = 60;  // 60s
    auto waitMs =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::seconds(MAX_WAIT_TIME_SEC)).count();
    INJECT_POINT("WorkerOCServiceImpl.GiveUpReconciliation.setHealthFile", [&waitMs](int waitTimeMs) {
        waitMs = waitTimeMs;
        return Status::OK();
    });

    BthreadWriteGuard haveRecon;
    haveRecon.Assign(&reconFlag_);
    bool rec = haveRecon.TryLockIfUnlocked();
    if (!rec) {
        return Status::OK();  // loop back and try again later
    }
    std::lock_guard<bthread::Mutex> reconciliationLock(reconciliationMutex_);
    Timer holdReconFlagTimer;
    std::string finishReason = "unknown";
    Raii logReconFlagCost([&holdReconFlagTimer, &finishReason, this]() {
        constexpr int logPerCount = 10;
        LOG_EVERY_N(INFO, logPerCount)
            << "WORKER_STARTUP state=WAITING gate=reconciliation reason=" << finishReason
            << " completed=" << numRecon_ << " check_elapsed_ms=" << holdReconFlagTimer.ElapsedMilliSecond();
    });
    bool shouldSetReady = false;
    RETURN_IF_NOT_OK(CheckGiveUpReconciliationAfterLock(waitMs, finishReason, shouldSetReady));
    if (!shouldSetReady) {
        return Status::OK();
    }

    RETURN_IF_NOT_OK(UpdateLocalNodeReady());
    reconciliationReady_.store(true, std::memory_order_release);
    return Status::OK();
}

Status WorkerOCServiceImpl::UpdateLocalNodeReady()
{
    return topologyEngine_->MarkReady();
}

Status WorkerOCServiceImpl::CheckGiveUpReconciliationAfterLock(int64_t waitMs, std::string &finishReason,
                                                               bool &shouldSetReady)
{
    static const int64_t MAX_WAIT_TIME_SEC = 60;  // 60s
    int hashWorkerNum = 0;
    RETURN_IF_NOT_OK(GetExpectedReconciliationCount(hashWorkerNum));
    // no need to set health or not ready to set health
    if (startupHealthy_) {
        finishReason = "startup_already_healthy";
        return Status::OK();
    }
    if (numRecon_ < hashWorkerNum && GetSteadyClockTimeStampMs() - lastReconTime_ <= waitMs) {
        finishReason = FormatString("reconciliation_incomplete expected=%d", hashWorkerNum);
        return Status::OK();
    }
    if (!topologyEngine_->HasEstablishedMemberLease()) {
        finishReason = "initial_keepalive_pending";
        return Status::OK();
    }
    shouldSetReady = true;
    if (numRecon_ < hashWorkerNum) {
        finishReason = FormatString("reconciliation_timeout expected=%d", hashWorkerNum);
        LOG(ERROR) << "WORKER_STARTUP state=RECONCILIATION_TIMEOUT gate=reconciliation completed=" << numRecon_
                   << " expected=" << hashWorkerNum << " timeout_s=" << MAX_WAIT_TIME_SEC << " action=give_up";
    } else {
        finishReason = FormatString("reconciliation_complete expected=%d", hashWorkerNum);
    }
    return Status::OK();
}

Status WorkerOCServiceImpl::PublishDeviceObject(const PublishDeviceObjectReqPb &req, PublishDeviceObjectRspPb &resp,
                                                std::vector<RpcMessage> payloads)
{
    ScopedRequestContext ctx;
    std::string tenantId;
    auto clientId = ClientKey::Intern(req.client_id());
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(worker::Authenticate(requestAuthenticator_, req, tenantId),
                                     "Authenticate failed.");
    std::vector<ShmKey> shmUnits = { ShmKey::Intern(req.shm_id()) };
    RETURN_IF_NOT_OK(
        WorkerOcServiceCrudCommonApi::CheckShmUnitByTenantId(tenantId, clientId, shmUnits, memoryRefTable_));
    PerfPoint point(PerfKey::WORKER_PUBLISH_OBJECT);
    BthreadReadGuard noRecon;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        ValidateWorkerState(noRecon, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime()),
        "validate worker state failed");
    const std::string &objectKey = req.dev_object_key();
    std::string namespaceUri = TenantAuthManager::ConstructNamespaceUriWithTenantId(tenantId, objectKey);

    LOG(INFO) << FormatString("DeviceObj[%s, Sz: %zu] is being publishing by client[%s]", objectKey, req.data_size(),
                              clientId);
    (void)resp;
    return workerDevOcManager_->PublishDeviceObject(namespaceUri, req, payloads);
}

Status WorkerOCServiceImpl::GetDeviceObject(
    std::shared_ptr<ServerUnaryWriterReader<GetDeviceObjectRspPb, GetDeviceObjectReqPb>> serverApi)
{
    ScopedRequestContext ctx;
    BthreadReadGuard noRecon;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        ValidateWorkerState(noRecon, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime()),
        "validate worker state failed");
    GetDeviceObjectReqPb req;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(serverApi->Read(req), "serverApi read request failed");
    std::string tenantId;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(worker::Authenticate(requestAuthenticator_, req, tenantId),
                                     "Authenticate failed.");
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(Validator::IsBatchSizeUnderLimit(req.device_object_keys_size()),
                                         StatusCode::K_INVALID, "invalid object size");

    auto clientId = ClientKey::Intern(req.client_id());
    auto objectKeys = TenantAuthManager::ConstructNamespaceUriWithTenantId(tenantId, req.device_object_keys());
    LOG(INFO) << "GetDeviceObject start from client:" << clientId << ", objects: " << VectorToString(objectKeys);
    int64_t subTimeout = req.sub_timeout();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(Validator::IsInNonNegativeInt32(subTimeout), K_RUNTIME_ERROR,
                                         "SubTimeout is out of range.");

    int64_t remainingUs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        remainingUs > 0, K_RPC_DEADLINE_EXCEEDED,
        FormatString("RPC deadline exceeded before dispatch, remaining %ld us.", remainingUs));
    std::string traceID = Trace::Instance().GetTraceID();
    auto dispatchTime = std::chrono::steady_clock::now();
    threadPool_->Execute([objectKeys, serverApi, subTimeout, clientId, remainingUs, dispatchTime, this,
                          traceID]() mutable {
        TraceGuard traceGuard = Trace::Instance().SetTraceNewID(traceID);
        LOG(INFO) << "Processing GetDeviceObject, threads Statistics: " << threadPool_->GetStatistics();
        auto initRc = InitTimeoutsFromDispatch(remainingUs, dispatchTime);
        if (initRc.IsError()) {
            LOG(ERROR) << initRc.GetMsg();
            LOG_IF_ERROR(serverApi->SendStatus(initRc), "Send status failed");
            return;
        }
        workerDevOcManager_->ProcessGetDeviceObjectRequest(objectKeys, serverApi, subTimeout, clientId);
        LOG(INFO) << "Process GetDeviceObject done, threads Statistics: " << threadPool_->GetStatistics();
    });
    return Status::OK();
}

Status WorkerOCServiceImpl::PutP2PMeta(const PutP2PMetaReqPb &req, PutP2PMetaRspPb &resp)
{
    ScopedRequestContext ctx;
    PerfPoint point(PerfKey::WORKER_PUT_P2PMETA);
    std::string tenantId;
    CHECK_FAIL_RETURN_STATUS(req.dev_obj_meta_size() > 0 && req.dev_obj_meta(0).locations_size() > 0, K_INVALID,
                             "The device meta and locations cannot be empty.");
    const auto &clientId = req.dev_obj_meta(0).locations().begin()->client_id();
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(worker::Authenticate(requestAuthenticator_, req, tenantId, clientId),
                                     "Authenticate failed.");
    std::shared_ptr<WorkerMasterOCApi> workerMasterApi;
    RETURN_IF_NOT_OK(workerMasterApiManager_->GetWorkerMasterApi(P2P_DEFAULT_MASTER, workerMasterApi));
    PutP2PMetaReqPb reqCopy = req;
    reqCopy.set_worker_address(localAddress_.ToString());

    // Time complexity O(n), because in putp2pmeta, each obj_meta has only one location
    for (auto &dev_obj_meta : *reqCopy.mutable_dev_obj_meta()) {
        for (auto &location : *dev_obj_meta.mutable_locations()) {
            location.set_worker_ip(localAddress_.Host());
        }
    }
    return workerMasterApi->PutP2PMeta(reqCopy, resp);
}

Status WorkerOCServiceImpl::SubscribeReceiveEvent(
    std::shared_ptr<ServerUnaryWriterReader<SubscribeReceiveEventRspPb, SubscribeReceiveEventReqPb>> serverApi)
{
    ScopedRequestContext ctx;
    PerfPoint point(PerfKey::WORKER_SUBSCRIBE_EVENT);
    BthreadReadGuard noRecon;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        ValidateWorkerState(noRecon, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime()),
        "validate worker state failed");
    SubscribeReceiveEventReqPb req;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(serverApi->Read(req), "serverApi read request failed");
    std::string tenantId;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(worker::Authenticate(requestAuthenticator_, req, tenantId, req.src_client_id()),
                                     "Authenticate failed.");
    int64_t remainingUs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        remainingUs > 0, K_RPC_DEADLINE_EXCEEDED,
        FormatString("RPC deadline exceeded before dispatch, remaining %ld us.", remainingUs));
    std::string traceID = Trace::Instance().GetTraceID();
    auto dispatchTime = std::chrono::steady_clock::now();
    devThreadPool_->Execute([=]() mutable {
        TraceGuard traceGuard = Trace::Instance().SetTraceNewID(traceID);
        LOG(INFO) << "Worker processes SubscribeReceiveEvent from srcClientId: " << req.src_client_id()
                  << ", src_device_id: " << req.src_device_id()
                  << ", threads Statistics: " << devThreadPool_->GetStatistics();
        auto initRc = InitTimeoutsFromDispatch(remainingUs, dispatchTime);
        if (initRc.IsError()) {
            LOG(ERROR) << initRc.GetMsg();
            LOG_IF_ERROR(serverApi->SendStatus(initRc), "Send status failed");
            return;
        }
        req.set_worker_ip(localAddress_.Host());
        LOG_IF_ERROR(workerDevOcManager_->ProcessSubscribeReceiveEventRequest(req, serverApi),
                     "Process SubscribeReceiveEvent failed");
        LOG(INFO) << "Process SubscribeReceiveEvent done";
    });
    return Status::OK();
}

Status WorkerOCServiceImpl::GetP2PMeta(
    std::shared_ptr<ServerUnaryWriterReader<GetP2PMetaRspPb, GetP2PMetaReqPb>> serverApi)
{
    ScopedRequestContext ctx;
    PerfPoint point(PerfKey::WORKER_GET_P2PMEATA);
    BthreadReadGuard noRecon;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        ValidateWorkerState(noRecon, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime()),
        "validate worker state failed");
    GetP2PMetaReqPb req;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(serverApi->Read(req), "serverApi read request failed");
    std::string tenantId;
    CHECK_FAIL_RETURN_STATUS(req.dev_obj_meta_size() > 0 && req.dev_obj_meta(0).locations_size() > 0, K_INVALID,
                             "The device meta and locations cannot be empty.");
    const auto &clientId = req.dev_obj_meta(0).locations().begin()->client_id();
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(worker::Authenticate(requestAuthenticator_, req, tenantId, clientId),
                                     "Authenticate failed.");
    int64_t remainingUs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        remainingUs > 0, K_RPC_DEADLINE_EXCEEDED,
        FormatString("RPC deadline exceeded before dispatch, remaining %ld us.", remainingUs));
    std::string traceID = Trace::Instance().GetTraceID();
    auto dispatchTime = std::chrono::steady_clock::now();
    devThreadPool_->Execute([=]() mutable {
        TraceGuard traceGuard = Trace::Instance().SetTraceNewID(traceID);
        std::stringstream allKeys;
        bool first = true;
        for (const auto &dev_obj_meta : *req.mutable_dev_obj_meta()) {
            if (!first) {
                allKeys << ", ";
            }
            allKeys << dev_obj_meta.object_key();
            first = false;
        }
        LOG(INFO) << FormatString("Worker processes GetP2PMeta from client: %s, allKeys: [%s], threads Statistics: %s",
                                  clientId, allKeys.str(), devThreadPool_->GetStatistics());
        auto initRc = InitTimeoutsFromDispatch(remainingUs, dispatchTime);
        if (initRc.IsError()) {
            LOG(ERROR) << initRc.GetMsg();
            LOG_IF_ERROR(serverApi->SendStatus(initRc), "Send status failed");
            return;
        }
        for (auto &dev_obj_meta : *req.mutable_dev_obj_meta()) {
            for (auto &location : *dev_obj_meta.mutable_locations()) {
                location.set_worker_ip(localAddress_.Host());
            }
        }
        req.set_worker_address(localAddress_.ToString());
        LOG_IF_ERROR(workerDevOcManager_->ProcessGetP2PMetaRequest(req, serverApi), "Process GetP2PMeta failed");
        LOG(INFO) << "Process GetP2PMeta done";
    });
    return Status::OK();
}

Status WorkerOCServiceImpl::SendRootInfo(const SendRootInfoReqPb &req, SendRootInfoRspPb &resp)
{
    ScopedRequestContext ctx;
    std::string tenantId;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(worker::Authenticate(requestAuthenticator_, req, tenantId, req.dst_client_id()),
                                     "Authenticate failed.");
    std::shared_ptr<WorkerMasterOCApi> workerMasterApi;
    RETURN_IF_NOT_OK(workerMasterApiManager_->GetWorkerMasterApi(P2P_DEFAULT_MASTER, workerMasterApi));
    SendRootInfoReqPb reqCopy = req;
    return workerMasterApi->SendRootInfo(reqCopy, resp);
}

Status WorkerOCServiceImpl::RecvRootInfo(
    std::shared_ptr<ServerUnaryWriterReader<RecvRootInfoRspPb, RecvRootInfoReqPb>> serverApi)
{
    ScopedRequestContext ctx;
    BthreadReadGuard noRecon;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        ValidateWorkerState(noRecon, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime()),
        "validate worker state failed");
    RecvRootInfoReqPb req;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(serverApi->Read(req), "serverApi read request failed");
    std::string tenantId;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(worker::Authenticate(requestAuthenticator_, req, tenantId, req.src_client_id()),
                                     "Authenticate failed.");
    int64_t remainingUs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        remainingUs > 0, K_RPC_DEADLINE_EXCEEDED,
        FormatString("RPC deadline exceeded before dispatch, remaining %ld us.", remainingUs));
    std::string traceID = Trace::Instance().GetTraceID();
    auto dispatchTime = std::chrono::steady_clock::now();
    devThreadPool_->Execute([=]() mutable {
        TraceGuard traceGuard = Trace::Instance().SetTraceNewID(traceID);
        LOG(INFO) << "Worker processes RecvRootInfo from srcClientId: " << req.src_device_id()
                  << ", src_device_id: " << req.src_device_id()
                  << ", threads Statistics: " << devThreadPool_->GetStatistics();
        auto initRc = InitTimeoutsFromDispatch(remainingUs, dispatchTime);
        if (initRc.IsError()) {
            LOG(ERROR) << initRc.GetMsg();
            LOG_IF_ERROR(serverApi->SendStatus(initRc), "Send status failed");
            return;
        }
        LOG_IF_ERROR(workerDevOcManager_->ProcessRecvRootInfoRequest(req, serverApi),
                     "Process RecvRootInfo failed");
        LOG(INFO) << "Process RecvRootInfo done";
    });
    return Status::OK();
}

Status WorkerOCServiceImpl::AckRecvFinish(const AckRecvFinishReqPb &req, AckRecvFinishRspPb &resp)
{
    ScopedRequestContext ctx;
    std::string tenantId;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(worker::Authenticate(requestAuthenticator_, req, tenantId, req.dst_client_id()),
                                     "Authenticate failed.");
    std::shared_ptr<WorkerMasterOCApi> workerMasterApi;
    RETURN_IF_NOT_OK(workerMasterApiManager_->GetWorkerMasterApi(P2P_DEFAULT_MASTER, workerMasterApi));
    AckRecvFinishReqPb reqCopy = req;
    return workerMasterApi->AckRecvFinish(reqCopy, resp);
}

Status WorkerOCServiceImpl::RemoveP2PLocation(const RemoveP2PLocationReqPb &req, RemoveP2PLocationRspPb &resp)
{
    ScopedRequestContext ctx;
    std::shared_ptr<WorkerMasterOCApi> workerMasterApi;
    RETURN_IF_NOT_OK(workerMasterApiManager_->GetWorkerMasterApi(P2P_DEFAULT_MASTER, workerMasterApi));
    RemoveP2PLocationReqPb reqCopy = req;
    return workerMasterApi->RemoveP2PLocation(reqCopy, resp);
}

Status WorkerOCServiceImpl::GetDataInfo(
    std::shared_ptr<ServerUnaryWriterReader<GetDataInfoRspPb, GetDataInfoReqPb>> serverApi)
{
    ScopedRequestContext ctx;
    BthreadReadGuard noReconciliation;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        ValidateWorkerState(noReconciliation, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime()),
        "validate worker state failed");
    GetDataInfoReqPb req;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(serverApi->Read(req), "serverApi read request failed");
    std::string tenantId;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(worker::Authenticate(requestAuthenticator_, req, tenantId),
                                     "Authenticate failed.");
    auto objectKey = req.object_key();
    int64_t subTimeout = req.sub_timeout();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(Validator::IsInNonNegativeInt32(subTimeout), K_RUNTIME_ERROR,
                                         "SubTimeout is out of range.");
    int64_t remainingUs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
        remainingUs > 0, K_RPC_DEADLINE_EXCEEDED,
        FormatString("RPC deadline exceeded before dispatch, remaining %ld us.", remainingUs));
    std::string traceID = Trace::Instance().GetTraceID();
    auto dispatchTime = std::chrono::steady_clock::now();
    devThreadPool_->Execute([=]() mutable {
        TraceGuard traceGuard = Trace::Instance().SetTraceNewID(traceID);
        LOG(INFO) << "Worker processes GetDataInfo from object: " << objectKey
                  << ", threads Statistics: " << devThreadPool_->GetStatistics();
        auto initRc = InitTimeoutsFromDispatch(remainingUs, dispatchTime);
        if (initRc.IsError()) {
            LOG(ERROR) << initRc.GetMsg();
            LOG_IF_ERROR(serverApi->SendStatus(initRc), "Send status failed");
            return;
        }
        LOG_IF_ERROR(workerDevOcManager_->ProcessGetDataInfoRequest(req, serverApi, subTimeout),
                     "Process GetDataInfo failed");
        LOG(INFO) << "Process GetDataInfo done";
    });
    return Status::OK();
}

Status WorkerOCServiceImpl::WaitInit()
{
    return initOkFuture_.get();
}

Status WorkerOCServiceImpl::GetObjMetaInfo(const GetObjMetaInfoReqPb &req, GetObjMetaInfoRspPb &resp)
{
    BthreadReadGuard noReconciliation;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        ValidateWorkerState(noReconciliation, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime()),
        "validate worker state failed");
    return getProc_->GetObjMetaInfo(req, resp);
}

Status WorkerOCServiceImpl::QuerySize(const QuerySizeReqPb &req, QuerySizeRspPb &rsp)
{
    ScopedRequestContext ctx;
    BthreadReadGuard noReconciliation;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        ValidateWorkerState(noReconciliation, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime()),
        "validate worker state failed");
    return getProc_->QuerySize(req, rsp);
}

Status WorkerOCServiceImpl::Exist(const ExistReqPb &req, ExistRspPb &rsp)
{
    ScopedRequestContext ctx;
    METRIC_TIMER(metrics::KvMetricId::WORKER_PROCESS_EXIST_LATENCY);
    BthreadReadGuard noReconciliation;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        ValidateWorkerState(noReconciliation, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime()),
        "validate worker state failed");
    PerfPoint perfPoint(PerfKey::WORKER_EXIST);
    return getProc_->Exist(req, rsp);
}

Status WorkerOCServiceImpl::Expire(const ExpireReqPb &req, ExpireRspPb &rsp)
{
    ScopedRequestContext ctx;
    BthreadReadGuard noReconciliation;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        ValidateWorkerState(noReconciliation, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime()),
        "validate worker state failed");
    return expireProc_->Expire(req, rsp);
}

Status WorkerOCServiceImpl::GetMetaInfo(const GetMetaInfoReqPb &req, GetMetaInfoRspPb &rsp)
{
    BthreadReadGuard noReconciliation;
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        ValidateWorkerState(noReconciliation, GetRequestContext()->reqTimeoutDuration.CalcRemainingTime()),
        "validate worker state failed");
    return getProc_->GetMetaInfo(req, rsp);
};

Status WorkerOCServiceImpl::GetHashRing(const GetHashRingReqPb &req, GetHashRingRspPb &rsp)
{
    ScopedRequestContext ctx;
    RETURN_RUNTIME_ERROR_IF_NULL(requestAuthenticator_);
    RETURN_RUNTIME_ERROR_IF_NULL(topologyEngine_);
    // The RPC entry only checks that a token is present, so the token itself must be verified here.
    if (!req.token().empty()) {
        std::string tenantId;
        RETURN_IF_NOT_OK(worker::AuthenticateRequest(requestAuthenticator_, req, "", tenantId));
    }
    std::shared_ptr<const cluster::TopologySnapshot> snapshot;
    RETURN_IF_NOT_OK(membership_.GetSnapshot(snapshot));
    return BuildGetHashRingResponse(*snapshot, req.version(), rsp, req.host_ids_digest());
}

struct WorkerOCServiceImpl::PublishedSelfUbHealth {
    explicit PublishedSelfUbHealth(UbHealthSummary value) : summary(std::move(value))
    {
        EncodeUbHealthSummary(summary, encoded);
    }
    UbHealthSummary summary;
    UbHealthSummaryPb encoded;
};

UbHealthSummary WorkerOCServiceImpl::BuildSelfUbHealthSummary() const
{
    std::lock_guard<bthread::Mutex> lock(selfUbHealthPublicationMutex_);
    auto summary = ubAdmission_->BuildSelfHealthSummary(localAddress_);
    summary.worker = localAddress_;
    if (selfPortHealth_ != nullptr) {
        summary.portHealth = selfPortHealth_->GetSummary();
    }
    cluster::MemberEndpoint endpoint;
    if (membership_.ResolveByAddress(localAddress_.ToString(), endpoint).IsError()
        || endpoint.identity.id.empty()) {
        return summary;
    }
    summary.incarnation = endpoint.identity.id;
    auto current = std::atomic_load(&publishedSelfUbHealthSummary_);
    UbHealthSummary merged;
    if (!MergeUbHealthSummary(current == nullptr ? nullptr : &current->summary, summary, merged)) {
        return current == nullptr ? summary : current->summary;
    }
    if (current != nullptr && IsSameUbHealthSummary(current->summary, merged)) {
        return current->summary;
    }
    cluster::MemberEndpoint latest;
    if (membership_.ResolveByAddress(localAddress_.ToString(), latest).IsError()
        || latest.identity.id != merged.incarnation) {
        return summary;
    }
    std::shared_ptr<const PublishedSelfUbHealth> next = std::make_shared<PublishedSelfUbHealth>(std::move(merged));
    std::atomic_store(&publishedSelfUbHealthSummary_, next);
    return next->summary;
}

std::optional<UbHealthSummary> WorkerOCServiceImpl::GetPublishedSelfUbHealthSummary() const
{
    auto summary = std::atomic_load(&publishedSelfUbHealthSummary_);
    return summary == nullptr ? std::nullopt : std::optional<UbHealthSummary>{ summary->summary };
}

std::shared_ptr<const UbHealthSummaryPb> WorkerOCServiceImpl::GetPublishedSelfUbHealthProto() const
{
    auto summary = std::atomic_load(&publishedSelfUbHealthSummary_);
    return summary == nullptr ? nullptr : std::shared_ptr<const UbHealthSummaryPb>(summary, &summary->encoded);
}

void WorkerOCServiceImpl::SetSelfUbHealthSummaryProvider(
    UbHealthSummaryProvider provider)
{
    auto published = provider ? std::make_shared<const UbHealthSummaryProvider>(std::move(provider)) : nullptr;
    std::atomic_store(&selfUbHealthSummaryProvider_, published);
    if (getProc_ != nullptr) {
        getProc_->SetUbHealthSummaryProvider(published == nullptr ? UbHealthSummaryProvider{} : *published);
    }
    if (queryAndGetProc_ != nullptr) {
        queryAndGetProc_->SetUbHealthSummaryProvider(published == nullptr ? UbHealthSummaryProvider{} : *published);
    }
}

Status WorkerOCServiceImpl::QuerySelfUbPortHealth(const QueryUbPortHealthReqPb &req,
                                                  QueryUbPortHealthRspPb &rsp) const
{
    cluster::MemberEndpoint before;
    RETURN_IF_NOT_OK(membership_.ResolveByAddress(localAddress_.ToString(), before));
    CHECK_FAIL_RETURN_STATUS(!req.expected_worker_incarnation().empty()
                                 && req.expected_worker_incarnation() == before.identity.id,
                             K_NOT_READY, "Worker incarnation changed before UB port health query");
    UbPortHealthSummary portHealth;
    RETURN_RUNTIME_ERROR_IF_NULL(selfPortHealth_);
    RETURN_IF_NOT_OK(selfPortHealth_->QueryUbPortHealth(before.identity.id, portHealth));

    cluster::MemberEndpoint after;
    RETURN_IF_NOT_OK(membership_.ResolveByAddress(localAddress_.ToString(), after));
    CHECK_FAIL_RETURN_STATUS(after.identity.id == before.identity.id, K_NOT_READY,
                             "Worker incarnation changed during UB port health query");
    (void)BuildSelfUbHealthSummary();
    auto summary = GetPublishedSelfUbHealthSummary();
    CHECK_FAIL_RETURN_STATUS(summary.has_value() && summary->incarnation == after.identity.id, K_NOT_READY,
                             "Worker UB port health summary identity changed during query");
    summary->portHealth = portHealth;
    EncodeUbHealthSummary(*summary, *rsp.mutable_health_summary());
    return Status::OK();
}

void WorkerOCServiceImpl::ReplaceGlobalUbHealthSummaries(const std::vector<UbHealthSummary> &summaries)
{
    ubAdmission_->ReplaceGlobalSummaries(summaries);
    std::shared_ptr<const cluster::TopologySnapshot> topology;
    if (membership_.GetSnapshot(topology).IsOk() && topology != nullptr) {
        const auto activeMembers = topology->ActiveMembers();
        std::unordered_map<HostPort, std::string> incarnations;
        incarnations.reserve(activeMembers.size());
        for (const auto *member : activeMembers) {
            HostPort worker;
            if (worker.ParseString(member->identity.address).IsOk()) {
                incarnations.emplace(std::move(worker), member->identity.id);
            }
        }
        std::unordered_set<HostPort> workers;
        workers.reserve(incarnations.size());
        for (const auto &[worker, incarnation] : incarnations) {
            (void)incarnation;
            workers.emplace(worker);
        }
        ubAdmission_->ReconcileRemotePortHealthCapabilities(incarnations);
        observedPeerUbHealthSummaries_.ReconcileWorkers(workers);
        remoteUbPortHealthVerifier_->ReconcileTopology(incarnations);
    }
    for (const auto &summary : summaries) {
        ObservePeerUbHealthSummary(summary, false);
    }
}

void WorkerOCServiceImpl::RequestPeerUbPortHealthVerification(const HostPort &peer)
{
    cluster::MemberEndpoint endpoint;
    if (membership_.ResolveByAddress(peer.ToString(), endpoint).IsError()
        || endpoint.identity.id.empty()) {
        return;
    }
    if (remoteUbPortHealthVerifier_->RequestVerification(
        peer, endpoint.identity.id,
        static_cast<uint64_t>(GetSteadyClockTimeStampMs()))) {
        SchedulePeerUbPortHealthVerification();
    }
}

void WorkerOCServiceImpl::ObservePeerUbHealthSummary(const UbHealthSummary &summary, bool allowNewQuery)
{
    if (summary.worker == localAddress_) {
        return;
    }
    cluster::MemberEndpoint current;
    UbHealthSummary accepted;
    if (membership_.ResolveByAddress(summary.worker.ToString(), current).IsError()
        || current.identity.id != summary.incarnation
        || !observedPeerUbHealthSummaries_.Apply(summary, current.identity.id, accepted)) {
        return;
    }
    if (!accepted.portHealth.has_value()) {
        return;
    }
    ubAdmission_->SetRemotePortHealthCapability(accepted.worker, true, accepted.incarnation);
    const bool hinted = remoteUbPortHealthVerifier_->NotifySummaryHint(
        accepted, static_cast<uint64_t>(GetSteadyClockTimeStampMs()));
    if (allowNewQuery && ShouldIsolateForUbPortHealth(*accepted.portHealth)) {
        RequestPeerUbPortHealthVerification(accepted.worker);
        if (hinted) {
            SchedulePeerUbPortHealthVerification();
        }
        return;
    }
    if (hinted) {
        SchedulePeerUbPortHealthVerification();
    }
}

void WorkerOCServiceImpl::SchedulePeerUbPortHealthVerification()
{
    bool expected = false;
    if (remoteUbPortHealthQueryPool_ == nullptr || getProc_ == nullptr
        || !remoteUbQueryTaskScheduled_->compare_exchange_strong(expected, true)) {
        return;
    }
    PeerUbPortHealthVerificationContext context{ remoteUbPortHealthVerifier_, remoteUbQueryTaskScheduled_,
                                                 ubAdmission_, remoteUbPortHealthQueryPool_, ubHealthCallbackState_,
                                                 remoteUbQueriesInFlight_ };
    std::shared_ptr<std::atomic<bool>> unclaimed;
    try {
        unclaimed = std::make_shared<std::atomic<bool>>(true);
        (void)remoteUbPortHealthQueryPool_->Submit([context, unclaimed] {
            if (unclaimed->exchange(false)) {
                RunPeerUbPortHealthVerification(context);
            }
        });
    } catch (const std::exception &error) {
        if (unclaimed == nullptr || unclaimed->exchange(false)) {
            context.scheduled->store(false, std::memory_order_release);
        }
        LOG(ERROR) << "Failed to schedule Worker UB port health verification: " << error.what();
    } catch (...) {
        if (unclaimed == nullptr || unclaimed->exchange(false)) {
            context.scheduled->store(false, std::memory_order_release);
        }
        LOG(ERROR) << "Failed to schedule Worker UB port health verification";
    }
}

Status WorkerOCServiceImpl::DeleteDevObjects(const DeleteAllCopyReqPb &req, DeleteAllCopyRspPb &resp)
{
    LOG(INFO) << "Worker delete device objects: " << VectorToString(req.object_keys());
    std::shared_ptr<WorkerMasterOCApi> workerMasterApi;
    RETURN_IF_NOT_OK(workerMasterApiManager_->GetWorkerMasterApi(P2P_DEFAULT_MASTER, workerMasterApi));
    DeleteAllCopyMetaReqPb reqCopy;
    DeleteAllCopyMetaRspPb respFromMaster;
    reqCopy.set_address(req.client_id());
    reqCopy.set_are_device_objects(true);
    *reqCopy.mutable_object_keys() = { req.object_keys().begin(), req.object_keys().end() };
    PerfPoint point(PerfKey::WORKER_DELETE_OBJECT_TO_MASTER);
    HostPort masterTarget;
    const bool targetParsed = masterTarget.ParseString(workerMasterApi->GetHostPort()).IsOk();
    const std::string initiatedMemberId = targetParsed ? topologyEngine_->ResolveMemberId(masterTarget)
                                                       : std::string{};
    RpcAttemptObservation attempt;
    auto rc = workerMasterApi->DeleteAllCopyMeta(reqCopy, respFromMaster, &attempt);
    if (attempt.dispatched && targetParsed) {
        ObserveMetadataRpc(masterTarget, initiatedMemberId, attempt.lastAttemptStatus);
    }
    *resp.mutable_fail_object_keys() = { respFromMaster.failed_object_keys().begin(),
                                         respFromMaster.failed_object_keys().end() };
    resp.mutable_last_rc()->set_error_code(respFromMaster.last_rc().error_code());
    resp.mutable_last_rc()->set_error_msg(respFromMaster.last_rc().error_msg());
    return rc;
}

void WorkerOCServiceImpl::InitShmRefForClient(const ClientKey &clientId, bool supportMultiShmRefCount)
{
    memoryRefTable_->InitShmRefForClient(clientId, supportMultiShmRefCount);
}

Status WorkerOCServiceImpl::NotifyRemoteGet(const NotifyRemoteGetReqPb &req, NotifyRemoteGetRspPb &rsp)
{
    ScopedRequestContext ctx;
    Raii attachHealth([this, &rsp] { AttachPublishedSelfUbHealth(*this, rsp); });
    RETURN_IF_NOT_OK(gMigrateProc_->ValidateRebalancePolicyFence(
        req.has_rebalance_policy_fence(), req.target_eviction_policy(), req.target_eviction_policy_epoch()));
    RETURN_IF_NOT_OK(gMigrateProc_->AcquireIncomingMigrationAdmission());
    Raii admission([this] { gMigrateProc_->ReleaseIncomingMigrationAdmission(); });
    INJECT_POINT_NO_RETURN("WorkerOCServiceImpl.NotifyRemoteGet.afterAdmission");
    if (gMigrateProc_->IsIncomingMigrationAdmissionClosed()) {
        return Status(StatusCode::K_NOT_READY, "admission closed before data processing");
    }
    std::unordered_set<std::string> objectKeySet(req.object_keys().begin(), req.object_keys().end());
    QueryMetaMap queryMetas;
    std::unordered_set<std::string> failedIds;
    RETURN_IF_NOT_OK(gMigrateProc_->QueryMasterMetadata(objectKeySet, queryMetas, failedIds));

    const bool append = !req.append_migration().empty();
    if (append) {
        RETURN_IF_NOT_OK(gMigrateProc_->ReceiveUbAppend(req, rsp, *getProc_, { req.addr(), queryMetas, failedIds }));
    }
    rsp.mutable_failed_object_keys()->Add(failedIds.begin(), failedIds.end());

    // When is_spill=true, objects not found in master metadata are skipped (source keeps
    // data) instead of being treated as success.
    if (req.is_spill()) {
        for (const auto &key : req.object_keys()) {
            if (queryMetas.find(key) == queryMetas.end() && failedIds.find(key) == failedIds.end()) {
                rsp.add_skipped_object_keys(key);
            }
        }
    }

    auto rc = append ? Status::OK() : getProc_->NotifyRemoteGet(req, std::move(queryMetas), rsp);
    if (rc.IsOk() && gMigrateProc_->IsIncomingMigrationDrainTimedOut()) {
        // Data may already be written to target; intentionally return failure so Source
        // keeps its local copy, accepting a transient double-write rather than data loss.
        LOG(WARNING) << "[NotifyRemoteGet] Drain timed out during processing; "
                     << "returning K_NOT_READY so Source keeps its local copy "
                     << "(target may already have the data; transient double-write is expected)";
        return Status(StatusCode::K_NOT_READY, "admission drain timed out during processing");
    }

    RETURN_OK_IF_TRUE(append);  // Keep the capacity feedback from ReceiveUbAppend after the drain check.
    // Set remain_bytes based on current available memory
    // If any object was successfully processed, set remain_bytes even if there were some failures
    // This allows the client to continue sending more data based on the remaining memory
    uint64_t originalFailedCount = rsp.failed_object_keys_size();
    uint64_t originalSkippedCount = rsp.skipped_object_keys_size();
    const bool hasSuccess = originalFailedCount + originalSkippedCount < static_cast<uint64_t>(req.object_keys_size());

    if (hasSuccess || rc.GetCode() != StatusCode::K_OUT_OF_MEMORY) {
        rsp.set_remain_bytes(memory::Allocator::Instance()->GetMemoryAvailToHighWater());
    } else {
        rsp.set_remain_bytes(0);
    }

    // Return the last error code encountered
    // If some objects succeeded but later ones failed due to OOM, we still want to return OK
    // so the caller knows which objects succeeded (they're not in failed_object_keys)
    // But if all objects failed due to OOM, return K_OUT_OF_MEMORY
    if (!hasSuccess || rc.GetCode() == StatusCode::K_OUT_OF_MEMORY) {
        return rc;
    }
    return Status::OK();
}

Status WorkerOCServiceImpl::ConfigureSelfPortHealth(std::shared_ptr<UbPortHealthMonitor> monitor,
                                                    std::weak_ptr<IUbPortHealthObserver> changeObserver)
{
    selfPortHealth_->Attach(ubAdmission_, localAddress_);
    return selfPortHealth_->Configure(std::move(monitor), std::move(changeObserver));
}

}  // namespace object_cache
}  // namespace datasystem
