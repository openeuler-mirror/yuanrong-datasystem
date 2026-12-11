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

/**
 * Description: Coordinator service proxy and Coordinator process-lifetime identity fence.
 */
#ifndef DATASYSTEM_COMMON_COORDINATOR_COORDINATOR_SERVICE_PROXY_H
#define DATASYSTEM_COMMON_COORDINATOR_COORDINATOR_SERVICE_PROXY_H

#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <bthread/mutex.h>

#include "datasystem/common/coordinator/coordinator_discovery_cache.h"
#include "datasystem/common/coordinator/coordinator_leader_router.h"
#include "datasystem/common/coordinator/key_value_entry.h"
#include "datasystem/common/rpc/rpc_stub_cache_mgr.h"
#include "datasystem/common/util/net_util.h"
#include "datasystem/protos/coordinator.pb.h"
#include "datasystem/utils/coordinator_discovery.h"
#include "datasystem/utils/status.h"

namespace datasystem {
class RpcOptions;

using CoordinatorLeaderIdentity = CoordinatorLeaderRouter::LeaderIdentity;

constexpr int32_t DEFAULT_COORDINATOR_RPC_TIMEOUT_MS = 5'000;
// Routing budget for idempotent read-only polling RPCs (worker discovery); passed as the RPC
// timeout so the router deadline matches. Lifecycle operations (Put/CAS/KeepAlive/Watch) use the default RPC timeout.
constexpr int32_t READ_ONLY_ROUTE_BUDGET_MS = 1'000;

class ICoordinatorServiceProxy {
public:
    using CasProcessFunc =
        std::function<Status(const std::string &oldValue, std::unique_ptr<std::string> &newValue, bool &retry)>;

    /**
     * @brief Release the proxy after callers and in-flight RPCs have stopped.
     */
    virtual ~ICoordinatorServiceProxy() = default;

    /**
     * @brief Initialize the proxy from its configured Coordinator discovery provider.
     * @return Initialization status.
     */
    virtual Status Init() = 0;

    /**
     * @brief Put one key/value pair and optionally return the exact response CoordinatorId.
     * @param[in] key Physical key.
     * @param[in] value Value bytes.
     * @param[in] ttlMs TTL in milliseconds; zero disables expiration.
     * @param[in] expectedVersion Existing CAS contract.
     * @param[out] version Result key version.
     * @param[out] revision Result store revision.
     * @param[in] timeoutMs RPC deadline in milliseconds.
     * @param[out] coordinatorId Exact response CoordinatorId; nullptr ignores it.
     * @param[in] expectedCoordinatorId Required Coordinator process lifetime; empty disables the fence.
     * @param[in] expectedModRevision Required membership modification revision; zero disables the fence.
     * @return Existing Put status contract.
     */
    virtual Status Put(const std::string &key, const std::string &value, int64_t ttlMs, int64_t expectedVersion,
                       int64_t &version, int64_t &revision, int32_t timeoutMs = DEFAULT_COORDINATOR_RPC_TIMEOUT_MS,
                       std::string *coordinatorId = nullptr, const std::string &expectedCoordinatorId = "",
                       int64_t expectedModRevision = COORDINATOR_NO_MOD_REVISION_CHECK) = 0;

    /**
     * @brief Read an exact key or range.
     * @param[in] key Physical start key.
     * @param[in] rangeEnd Physical range end; empty means exact read.
     * @param[out] kvs Result key/value entries.
     * @param[out] revision Result store revision.
     * @param[in] timeoutMs RPC deadline in milliseconds.
     * @param[out] coordinatorId Exact response CoordinatorId; nullptr ignores it.
     * @return Existing Range status contract.
     */
    virtual Status Range(const std::string &key, const std::string &rangeEnd, std::vector<KeyValueEntry> &kvs,
                         int64_t &revision, int32_t timeoutMs = DEFAULT_COORDINATOR_RPC_TIMEOUT_MS,
                         std::string *coordinatorId = nullptr) = 0;

    /**
     * @brief Conditionally read one exact key.
     * @param[in] key Physical exact key.
     * @param[in] knownModRevision Exact-key revision already held by the caller.
     * @param[in] knownCoordinatorId Authority that supplied the cached revision; empty forces a full read.
     * @param[out] kvs Result entry when changed.
     * @param[out] revision Result store revision.
     * @param[out] unchanged Whether the key still has knownModRevision.
     * @param[in] timeoutMs RPC deadline in milliseconds.
     * @param[out] coordinatorId Exact response CoordinatorId; nullptr ignores it.
     * @return Existing Range status contract.
     */
    virtual Status RangeIfChanged(const std::string &key, int64_t knownModRevision,
                                  const std::string &knownCoordinatorId, std::vector<KeyValueEntry> &kvs,
                                  int64_t &revision, bool &unchanged,
                                  int32_t timeoutMs = DEFAULT_COORDINATOR_RPC_TIMEOUT_MS,
                                  std::string *coordinatorId = nullptr)
    {
        unchanged = false;
        std::string responseCoordinatorId;
        auto status = Range(key, "", kvs, revision, timeoutMs, &responseCoordinatorId);
        if (status.IsError()) {
            return status;
        }
        if (coordinatorId != nullptr) {
            *coordinatorId = responseCoordinatorId;
        }
        if (!knownCoordinatorId.empty() && knownCoordinatorId == responseCoordinatorId
            && knownModRevision > 0 && kvs.size() == 1 && kvs.front().modRevision == knownModRevision) {
            kvs.clear();
            unchanged = true;
        }
        return Status::OK();
    }

    /**
     * @brief Delete an exact key or range.
     * @param[in] key Physical start key.
     * @param[in] rangeEnd Physical range end; empty means exact delete.
     * @param[out] deleted Number of deleted keys.
     * @param[out] revision Result store revision.
     * @param[in] timeoutMs RPC deadline in milliseconds.
     * @param[in] expectedModRevision Expected exact-key modification revision. Zero disables the fence.
     * @return Existing DeleteRange status contract.
     */
    virtual Status DeleteRange(const std::string &key, const std::string &rangeEnd, int64_t &deleted, int64_t &revision,
                               int32_t timeoutMs = DEFAULT_COORDINATOR_RPC_TIMEOUT_MS,
                               int64_t expectedModRevision = COORDINATOR_NO_MOD_REVISION_CHECK) = 0;

    /**
     * @brief Delete one fenced membership incarnation, including while the Leader recovery gate is closed.
     * @param[in] expectedCoordinatorId Coordinator lifetime paired with expectedModRevision.
     */
    virtual Status DeleteMembership(const std::string &key, int64_t &deleted, int64_t &revision, int32_t timeoutMs,
                                    const std::string &expectedCoordinatorId, int64_t expectedModRevision)
    {
        static_cast<void>(key);
        static_cast<void>(deleted);
        static_cast<void>(revision);
        static_cast<void>(timeoutMs);
        static_cast<void>(expectedCoordinatorId);
        static_cast<void>(expectedModRevision);
        return Status(K_NOT_SUPPORTED, "fenced membership delete is not supported by this proxy");
    }

    /**
     * @brief Register one watch and optionally return the exact response CoordinatorId.
     * @param[in] key Physical start key.
     * @param[in] rangeEnd Physical range end; empty means exact watch.
     * @param[in] watcherAddr Worker callback address.
     * @param[in] registrationId Stable registration ID for ambiguous RPC retry.
     * @param[out] watchId Watch identity within the response CoordinatorId.
     * @param[out] initialKvs Initial snapshot.
     * @param[in] timeoutMs RPC deadline in milliseconds.
     * @param[out] coordinatorId Exact response CoordinatorId; nullptr ignores it.
     * @param[in] skipInitialKvs Skip the initial snapshot; the caller must reconcile after registration.
     * @param[out] initialRevision Complete snapshot revision; zero when unavailable on an older Coordinator.
     * @return Existing WatchRange status contract.
     */
    virtual Status WatchRange(const std::string &key, const std::string &rangeEnd, const std::string &watcherAddr,
                              const std::string &registrationId, int64_t &watchId,
                              std::vector<KeyValueEntry> &initialKvs,
                              int32_t timeoutMs = DEFAULT_COORDINATOR_RPC_TIMEOUT_MS,
                              std::string *coordinatorId = nullptr, bool skipInitialKvs = false,
                              int64_t *initialRevision = nullptr) = 0;

    /**
     * @brief Cancel watches owned by one callback address.
     * @param[in] watcherAddr Worker callback address.
     * @param[in] watchIds Watch identities to cancel.
     * @param[in] expectedCoordinatorId Coordinator lifetime that owns watchIds.
     * @param[in] timeoutMs RPC deadline in milliseconds.
     * @return Existing CancelWatch status contract.
     */
    virtual Status CancelWatch(const std::string &watcherAddr, const std::vector<int64_t> &watchIds,
                               const std::string &expectedCoordinatorId,
                               int32_t timeoutMs = DEFAULT_COORDINATOR_RPC_TIMEOUT_MS) = 0;

    /**
     * @brief Renew one membership lease and optionally return the exact response CoordinatorId.
     * @param[in] key Physical membership key.
     * @param[out] ttlMs Configured TTL in milliseconds.
     * @param[out] remainingTtlMs Remaining TTL in milliseconds.
     * @param[in] timeoutMs RPC deadline in milliseconds.
     * @param[out] coordinatorId Exact response CoordinatorId; nullptr ignores it.
     * @param[in] expectedCoordinatorId Required Coordinator process lifetime; empty disables the fence.
     * @param[in] expectedModRevision Required membership modification revision; zero disables the fence.
     * @param[in] failedTargets Persistently failed target workers observed by the renewing member.
     * @param[in] summaryVersion Monotonic per-worker summary version; zero disables stale-delivery rejection.
     * @return Existing KeepAlive status contract.
     */
    virtual Status KeepAlive(const std::string &key, int64_t &ttlMs, int64_t &remainingTtlMs,
                             int32_t timeoutMs = DEFAULT_COORDINATOR_RPC_TIMEOUT_MS,
                             std::string *coordinatorId = nullptr, const std::string &expectedCoordinatorId = "",
                             int64_t expectedModRevision = COORDINATOR_NO_MOD_REVISION_CHECK,
                             const std::vector<std::string> &failedTargets = {}, uint64_t summaryVersion = 0,
                             const std::vector<uint64_t> &failedTargetGenerations = {}) = 0;

    /**
     * @brief Run the existing read-modify-CAS retry contract.
     * @param[in] key Physical key.
     * @param[in] processFunc Caller mutation callback.
     * @param[out] version Committed key version.
     * @param[out] revision Committed store revision.
     * @return Existing CAS status contract.
     */
    virtual Status CAS(const std::string &key, const CasProcessFunc &processFunc, int64_t &version,
                       int64_t &revision) = 0;

    /**
     * @brief Query the current CoordinatorId on a cold error or ambiguous-identity path.
     * @param[out] coordinatorId Current CoordinatorId.
     * @param[in] timeoutMs RPC deadline in milliseconds.
     * @return RPC or response validation status.
     */
    virtual Status GetCoordinatorId(std::string &coordinatorId,
                                    int32_t timeoutMs = DEFAULT_COORDINATOR_RPC_TIMEOUT_MS) = 0;

    /**
     * @brief Report one Worker topology recovery evidence or payload to Coordinator.
     * @param[in] req Cluster, CoordinatorId, reporter and candidate evidence or payload.
     * @param[out] rsp Acceptance, recovery state and payload request.
     * @param[in] timeoutMs RPC deadline in milliseconds.
     * @return RPC, admission or response validation status.
     */
    virtual Status ReportTopologyRecoveryCandidate(const coordinator::ReportTopologyRecoveryCandidateReqPb &req,
                                                   coordinator::ReportTopologyRecoveryCandidateRspPb &rsp,
                                                   int32_t timeoutMs) = 0;

    virtual Status ReportWorkerLiveness(const coordinator::ReportWorkerLivenessReqPb &,
                                        coordinator::ReportWorkerLivenessRspPb &,
                                        int32_t = DEFAULT_COORDINATOR_RPC_TIMEOUT_MS)
    {
        return Status(K_NOT_SUPPORTED, "worker liveness report is not supported by this proxy");
    }

    virtual Status EnsureLeaderMembership(const coordinator::EnsureLeaderMembershipReqPb &,
                                          coordinator::EnsureLeaderMembershipRspPb &,
                                          int32_t = DEFAULT_COORDINATOR_RPC_TIMEOUT_MS)
    {
        return Status(K_NOT_SUPPORTED, "Coordinator membership ensure is not supported by this proxy");
    }

    virtual Status GetRouter(CoordinatorLeaderRouter *&router)
    {
        router = nullptr;
        return Status(K_NOT_SUPPORTED, "Coordinator Leader router is not supported by this proxy");
    }

    virtual Status SetLeaderChangeHandler(std::function<void(const CoordinatorLeaderIdentity &)>)
    {
        return Status(K_NOT_SUPPORTED, "Coordinator Leader change handler is not supported by this proxy");
    }

    /**
     * @brief Read raw topology and membership facts for one logical cluster.
     * @param[in] req Logical cluster name only.
     * @param[out] rsp Raw facts observed by the Coordinator.
     * @param[in] timeoutMs RPC deadline in milliseconds.
     * @return RPC or response validation status.
     */
    virtual Status GetClusterRawSnapshot(const coordinator::GetClusterRawSnapshotReqPb &req,
                                         coordinator::GetClusterRawSnapshotRspPb &rsp, int32_t timeoutMs) = 0;

    /**
     * @brief Copy the current non-retired CoordinatorId observed from a successful response or identity probe.
     * @param[out] coordinatorId Current CoordinatorId; empty before first observation.
     */
    virtual void GetObservedCoordinatorId(std::string &coordinatorId) const = 0;
};

class CoordinatorServiceProxyBase : public ICoordinatorServiceProxy {
public:
    /**
     * @brief Construct a proxy backed by Coordinator discovery.
     * @param[in] coordinatorDiscovery Coordinator endpoint provider; may be null for validation by Init.
     */
    explicit CoordinatorServiceProxyBase(std::shared_ptr<ICoordinatorDiscovery> coordinatorDiscovery);
    CoordinatorServiceProxyBase(std::shared_ptr<ICoordinatorDiscovery> coordinatorDiscovery,
                                RpcStubCacheMgr &stubCache);

    /**
     * @brief Release proxy-local identity state after all callers stop.
     */
    ~CoordinatorServiceProxyBase() override;

    /**
     * @copydoc ICoordinatorServiceProxy::Init
     */
    Status Init() override;

    /**
     * @copydoc ICoordinatorServiceProxy::Put
     */
    Status Put(const std::string &key, const std::string &value, int64_t ttlMs, int64_t expectedVersion,
               int64_t &version, int64_t &revision, int32_t timeoutMs = DEFAULT_COORDINATOR_RPC_TIMEOUT_MS,
               std::string *coordinatorId = nullptr, const std::string &expectedCoordinatorId = "",
               int64_t expectedModRevision = COORDINATOR_NO_MOD_REVISION_CHECK) override;

    /**
     * @copydoc ICoordinatorServiceProxy::Range
     */
    Status Range(const std::string &key, const std::string &rangeEnd, std::vector<KeyValueEntry> &kvs,
                 int64_t &revision, int32_t timeoutMs, std::string *coordinatorId) override;

    /**
     * @copydoc ICoordinatorServiceProxy::RangeIfChanged
     */
    Status RangeIfChanged(const std::string &key, int64_t knownModRevision,
                          const std::string &knownCoordinatorId, std::vector<KeyValueEntry> &kvs,
                          int64_t &revision, bool &unchanged, int32_t timeoutMs,
                          std::string *coordinatorId) override;

    /**
     * @copydoc ICoordinatorServiceProxy::DeleteRange
     */
    Status DeleteRange(const std::string &key, const std::string &rangeEnd, int64_t &deleted, int64_t &revision,
                       int32_t timeoutMs = DEFAULT_COORDINATOR_RPC_TIMEOUT_MS,
                       int64_t expectedModRevision = COORDINATOR_NO_MOD_REVISION_CHECK) override;

    /**
     * @copydoc ICoordinatorServiceProxy::DeleteMembership
     */
    Status DeleteMembership(const std::string &key, int64_t &deleted, int64_t &revision, int32_t timeoutMs,
                            const std::string &expectedCoordinatorId, int64_t expectedModRevision) override;

    /**
     * @copydoc ICoordinatorServiceProxy::WatchRange
     */
    Status WatchRange(const std::string &key, const std::string &rangeEnd, const std::string &watcherAddr,
                      const std::string &registrationId, int64_t &watchId, std::vector<KeyValueEntry> &initialKvs,
                      int32_t timeoutMs, std::string *coordinatorId, bool skipInitialKvs = false,
                      int64_t *initialRevision = nullptr) override;

    /**
     * @copydoc ICoordinatorServiceProxy::CancelWatch
     */
    Status CancelWatch(const std::string &watcherAddr, const std::vector<int64_t> &watchIds,
                       const std::string &expectedCoordinatorId, int32_t timeoutMs) override;

    /**
     * @copydoc ICoordinatorServiceProxy::KeepAlive
     */
    Status KeepAlive(const std::string &key, int64_t &ttlMs, int64_t &remainingTtlMs,
                     int32_t timeoutMs = DEFAULT_COORDINATOR_RPC_TIMEOUT_MS, std::string *coordinatorId = nullptr,
                     const std::string &expectedCoordinatorId = "",
                     int64_t expectedModRevision = COORDINATOR_NO_MOD_REVISION_CHECK,
                     const std::vector<std::string> &failedTargets = {}, uint64_t summaryVersion = 0,
                     const std::vector<uint64_t> &failedTargetGenerations = {}) override;

    /**
     * @copydoc ICoordinatorServiceProxy::CAS
     */
    Status CAS(const std::string &key, const CasProcessFunc &processFunc, int64_t &version, int64_t &revision) override;

    /**
     * @copydoc ICoordinatorServiceProxy::GetCoordinatorId
     */
    Status GetCoordinatorId(std::string &coordinatorId, int32_t timeoutMs) override;

    /**
     * @copydoc ICoordinatorServiceProxy::ReportTopologyRecoveryCandidate
     */
    Status ReportTopologyRecoveryCandidate(const coordinator::ReportTopologyRecoveryCandidateReqPb &req,
                                           coordinator::ReportTopologyRecoveryCandidateRspPb &rsp,
                                           int32_t timeoutMs) override;

    Status ReportWorkerLiveness(const coordinator::ReportWorkerLivenessReqPb &req,
                                coordinator::ReportWorkerLivenessRspPb &rsp, int32_t timeoutMs) override;

    Status EnsureLeaderMembership(const coordinator::EnsureLeaderMembershipReqPb &req,
                                  coordinator::EnsureLeaderMembershipRspPb &rsp, int32_t timeoutMs) override;

    Status GetRouter(CoordinatorLeaderRouter *&router) override;
    Status SetLeaderChangeHandler(std::function<void(const CoordinatorLeaderIdentity &)> handler) override;

    /**
     * @brief Read raw topology and membership facts for one logical cluster.
     * @param[in] req Logical cluster name only.
     * @param[out] rsp Raw facts observed by the Coordinator.
     * @param[in] timeoutMs RPC deadline in milliseconds.
     * @return RPC or response validation status.
     */
    Status GetClusterRawSnapshot(const coordinator::GetClusterRawSnapshotReqPb &req,
                                 coordinator::GetClusterRawSnapshotRspPb &rsp, int32_t timeoutMs) override;

    /**
     * @copydoc ICoordinatorServiceProxy::GetObservedCoordinatorId
     */
    void GetObservedCoordinatorId(std::string &coordinatorId) const override;

protected:
private:
    Status DeleteRangeInternal(const std::string &key, const std::string &rangeEnd, int64_t &deleted,
                               int64_t &revision, int32_t timeoutMs, int64_t expectedModRevision,
                               bool recoveryControl, const std::string &expectedCoordinatorId = "");
    static bool CanAcceptUnchangedRange(const std::string &knownCoordinatorId,
                                        const std::string &responseCoordinatorId);
    class InFlightScope;

    /**
     * @brief Record the current identity for one new in-flight RPC.
     * @param[in] timeoutMs RPC deadline used by response confirmation.
     * @return Scope that completes the in-flight record.
     */
    InFlightScope BeginRpc(int32_t timeoutMs);

    /**
     * @brief Invoke one RPC against the Coordinator selected by Init without identity recursion.
     * @param[in,out] options RPC options.
     * @param[in] req RPC request.
     * @param[out] rsp RPC response.
     * @param[in] call Stub invocation.
     * @return Transport status.
     */
    template <typename ReqT, typename RspT, typename CallT>
    Status CallRawAt(const HostPort &address, RpcOptions &options, const ReqT &req, RspT &rsp, CallT call);

    template <typename ReqT, typename RspT, typename CallT>
    Status CallRaw(RpcOptions &options, const ReqT &req, RspT &rsp, CallT call, bool recoveryControl = false);

    /**
     * @brief Validate one successful response against the process-lifetime fence.
     * @param[in] header Response metadata.
     * @param[in] timeoutMs Identity-probe deadline.
     * @param[out] coordinatorId Accepted identity; nullptr ignores it.
     * @param[in] allowLeaderRecovering Whether a recovering Leader may answer this recovery-control request.
     * @return Header or identity status.
     */
    Status AcceptResponse(const coordinator::ResponseHeader &header, int32_t timeoutMs, std::string *coordinatorId,
                          bool allowLeaderRecovering = false);

    /**
     * @brief Confirm an unfamiliar response identity through one raw probe.
     * @param[in] responseId Unfamiliar response identity.
     * @param[in] timeoutMs Probe deadline.
     * @param[in] allowLeaderRecovering Whether the identity probe may accept a recovering Leader.
     * @return K_OK only when the probe confirms responseId.
     */
    Status ConfirmResponseIdentity(const std::string &responseId, int32_t timeoutMs, bool allowLeaderRecovering);

    /**
     * @brief Read the current CoordinatorId without entering the normal response fence.
     * @param[in] timeoutMs Probe deadline.
     * @param[out] coordinatorId Validated current identity.
     * @param[in] allowLeaderRecovering Whether the probe may route to and accept a recovering Leader.
     * @return Transport or response-validation status.
     */
    Status ProbeCoordinatorId(int32_t timeoutMs, std::string &coordinatorId, bool allowLeaderRecovering);

    /**
     * @brief Replace current identity while rejecting an in-flight retired identity.
     * @param[in] coordinatorId Identity confirmed by a raw probe.
     * @return K_OK or K_TRY_AGAIN for a retired identity.
     */
    Status InstallProbedIdentity(const std::string &coordinatorId);
    void PublishLeaderIdentity(const CoordinatorLeaderIdentity &identity);

    /**
     * @brief Release one identity's in-flight reference.
     * @param[in] startedCoordinatorId Identity captured before RPC dispatch.
     */
    void CompleteRpc(const std::string &startedCoordinatorId);

    RpcStubCacheMgr &stubCache_;
    std::shared_ptr<ICoordinatorDiscovery> coordinatorDiscovery_;
    std::unique_ptr<CoordinatorDiscoveryCache> discoveryCache_;
    std::unique_ptr<CoordinatorLeaderRouter> router_;

    std::mutex leaderCallbackMutex_;
    std::function<void(const CoordinatorLeaderIdentity &)> leaderChangeHandler_;

    // Protects currentCoordinatorId_ and inFlightByCoordinatorId_. Non-current in-flight IDs are retired.
    mutable std::mutex identityMutex_;
    std::string currentCoordinatorId_;
    std::unordered_map<std::string, size_t> inFlightByCoordinatorId_;
    // Serializes cold-path identity probes; when both locks are needed, acquire this before identityMutex_.
    bthread::Mutex identityRefreshMutex_;
};

class CoordinatorServiceProxyBrpcImpl final : public CoordinatorServiceProxyBase {
public:
    using CoordinatorServiceProxyBase::CoordinatorServiceProxyBase;

    /**
     * @brief Release the BRPC proxy after all callers have stopped.
     */
    ~CoordinatorServiceProxyBrpcImpl() override = default;
};
}  // namespace datasystem
#endif  // DATASYSTEM_COMMON_COORDINATOR_COORDINATOR_SERVICE_PROXY_H
