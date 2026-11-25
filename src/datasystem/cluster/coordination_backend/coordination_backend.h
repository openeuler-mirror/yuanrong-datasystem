/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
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
 * Description: Primitive coordination backend contract for cluster topology.
 */
#ifndef DATASYSTEM_CLUSTER_COORDINATION_BACKEND_COORDINATION_BACKEND_H
#define DATASYSTEM_CLUSTER_COORDINATION_BACKEND_COORDINATION_BACKEND_H

#include <cstdint>
#include <functional>
#include <memory>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "datasystem/cluster/membership/membership_types.h"
#include "datasystem/common/kvstore/kv_store.h"
#include "datasystem/common/util/net_util.h"
#include "datasystem/utils/status.h"

namespace datasystem {

inline constexpr int64_t WATCH_FROM_NOW = -1;
inline constexpr int32_t SEND_RPC_TIMEOUT_MS_DEFAULT = 50'000;

struct RangeSearchResult {
    std::string key;
    std::string value;
    int64_t modRevision = 0;
    int64_t version = 0;
    std::string coordinatorId{};

    std::string ToString() const
    {
        std::ostringstream s;
        s << "key: " << key << ", mod_revision: " << modRevision << ", version: " << version;
        return s.str();
    }
};
}  // namespace datasystem

namespace datasystem::cluster {

/**
 * @brief Preserve the existing default exact-delete deadline constant.
 */
constexpr int DEFAULT_COORDINATION_DELETE_TIMEOUT_MS = 3'000;

/**
 * @brief Existing backend watch operation type.
 */
enum class CoordinationEventType : uint8_t { UNSPECIFIED = 0, PUT, DELETE, RESET };

/**
 * @brief Backend watch event. Identity-bound Coordinator exact PUT events carry authoritative
 *        values; RESET and other backend events are doorbells.
 */
struct CoordinationEvent {
    CoordinationEventType type;
    std::string key;
    std::string value;
    int64_t version = 0;
    int64_t revision = 0;
    std::string sourceAuthorityId{};
    int64_t sourceWatchId = 0;

    /**
     * @brief Convert the coordination event to diagnostic text without its value.
     * @return Safe diagnostic string.
     */
    std::string ToString() const;
};

/**
 * @brief Existing backend watch descriptor; empty key means table prefix.
 *
 * startRevision is the last processed backend revision. WATCH_FROM_NOW requests backend-current watch registration;
 * the default remains revision zero for backends whose watch protocol ignores this field.
 */
struct WatchKey {
    std::string tableName;
    std::string key;
    int64_t startRevision{ 0 };
    bool skipInitialKvs{ false };
    // Synchronous full-snapshot application after registration, including empty snapshots; never under watchMutex_.
    std::function<Status(const std::vector<CoordinationEvent> &, int64_t, const std::string &, int64_t)>
        initialSnapshotHandler{ nullptr };
};

/**
 * @brief Preserve the existing public backend result alias.
 */
using CoordinationStoreResult = RangeSearchResult;

/**
 * @brief Master-compatible primitive coordination backend contract.
 */
class ICoordinationBackend {
public:
    using EventHandler = std::function<void(CoordinationEvent &&event)>;
    using ProcessFunction = std::function<Status(const std::string &, std::unique_ptr<std::string> &, bool &)>;

    /**
     * @brief Destroy the backend interface.
     */
    virtual ~ICoordinationBackend() = default;

    /**
     * @brief Read all key/value pairs from one logical table.
     * @param[in] tableName Logical table name.
     * @param[out] outKeyValues Returned key/value pairs.
     * @return Backend operation status.
     */
    virtual Status GetAll(const std::string &tableName,
                          std::vector<std::pair<std::string, std::string>> &outKeyValues) = 0;

    /**
     * @brief Read all key/value pairs together with one consistent backend revision.
     * @param[in] tableName Logical table name.
     * @param[out] outKeyValues Returned key/value pairs.
     * @param[out] responseRevision Revision of the returned snapshot.
     * @return Backend operation status, or K_NOT_SUPPORTED when the backend cannot expose a snapshot revision.
     */
    virtual Status GetAll(const std::string &tableName,
                          std::vector<std::pair<std::string, std::string>> &outKeyValues, int64_t &responseRevision)
    {
        (void)tableName;
        (void)outKeyValues;
        responseRevision = 0;
        return Status(K_NOT_SUPPORTED, "coordination backend does not expose read revision");
    }

    /**
     * @brief Read one exact key and return its value.
     * @param[in] tableName Logical table name.
     * @param[in] key Exact relative key.
     * @param[out] value Returned value.
     * @return Backend operation status.
     */
    virtual Status Get(const std::string &tableName, const std::string &key, std::string &value) = 0;

    /**
     * @brief Read one exact key and preserve backend revision information.
     * @param[in] tableName Logical table name.
     * @param[in] key Exact relative key.
     * @param[out] res Returned range-search result.
     * @param[in] timeoutMs Operation timeout in milliseconds.
     * @return Backend operation status.
     */
    virtual Status Get(const std::string &tableName, const std::string &key, RangeSearchResult &res,
                       int32_t timeoutMs = SEND_RPC_TIMEOUT_MS_DEFAULT) = 0;

    /**
     * @brief Conditionally read one exact key while preserving backend revision information.
     * @param[in] tableName Logical table name.
     * @param[in] key Exact relative key.
     * @param[in] knownModRevision Exact-key revision already held by the caller.
     * @param[in] knownCoordinatorId Coordinator that supplied the cached revision.
     * @param[out] res Response authority; value and revision are valid when changed.
     * @param[out] unchanged Whether the key still has knownModRevision.
     * @param[in] timeoutMs Operation timeout in milliseconds.
     * @return Backend operation status.
     */
    virtual Status GetIfChanged(const std::string &tableName, const std::string &key, int64_t knownModRevision,
                                const std::string &knownCoordinatorId, RangeSearchResult &res, bool &unchanged,
                                int32_t timeoutMs = SEND_RPC_TIMEOUT_MS_DEFAULT)
    {
        unchanged = false;
        RangeSearchResult candidate;
        auto status = Get(tableName, key, candidate, timeoutMs);
        if (status.IsError()) {
            return status;
        }
        unchanged = knownModRevision > 0 && candidate.modRevision == knownModRevision
                    && candidate.coordinatorId == knownCoordinatorId;
        res = std::move(candidate);
        return Status::OK();
    }

    /**
     * @brief Execute callback-form single-key CAS and return revision information.
     * @param[in] tableName Logical table name.
     * @param[in] key Exact relative key.
     * @param[in] processFunc Existing-value transformation callback.
     * @param[out] res Returned range-search result.
     * @return Backend operation status.
     */
    virtual Status CAS(const std::string &tableName, const std::string &key, const ProcessFunction &processFunc,
                       RangeSearchResult &res) = 0;

    /**
     * @brief Execute callback-form CAS only while the backend-wide authority revision is unchanged.
     * @return K_NOT_SUPPORTED when the backend has no atomic global-revision fence.
     */
    virtual Status CASAtRevision(const std::string &, const std::string &, const ProcessFunction &, int64_t,
                                 RangeSearchResult &)
    {
        return Status(K_NOT_SUPPORTED, "backend does not support global revision fenced CAS");
    }

    /**
     * @brief Execute callback-form single-key CAS.
     * @param[in] tableName Logical table name.
     * @param[in] key Exact relative key.
     * @param[in] processFunc Existing-value transformation callback.
     * @return Backend operation status.
     */
    virtual Status CAS(const std::string &tableName, const std::string &key, const ProcessFunction &processFunc) = 0;

    /**
     * @brief Execute raw-value single-key CAS.
     * @param[in] tableName Logical table name.
     * @param[in] key Exact relative key.
     * @param[in] oldValue Expected current value.
     * @param[in] newValue Desired value.
     * @return Backend operation status.
     */
    virtual Status CAS(const std::string &tableName, const std::string &key, const std::string &oldValue,
                       const std::string &newValue) = 0;

    /**
     * @brief Delete one exact key with the backend default timeout.
     * @param[in] tableName Logical table name.
     * @param[in] key Exact relative key.
     * @return Backend operation status.
     */
    virtual Status Delete(const std::string &tableName, const std::string &key) = 0;

    /**
     * @brief Delete one exact key with an explicit timeout.
     * @param[in] tableName Logical table name.
     * @param[in] key Exact relative key.
     * @param[in] timeoutMs Operation timeout in milliseconds.
     * @return Backend operation status.
     */
    virtual Status Delete(const std::string &tableName, const std::string &key, int timeoutMs) = 0;

    /**
     * @brief Register watches using the current backend contract.
     * @param[in] watchKeys Watch descriptors.
     * @return Backend operation status.
     */
    virtual Status WatchEvents(const std::vector<WatchKey> &watchKeys) = 0;

    /**
     * @brief Publish one sidecar value bound to the local membership lease.
     */
    virtual Status PutWithKeepAliveLease(const std::string &tableName, const std::string &key,
                                         const std::string &value) = 0;

    /**
     * @brief Initialize the existing membership keepalive/session.
     * @param[in] tableName Logical membership table name.
     * @param[in] key Local membership key.
     * @param[in] isRestart Whether the local member is restarting.
     * @param[in] isStoreAvailableWhenStart Whether the store was available at process start.
     * @return Backend operation status.
     */
    virtual Status InitKeepAlive(const std::string &tableName, const std::string &key, bool isRestart,
                                 bool isStoreAvailableWhenStart) = 0;

    virtual void RecordPeerRpcFailure(const HostPort &target)
    {
        (void)target;
    }

    /**
     * @brief Record one peer RPC failure after validating target membership under the recording lock.
     * @param[in] target Failed peer address.
     * @param[in] initiatedMemberId Member id bound to the target at RPC initiation; the failure is
     *            charged to this incarnation and resets any evidence left by a previous one.
     * @param[in] isMemberPresent Validation evaluated inside the recording critical section; a false
     *            return drops the evidence (late failure for an address that already left the
     *            topology or whose member id was replaced after the RPC was initiated).
     */
    virtual void RecordPeerRpcFailure(const HostPort &target, const std::string &initiatedMemberId,
                                      const std::function<bool()> &isMemberPresent)
    {
        (void)initiatedMemberId;
        (void)isMemberPresent;
        RecordPeerRpcFailure(target);
    }

    /**
     * @brief Clear one peer's failure evidence when the successful RPC targeted the same incarnation.
     * @param[in] expectedMemberId Member id bound at the RPC's initiation; an empty id is
     *            un-attributable and never clears evidence.
     */
    virtual void RecordPeerRpcSuccess(const HostPort &target, const std::string &expectedMemberId = {})
    {
        (void)target;
        (void)expectedMemberId;
    }

    virtual bool IsPeerRpcFailureReported(const HostPort &target) const
    {
        (void)target;
        return false;
    }

    virtual void ClearPeerRpcFailureObservations()
    {
    }

    /**
     * @brief Discard one peer's failure evidence for the departing incarnation.
     * @param[in] expectedMemberId Member id whose evidence must go; an empty id clears
     *            unconditionally (address removal or legacy callers).
     */
    virtual void DiscardPeerRpcFailure(const HostPort &target, const std::string &expectedMemberId = {})
    {
        (void)target;
        (void)expectedMemberId;
    }

    /**
     * @brief Idempotently stop asynchronous watch and keepalive callbacks while preserving synchronous operations.
     * @return Backend operation status.
     */
    virtual Status ShutdownEventSources() = 0;

    /**
     * @brief Shut down all runtime resources owned by this backend instance.
     * @return Backend operation status.
     */
    virtual Status Shutdown() = 0;

    /**
     * @brief Update the lifecycle state stored in the current membership lease.
     * @param[in] state New lifecycle state.
     * @return Backend operation status.
     */
    virtual Status UpdateNodeState(MemberLifecycleState state) = 0;

    /**
     * @brief Update the lifecycle state within one caller-supplied aggregate timeout budget.
     * @param[in] state New lifecycle state.
     * @param[in] timeoutMs Aggregate timeout for lock acquisition and the backend write.
     * @return Backend operation status.
     * @note Worker-role backends override this method. The default preserves compatibility for controller-only and
     *       test adapters whose lifecycle update is non-blocking.
     */
    virtual Status UpdateNodeStateWithTimeout(MemberLifecycleState state, int32_t timeoutMs)
    {
        CHECK_FAIL_RETURN_STATUS(timeoutMs > 0, K_RPC_DEADLINE_EXCEEDED,
                                 "Membership lifecycle update timeout expired");
        return UpdateNodeState(state);
    }

    /**
     * @brief Return the physical prefix assigned to one logical table.
     * @param[in] tableName Logical table name.
     * @param[out] prefix Physical table prefix.
     * @return Backend operation status.
     */
    virtual Status GetStorePrefix(const std::string &tableName, std::string &prefix) = 0;

    /**
     * @brief Invoke the existing reconciliation-complete hook.
     * @param[in] workerAddr Worker address expected by the current interface.
     * @return Backend operation status.
     */
    virtual Status InformReconciliationDone(const HostPort &workerAddr) = 0;

    /**
     * @brief Check whether the local keepalive has timed out.
     * @return True when the current keepalive is timed out.
     */
    virtual bool IsKeepAliveTimeout() = 0;

    /**
     * @brief Check whether the first keepalive has been sent.
     * @return True after the first keepalive has been sent.
     */
    virtual bool IsFirstKeepAliveSent() = 0;

    /**
     * @brief Install the event handler for this backend instance.
     * @param[in] eventHandler Event callback to consume.
     */
    virtual void SetEventHandler(EventHandler &&eventHandler) = 0;

    /**
     * @brief Install the current bool store-state callback without changing its interface.
     * @param[in] handler Store-state callback.
     */
    virtual void SetCheckStoreStateWhenNetworkFailedHandler(std::function<bool()> handler) = 0;
};

}  // namespace datasystem::cluster

#endif  // DATASYSTEM_CLUSTER_COORDINATION_BACKEND_COORDINATION_BACKEND_H
