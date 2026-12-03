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
 * Description: Routing - the single facade for the routing module.
 * Combines WorkerRouter + HashRingRefresher.
 */
#ifndef DATASYSTEM_CLIENT_ROUTING_ROUTING_H
#define DATASYSTEM_CLIENT_ROUTING_ROUTING_H

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "datasystem/client/object_cache/routing/data_placement_policy.h"
#include "datasystem/client/object_cache/routing/hash_ring_refresher.h"
#include "datasystem/client/object_cache/routing/routing_rpc_client.h"
#include "datasystem/client/object_cache/routing/worker_router.h"
#include "datasystem/common/ak_sk/signature.h"
#include "datasystem/common/rpc/brpc_factory.h"
#include "datasystem/common/util/net_util.h"
#include "datasystem/utils/sensitive_value.h"
#include "datasystem/utils/status.h"

namespace datasystem {
namespace client {

class Routing {
public:
    static constexpr int64_t DEFAULT_REFRESH_INTERVAL_MS = 5'000;

    Routing(BrpcChannelConfig channelConfig, std::shared_ptr<Signature> signature, SensitiveValue clientToken = {},
            HashRingRefresher::RingUpdateHook ringUpdateHook = {},
            std::vector<std::shared_ptr<IWorkerFilter>> additionalFilters = {},
            int64_t refreshIntervalMs = DEFAULT_REFRESH_INTERVAL_MS,
            std::function<void(uint64_t)> refreshConfirmedHook = {},
            HashRingRefresher::ProbeListFallback probeFallback = {});
    Routing(BrpcChannelConfig channelConfig, std::shared_ptr<Signature> signature, SensitiveValue clientToken,
            HashRingRefresher::RingUpdateHook ringUpdateHook,
            std::shared_ptr<WorkerUbHealthRegistry> ubHealthRegistry,
            std::vector<std::shared_ptr<IWorkerFilter>> additionalFilters = {},
            int64_t refreshIntervalMs = DEFAULT_REFRESH_INTERVAL_MS,
            std::function<void(uint64_t)> refreshConfirmedHook = {},
            HashRingRefresher::ProbeListFallback probeFallback = {});

    // Dependency-injection seam used by focused routing tests.
    Routing(std::shared_ptr<WorkerRouter> router, std::shared_ptr<HashRingRefresher> refresher,
            int64_t refreshIntervalMs = DEFAULT_REFRESH_INTERVAL_MS);
    ~Routing();

    Status Init(const std::string &hostId, const HostPort &initialWorkerAddr, bool initialWorkerIsLocal = false);

    // Routing owns only its GetHashRing control channel. The caller owns business RPC execution and retries.
    // action classifies the caller so filters can scope their state (see WorkerAccessAction).
    Status SelectWorker(const std::string &key, DataPlacementPolicy policy, WorkerAccessAction action,
                        HostPort &worker, const std::vector<HostPort> &exclude = {});

    Status SelectWorkerFromCandidates(const std::vector<HostPort> &candidates, DataPlacementPolicy policy,
                                      WorkerAccessAction action, HostPort &worker,
                                      const std::vector<HostPort> &exclude = {});

    Status SelectWorkers(const std::vector<std::string> &keys, DataPlacementPolicy policy,
                         WorkerAccessAction action,
                         std::unordered_map<HostPort, std::vector<std::string>> &groups,
                         const std::vector<HostPort> &exclude = {}, const std::string &keyPrefix = {},
                         const HostPort *confirmedLocalWorker = nullptr);

    Status GroupReadsByOwner(const std::vector<std::string> &keys, ReadOwnerGroups &groups,
                             const std::vector<HostPort> &exclude = {}, const std::string &keyPrefix = {});

    // Group-level failover: one uniformly sampled available worker for a whole failed batch,
    // so a batch stays one RPC group per request while retries spread across requests.
    // The placement policy keeps its deterministic-path contract: REQUIRED_SAME_NODE samples only
    // same-node survivors and fails when they are exhausted, PREFERRED_SAME_NODE prefers them.
    Status SelectFailoverWorker(DataPlacementPolicy policy, WorkerAccessAction action, HostPort &worker,
                                const std::vector<HostPort> &exclude = {});

    std::vector<HostPort> GetAvailableSameNodeWorkers() const;

    std::vector<HostPort> GetAvailableWorkers() const;

    bool IsWorkerConnectionBroken(const HostPort &addr) const;

    void UpdateState(const HostPort &addr, StatusCode status);

    bool ForceRefresh();

    size_t MergeProbeWorkers(const std::vector<HostPort> &workers);

    std::shared_ptr<ClientReadBandwidthScheduler> GetBandwidthScheduler() const
    {
        return router_ ? router_->GetBandwidthScheduler() : nullptr;
    }

    void Shutdown();

private:
    Status FetchHashRing(const HostPort &workerAddr, uint64_t currentVersion, ::datasystem::ClusterTopologyPb &ring,
                         uint64_t &newVersion, bool &changed,
                         std::unordered_map<std::string, std::string> &hostIdMap, int32_t timeoutMs);

    std::shared_ptr<WorkerRouter> router_;
    std::shared_ptr<HashRingRefresher> refresher_;
    std::shared_ptr<RoutingRpcClient> rpcClient_;
    SensitiveValue clientToken_;
    int64_t refreshIntervalMs_;
    std::function<void(uint64_t)> refreshConfirmedHook_;
    HostPort initialWorkerAddr_;
    bool initialWorkerIsLocal_{ false };
    std::atomic<bool> hostIdResolutionAttempted_{ false };
    std::atomic<bool> initialized_{ false };
};

Status ParseDataPlacementPolicy(const std::string &value, DataPlacementPolicy &policy);

}  // namespace client
}  // namespace datasystem

#endif  // DATASYSTEM_CLIENT_ROUTING_ROUTING_H
