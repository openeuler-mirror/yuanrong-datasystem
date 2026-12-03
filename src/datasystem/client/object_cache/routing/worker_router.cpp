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

#include "datasystem/client/object_cache/routing/worker_router.h"

#include <algorithm>
#include <cstddef>
#include <iterator>
#include <optional>
#include <random>
#include <stdexcept>
#include <unordered_set>
#include <utility>

#include "datasystem/client/object_cache/routing/broken_filter.h"
#include "datasystem/client/object_cache/routing/routing.h"
#include "datasystem/client/object_cache/routing/state_filter.h"
#include "datasystem/common/util/hash_ring_token.h"
#include "datasystem/common/util/status_helper.h"

namespace datasystem {
namespace client {
namespace {
constexpr size_t DEFAULT_FILTER_COUNT = 2;
constexpr size_t MAX_ROUTING_TOKENS = 640'000;

HostPort SampleUniform(const std::vector<HostPort> &candidates)
{
    static thread_local std::mt19937 rng{ std::random_device{}() };
    std::uniform_int_distribution<size_t> dist(0, candidates.size() - 1);
    return candidates[dist(rng)];
}
}  // namespace

WorkerRouter::WorkerRouter(std::string myHostId, std::vector<std::shared_ptr<IWorkerFilter>> additionalFilters,
                           std::shared_ptr<ClientReadBandwidthScheduler> bandwidthScheduler)
    : WorkerRouter(std::move(myHostId), std::make_shared<WorkerUbHealthRegistry>(), std::move(additionalFilters),
                   std::move(bandwidthScheduler))
{
}

WorkerRouter::WorkerRouter(std::string myHostId, std::shared_ptr<WorkerUbHealthRegistry> ubHealthRegistry,
                           std::vector<std::shared_ptr<IWorkerFilter>> additionalFilters,
                           std::shared_ptr<ClientReadBandwidthScheduler> bandwidthScheduler)
    : myHostId_(std::move(myHostId)), ubHealthRegistry_(std::move(ubHealthRegistry)),
      bandwidthScheduler_(std::move(bandwidthScheduler))
{
    if (ubHealthRegistry_ == nullptr) {
        throw std::invalid_argument("Worker UB health registry must not be null");
    }
    filters_.reserve(additionalFilters.size() + DEFAULT_FILTER_COUNT);
    filters_.emplace_back(std::make_shared<StateFilter>(this));
    brokenFilter_ = std::make_shared<BrokenFilter>();
    filters_.emplace_back(brokenFilter_);
    filters_.insert(filters_.end(), std::make_move_iterator(additionalFilters.begin()),
                    std::make_move_iterator(additionalFilters.end()));

    auto view = std::make_shared<RingView>();
    view->ring = std::make_shared<::datasystem::ClusterTopologyPb>();
    view->sameNodeWorkers = std::make_shared<std::vector<HostPort>>();
    view->tokenIndex = std::make_shared<TokenIndex>();
    std::atomic_store(&ringView_, std::shared_ptr<const RingView>(std::move(view)));
}

void WorkerRouter::SetHostId(std::string hostId)
{
    myHostId_ = std::move(hostId);
}

Status PreparedClusterTopology::BuildTokenIndex(const ::datasystem::ClusterTopologyPb &ring,
                                                std::shared_ptr<const TokenIndex> &tokenIndex)
{
    const auto tokensPerMember = ring.tokens_per_member();
    CHECK_FAIL_RETURN_STATUS(tokensPerMember > 0 && tokensPerMember <= MAX_HASH_RING_TOKENS_PER_MEMBER, K_INVALID,
                             "invalid hash ring tokens per member");
    size_t tokenMemberCount = 0;
    size_t routableMemberCount = 0;
    for (const auto &entry : ring.members()) {
        if (entry.second.state() != ::datasystem::MembershipPb::INITIAL) {
            ++tokenMemberCount;
        }
        if (entry.second.state() == ::datasystem::MembershipPb::ACTIVE
            || entry.second.state() == ::datasystem::MembershipPb::LEAVING) {
            ++routableMemberCount;
        }
    }
    CHECK_FAIL_RETURN_STATUS(tokenMemberCount <= MAX_ROUTING_TOKENS / tokensPerMember, K_INVALID,
                             "hash ring token count exceeds limit");
    auto idx = std::make_shared<TokenIndex>();
    std::unordered_set<uint32_t> occupied;
    occupied.reserve(routableMemberCount * tokensPerMember);
    for (const auto &entry : ring.members()) {
        if (entry.second.state() != ::datasystem::MembershipPb::ACTIVE
            && entry.second.state() != ::datasystem::MembershipPb::LEAVING) {
            continue;
        }
        HostPort hp;
        CHECK_FAIL_RETURN_STATUS(hp.ParseString(entry.first).IsOk(), K_INVALID, "invalid hash ring member address");
        std::vector<uint32_t> seeds(tokensPerMember);
        for (const auto &overridePb : entry.second.token_seed_overrides()) {
            CHECK_FAIL_RETURN_STATUS(
                overridePb.token_index() < tokensPerMember && overridePb.token_seed() > 0
                    && overridePb.token_seed() < MAX_HASH_RING_TOKEN_SEEDS,
                K_INVALID, "invalid hash ring token seed override");
            seeds[overridePb.token_index()] = overridePb.token_seed();
        }
        std::vector<uint32_t> tokens;
        MakeHashRingTokens(entry.first, seeds, tokens);
        for (uint32_t token : tokens) {
            CHECK_FAIL_RETURN_STATUS(occupied.insert(token).second, K_INVALID, "duplicate hash ring token");
            idx->tokenToWorker.emplace_back(token, static_cast<int>(idx->workers.size()));
        }
        idx->workers.push_back(std::move(hp));
    }
    std::sort(idx->tokenToWorker.begin(), idx->tokenToWorker.end(),
              [](const std::pair<uint32_t, int> &a, const std::pair<uint32_t, int> &b) {
                  return a.first < b.first;
              });
    tokenIndex = std::move(idx);
    return Status::OK();
}

PreparedClusterTopology::PreparedClusterTopology(
    ConstructionToken,
    std::shared_ptr<const ::datasystem::ClusterTopologyPb> topology,
    std::shared_ptr<const TokenIndex> tokenIndex)
    : topology_(std::move(topology)), tokenIndex_(std::move(tokenIndex))
{
}

Status PreparedClusterTopology::Create(::datasystem::ClusterTopologyPb &&ring,
                                       std::unique_ptr<PreparedClusterTopology> &prepared)
{
    std::shared_ptr<const TokenIndex> tokenIndex;
    RETURN_IF_NOT_OK(BuildTokenIndex(ring, tokenIndex));

    auto topology = std::make_shared<const ::datasystem::ClusterTopologyPb>(std::move(ring));
    prepared = std::make_unique<PreparedClusterTopology>(ConstructionToken{}, std::move(topology),
                                                         std::move(tokenIndex));
    return Status::OK();
}

const ::datasystem::ClusterTopologyPb &PreparedClusterTopology::GetTopology() const noexcept
{
    return *topology_;
}

const std::shared_ptr<const TokenIndex> &PreparedClusterTopology::GetTokenIndex() const noexcept
{
    return tokenIndex_;
}

bool WorkerRouter::IsWorkerAvailable(const HostPort &addr, WorkerAccessAction action) const
{
    return std::all_of(filters_.begin(), filters_.end(),
        [&](const std::shared_ptr<IWorkerFilter> &f) { return f->IsAvailable(addr, action); });
}

bool WorkerRouter::IsWorkerConnectionBroken(const HostPort &addr) const
{
    return brokenFilter_ != nullptr && !brokenFilter_->IsAvailable(addr, WorkerAccessAction::CONTROL);
}

bool WorkerRouter::IsExcluded(const HostPort &addr, const std::vector<HostPort> &exclude) const
{
    return std::any_of(exclude.begin(), exclude.end(),
        [&](const HostPort &e) { return e == addr; });
}

Status WorkerRouter::SelectWorkerByScheduling(const std::string &key, DataPlacementPolicy policy,
                                              WorkerAccessAction action, HostPort &worker,
                                              const std::vector<HostPort> &exclude) const
{
    CHECK_FAIL_RETURN_STATUS(initialized_.load(std::memory_order_acquire), K_NOT_READY, "Routing is not initialized");

    auto view = std::atomic_load(&ringView_);
    auto status = SelectWorkerFromView(key, policy, action, worker, exclude, view);
    if (!bandwidthScheduler_ || !bandwidthScheduler_->Enabled()) {
        return status;
    }

    // UB port health steers selection only where the verdict is authoritative: GET consumes the registry snapshot,
    // passive hints included, while SET must ignore unverified hints so that only the verified exclusions of the
    // SET filter chain apply. A null snapshot leaves every worker's health unknown, which keeps affinity.
    std::shared_ptr<const UbRoutingHealthSnapshot> healthSnapshot =
        action == WorkerAccessAction::SET ? nullptr : ubHealthRegistry_->GetRoutingSnapshot();
    uint64_t taskId = 0;
    if (bandwidthScheduler_->ShouldKeepAffinity(worker, key, healthSnapshot, taskId)) {
        return status;
    }

    HostPort selected;
    if (bandwidthScheduler_->SelectWorker(key, filters_, exclude, worker, healthSnapshot, taskId, selected, action)) {
        if (selected != worker) {
            worker = std::move(selected);
        }
        return Status::OK();
    }
    return status;
}

Status WorkerRouter::SelectWorker(const std::string &key, DataPlacementPolicy policy, WorkerAccessAction action,
                                  HostPort &worker, const std::vector<HostPort> &exclude) const
{
    if (policy == DataPlacementPolicy::PREFERRED_META_OWNER) {
        return SelectWorkerByScheduling(key, policy, action, worker, exclude);
    }
    auto view = std::atomic_load(&ringView_);
    return SelectWorkerFromView(key, policy, action, worker, exclude, view);
}

Status WorkerRouter::SelectWorkerFromCandidates(const std::vector<HostPort> &candidates,
                                                DataPlacementPolicy policy, WorkerAccessAction action,
                                                HostPort &worker,
                                                const std::vector<HostPort> &exclude) const
{
    CHECK_FAIL_RETURN_STATUS(initialized_.load(std::memory_order_acquire), K_NOT_READY, "Routing is not initialized");
    auto view = std::atomic_load(&ringView_);
    const auto &sameNodeWorkers = *view->sameNodeWorkers;
    std::optional<HostPort> fallback;
    for (const auto &candidate : candidates) {
        const auto ringMember = view->ring->members().find(candidate.ToString());
        const bool routable = ringMember != view->ring->members().end()
                              && (ringMember->second.state() == ::datasystem::MembershipPb::ACTIVE
                                  || ringMember->second.state() == ::datasystem::MembershipPb::LEAVING);
        if (!routable || IsExcluded(candidate, exclude) || !IsWorkerAvailable(candidate, action)) {
            continue;
        }
        const bool sameNode = std::find(sameNodeWorkers.begin(), sameNodeWorkers.end(), candidate)
                              != sameNodeWorkers.end();
        if (policy != DataPlacementPolicy::PREFERRED_META_OWNER && sameNode) {
            worker = candidate;
            return Status::OK();
        }
        if (policy != DataPlacementPolicy::REQUIRED_SAME_NODE && !fallback.has_value()) {
            fallback = candidate;
        }
    }
    if (fallback.has_value()) {
        worker = std::move(*fallback);
        return Status::OK();
    }
    return Status(K_NO_AVAILABLE_WORKER, "No redirect candidate satisfies routing policy");
}

Status WorkerRouter::SelectWorkerFromView(const std::string &key, DataPlacementPolicy policy,
                                          WorkerAccessAction action, HostPort &worker,
                                          const std::vector<HostPort> &exclude,
                                          const std::shared_ptr<const RingView> &view,
                                          const std::vector<HostPort> *spreadCandidates) const
{
    const auto &idx = view->tokenIndex;
    uint32_t keyHash = MurmurHash3_32(key);

    if (policy != DataPlacementPolicy::PREFERRED_META_OWNER) {
        const auto &sameNodeWorkers = *view->sameNodeWorkers;
        const size_t sameNodeCount = sameNodeWorkers.size();
        const size_t start = sameNodeCount == 0 ? 0 : keyHash % sameNodeCount;
        for (size_t i = 0; i < sameNodeCount; ++i) {
            const auto &w = sameNodeWorkers[(start + i) % sameNodeCount];
            if (IsExcluded(w, exclude)) {
                continue;
            }
            if (IsWorkerAvailable(w, action)) {
                worker = w;
                return Status::OK();
            }
        }
        if (policy == DataPlacementPolicy::REQUIRED_SAME_NODE) {
            return Status(K_NO_AVAILABLE_WORKER, "No same-node worker is available");
        }
    }

    // PREFERRED_META_OWNER, or the fallback for PREFERRED_SAME_NODE.
    if (idx->tokenToWorker.empty()) {
        return Status(K_NOT_FOUND, "Hash ring is empty, no routable workers");
    }

    // RoutingSnapshot owns closed token ranges, so an exact token hash belongs to that token's worker.
    auto iter = std::lower_bound(idx->tokenToWorker.begin(), idx->tokenToWorker.end(), keyHash,
        [](const std::pair<uint32_t, int> &token, uint32_t val) { return token.first < val; });
    int start = (iter == idx->tokenToWorker.end()) ? 0 : static_cast<int>(iter - idx->tokenToWorker.begin());

    if (exclude.empty()) {
        return SelectFirstAvailableFromRing(idx, start, action, exclude, worker);
    }
    // Owner-first failover: a key whose ring owner is still routable keeps its deterministic
    // placement; only keys pushed away from an excluded or unavailable owner fan out randomly.
    const HostPort &owner = idx->workers[idx->tokenToWorker[start].second];
    if (!IsExcluded(owner, exclude) && IsWorkerAvailable(owner, action)) {
        worker = owner;
        return Status::OK();
    }
    if (spreadCandidates != nullptr) {
        if (spreadCandidates->empty()) {
            return Status(K_NO_AVAILABLE_WORKER, "All workers filtered or excluded");
        }
        worker = SampleUniform(*spreadCandidates);
        return Status::OK();
    }
    return SelectSpreadFromRing(idx, action, exclude, worker);
}

Status WorkerRouter::SelectFirstAvailableFromRing(const std::shared_ptr<const TokenIndex> &idx, int start,
                                                  WorkerAccessAction action, const std::vector<HostPort> &exclude,
                                                  HostPort &worker) const
{
    int total = static_cast<int>(idx->tokenToWorker.size());
    for (int i = 0; i < total; ++i) {
        int slot = (start + i) % total;
        int workerIdx = idx->tokenToWorker[slot].second;
        const HostPort &candidate = idx->workers[workerIdx];
        if (IsExcluded(candidate, exclude)) {
            continue;
        }
        if (IsWorkerAvailable(candidate, action)) {
            worker = candidate;
            return Status::OK();
        }
    }
    return Status(K_NO_AVAILABLE_WORKER, "All workers filtered or excluded");
}

std::vector<HostPort> WorkerRouter::CollectSpreadCandidates(const std::shared_ptr<const TokenIndex> &idx,
                                                            WorkerAccessAction action,
                                                            const std::vector<HostPort> &exclude) const
{
    std::vector<HostPort> candidates;
    candidates.reserve(idx->workers.size());
    for (const auto &candidate : idx->workers) {
        if (IsExcluded(candidate, exclude) || !IsWorkerAvailable(candidate, action)) {
            continue;
        }
        candidates.push_back(candidate);
    }
    return candidates;
}

Status WorkerRouter::SelectSpreadFromRing(const std::shared_ptr<const TokenIndex> &idx,
                                          WorkerAccessAction action, const std::vector<HostPort> &exclude,
                                          HostPort &worker) const
{
    // Failover spread contract: when the caller excludes workers (e.g. retrying away a dead
    // owner), every currently available candidate must be equally likely so independent
    // retries fan out across survivors instead of stampeding the deterministic ring successor.
    auto candidates = CollectSpreadCandidates(idx, action, exclude);
    if (candidates.empty()) {
        return Status(K_NO_AVAILABLE_WORKER, "All workers filtered or excluded");
    }
    worker = SampleUniform(candidates);
    return Status::OK();
}

Status WorkerRouter::SelectWorkers(const std::vector<std::string> &keys, DataPlacementPolicy policy,
                                   WorkerAccessAction action,
                                   std::unordered_map<HostPort, std::vector<std::string>> &groups,
                                   const std::vector<HostPort> &exclude, const std::string &keyPrefix,
                                   const HostPort *confirmedLocalWorker) const
{
    auto view = std::atomic_load(&ringView_);
    // A bound SHM channel proves locality even when the snapshot has no host IDs.
    if (confirmedLocalWorker != nullptr && !keys.empty() && policy != DataPlacementPolicy::PREFERRED_META_OWNER
        && view->sameNodeWorkers->empty() && !IsExcluded(*confirmedLocalWorker, exclude)
        && IsWorkerAvailable(*confirmedLocalWorker, action)) {
        groups.clear();
        groups.emplace(*confirmedLocalWorker, keys);
        return Status::OK();
    }
    return GroupKeys(keys, policy, action, groups, exclude, keyPrefix, view,
                     [&keys](size_t i) -> decltype(auto) { return keys[i]; });
}

Status WorkerRouter::GroupReadsByOwner(const std::vector<std::string> &keys, ReadOwnerGroups &groups,
                                       const std::vector<HostPort> &exclude, const std::string &keyPrefix) const
{
    return GroupKeys(keys, DataPlacementPolicy::PREFERRED_META_OWNER, WorkerAccessAction::GET, groups, exclude,
                     keyPrefix, std::atomic_load(&ringView_), [](size_t i) { return i; });
}

template <typename Groups, typename ValueAt>
Status WorkerRouter::GroupKeys(const std::vector<std::string> &keys, DataPlacementPolicy policy,
                               WorkerAccessAction action, Groups &groups, const std::vector<HostPort> &exclude,
                               const std::string &keyPrefix, const std::shared_ptr<const RingView> &view,
                               ValueAt valueAt) const
{
    if (keys.empty()) {
        groups.clear();
        return Status::OK();
    }
    // The failover candidate set does not depend on the key, so collect it once per batch and
    // sample per key instead of rescanning every token for every key.
    std::vector<HostPort> spreadCandidates;
    if (!exclude.empty()) {
        spreadCandidates = CollectSpreadCandidates(view->tokenIndex, action, exclude);
    }
    const std::vector<HostPort> *spreadPtr = exclude.empty() ? nullptr : &spreadCandidates;
    Groups newGroups;
    std::string scopedKey = keyPrefix;
    for (size_t i = 0; i < keys.size(); ++i) {
        if (!keyPrefix.empty()) {
            scopedKey.replace(keyPrefix.size(), std::string::npos, keys[i]);
        }
        HostPort owner;
        const auto &placementKey = keyPrefix.empty() ? keys[i] : scopedKey;
        RETURN_IF_NOT_OK(SelectWorkerFromView(placementKey, policy, action, owner, exclude, view, spreadPtr));
        newGroups[owner].push_back(valueAt(i));
    }
    groups = std::move(newGroups);
    return Status::OK();
}

Status WorkerRouter::SelectFailoverWorker(DataPlacementPolicy policy, WorkerAccessAction action, HostPort &worker,
                                          const std::vector<HostPort> &exclude) const
{
    CHECK_FAIL_RETURN_STATUS(initialized_.load(std::memory_order_acquire), K_NOT_READY, "Routing is not initialized");
    auto view = std::atomic_load(&ringView_);
    if (view->tokenIndex->tokenToWorker.empty()) {
        return Status(K_NOT_FOUND, "Hash ring is empty, no routable workers");
    }
    auto candidates = CollectSpreadCandidates(view->tokenIndex, action, exclude);
    if (candidates.empty()) {
        return Status(K_NO_AVAILABLE_WORKER, "All workers filtered or excluded");
    }
    if (policy != DataPlacementPolicy::PREFERRED_META_OWNER) {
        const auto &sameNodeWorkers = *view->sameNodeWorkers;
        std::vector<HostPort> sameNodeCandidates;
        for (const auto &candidate : candidates) {
            if (std::find(sameNodeWorkers.begin(), sameNodeWorkers.end(), candidate) != sameNodeWorkers.end()) {
                sameNodeCandidates.push_back(candidate);
            }
        }
        if (!sameNodeCandidates.empty()) {
            worker = SampleUniform(sameNodeCandidates);
            return Status::OK();
        }
        if (policy == DataPlacementPolicy::REQUIRED_SAME_NODE) {
            return Status(K_NO_AVAILABLE_WORKER, "No same-node worker is available");
        }
    }
    worker = SampleUniform(candidates);
    return Status::OK();
}

std::vector<HostPort> WorkerRouter::GetAvailableSameNodeWorkers() const
{
    auto view = std::atomic_load(&ringView_);
    std::vector<HostPort> workers;
    for (const auto &worker : *view->sameNodeWorkers) {
        if (IsWorkerAvailable(worker, WorkerAccessAction::CONTROL)) {
            workers.emplace_back(worker);
        }
    }
    return workers;
}

std::vector<HostPort> WorkerRouter::GetAvailableWorkers() const
{
    auto view = std::atomic_load(&ringView_);
    std::vector<HostPort> result;
    for (const auto &w : view->tokenIndex->workers) {
        if (IsWorkerAvailable(w, WorkerAccessAction::CONTROL)) {
            result.push_back(w);
        }
    }
    return result;
}

std::shared_ptr<const UbRoutingHealthSnapshot> WorkerRouter::GetUbRoutingHealthSnapshot() const
{
    return ubHealthRegistry_->GetRoutingSnapshot();
}

void WorkerRouter::UpdateHashRing(const PreparedClusterTopology &prepared,
                                  const std::unordered_map<std::string, std::string> &hostIdMap)
{
    const auto &ring = prepared.topology_;

    // Build same-node workers list
    auto sameNode = std::make_shared<std::vector<HostPort>>();
    for (const auto &entry : ring->members()) {
        if (entry.second.state() != ::datasystem::MembershipPb::ACTIVE) {
            continue;
        }
        auto it = hostIdMap.find(entry.first);
        if (!myHostId_.empty() && it != hostIdMap.end() && it->second == myHostId_) {
            HostPort hp;
            if (hp.ParseString(entry.first).IsOk()) {
                sameNode->push_back(std::move(hp));
            }
        }
    }
    // Stable ordering makes same-node placement deterministic across protobuf map iteration orders.
    std::sort(sameNode->begin(), sameNode->end());

    // Build new view (all-or-nothing: readers see consistent ring + index + sameNode)
    auto newView = std::make_shared<RingView>();
    newView->ring = ring;
    newView->sameNodeWorkers = sameNode;
    newView->tokenIndex = prepared.tokenIndex_;

    // Single atomic store — all readers see the new view atomically
    std::atomic_store(&ringView_, std::shared_ptr<const RingView>(std::move(newView)));
    ubHealthRegistry_->ReconcileTopology(*ring);
    initialized_.store(true, std::memory_order_release);

    // Notify filters
    for (auto &f : filters_) {
        f->OnHashRingUpdated(*ring);
    }
    if (bandwidthScheduler_) {
        bandwidthScheduler_->RefreshCandidates(prepared.tokenIndex_->workers);
    }
}

void WorkerRouter::UpdateState(const HostPort &addr, StatusCode status)
{
    for (auto &f : filters_) {
        f->OnWorkerStateChange(addr, status);
    }
}

WorkerRingState WorkerRouter::GetRingState(const HostPort &addr) const
{
    auto view = std::atomic_load(&ringView_);
    std::string addrStr = addr.ToString();
    auto it = view->ring->members().find(addrStr);
    if (it == view->ring->members().end()) {
        return WorkerRingState::UNKNOWN;
    }
    switch (it->second.state()) {
        case ::datasystem::MembershipPb::INITIAL:
            return WorkerRingState::INITIAL;
        case ::datasystem::MembershipPb::JOINING:
            return WorkerRingState::JOINING;
        case ::datasystem::MembershipPb::ACTIVE:
            return WorkerRingState::ACTIVE;
        case ::datasystem::MembershipPb::PRE_LEAVING:
            return WorkerRingState::PRE_LEAVING;
        case ::datasystem::MembershipPb::LEAVING:
            return WorkerRingState::LEAVING;
        case ::datasystem::MembershipPb::FAILED:
            return WorkerRingState::FAILED;
        default:
            return WorkerRingState::UNKNOWN;
    }
}

}  // namespace client
}  // namespace datasystem
