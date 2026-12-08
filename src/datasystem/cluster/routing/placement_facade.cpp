/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0 (the "License");
 */

/**
 * Description: Single-Snapshot foreground cluster placement facade.
 */
#include "datasystem/cluster/routing/placement_facade.h"

#include <utility>

#include "datasystem/cluster/model/topology_diagnostics.h"
#include "datasystem/common/log/log.h"
#include "datasystem/common/util/status_helper.h"

namespace datasystem::cluster {
namespace {
constexpr uint64_t NEW_META_REROUTE_LOG_THROTTLE = 100;
constexpr size_t DIAGNOSTIC_KEY_PREFIX_LEN = 16;
}

PlacementFacade::PlacementFacade(const TopologySnapshotState &snapshots, const IRoutingAlgorithm &algorithm,
                                 std::string localAddress)
    : snapshots_(snapshots), algorithm_(algorithm), localAddress_(std::move(localAddress))
{
}

Status PlacementFacade::LocateInSnapshot(const TopologySnapshot &snapshot, uint32_t token,
                                         PlacementDecision &decision) const
{
    const Member *owner = nullptr;
    RETURN_IF_NOT_OK(algorithm_.LocateOwner(snapshot, token, owner));
    CHECK_FAIL_RETURN_STATUS(owner != nullptr, K_RUNTIME_ERROR, "routing algorithm returned a null owner");
    decision = { snapshot.Version(), owner->identity.address };
    return Status::OK();
}

Status PlacementFacade::Locate(std::string_view placementKey, PlacementDecision &decision) const
{
    std::shared_ptr<const TopologySnapshot> snapshot;
    RETURN_IF_NOT_OK(snapshots_.Load(snapshot));
    return LocateInSnapshot(*snapshot, algorithm_.Hash(placementKey), decision);
}

Status PlacementFacade::LocateToken(uint32_t token, PlacementDecision &decision) const
{
    std::shared_ptr<const TopologySnapshot> snapshot;
    RETURN_IF_NOT_OK(snapshots_.Load(snapshot));
    return LocateInSnapshot(*snapshot, token, decision);
}

Status PlacementFacade::LocateBatch(const std::vector<std::string_view> &placementKeys,
                                    BatchPlacementDecision &decision) const
{
    CHECK_FAIL_RETURN_STATUS(!placementKeys.empty() && placementKeys.size() <= kMaxBatchKeys, K_INVALID,
                             "invalid cluster placement batch size");
    std::shared_ptr<const TopologySnapshot> snapshot;
    RETURN_IF_NOT_OK(snapshots_.Load(snapshot));
    BatchPlacementDecision built;
    built.topologyVersion = snapshot->Version();
    built.items.reserve(placementKeys.size());
    for (auto key : placementKeys) {
        PlacementDecision item;
        auto status = LocateInSnapshot(*snapshot, algorithm_.Hash(key), item);
        built.items.emplace_back(BatchPlacementItem{ std::move(item), std::move(status) });
    }
    decision = std::move(built);
    return Status::OK();
}

Status PlacementFacade::LocateSurvivingOwner(std::string_view placementKey, PlacementDecision &decision) const
{
    std::shared_ptr<const TopologySnapshot> snapshot;
    RETURN_IF_NOT_OK(snapshots_.Load(snapshot));
    return LocateSurvivingInSnapshot(*snapshot, placementKey, decision);
}

Status PlacementFacade::LocateSurvivingOwnerBatch(const std::vector<std::string_view> &placementKeys,
                                                  BatchPlacementDecision &decision) const
{
    CHECK_FAIL_RETURN_STATUS(!placementKeys.empty() && placementKeys.size() <= kMaxBatchKeys, K_INVALID,
                             "invalid cluster placement batch size");
    std::shared_ptr<const TopologySnapshot> snapshot;
    RETURN_IF_NOT_OK(snapshots_.Load(snapshot));
    BatchPlacementDecision built;
    built.topologyVersion = snapshot->Version();
    built.items.reserve(placementKeys.size());
    for (auto key : placementKeys) {
        PlacementDecision item;
        auto status = LocateSurvivingInSnapshot(*snapshot, key, item);
        built.items.emplace_back(BatchPlacementItem{ std::move(item), std::move(status) });
    }
    decision = std::move(built);
    return Status::OK();
}

Status PlacementFacade::IsLocalBatchFinalOwner(std::string_view placementKey, bool &isFinalOwner) const
{
    isFinalOwner = false;
    std::shared_ptr<const TopologySnapshot> snapshot;
    RETURN_IF_NOT_OK(snapshots_.Load(snapshot));
    const auto &batch = snapshot->GetActiveBatch();
    if (!batch.has_value()
        || (batch->type != TopologyChangeType::SCALE_OUT && batch->type != TopologyChangeType::SCALE_IN)) {
        return Status::OK();
    }
    const Member *prospective = nullptr;
    RETURN_IF_NOT_OK(algorithm_.LocateProspectiveOwner(*snapshot, algorithm_.Hash(placementKey), prospective));
    CHECK_FAIL_RETURN_STATUS(prospective != nullptr, K_RUNTIME_ERROR,
                             "routing algorithm returned a null prospective owner");
    isFinalOwner = prospective->identity.address == localAddress_;
    return Status::OK();
}

Status PlacementFacade::LocateSurvivingInSnapshot(const TopologySnapshot &snapshot, std::string_view placementKey,
                                                  PlacementDecision &decision) const
{
    const uint32_t token = algorithm_.Hash(placementKey);
    const Member *owner = nullptr;
    RETURN_IF_NOT_OK(algorithm_.LocateOwner(snapshot, token, owner));
    CHECK_FAIL_RETURN_STATUS(owner != nullptr, K_RUNTIME_ERROR, "routing algorithm returned a null owner");
    const Member *surviving = owner;
    if (owner->state == MemberState::LEAVING) {
        surviving = nullptr;
        RETURN_IF_NOT_OK(algorithm_.LocateProspectiveOwner(snapshot, token, surviving));
        CHECK_FAIL_RETURN_STATUS(surviving != nullptr, K_RUNTIME_ERROR,
                                 "routing algorithm returned a null prospective owner");
        if (surviving->state == MemberState::LEAVING) {
            surviving = owner;
        } else {
            // The prospective ring is token-identical to the post-batch final ring, so the fallback lands new
            // metadata on its final home; the rule is a pure function of the snapshot so every worker on one
            // topology version picks the same owner. A PRE_LEAVING target is intentionally accepted: it is the
            // final-ring owner for this token, and any other choice would strand the metadata off-ring.
            LOG_EVERY_N(INFO, NEW_META_REROUTE_LOG_THROTTLE)
                                   << "Committed owner " << owner->identity.address << " is LEAVING, reroute new "
                                   << "metadata " << owner->identity.address << " -> " << surviving->identity.address
                                   << " (state " << MemberStateName(surviving->state) << ") at topology version "
                                   << snapshot.Version() << ", key prefix "
                                   << std::string(placementKey.substr(0, DIAGNOSTIC_KEY_PREFIX_LEN));
        }
    }
    decision = { snapshot.Version(), surviving->identity.address };
    return Status::OK();
}

Status PlacementFacade::EvaluateRedirect(std::string_view placementKey, RedirectDecision &decision) const
{
    CHECK_FAIL_RETURN_STATUS(!localAddress_.empty(), K_INVALID, "local cluster member address is empty");
    std::shared_ptr<const TopologySnapshot> snapshot;
    RETURN_IF_NOT_OK(snapshots_.Load(snapshot));
    return EvaluateRedirectInSnapshot(*snapshot, placementKey, decision);
}

Status PlacementFacade::EvaluateRedirectInSnapshot(const TopologySnapshot &snapshot, std::string_view placementKey,
                                                    RedirectDecision &decision) const
{
    const uint32_t token = algorithm_.Hash(placementKey);
    const Member *owner = nullptr;
    RETURN_IF_NOT_OK(algorithm_.LocateOwner(snapshot, token, owner));
    CHECK_FAIL_RETURN_STATUS(owner != nullptr, K_RUNTIME_ERROR, "routing algorithm returned a null owner");
    RedirectDecision built;
    built.topologyVersion = snapshot.Version();
    built.committedOwnerAddress = owner->identity.address;
    built.action = built.committedOwnerAddress == localAddress_ ? RedirectAction::LOCAL : RedirectAction::REDIRECT;
    const auto &batch = snapshot.GetActiveBatch();
    const bool isOrdinaryBatch =
        batch.has_value()
        && (batch->type == TopologyChangeType::SCALE_OUT || batch->type == TopologyChangeType::SCALE_IN);
    const bool ownerLeaving = owner->state == MemberState::LEAVING;
    if (isOrdinaryBatch && (built.action == RedirectAction::LOCAL || ownerLeaving)) {
        built.batchEpoch = batch->epoch;
        const Member *prospective = nullptr;
        RETURN_IF_NOT_OK(algorithm_.LocateProspectiveOwner(snapshot, token, prospective));
        CHECK_FAIL_RETURN_STATUS(prospective != nullptr, K_RUNTIME_ERROR,
                                 "routing algorithm returned a null prospective owner");
        // A LEAVING prospective owner (overlapping ScaleIn batches) keeps the committed-owner decision, the same
        // fallback LocateSurvivingInSnapshot uses: redirecting there would point foreground traffic at another
        // exiting node and let members on one topology version disagree.
        if (prospective->identity.address != built.committedOwnerAddress
            && prospective->state != MemberState::LEAVING) {
            built.redirectTargetAddress = prospective->identity.address;
            if (batch->type == TopologyChangeType::SCALE_OUT) {
                // A LEAVING owner during a ScaleOut batch can only come from overlapping batches; waiting is the
                // conservative answer there because the prospective ring is not the committed destination yet.
                built.action = RedirectAction::WAIT;
            } else {
                // A LEAVING committed owner must never receive redirected foreground traffic: the committed-owner
                // fallback (GetRedirectTargetAddress) sends creates back to the exiting node and loops with the
                // worker-side surviving-owner reroute until the node disappears. Hand the traffic to the
                // batch-final owner instead, locally when this member already is it.
                built.action =
                    built.redirectTargetAddress == localAddress_ ? RedirectAction::LOCAL : RedirectAction::REDIRECT;
            }
        }
    }
    decision = std::move(built);
    return Status::OK();
}

Status PlacementFacade::EvaluateRedirectBatch(const std::vector<std::string_view> &placementKeys,
                                              BatchRedirectDecision &decision) const
{
    CHECK_FAIL_RETURN_STATUS(!localAddress_.empty(), K_INVALID, "local cluster member address is empty");
    CHECK_FAIL_RETURN_STATUS(!placementKeys.empty() && placementKeys.size() <= kMaxBatchKeys, K_INVALID,
                             "invalid cluster redirect batch size");
    std::shared_ptr<const TopologySnapshot> snapshot;
    RETURN_IF_NOT_OK(snapshots_.Load(snapshot));
    BatchRedirectDecision built;
    built.topologyVersion = snapshot->Version();
    built.decisions.reserve(placementKeys.size());
    for (auto key : placementKeys) {
        RedirectDecision item;
        RETURN_IF_NOT_OK(EvaluateRedirectInSnapshot(*snapshot, key, item));
        built.decisions.emplace_back(std::move(item));
    }
    decision = std::move(built);
    return Status::OK();
}

Status PlacementFacade::IsLocalOwner(std::string_view placementKey, bool &isLocal) const
{
    RedirectDecision decision;
    RETURN_IF_NOT_OK(EvaluateRedirect(placementKey, decision));
    isLocal = decision.committedOwnerAddress == localAddress_;
    return Status::OK();
}

bool PlacementFacade::IsScaleOutHandoffComplete(std::string_view placementKey, uint64_t batchEpoch) const noexcept
{
    return snapshots_.IsScaleOutHandoffComplete(batchEpoch, algorithm_.Hash(placementKey));
}

}  // namespace datasystem::cluster
