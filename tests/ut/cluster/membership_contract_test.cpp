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
 * Description: Membership lease wire-value contract tests.
 */
#include "datasystem/cluster/membership/membership_value_codec.h"
#include "datasystem/cluster/membership/membership_endpoint_view.h"
#include "datasystem/cluster/runtime/topology_snapshot_state.h"

#include <array>
#include <utility>

#include "datasystem/protos/coordinator.pb.h"
#include "gtest/gtest.h"

#include "ut/common.h"

namespace datasystem::cluster {
namespace {

constexpr size_t MAX_MEMBERSHIP_VALUE_BYTES = 64 * 1024;

struct LifecycleCase {
    MemberLifecycleState state;
    coordinator::WorkerServiceInfoPb::StatePb statePb;
};

constexpr std::array<LifecycleCase, 6> LIFECYCLE_CASES = {
    LifecycleCase{ MemberLifecycleState::STARTING, coordinator::WorkerServiceInfoPb::START },
    LifecycleCase{ MemberLifecycleState::RESTARTING, coordinator::WorkerServiceInfoPb::RESTART },
    LifecycleCase{ MemberLifecycleState::RECOVERING, coordinator::WorkerServiceInfoPb::RECOVER },
    LifecycleCase{ MemberLifecycleState::READY, coordinator::WorkerServiceInfoPb::READY },
    LifecycleCase{ MemberLifecycleState::EXITING, coordinator::WorkerServiceInfoPb::EXITING },
    LifecycleCase{ MemberLifecycleState::DOWNGRADE_RESTARTING, coordinator::WorkerServiceInfoPb::DOWNGRADE_RESTART },
};

TEST(MemberServiceInfoTest, DecodesCoordinatorPayloadWithVersion)
{
    coordinator::WorkerServiceInfoPb wire;
    wire.set_timestamp(12345);
    wire.set_state(coordinator::WorkerServiceInfoPb::READY);
    wire.set_host_id("host-a");
    wire.set_compatibility_version("v1");

    MembershipValue out;
    Status rc = MembershipValueCodec::Decode(wire.SerializeAsString(), out);
    DS_EXPECT_OK(rc);
    EXPECT_EQ(out.timestamp, 12345);
    EXPECT_EQ(out.lifecycleState, MemberLifecycleState::READY);
    EXPECT_EQ(out.hostId, "host-a");
    EXPECT_EQ(out.compatibilityVersion, "v1");
}

TEST(MemberServiceInfoTest, DecodesWithoutHostId)
{
    coordinator::WorkerServiceInfoPb wire;
    wire.set_timestamp(123);
    wire.set_state(coordinator::WorkerServiceInfoPb::READY);
    MembershipValue parsed;
    Status rc = MembershipValueCodec::Decode(wire.SerializeAsString(), parsed);
    DS_EXPECT_OK(rc);
    EXPECT_EQ(parsed.timestamp, 123);
    EXPECT_EQ(parsed.lifecycleState, MemberLifecycleState::READY);
    EXPECT_EQ(parsed.hostId, "");
}

TEST(MemberServiceInfoTest, TestEmptyHostId)
{
    std::string bytes;
    DS_ASSERT_OK(MembershipValueCodec::Encode({ 123, MemberLifecycleState::READY, "", "v1" }, bytes));
    MembershipValue parsed;
    Status rc = MembershipValueCodec::Decode(bytes, parsed);
    EXPECT_EQ(parsed.compatibilityVersion, "v1");
    DS_EXPECT_OK(rc);
    EXPECT_EQ(parsed.timestamp, 123);
    EXPECT_EQ(parsed.lifecycleState, MemberLifecycleState::READY);
    EXPECT_EQ(parsed.hostId, "");
}

TEST(MemberServiceInfoTest, RejectsMalformedPayload)
{
    MembershipValue out{ 1, MemberLifecycleState::READY, "host", "v1" };
    Status rc = MembershipValueCodec::Decode("invalid_value", out);
    DS_EXPECT_NOT_OK(rc);
    EXPECT_EQ(rc.GetCode(), K_INVALID);
    EXPECT_EQ(out.timestamp, 0);
    EXPECT_EQ(out.lifecycleState, MemberLifecycleState::UNKNOWN);
    EXPECT_EQ(out.hostId, "");
    EXPECT_EQ(out.compatibilityVersion, "");
}

TEST(MembershipContractTest, PreservesMasterGoldenPayloadForEveryWireState)
{
    for (const auto &testCase : LIFECYCLE_CASES) {
        MembershipValue input{ 123456, testCase.state, "host-a", "v1" };
        std::string bytes;
        DS_ASSERT_OK(MembershipValueCodec::Encode(input, bytes));

        coordinator::WorkerServiceInfoPb wire;
        ASSERT_TRUE(wire.ParseFromString(bytes));
        EXPECT_EQ(wire.timestamp(), input.timestamp);
        EXPECT_EQ(wire.state(), testCase.statePb);
        EXPECT_EQ(wire.host_id(), input.hostId);
        EXPECT_EQ(wire.compatibility_version(), input.compatibilityVersion);

        MembershipValue output;
        DS_ASSERT_OK(MembershipValueCodec::Decode(bytes, output));
        EXPECT_EQ(output.timestamp, input.timestamp);
        EXPECT_EQ(output.lifecycleState, input.lifecycleState);
        EXPECT_EQ(output.hostId, input.hostId);
        EXPECT_EQ(output.compatibilityVersion, input.compatibilityVersion);
    }
}

TEST(MembershipContractTest, RejectsLegacyTextPayloads)
{
    for (const auto *state : { "start", "restart", "recover", "ready", "exiting", "d_rst" }) {
        MembershipValue output{ 1, MemberLifecycleState::READY, "old-host", "old-version" };
        const auto bytes = std::string("123456;") + state + ";host-a;v1";
        EXPECT_EQ(MembershipValueCodec::Decode(bytes, output).GetCode(), K_INVALID);
        EXPECT_EQ(output.timestamp, 0);
        EXPECT_EQ(output.lifecycleState, MemberLifecycleState::UNKNOWN);
        EXPECT_TRUE(output.hostId.empty());
        EXPECT_TRUE(output.compatibilityVersion.empty());
    }
}

TEST(MembershipContractTest, RejectsNonWireLifecycleStates)
{
    std::string bytes;
    EXPECT_EQ(MembershipValueCodec::Encode({ 1, MemberLifecycleState::UNKNOWN, "", "" }, bytes).GetCode(), K_INVALID);
    EXPECT_EQ(MembershipValueCodec::Encode({ 1, MemberLifecycleState::FAILED, "", "" }, bytes).GetCode(), K_INVALID);
}

TEST(MembershipContractTest, RejectsMalformedAndUnspecifiedPayload)
{
    MembershipValue output{ 1, MemberLifecycleState::READY, "old-host", "old-version" };
    EXPECT_EQ(MembershipValueCodec::Decode("malformed", output).GetCode(), K_INVALID);
    EXPECT_EQ(output.lifecycleState, MemberLifecycleState::UNKNOWN);

    output = { 1, MemberLifecycleState::READY, "old-host", "old-version" };
    EXPECT_EQ(MembershipValueCodec::Decode("123;invalid", output).GetCode(), K_INVALID);
    EXPECT_EQ(output.lifecycleState, MemberLifecycleState::UNKNOWN);

    coordinator::WorkerServiceInfoPb wire;
    wire.set_state(coordinator::WorkerServiceInfoPb::UNSPECIFIED);
    std::string bytes;
    ASSERT_TRUE(wire.SerializeToString(&bytes));
    EXPECT_EQ(MembershipValueCodec::Decode(bytes, output).GetCode(), K_INVALID);
    EXPECT_EQ(output.lifecycleState, MemberLifecycleState::UNKNOWN);
}

TEST(MembershipContractTest, RejectsOversizedPayload)
{
    MembershipValue output{ 1, MemberLifecycleState::READY, "old-host", "old-version" };
    const std::string oversized(MAX_MEMBERSHIP_VALUE_BYTES + 1, 'x');
    EXPECT_EQ(MembershipValueCodec::Decode(oversized, output).GetCode(), K_INVALID);
    EXPECT_EQ(output.lifecycleState, MemberLifecycleState::UNKNOWN);
}

TEST(MembershipContractTest, SeparatesLeaseStateFromTopologyState)
{
    MembershipRecord record{ "127.0.0.1:31501", MemberLifecycleState::READY, 0, "" };
    EXPECT_EQ(record.address, "127.0.0.1:31501");
    EXPECT_EQ(record.state, MemberLifecycleState::READY);
}

TEST(MembershipEndpointViewTest, CoordinatorWriteCandidatesRequireReadyActiveReachablePeer)
{
    TopologyState topology;
    topology.version = 1;
    topology.members = {
        Member{ { std::string(16, 'a'), "127.0.0.1:1" }, MemberState::ACTIVE, { 1 } },
        Member{ { std::string(16, 'b'), "127.0.0.1:2" }, MemberState::ACTIVE, { 2 } }
    };
    std::shared_ptr<const TopologySnapshot> snapshot;
    DS_ASSERT_OK(TopologySnapshot::Create(topology, 1, std::string(64, 'a'), snapshot));
    TopologySnapshotState snapshots;
    SnapshotUpdateOutcome outcome;
    DS_ASSERT_OK(snapshots.Publish(snapshot, outcome));
    MembershipEndpointView disabled(snapshots);
    EXPECT_FALSE(disabled.SupportsWriteRedirect());
    MembershipEndpointView view(snapshots, true);
    EXPECT_TRUE(view.SupportsWriteRedirect());
    EXPECT_TRUE(view.GetWriteCandidates("127.0.0.1:1", "key", 3).empty());
    EXPECT_EQ(view.UpdateMembership("127.0.0.1:1", { 0, MemberLifecycleState::READY, {}, {} }, 0).GetCode(), K_INVALID);
    DS_ASSERT_OK(view.UpdateMembership("127.0.0.1:1", { 0, MemberLifecycleState::READY, {}, {} }, 1));
    DS_ASSERT_OK(view.UpdateMembership("127.0.0.1:2", { 0, MemberLifecycleState::READY, {}, {} }, 1));
    DS_ASSERT_OK(view.UpdateMembership("127.0.0.1:3", { 0, MemberLifecycleState::READY, {}, {} }, 1));
    EXPECT_EQ(view.GetWriteCandidates("127.0.0.1:1", "key", 3),
              std::vector<std::string>({ "127.0.0.1:2" }));
    DS_ASSERT_OK(view.DeleteMembership("127.0.0.1:2", 2));
    EXPECT_TRUE(view.GetWriteCandidates("127.0.0.1:1", "key", 3).empty());
    DS_ASSERT_OK(view.UpdateMembership("127.0.0.1:2", { 0, MemberLifecycleState::READY, {}, {} }, 1));
    EXPECT_TRUE(view.GetWriteCandidates("127.0.0.1:1", "key", 3).empty());
    DS_ASSERT_OK(view.UpdateMembership("127.0.0.1:2", { 0, MemberLifecycleState::READY, {}, {} }, 3));
    DS_ASSERT_OK(view.UpdateObservation({ topology.members[1].identity, 1, EndpointAvailability::UNREACHABLE }));
    EXPECT_TRUE(view.GetWriteCandidates("127.0.0.1:1", "key", 3).empty());
    view.ClearMemberships();
    EXPECT_TRUE(view.GetWriteCandidates("", "key", 3).empty());
}

TEST(MembershipEndpointViewTest, BoundsAndDistributesCoordinatorWriteCandidates)
{
    TopologyState topology;
    topology.version = 1;
    for (size_t i = 0; i < 8; ++i) {
        auto id = std::string(15, 'a') + static_cast<char>('a' + i);
        topology.members.emplace_back(Member{ { std::move(id), "127.0.0.1:" + std::to_string(10000 + i) },
                                              MemberState::ACTIVE, { static_cast<uint32_t>(i + 1) } });
    }
    std::shared_ptr<const TopologySnapshot> snapshot;
    DS_ASSERT_OK(TopologySnapshot::Create(topology, 1, std::string(64, 'a'), snapshot));
    TopologySnapshotState snapshots;
    SnapshotUpdateOutcome outcome;
    DS_ASSERT_OK(snapshots.Publish(snapshot, outcome));
    MembershipEndpointView view(snapshots, true);
    for (const auto &member : topology.members) {
        DS_ASSERT_OK(view.UpdateMembership(member.identity.address, { 0, MemberLifecycleState::READY, {}, {} }, 1));
    }
    const auto selected = view.GetWriteCandidates("127.0.0.1:10000", "object-a", 3);
    EXPECT_EQ(selected.size(), 3U);
    EXPECT_EQ(view.GetWriteCandidates("127.0.0.1:10000", "object-a", 3), selected);
    bool distributed = false;
    for (size_t i = 0; i < topology.members.size(); ++i) {
        distributed = distributed
                      || view.GetWriteCandidates("127.0.0.1:10000", "object-" + std::to_string(i), 3) != selected;
    }
    EXPECT_TRUE(distributed);
    DS_ASSERT_OK(view.DeleteMembership(selected.front(), 2));
    const auto afterRemoval = view.GetWriteCandidates("127.0.0.1:10000", "object-a", 3);
    EXPECT_EQ(afterRemoval.size(), 3U);
    EXPECT_EQ(std::find(afterRemoval.begin(), afterRemoval.end(), selected.front()), afterRemoval.end());
}

TEST(MembershipEndpointViewTest, FencesLocalObservationByTopologyVersionAndIdentity)
{
    TopologyState topology;
    topology.version = 1;
    topology.members = { Member{ { std::string(16, 'a'), "127.0.0.1:1" }, MemberState::ACTIVE, { 1 } } };
    std::shared_ptr<const TopologySnapshot> snapshot;
    DS_ASSERT_OK(TopologySnapshot::Create(topology, 1, std::string(64, 'a'), snapshot));
    TopologySnapshotState snapshots;
    SnapshotUpdateOutcome outcome;
    DS_ASSERT_OK(snapshots.Publish(snapshot, outcome));
    MembershipEndpointView view(snapshots);
    EndpointObservation observation{ topology.members.front().identity, 1, EndpointAvailability::REACHABLE };
    DS_ASSERT_OK(view.UpdateObservation(observation));
    MemberEndpoint endpoint;
    DS_ASSERT_OK(view.ResolveByAddress(observation.identity.address, endpoint));
    EXPECT_EQ(endpoint.localAvailability, EndpointAvailability::REACHABLE);

    topology.version = 2;
    topology.members.front().state = MemberState::FAILED;
    topology.activeBatch = ActiveBatch{ TopologyChangeType::FAILURE, 2 };
    DS_ASSERT_OK(TopologySnapshot::Create(topology, 2, std::string(64, 'b'), snapshot));
    DS_ASSERT_OK(snapshots.Publish(snapshot, outcome));
    DS_ASSERT_OK(view.ResolveByAddress(observation.identity.address, endpoint));
    EXPECT_EQ(endpoint.localAvailability, EndpointAvailability::UNREACHABLE);
    EXPECT_EQ(view.UpdateObservation(observation).GetCode(), K_INVALID);
}

TEST(MembershipEndpointViewTest, ResolvesUnknownWithoutObservationAndRemovesStaleObservation)
{
    TopologyState topology;
    topology.version = 1;
    topology.members = { Member{ { std::string(16, 'a'), "127.0.0.1:1" }, MemberState::ACTIVE, { 1 } } };
    std::shared_ptr<const TopologySnapshot> snapshot;
    DS_ASSERT_OK(TopologySnapshot::Create(topology, 1, std::string(64, 'a'), snapshot));
    TopologySnapshotState snapshots;
    SnapshotUpdateOutcome outcome;
    DS_ASSERT_OK(snapshots.Publish(snapshot, outcome));
    MembershipEndpointView view(snapshots);
    MemberEndpoint endpoint;

    DS_ASSERT_OK(view.ResolveByAddress(topology.members.front().identity.address, endpoint));
    EXPECT_EQ(endpoint.localAvailability, EndpointAvailability::UNKNOWN);
    EndpointObservation observation{ topology.members.front().identity, 1, EndpointAvailability::REACHABLE };
    DS_ASSERT_OK(view.UpdateObservation(observation));

    topology.version = 2;
    DS_ASSERT_OK(TopologySnapshot::Create(topology, 2, std::string(64, 'b'), snapshot));
    DS_ASSERT_OK(snapshots.Publish(snapshot, outcome));
    view.RemoveStaleObservations();
    DS_ASSERT_OK(view.ResolveByAddress(topology.members.front().identity.address, endpoint));
    EXPECT_EQ(endpoint.localAvailability, EndpointAvailability::UNKNOWN);
}

TEST(MembershipEndpointViewTest, RejectsObservationWhenIdentityDoesNotMatchCurrentAddress)
{
    TopologyState topology;
    topology.version = 1;
    topology.members = { Member{ { std::string(16, 'a'), "127.0.0.1:1" }, MemberState::ACTIVE, { 1 } } };
    std::shared_ptr<const TopologySnapshot> snapshot;
    DS_ASSERT_OK(TopologySnapshot::Create(topology, 1, std::string(64, 'a'), snapshot));
    TopologySnapshotState snapshots;
    SnapshotUpdateOutcome outcome;
    DS_ASSERT_OK(snapshots.Publish(snapshot, outcome));
    MembershipEndpointView view(snapshots);
    EndpointObservation observation{ topology.members.front().identity, 1, EndpointAvailability::REACHABLE };
    observation.identity.id = std::string(16, 'b');

    EXPECT_EQ(view.UpdateObservation(observation).GetCode(), K_INVALID);
    MemberEndpoint endpoint;
    DS_ASSERT_OK(view.ResolveByAddress(observation.identity.address, endpoint));
    EXPECT_EQ(endpoint.localAvailability, EndpointAvailability::UNKNOWN);
}

TEST(MembershipEndpointViewTest, WaitsForMinimumTopologyVersion)
{
    TopologyState topology;
    topology.version = 1;
    std::shared_ptr<const TopologySnapshot> snapshot;
    DS_ASSERT_OK(TopologySnapshot::Create(topology, 1, std::string(64, 'a'), snapshot));
    TopologySnapshotState snapshots;
    SnapshotUpdateOutcome outcome;
    DS_ASSERT_OK(snapshots.Publish(snapshot, outcome));
    MembershipEndpointView view(snapshots);
    std::shared_ptr<const TopologySnapshot> observed;

    EXPECT_EQ(view.WaitForSnapshotVersion(2, std::chrono::steady_clock::now(), observed).GetCode(), K_TRY_AGAIN);

    topology.version = 2;
    DS_ASSERT_OK(TopologySnapshot::Create(topology, 2, std::string(64, 'b'), snapshot));
    DS_ASSERT_OK(snapshots.Publish(snapshot, outcome));
    DS_ASSERT_OK(view.WaitForSnapshotVersion(
        2, std::chrono::steady_clock::now() + std::chrono::seconds(1), observed));
    ASSERT_NE(observed, nullptr);
    EXPECT_EQ(observed->Version(), 2U);
}

TEST(MembershipEndpointViewTest, MembershipRefreshPreservesNewEventsAndRemovesAbsentMembers)
{
    TopologySnapshotState snapshots;
    MembershipEndpointView view(snapshots);
    DS_ASSERT_OK(view.UpdateMembership("127.0.0.1:1", { 0, MemberLifecycleState::READY, "new", {} }, 12));
    DS_ASSERT_OK(view.RefreshMemberships({ { "127.0.0.1:1", MemberLifecycleState::READY, 0, "old" } }, 10));
    std::unordered_map<std::string, std::string> hosts;
    DS_ASSERT_OK(view.GetHostIds(hosts));
    EXPECT_EQ(hosts.at("127.0.0.1:1"), "new");
    DS_ASSERT_OK(view.DeleteMembership("127.0.0.1:1", 13));
    DS_ASSERT_OK(view.RefreshMemberships({ { "127.0.0.1:1", MemberLifecycleState::READY, 0, "old" } }, 12));
    DS_ASSERT_OK(view.GetHostIds(hosts));
    EXPECT_TRUE(hosts.empty());
    DS_ASSERT_OK(view.RefreshMemberships({}, 13));
    DS_ASSERT_OK(view.UpdateMembership("127.0.0.1:1", { 0, MemberLifecycleState::READY, "late", {} }, 12));
    DS_ASSERT_OK(view.GetHostIds(hosts));
    EXPECT_TRUE(hosts.empty());
}

TEST(MembershipEndpointViewTest, DeleteRejectsPutNewerThanLastSnapshotButOlderThanDelete)
{
    TopologySnapshotState snapshots;
    MembershipEndpointView view(snapshots);
    DS_ASSERT_OK(view.RefreshMemberships({ { "127.0.0.1:1", MemberLifecycleState::READY, 0, "old" } }, 10));
    DS_ASSERT_OK(view.DeleteMembership("127.0.0.1:1", 13));
    DS_ASSERT_OK(view.UpdateMembership("127.0.0.1:1", { 0, MemberLifecycleState::READY, "late", {} }, 12));
    std::unordered_map<std::string, std::string> hosts;
    DS_ASSERT_OK(view.GetHostIds(hosts));
    EXPECT_TRUE(hosts.empty());
    DS_ASSERT_OK(view.RefreshMemberships({}, 13));
    DS_ASSERT_OK(view.UpdateMembership("127.0.0.1:1", { 0, MemberLifecycleState::READY, "rejoined", {} }, 14));
    DS_ASSERT_OK(view.GetHostIds(hosts));
    EXPECT_EQ(hosts.at("127.0.0.1:1"), "rejoined");
}

TEST(MembershipEndpointViewTest, FullRefreshReplacesHostIdsAndReadyCandidates)
{
    TopologyState topology;
    topology.version = 1;
    topology.members = {
        Member{ { std::string(16, 'a'), "127.0.0.1:1" }, MemberState::ACTIVE, { 1 } },
        Member{ { std::string(16, 'b'), "127.0.0.1:2" }, MemberState::ACTIVE, { 2 } }
    };
    std::shared_ptr<const TopologySnapshot> snapshot;
    DS_ASSERT_OK(TopologySnapshot::Create(topology, 1, std::string(64, 'a'), snapshot));
    TopologySnapshotState snapshots;
    SnapshotUpdateOutcome outcome;
    DS_ASSERT_OK(snapshots.Publish(snapshot, outcome));
    MembershipEndpointView view(snapshots, true);
    DS_ASSERT_OK(view.UpdateMembership("127.0.0.1:1", { 0, MemberLifecycleState::READY, "absent", {} }, 1));
    DS_ASSERT_OK(view.UpdateMembership("127.0.0.1:2", { 0, MemberLifecycleState::READY, "old", {} }, 1));
    DS_ASSERT_OK(view.RefreshMemberships({ { "127.0.0.1:2", MemberLifecycleState::STARTING, 0, "fresh" } }, 2));
    std::unordered_map<std::string, std::string> hosts;
    DS_ASSERT_OK(view.GetHostIds(hosts));
    EXPECT_EQ(hosts, (std::unordered_map<std::string, std::string>{ { "127.0.0.1:2", "fresh" } }));
    EXPECT_TRUE(view.GetWriteCandidates("", "key", 3).empty());
    DS_ASSERT_OK(view.UpdateMembership("127.0.0.1:1", { 0, MemberLifecycleState::READY, "late", {} }, 1));
    DS_ASSERT_OK(view.UpdateMembership("127.0.0.1:2", { 0, MemberLifecycleState::READY, "fresh", {} }, 3));
    EXPECT_EQ(view.GetWriteCandidates("", "key", 3), std::vector<std::string>({ "127.0.0.1:2" }));
    DS_ASSERT_OK(view.RefreshMemberships({}, 4));
    DS_ASSERT_OK(view.GetHostIds(hosts));
    EXPECT_TRUE(hosts.empty());
    EXPECT_TRUE(view.GetWriteCandidates("", "key", 3).empty());
}

TEST(MembershipEndpointViewTest, FullRefreshReclaimsDeletionTombstones)
{
    TopologySnapshotState snapshots;
    MembershipEndpointView view(snapshots);
    for (size_t index = 0; index < 20'000; ++index) {
        DS_ASSERT_OK(view.DeleteMembership("127.0.0.1:" + std::to_string(index + 1), 1));
    }
    DS_ASSERT_OK(view.RefreshMemberships({}, 2));
    DS_ASSERT_OK(view.UpdateMembership("127.0.0.1:20001", { 0, MemberLifecycleState::READY, "new", {} }, 3));
    DS_ASSERT_OK(view.UpdateMembership("127.0.0.1:1", { 0, MemberLifecycleState::READY, "late", {} }, 1));
    std::unordered_map<std::string, std::string> hosts;
    DS_ASSERT_OK(view.GetHostIds(hosts));
    EXPECT_EQ(hosts, (std::unordered_map<std::string, std::string>{ { "127.0.0.1:20001", "new" } }));
}

}  // namespace
}  // namespace datasystem::cluster
