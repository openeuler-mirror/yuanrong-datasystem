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
#include "datasystem/client/cluster_query/cluster_query_client.h"

#include <chrono>
#include <map>
#include <memory>
#include <string_view>
#include <utility>

#include "datasystem/client/cluster_query/cluster_query_projector.h"
#include "datasystem/cluster/membership/membership_value_codec.h"
#include "datasystem/cluster/repository/topology_key_helper.h"
#include "datasystem/cluster/repository/topology_repository_codec.h"
#include "datasystem/common/ak_sk/hasher.h"
#include "datasystem/common/coordinator/coordinator_service_proxy.h"
#include "datasystem/common/coordinator/static_coordinator_discovery.h"
#include "datasystem/common/flags/common_flags.h"
#include "datasystem/common/kvstore/coordination_keys.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/validator.h"

namespace datasystem::client::cluster_query {
namespace {

constexpr size_t MAX_RAW_SNAPSHOT_BYTES = 16 * 1'024 * 1'024;
constexpr size_t MAX_RAW_MEMBERSHIPS = 10'000;

Status BuildTopology(const std::string &value, int64_t revision,
                     std::shared_ptr<const cluster::TopologySnapshot> &snapshot)
{
    cluster::TopologyState state;
    RETURN_IF_NOT_OK(cluster::TopologyRepositoryCodec::DecodeTopology(value, state));
    std::string canonical;
    RETURN_IF_NOT_OK(cluster::TopologyRepositoryCodec::EncodeTopology(state, canonical));
    std::string digest;
    RETURN_IF_NOT_OK(Hasher().GetSha256Hex(canonical, digest));
    return cluster::TopologySnapshot::Create(std::move(state), revision, std::move(digest), snapshot);
}

Status AppendMembership(const std::string &address, const std::string &value,
                        std::map<std::string, MembershipObservation> &memberships)
{
    std::string canonicalAddress;
    RETURN_IF_NOT_OK(cluster::TopologyKeyHelper::MembershipKey(address, canonicalAddress));
    cluster::MembershipValue decoded;
    RETURN_IF_NOT_OK(cluster::MembershipValueCodec::Decode(value, decoded));
    const bool inserted = memberships
                              .emplace(canonicalAddress,
                                       MembershipObservation{ canonicalAddress, decoded.lifecycleState })
                              .second;
    CHECK_FAIL_RETURN_STATUS(inserted, K_INVALID, "duplicate cluster membership address");
    return Status::OK();
}

Status ValidateCoordinatorRaw(const coordinator::GetClusterRawSnapshotRspPb &rsp,
                              const cluster::TopologyKeyHelper &keys)
{
    CHECK_FAIL_RETURN_STATUS(rsp.ByteSizeLong() <= MAX_RAW_SNAPSHOT_BYTES, K_INVALID,
                             "invalid raw cluster snapshot boundary");
    CHECK_FAIL_RETURN_STATUS(rsp.topology_kvs_size() <= 1
                                 && static_cast<size_t>(rsp.membership_kvs_size()) <= MAX_RAW_MEMBERSHIPS,
                             K_INVALID, "invalid raw cluster snapshot cardinality");
    const std::string topologyKey = keys.TopologyTable() + "/";
    const std::string membershipPrefix = keys.MembershipTable() + "/";
    for (const auto &kv : rsp.topology_kvs()) {
        CHECK_FAIL_RETURN_STATUS(kv.key() == topologyKey && kv.mod_revision() >= 0, K_INVALID,
                                 "raw topology key or revision is invalid");
    }
    for (const auto &kv : rsp.membership_kvs()) {
        CHECK_FAIL_RETURN_STATUS(kv.key().rfind(membershipPrefix, 0) == 0 && kv.mod_revision() >= 0,
                                 K_INVALID, "raw membership key or revision is invalid");
    }
    return Status::OK();
}

Status DecodeCoordinatorSnapshot(const coordinator::GetClusterRawSnapshotRspPb &rsp,
                                 const cluster::TopologyKeyHelper &keys, ClusterSourceSnapshot &snapshot)
{
    CHECK_FAIL_RETURN_STATUS(!rsp.topology_kvs().empty(), K_NOT_READY, "cluster topology is unavailable");
    ClusterSourceSnapshot built;
    RETURN_IF_NOT_OK(
        BuildTopology(rsp.topology_kvs(0).value(), rsp.topology_kvs(0).mod_revision(), built.topology));
    const std::string membershipPrefix = keys.MembershipTable() + "/";
    std::map<std::string, MembershipObservation> memberships;
    for (const auto &kv : rsp.membership_kvs()) {
        RETURN_IF_NOT_OK(AppendMembership(kv.key().substr(membershipPrefix.size()), kv.value(), memberships));
    }
    for (auto &entry : memberships) {
        built.memberships.emplace_back(std::move(entry.second));
    }
    snapshot = std::move(built);
    return Status::OK();
}

Status ValidateOptions(const ClusterQueryOptions &options)
{
    CHECK_FAIL_RETURN_STATUS(!options.coordinatorAddress.empty(), K_INVALID, "coordinator_address is required");
    std::unique_ptr<cluster::TopologyKeyHelper> keys;
    return cluster::TopologyKeyHelper::Create(options.clusterName, keys);
}

}  // namespace

class ClusterQueryClient::Impl final {
public:
    explicit Impl(ClusterQueryOptions options) : options_(std::move(options))
    {
    }

    Status Init();
    Status QueryCluster(ClusterQueryResult &result);
    Status QueryRoutes(const std::vector<std::string> &keys, RouteQueryResult &result);

private:
    Status InitCoordinator();
    Status ReadSnapshot(ClusterSourceSnapshot &snapshot);

    ClusterQueryOptions options_;
    std::unique_ptr<cluster::TopologyKeyHelper> keys_;
    std::unique_ptr<ICoordinatorServiceProxy> coordinatorProxy_;
    ClusterQueryProjector projector_;
    bool initialized_{ false };
};

Status ClusterQueryClient::Impl::InitCoordinator()
{
    CHECK_FAIL_RETURN_STATUS(
        Validator::ValidateCoordinatorAddresses("coordinator_address", options_.coordinatorAddress), K_INVALID,
        "invalid coordinator address");
    auto coordinatorDiscovery = std::make_shared<StaticCoordinatorDiscovery>(options_.coordinatorAddress);
    std::unique_ptr<ICoordinatorServiceProxy> coordinatorProxy;
    coordinatorProxy = std::make_unique<CoordinatorServiceProxyBrpcImpl>(std::move(coordinatorDiscovery));
    RETURN_IF_NOT_OK(coordinatorProxy->Init());
    coordinatorProxy_ = std::move(coordinatorProxy);
    return Status::OK();
}

Status ClusterQueryClient::Impl::Init()
{
    if (initialized_) {
        return Status::OK();
    }
    RETURN_IF_NOT_OK(ValidateOptions(options_));
    RETURN_IF_NOT_OK(cluster::TopologyKeyHelper::Create(options_.clusterName, keys_));
    const Status rc = InitCoordinator();
    initialized_ = rc.IsOk();
    return rc;
}

Status ClusterQueryClient::Impl::ReadSnapshot(ClusterSourceSnapshot &snapshot)
{
    coordinator::GetClusterRawSnapshotReqPb req;
    req.set_cluster_name(options_.clusterName);
    coordinator::GetClusterRawSnapshotRspPb rsp;
    RETURN_IF_NOT_OK(coordinatorProxy_->GetClusterRawSnapshot(req, rsp, CLUSTER_QUERY_TIMEOUT_MS));
    RETURN_IF_NOT_OK(ValidateCoordinatorRaw(rsp, *keys_));
    return DecodeCoordinatorSnapshot(rsp, *keys_, snapshot);
}

Status ClusterQueryClient::Impl::QueryCluster(ClusterQueryResult &result)
{
    CHECK_FAIL_RETURN_STATUS(initialized_, K_NOT_READY, "cluster query client is not initialized");
    ClusterSourceSnapshot snapshot;
    RETURN_IF_NOT_OK(ReadSnapshot(snapshot));
    return projector_.BuildCluster(snapshot, result);
}

Status ClusterQueryClient::Impl::QueryRoutes(const std::vector<std::string> &keys, RouteQueryResult &result)
{
    CHECK_FAIL_RETURN_STATUS(initialized_, K_NOT_READY, "cluster query client is not initialized");
    std::vector<std::string_view> views;
    views.reserve(keys.size());
    for (const auto &key : keys) {
        views.emplace_back(key);
    }
    RETURN_IF_NOT_OK(ClusterQueryProjector::ValidateRouteKeys(views));
    ClusterSourceSnapshot snapshot;
    RETURN_IF_NOT_OK(ReadSnapshot(snapshot));
    return projector_.Route(snapshot, views, result);
}

ClusterQueryClient::ClusterQueryClient(ClusterQueryOptions options)
    : impl_(std::make_unique<Impl>(std::move(options)))
{
}

ClusterQueryClient::~ClusterQueryClient() = default;

Status ClusterQueryClient::Init()
{
    return impl_->Init();
}

Status ClusterQueryClient::QueryCluster(ClusterQueryResult &result)
{
    return impl_->QueryCluster(result);
}

Status ClusterQueryClient::QueryRoutes(const std::vector<std::string> &keys, RouteQueryResult &result)
{
    return impl_->QueryRoutes(keys, result);
}

}  // namespace datasystem::client::cluster_query
