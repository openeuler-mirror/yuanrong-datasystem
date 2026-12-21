/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0 (the "License");
 */

/**
 * Description: Test topology-fenced object metadata mutations.
 */
#include <algorithm>
#include <atomic>
#include <chrono>
#include <future>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>

#include "datasystem/cluster/algorithm/hash_algorithm.h"
#include "datasystem/cluster/routing/placement_facade.h"
#include "ut/common.h"

#include "../../worker/object_cache/test_placement_facade.h"

#include "../../../common/binmock/binmock.h"

#define private public
#include "datasystem/master/object_cache/oc_metadata_manager.h"
#undef private

DS_DECLARE_string(rocksdb_write_mode);

namespace datasystem::master {
namespace {
constexpr char LOCAL_ADDRESS[] = "127.0.0.1:30001";
constexpr char TARGET_ADDRESS[] = "127.0.0.1:30002";
constexpr char SURVIVOR_ADDRESS[] = "127.0.0.1:30003";
constexpr char ACTIVE_CANDIDATE_ADDRESS[] = "127.0.0.1:30004";
constexpr uint64_t LOCATION_TOPOLOGY_VERSION = 11;
constexpr uint64_t QUERY_META_OBJECT_VERSION = 101;
constexpr int ROLLBACK_UNACK_CAUSE_WIRE_VALUE = 4;
constexpr char REMOVE_META_CAUSE_WIRE_TAG = '\x18';
constexpr size_t MEMBER_ID_SIZE = 16;
constexpr size_t SHA256_HEX_SIZE = 64;

class OCMetadataManagerTopologyTest : public ut::CommonTest {
public:
    void SetUp() override
    {
        oldWriteMode_ = FLAGS_rocksdb_write_mode;
        FLAGS_rocksdb_write_mode = "sync";
        rocksStore_ = RocksStore::GetInstance(ut::GetTestCaseDataDir() + "/rocksdb");
        localExiting_.store(true);
    }

    void TearDown() override
    {
        RELEASE_STUBS
        (void)inject::Clear("master.rocksdb.put");
        (void)inject::Clear("master.rocksdb.delete");
        (void)inject::Clear("master.rocksdb.delete_multi_cf");
        (void)inject::Clear("OCMetadataManager.GetValidTopologyWorkers");
        (void)inject::Clear("OCNotifyWorkerManager.CheckWorkerIsHealth.worker.unhealthy");
        rocksStore_.reset();
        FLAGS_rocksdb_write_mode = oldWriteMode_;
    }

    void InsertPrimaryWithCopy(OCMetadataManager &manager, const std::string &objectKey)
    {
        TbbMetaTable::accessor accessor;
        auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
        bthread::RWLockWrGuard lock(shard.mutex);
        (void)shard.table.insert(accessor, objectKey);
        accessor->second.meta.set_object_key(objectKey);
        accessor->second.meta.set_primary_address(LOCAL_ADDRESS);
        accessor->second.locations[LOCAL_ADDRESS] = AckState::ACK;
        accessor->second.locations[TARGET_ADDRESS] = AckState::ACK;
    }

    void InsertNoneL2PrimaryWithCopy(OCMetadataManager &manager, const std::string &objectKey)
    {
        InsertPrimaryWithCopy(manager, objectKey);
        TbbMetaTable::accessor accessor;
        auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
        bthread::RWLockWrGuard lock(shard.mutex);
        ASSERT_TRUE(shard.table.find(accessor, objectKey));
        accessor->second.meta.mutable_config()->set_write_mode(
            static_cast<uint32_t>(WriteMode::NONE_L2_CACHE_EVICT));
    }

    void InsertVersionedRequesterLocation(OCMetadataManager &manager, const std::string &objectKey, uint64_t version,
                                          AckState requesterState)
    {
        TbbMetaTable::accessor accessor;
        auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
        bthread::RWLockWrGuard lock(shard.mutex);
        (void)shard.table.insert(accessor, objectKey);
        accessor->second.meta.set_object_key(objectKey);
        accessor->second.meta.set_primary_address(LOCAL_ADDRESS);
        accessor->second.meta.set_version(version);
        accessor->second.locations[LOCAL_ADDRESS] = AckState::ACK;
        accessor->second.locations[TARGET_ADDRESS] = requesterState;
    }

    void InsertPersistedNoneL2RequesterLocation(OCMetadataManager &manager, const std::string &objectKey,
                                                bool includeAckCopy)
    {
        ObjectMetaPb meta;
        meta.set_object_key(objectKey);
        meta.set_primary_address(LOCAL_ADDRESS);
        meta.set_version(QUERY_META_OBJECT_VERSION);
        meta.mutable_config()->set_write_mode(static_cast<uint32_t>(WriteMode::NONE_L2_CACHE_EVICT));
        {
            TbbMetaTable::accessor accessor;
            auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
            bthread::RWLockWrGuard lock(shard.mutex);
            (void)shard.table.insert(accessor, objectKey);
            accessor->second.meta = meta;
            accessor->second.locations[TARGET_ADDRESS] = AckState::UNACK;
            if (includeAckCopy) {
                accessor->second.locations[LOCAL_ADDRESS] = AckState::ACK;
            }
        }
        DS_ASSERT_OK(rocksStore_->Put(META_TABLE, objectKey, meta.SerializeAsString()));
        DS_ASSERT_OK(rocksStore_->Put(LOCATION_TABLE, std::string(TARGET_ADDRESS) + "_" + objectKey, "0"));
        if (includeAckCopy) {
            DS_ASSERT_OK(rocksStore_->Put(LOCATION_TABLE, std::string(LOCAL_ADDRESS) + "_" + objectKey, ""));
        }
    }

    bool HasMeta(OCMetadataManager &manager, const std::string &objectKey)
    {
        TbbMetaTable::const_accessor accessor;
        auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
        bthread::RWLockRdGuard lock(shard.mutex);
        return shard.table.find(accessor, objectKey);
    }

    bool HasPersistedKey(const std::string &table, const std::string &key)
    {
        std::string value;
        return rocksStore_->Get(table, key, value).IsOk();
    }

    void ExpectRecoveredState(const std::string &objectKey, bool hasMeta, bool hasRequesterLocation)
    {
        DS_ASSERT_OK(inject::Set("OCMetadataManager.GetValidTopologyWorkers",
                                 FormatString("return(%s)", TARGET_ADDRESS)));
        OCMetadataManager recovered(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                                    LOCAL_ADDRESS, &localExiting_, "workerId");
        DS_ASSERT_OK(recovered.objectStore_->Init());
        recovered.nestedRefManager_ = std::make_unique<OCNestedManager>(recovered.objectStore_);
        recovered.expiredObjectManager_ = std::make_unique<ExpiredObjectManager>(LOCAL_ADDRESS, &recovered);
        recovered.expiredObjectManager_->Init();
        DS_ASSERT_OK(recovered.LoadMeta());
        EXPECT_EQ(HasMeta(recovered, objectKey), hasMeta);
        EXPECT_EQ(HasRequesterLocation(recovered, objectKey), hasRequesterLocation);
    }

    bool HasRequesterLocation(OCMetadataManager &manager, const std::string &objectKey)
    {
        return HasLocation(manager, objectKey, TARGET_ADDRESS);
    }

    bool HasLocation(OCMetadataManager &manager, const std::string &objectKey, const std::string &address)
    {
        TbbMetaTable::const_accessor accessor;
        auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
        bthread::RWLockRdGuard lock(shard.mutex);
        return shard.table.find(accessor, objectKey) && accessor->second.locations.count(address) != 0;
    }

    void ExpectPrimaryState(OCMetadataManager &manager, const std::string &objectKey, bool sourcePresent,
                            const std::string &primary, uint64_t version = 0)
    {
        SCOPED_TRACE(objectKey);
        TbbMetaTable::const_accessor accessor;
        auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
        bthread::RWLockRdGuard lock(shard.mutex);
        ASSERT_TRUE(shard.table.find(accessor, objectKey));
        EXPECT_EQ(accessor->second.locations.count(LOCAL_ADDRESS), sourcePresent ? 1U : 0U);
        EXPECT_EQ(accessor->second.locations.count(TARGET_ADDRESS), 1U);
        EXPECT_EQ(accessor->second.meta.primary_address(), primary);
        if (version != 0) {
            EXPECT_EQ(accessor->second.meta.version(), version);
        }
    }

    Status PublishHandoffTopology(cluster::TopologyState topology, cluster::TopologySnapshotState &snapshots)
    {
        topology.version = LOCATION_TOPOLOGY_VERSION;
        topology.clusterHasInit = true;
        std::shared_ptr<const cluster::TopologySnapshot> snapshot;
        RETURN_IF_NOT_OK(cluster::TopologySnapshot::Create(topology, LOCATION_TOPOLOGY_VERSION,
                                                          std::string(SHA256_HEX_SIZE, 'a'), snapshot));
        cluster::SnapshotUpdateOutcome outcome;
        return snapshots.Publish(snapshot, outcome);
    }

    RemoveMetaReqPb MakeUnknownRollbackRequest(const std::string &objectKey, uint64_t version)
    {
        RemoveMetaReqPb request;
        request.set_address(TARGET_ADDRESS);
        request.add_ids(objectKey);
        auto *objectVersion = request.add_id_with_version();
        objectVersion->set_id(objectKey);
        objectVersion->set_version(version);
        std::string wire = request.SerializeAsString();
        wire.push_back(REMOVE_META_CAUSE_WIRE_TAG);
        wire.push_back(static_cast<char>(ROLLBACK_UNACK_CAUSE_WIRE_VALUE));
        EXPECT_TRUE(request.ParseFromString(wire));
        return request;
    }

    RemoveMetaReqPb MakeRollbackRequest(const std::string &objectKey, uint64_t version)
    {
        RemoveMetaReqPb request;
        request.set_address(TARGET_ADDRESS);
        request.set_cause(RemoveMetaReqPb::ROLLBACK_UNACK);
        request.add_ids(objectKey);
        auto *objectVersion = request.add_id_with_version();
        objectVersion->set_id(objectKey);
        objectVersion->set_version(version);
        return request;
    }

    RemoveMetaReqPb MakeTopologyGiveUpRequest(const std::string &objectKey, uint64_t version)
    {
        RemoveMetaReqPb request;
        request.set_address(LOCAL_ADDRESS);
        request.set_cause(RemoveMetaReqPb::GIVEUP_PRIMARY);
        request.set_topology_operation_id("scale-in-operation");
        request.add_ids(objectKey);
        auto *objectVersion = request.add_id_with_version();
        objectVersion->set_id(objectKey);
        objectVersion->set_version(version);
        return request;
    }

    std::string oldWriteMode_;
    std::shared_ptr<RocksStore> rocksStore_;
    std::atomic<bool> localExiting_{ false };
};

class OCMetadataManagerForTopologyTest : public OCMetadataManager {
public:
    using OCMetadataManager::LoadObjectLocations;
    using OCMetadataManager::RecoverObjectLocations;
    using OCMetadataManager::OCMetadataManager;

    void MarkMigrating(const std::string &objectKey)
    {
        migratingItems_.insert({ objectKey, true });
    }
};

std::shared_ptr<const cluster::TopologySnapshot> BuildLocationEvidenceSnapshot(
    bool includeTarget, cluster::MemberState targetState = cluster::MemberState::ACTIVE)
{
    cluster::TopologyState topology;
    topology.version = LOCATION_TOPOLOGY_VERSION;
    topology.clusterHasInit = true;
    topology.members = {
        cluster::Member{ { std::string(MEMBER_ID_SIZE, 'a'), LOCAL_ADDRESS }, cluster::MemberState::ACTIVE, { 0 } },
    };
    if (includeTarget) {
        topology.members.emplace_back(cluster::Member{ { std::string(MEMBER_ID_SIZE, 'b'), TARGET_ADDRESS },
                                                       targetState,
                                                       { std::numeric_limits<uint32_t>::max() } });
    }
    std::shared_ptr<const cluster::TopologySnapshot> snapshot;
    EXPECT_TRUE(cluster::TopologySnapshot::Create(topology, LOCATION_TOPOLOGY_VERSION,
                                                   std::string(SHA256_HEX_SIZE, 'a'), snapshot)
                    .IsOk());
    return snapshot;
}

void MakeTargetReadable(OCMetadataManager &manager, const std::string &objectKey)
{
    TbbMetaTable::accessor accessor;
    auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
    bthread::RWLockWrGuard lock(shard.mutex);
    (void)shard.table.insert(accessor, objectKey);
    accessor->second.meta.set_object_key(objectKey);
    accessor->second.meta.set_primary_address(LOCAL_ADDRESS);
    accessor->second.locations[LOCAL_ADDRESS] = AckState::ACK;
    accessor->second.locations[TARGET_ADDRESS] = AckState::ACK;
}

TEST_F(OCMetadataManagerTopologyTest, RollbackCauseWireValueDoesNotFallBackToNormal)
{
    localExiting_.store(false);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string objectKey = "unknown_rollback_cause_wire";
    InsertVersionedRequesterLocation(manager, objectKey, QUERY_META_OBJECT_VERSION, AckState::ACK);
    RemoveMetaReqPb request = MakeUnknownRollbackRequest(objectKey, QUERY_META_OBJECT_VERSION);
    RemoveMetaRspPb response;

    ASSERT_EQ(static_cast<int>(request.cause()), ROLLBACK_UNACK_CAUSE_WIRE_VALUE);
    DS_ASSERT_OK(manager.RemoveMeta(request, response));

    EXPECT_TRUE(HasRequesterLocation(manager, objectKey));
    EXPECT_EQ(response.success_ids_size(), 1);
    EXPECT_EQ(response.failed_ids_size(), 0);
}

TEST_F(OCMetadataManagerTopologyTest, RollbackUnackRemovesExactVersionUnackLocation)
{
    localExiting_.store(false);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string objectKey = "rollback_exact_version_unack";
    InsertVersionedRequesterLocation(manager, objectKey, QUERY_META_OBJECT_VERSION, AckState::UNACK);
    RemoveMetaReqPb request = MakeRollbackRequest(objectKey, QUERY_META_OBJECT_VERSION);
    RemoveMetaRspPb response;

    DS_ASSERT_OK(manager.RemoveMeta(request, response));

    EXPECT_FALSE(HasRequesterLocation(manager, objectKey));
    ASSERT_EQ(response.success_ids_size(), 1);
    EXPECT_EQ(response.success_ids(0), objectKey);
}

TEST_F(OCMetadataManagerTopologyTest, RollbackUnackKeepsAckAndNewerVersionLocations)
{
    localExiting_.store(false);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string ackKey = "rollback_same_version_ack";
    const std::string newerKey = "rollback_newer_version_unack";
    InsertVersionedRequesterLocation(manager, ackKey, QUERY_META_OBJECT_VERSION, AckState::ACK);
    InsertVersionedRequesterLocation(manager, newerKey, QUERY_META_OBJECT_VERSION + 1, AckState::UNACK);
    RemoveMetaRspPb ackResponse;
    RemoveMetaRspPb newerResponse;

    auto ackRequest = MakeRollbackRequest(ackKey, QUERY_META_OBJECT_VERSION);
    auto staleRequest = MakeRollbackRequest(newerKey, QUERY_META_OBJECT_VERSION);
    DS_ASSERT_OK(manager.RemoveMeta(ackRequest, ackResponse));
    DS_ASSERT_OK(manager.RemoveMeta(staleRequest, newerResponse));

    EXPECT_TRUE(HasRequesterLocation(manager, ackKey));
    EXPECT_TRUE(HasRequesterLocation(manager, newerKey));
    EXPECT_EQ(ackResponse.success_ids_size(), 1);
    EXPECT_EQ(newerResponse.success_ids_size(), 1);
}

TEST_F(OCMetadataManagerTopologyTest, RollbackUnackRejectsFutureVersionAndIsIdempotent)
{
    localExiting_.store(false);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string futureKey = "rollback_future_version";
    const std::string repeatKey = "rollback_repeated";
    const std::string missingVersionKey = "rollback_missing_version";
    InsertVersionedRequesterLocation(manager, futureKey, QUERY_META_OBJECT_VERSION, AckState::UNACK);
    InsertVersionedRequesterLocation(manager, repeatKey, QUERY_META_OBJECT_VERSION, AckState::UNACK);
    InsertVersionedRequesterLocation(manager, missingVersionKey, QUERY_META_OBJECT_VERSION, AckState::UNACK);
    auto futureRequest = MakeRollbackRequest(futureKey, QUERY_META_OBJECT_VERSION + 1);
    auto repeatRequest = MakeRollbackRequest(repeatKey, QUERY_META_OBJECT_VERSION);
    RemoveMetaReqPb missingVersionRequest;
    missingVersionRequest.set_address(TARGET_ADDRESS);
    missingVersionRequest.set_cause(RemoveMetaReqPb::ROLLBACK_UNACK);
    missingVersionRequest.add_ids(missingVersionKey);
    RemoveMetaRspPb futureResponse;
    RemoveMetaRspPb firstResponse;
    RemoveMetaRspPb secondResponse;
    RemoveMetaRspPb missingVersionResponse;

    DS_ASSERT_OK(manager.RemoveMeta(futureRequest, futureResponse));
    DS_ASSERT_OK(manager.RemoveMeta(repeatRequest, firstResponse));
    DS_ASSERT_OK(manager.RemoveMeta(repeatRequest, secondResponse));
    DS_ASSERT_OK(manager.RemoveMeta(missingVersionRequest, missingVersionResponse));

    EXPECT_TRUE(HasRequesterLocation(manager, futureKey));
    EXPECT_EQ(futureResponse.failed_ids_size(), 1);
    EXPECT_FALSE(HasRequesterLocation(manager, repeatKey));
    EXPECT_EQ(firstResponse.success_ids_size(), 1);
    EXPECT_EQ(secondResponse.success_ids_size(), 1);
    EXPECT_TRUE(HasRequesterLocation(manager, missingVersionKey));
    EXPECT_EQ(missingVersionResponse.failed_ids_size(), 1);
}

TEST_F(OCMetadataManagerTopologyTest, RollbackUnackKeepsLocationWhenPersistenceDeleteFails)
{
    localExiting_.store(false);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string objectKey = "rollback_persistence_failure";
    InsertVersionedRequesterLocation(manager, objectKey, QUERY_META_OBJECT_VERSION, AckState::UNACK);
    DS_ASSERT_OK(inject::Set("master.rocksdb.delete_multi_cf", "1*return(K_KVSTORE_ERROR)"));
    auto request = MakeRollbackRequest(objectKey, QUERY_META_OBJECT_VERSION);
    RemoveMetaRspPb response;

    DS_ASSERT_OK(manager.RemoveMeta(request, response));

    EXPECT_TRUE(HasLocation(manager, objectKey, TARGET_ADDRESS));
    EXPECT_EQ(response.failed_ids_size(), 1);
    EXPECT_EQ(response.success_ids_size(), 0);
}

TEST_F(OCMetadataManagerTopologyTest, RollbackLastNoneL2UnackRemovesMetaAndRecoversEmpty)
{
    localExiting_.store(false);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string objectKey = "rollback_last_none_l2_unack";
    InsertPersistedNoneL2RequesterLocation(manager, objectKey, false);
    auto request = MakeRollbackRequest(objectKey, QUERY_META_OBJECT_VERSION);
    RemoveMetaRspPb firstResponse;
    RemoveMetaRspPb secondResponse;

    DS_ASSERT_OK(manager.RemoveMeta(request, firstResponse));
    DS_ASSERT_OK(manager.RemoveMeta(request, secondResponse));

    EXPECT_EQ(firstResponse.success_ids_size(), 1);
    EXPECT_EQ(secondResponse.success_ids_size(), 1);
    EXPECT_FALSE(HasMeta(manager, objectKey));
    EXPECT_FALSE(HasPersistedKey(META_TABLE, objectKey));
    EXPECT_FALSE(HasPersistedKey(LOCATION_TABLE, std::string(TARGET_ADDRESS) + "_" + objectKey));
    ExpectRecoveredState(objectKey, false, false);
}

TEST_F(OCMetadataManagerTopologyTest, RollbackNoneL2UnackKeepsMetaWithAckCopy)
{
    localExiting_.store(false);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string objectKey = "rollback_none_l2_with_ack";
    InsertPersistedNoneL2RequesterLocation(manager, objectKey, true);
    auto request = MakeRollbackRequest(objectKey, QUERY_META_OBJECT_VERSION);
    RemoveMetaRspPb response;

    DS_ASSERT_OK(manager.RemoveMeta(request, response));

    EXPECT_EQ(response.success_ids_size(), 1);
    EXPECT_TRUE(HasMeta(manager, objectKey));
    EXPECT_TRUE(HasLocation(manager, objectKey, LOCAL_ADDRESS));
    EXPECT_FALSE(HasLocation(manager, objectKey, TARGET_ADDRESS));
    EXPECT_TRUE(HasPersistedKey(META_TABLE, objectKey));
    EXPECT_TRUE(HasPersistedKey(LOCATION_TABLE, std::string(LOCAL_ADDRESS) + "_" + objectKey));
    EXPECT_FALSE(HasPersistedKey(LOCATION_TABLE, std::string(TARGET_ADDRESS) + "_" + objectKey));
}

TEST_F(OCMetadataManagerTopologyTest, RollbackNoneL2UnackWithAckKeepsStateWhenCommittedDeleteFails)
{
    localExiting_.store(false);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string objectKey = "rollback_none_l2_ack_delete_failure";
    const std::string locationKey = std::string(TARGET_ADDRESS) + "_" + objectKey;
    InsertPersistedNoneL2RequesterLocation(manager, objectKey, true);
    DS_ASSERT_OK(inject::Set("master.rocksdb.delete_multi_cf", "return(K_KVSTORE_ERROR)"));
    auto request = MakeRollbackRequest(objectKey, QUERY_META_OBJECT_VERSION);
    RemoveMetaRspPb failedResponse;

    DS_ASSERT_OK(manager.RemoveMeta(request, failedResponse));

    EXPECT_EQ(failedResponse.failed_ids_size(), 1);
    EXPECT_TRUE(HasMeta(manager, objectKey));
    EXPECT_TRUE(HasRequesterLocation(manager, objectKey));
    EXPECT_TRUE(HasPersistedKey(META_TABLE, objectKey));
    EXPECT_TRUE(HasPersistedKey(LOCATION_TABLE, locationKey));
    ExpectRecoveredState(objectKey, true, true);

    DS_ASSERT_OK(inject::Clear("master.rocksdb.delete_multi_cf"));
    RemoveMetaRspPb retryResponse;
    DS_ASSERT_OK(manager.RemoveMeta(request, retryResponse));
    EXPECT_EQ(retryResponse.success_ids_size(), 1);
    EXPECT_TRUE(HasMeta(manager, objectKey));
    EXPECT_FALSE(HasRequesterLocation(manager, objectKey));
    EXPECT_FALSE(HasPersistedKey(LOCATION_TABLE, locationKey));
}

TEST_F(OCMetadataManagerTopologyTest, RollbackLastNoneL2UnackAtomicFailureKeepsStateForRetry)
{
    localExiting_.store(false);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string objectKey = "rollback_last_none_l2_atomic_failure";
    const std::string locationKey = std::string(TARGET_ADDRESS) + "_" + objectKey;
    InsertPersistedNoneL2RequesterLocation(manager, objectKey, false);
    DS_ASSERT_OK(inject::Set("master.rocksdb.delete_multi_cf", "return(K_KVSTORE_ERROR)"));
    auto request = MakeRollbackRequest(objectKey, QUERY_META_OBJECT_VERSION);
    RemoveMetaRspPb failedResponse;

    DS_ASSERT_OK(manager.RemoveMeta(request, failedResponse));

    EXPECT_EQ(failedResponse.failed_ids_size(), 1);
    EXPECT_TRUE(HasMeta(manager, objectKey));
    EXPECT_TRUE(HasRequesterLocation(manager, objectKey));
    EXPECT_TRUE(HasPersistedKey(META_TABLE, objectKey));
    EXPECT_TRUE(HasPersistedKey(LOCATION_TABLE, locationKey));
    ExpectRecoveredState(objectKey, true, true);

    DS_ASSERT_OK(inject::Clear("master.rocksdb.delete_multi_cf"));
    RemoveMetaRspPb retryResponse;
    DS_ASSERT_OK(manager.RemoveMeta(request, retryResponse));
    EXPECT_EQ(retryResponse.success_ids_size(), 1);
    EXPECT_FALSE(HasMeta(manager, objectKey));
    EXPECT_FALSE(HasPersistedKey(META_TABLE, objectKey));
    EXPECT_FALSE(HasPersistedKey(LOCATION_TABLE, locationKey));
}

TEST_F(OCMetadataManagerTopologyTest, PrimaryWithoutCopyCountsOnlyAcknowledgedLocations)
{
    ObjectMeta meta;
    meta.meta.set_primary_address(LOCAL_ADDRESS);
    EXPECT_FALSE(meta.IsPrimaryWithoutCopy(LOCAL_ADDRESS));
    meta.locations[LOCAL_ADDRESS] = AckState::UNACK;
    EXPECT_FALSE(meta.IsPrimaryWithoutCopy(LOCAL_ADDRESS));
    meta.locations[LOCAL_ADDRESS] = AckState::ACK;
    EXPECT_TRUE(meta.IsPrimaryWithoutCopy(LOCAL_ADDRESS));
    EXPECT_FALSE(meta.IsPrimaryWithoutCopy(TARGET_ADDRESS));
    meta.locations[TARGET_ADDRESS] = AckState::UNACK;
    meta.locations[SURVIVOR_ADDRESS] = AckState::UNACK;
    EXPECT_TRUE(meta.IsPrimaryWithoutCopy(LOCAL_ADDRESS));
    meta.locations[TARGET_ADDRESS] = AckState::ACK;
    EXPECT_FALSE(meta.IsPrimaryWithoutCopy(LOCAL_ADDRESS));
    meta.locations.erase(LOCAL_ADDRESS);
    EXPECT_FALSE(meta.IsPrimaryWithoutCopy(LOCAL_ADDRESS));
}

TEST_F(OCMetadataManagerTopologyTest, QueryMetaCanSkipRequesterLocationRegistration)
{
    OCMetadataManagerForTopologyTest manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS,
                                             nullptr, nullptr, LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    manager.notifyWorkerManager_ =
        std::make_unique<OCNotifyWorkerManager>(manager.objectStore_, &manager);
    const std::vector<std::string> keys{ "rh2d-first", "rh2d-second" };
    for (const auto &key : keys) {
        InsertPrimaryWithCopy(manager, key);
        TbbMetaTable::accessor accessor;
        ASSERT_TRUE(manager.metaShards_[manager.GetShardIndex(key)].table.find(accessor, key));
        accessor->second.locations.erase(TARGET_ADDRESS);
        DS_ASSERT_OK(manager.objectStore_->AddObjectLocation(key, LOCAL_ADDRESS, ""));
    }
    QueryMetaReqPb request;
    request.set_address(TARGET_ADDRESS);
    request.set_skip_add_location(true);
    request.mutable_ids()->Add(keys.begin(), keys.end());
    constexpr size_t queryAttempts = 2;
    for (size_t attempt = 0; attempt < queryAttempts; ++attempt) {
        QueryMetaRspPb response;
        std::vector<RpcMessage> payloads;
        std::vector<std::string> missing;
        DS_ASSERT_OK(manager.QueryMetaFromMetaTable(request, keys, response, payloads, missing));
        ASSERT_EQ(response.query_metas_size(), keys.size());
        EXPECT_TRUE(missing.empty());
        EXPECT_TRUE(payloads.empty());
        for (const auto &key : keys) {
            EXPECT_FALSE(HasRequesterLocation(manager, key));
            EXPECT_FALSE(HasPersistedKey(LOCATION_TABLE, std::string(TARGET_ADDRESS) + "_" + key));
            EXPECT_TRUE(HasPersistedKey(LOCATION_TABLE, std::string(LOCAL_ADDRESS) + "_" + key));
        }
        for (const auto &meta : response.query_metas()) {
            EXPECT_EQ(meta.address(), LOCAL_ADDRESS);
            EXPECT_TRUE(meta.single_copy());
        }
    }
    std::unordered_map<std::string, std::vector<std::pair<std::string, AckState>>> recoveredLocations;
    DS_ASSERT_OK(manager.LoadObjectLocations(recoveredLocations));
    for (const auto &key : keys) {
        ASSERT_EQ(recoveredLocations.at(key).size(), 1U);
        EXPECT_EQ(recoveredLocations.at(key).front().first, LOCAL_ADDRESS);
        EXPECT_EQ(recoveredLocations.at(key).front().second, AckState::ACK);
    }

    request.clear_skip_add_location();
    QueryMetaRspPb response;
    std::vector<RpcMessage> payloads;
    std::vector<std::string> missing;
    DS_ASSERT_OK(manager.QueryMetaFromMetaTable(request, keys, response, payloads, missing));
    for (const auto &key : keys) {
        EXPECT_TRUE(HasRequesterLocation(manager, key));
        EXPECT_TRUE(HasPersistedKey(LOCATION_TABLE, std::string(TARGET_ADDRESS) + "_" + key));
        TbbMetaTable::const_accessor accessor;
        ASSERT_TRUE(manager.metaShards_[manager.GetShardIndex(key)].table.find(accessor, key));
        EXPECT_EQ(accessor->second.locations.at(TARGET_ADDRESS), AckState::UNACK);
    }
    for (const auto &meta : response.query_metas()) {
        EXPECT_FALSE(meta.requester_location_acked());
    }
    {
        TbbMetaTable::accessor accessor;
        ASSERT_TRUE(manager.metaShards_[manager.GetShardIndex(keys.front())].table.find(accessor, keys.front()));
        accessor->second.locations.at(TARGET_ADDRESS) = AckState::ACK;
    }
    response.Clear();
    DS_ASSERT_OK(manager.QueryMetaFromMetaTable(request, keys, response, payloads, missing));
    ASSERT_EQ(response.query_metas_size(), keys.size());
    for (const auto &meta : response.query_metas()) {
        EXPECT_EQ(meta.requester_location_acked(), meta.meta().object_key() == keys.front());
    }
}

TEST_F(OCMetadataManagerTopologyTest, BatchExistsPreservesReadableLocationSemantics)
{
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    manager.notifyWorkerManager_ =
        std::make_unique<OCNotifyWorkerManager>(manager.objectStore_, &manager);
    const std::vector<std::string> keys{
        "remote", "missing", "pending", "empty", "local-primary", "local-copy", "unack", "invalidated", "missing",
        "only-unack"
    };
    for (const auto &key : keys) {
        if (key == "missing") {
            continue;
        }
        MakeTargetReadable(manager, key);
        TbbMetaTable::accessor accessor;
        ASSERT_TRUE(manager.metaShards_[manager.GetShardIndex(key)].table.find(accessor, key));
        auto &meta = accessor->second;
        if (key == "pending") {
            meta.multiSetState = PENDING;
        } else if (key == "empty") {
            meta.locations.clear();
        } else if (key == "local-primary" || key == "local-copy") {
            meta.locations.erase(TARGET_ADDRESS);
            if (key == "local-copy") {
                meta.meta.set_primary_address(TARGET_ADDRESS);
            }
        } else if (key == "unack") {
            meta.locations[TARGET_ADDRESS] = AckState::UNACK;
        } else if (key == "only-unack") {
            meta.locations.clear();
            meta.locations[LOCAL_ADDRESS] = AckState::UNACK;
        }
    }
    BINEXPECT_CALL(&OCNotifyWorkerManager::CheckExistAsyncWorkerOp, (testing::_, testing::_, testing::_))
        .WillRepeatedly(testing::Invoke([](const std::string &, const std::string &key, NotifyWorkerOpType) {
            return key == "invalidated";
        }));
    BatchExistsReqPb request;
    request.set_source_worker(LOCAL_ADDRESS);
    request.mutable_object_keys()->Add(keys.begin(), keys.end());
    BatchExistsRspPb response;
    DS_ASSERT_OK(manager.BatchExists(request, response));
    EXPECT_THAT(response.not_exist_indices(), testing::ElementsAre(1, 2, 3, 5, 7, 8, 9));

    PureQueryMetaReqPb oldRequest;
    oldRequest.set_address(LOCAL_ADDRESS);
    oldRequest.mutable_object_keys()->CopyFrom(request.object_keys());
    PureQueryMetaRspPb oldResponse;
    DS_ASSERT_OK(manager.PureQueryMeta(oldRequest, oldResponse));
    std::unordered_set<std::string> oldExists;
    for (const auto &meta : oldResponse.query_metas()) {
        if (!meta.address().empty() || (meta.single_copy() && meta.meta().primary_address() == LOCAL_ADDRESS)) {
            oldExists.emplace(meta.meta().object_key());
        }
    }
    std::vector<uint32_t> expected;
    for (size_t index = 0; index < keys.size(); ++index) {
        if (oldExists.count(keys[index]) == 0) {
            expected.emplace_back(index);
        }
    }
    EXPECT_THAT(response.not_exist_indices(), testing::ElementsAreArray(expected));
}

TEST_F(OCMetadataManagerTopologyTest, BatchExistsEmptyAllPresentAndAllMissing)
{
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    BatchExistsReqPb request;
    BatchExistsRspPb response;
    EXPECT_EQ(manager.BatchExists(request, response).GetCode(), K_INVALID);
    request.set_source_worker(LOCAL_ADDRESS);
    DS_ASSERT_OK(manager.BatchExists(request, response));
    EXPECT_TRUE(response.not_exist_indices().empty());
    const std::string key = "only-primary";
    {
        TbbMetaTable::accessor accessor;
        manager.metaShards_[manager.GetShardIndex(key)].table.insert(accessor, key);
        accessor->second.meta.set_primary_address(LOCAL_ADDRESS);
        accessor->second.locations[LOCAL_ADDRESS] = AckState::ACK;
    }
    request.add_object_keys(key);
    request.add_object_keys(key);
    DS_ASSERT_OK(manager.BatchExists(request, response));
    EXPECT_TRUE(response.not_exist_indices().empty());
    manager.metaShards_[manager.GetShardIndex(key)].table.erase(key);
    DS_ASSERT_OK(manager.BatchExists(request, response));
    EXPECT_THAT(response.not_exist_indices(), testing::ElementsAre(0, 1));
}

TEST_F(OCMetadataManagerTopologyTest, DISABLED_BatchExistsHandlerBenchmark)
{
    constexpr size_t batchSize = 960;
    constexpr size_t keyLength = 155;
    constexpr size_t warmup = 10;
    constexpr size_t iterations = 100;
    constexpr size_t percentile99 = 99;
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    manager.notifyWorkerManager_ =
        std::make_unique<OCNotifyWorkerManager>(manager.objectStore_, &manager);
    std::vector<std::string> keys;
    for (size_t index = 0; index < batchSize; ++index) {
        auto key = std::to_string(index);
        key.append(keyLength - key.size(), 'k');
        MakeTargetReadable(manager, key);
        keys.emplace_back(std::move(key));
    }
    for (size_t missingCount : { size_t{ 0 }, batchSize / 10, batchSize }) {
        BatchExistsReqPb request;
        request.set_source_worker(LOCAL_ADDRESS);
        for (size_t index = 0; index < batchSize; ++index) {
            auto key = keys[index];
            if (index < missingCount) {
                key.back() = 'x';
            }
            request.add_object_keys(key);
        }
        PureQueryMetaReqPb oldRequest;
        oldRequest.set_address(LOCAL_ADDRESS);
        oldRequest.mutable_object_keys()->CopyFrom(request.object_keys());
        std::vector<double> oldSamples;
        std::vector<double> newSamples;
        oldSamples.reserve(iterations);
        newSamples.reserve(iterations);
        size_t oldBytes = 0;
        size_t newBytes = 0;
        auto measure = [&](bool useBatchExists, bool record) {
            const auto start = std::chrono::steady_clock::now();
            size_t bytes;
            if (useBatchExists) {
                BatchExistsRspPb response;
                DS_ASSERT_OK(manager.BatchExists(request, response));
                bytes = response.SerializeAsString().size();
                EXPECT_EQ(response.not_exist_indices_size(), missingCount);
            } else {
                PureQueryMetaRspPb response;
                DS_ASSERT_OK(manager.PureQueryMeta(oldRequest, response));
                bytes = response.SerializeAsString().size();
                EXPECT_EQ(response.query_metas_size(), batchSize - missingCount);
            }
            const auto elapsed = std::chrono::duration<double, std::micro>(
                std::chrono::steady_clock::now() - start).count();
            if (record) {
                (useBatchExists ? newSamples : oldSamples).emplace_back(elapsed);
            }
            (useBatchExists ? newBytes : oldBytes) = bytes;
        };
        for (size_t iteration = 0; iteration < warmup + iterations; ++iteration) {
            const bool newFirst = iteration % 2 == 0;
            measure(newFirst, iteration >= warmup);
            measure(!newFirst, iteration >= warmup);
        }
        std::sort(oldSamples.begin(), oldSamples.end());
        std::sort(newSamples.begin(), newSamples.end());
        std::cout << "BatchExists handler+serialize (no routing/RPC), missing=" << missingCount
                  << ", PureQueryMeta p50_us=" << oldSamples[iterations / 2]
                  << ", p99_us=" << oldSamples[percentile99 - 1] << ", bytes=" << oldBytes
                  << ", BatchExists p50_us=" << newSamples[iterations / 2]
                  << ", p99_us=" << newSamples[percentile99 - 1] << ", bytes=" << newBytes << std::endl;
    }
}

TEST_F(OCMetadataManagerTopologyTest, PureQueryMetaUsesMembershipVersionThatContainsEveryReturnedLocation)
{
    cluster::TopologySnapshotState snapshots;
    cluster::SnapshotUpdateOutcome outcome;
    DS_ASSERT_OK(snapshots.Publish(BuildLocationEvidenceSnapshot(true), outcome));
    cluster::MembershipEndpointView membership(snapshots);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, &membership,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    manager.notifyWorkerManager_ =
        std::make_unique<OCNotifyWorkerManager>(manager.objectStore_, &manager);
    const std::string objectKey = "pure-query-location-membership-evidence";
    MakeTargetReadable(manager, objectKey);
    PureQueryMetaReqPb request;
    request.add_object_keys(objectKey);
    request.set_address(LOCAL_ADDRESS);
    PureQueryMetaRspPb response;

    DS_ASSERT_OK(manager.PureQueryMeta(request, response));

    ASSERT_EQ(response.query_metas_size(), 1);
    EXPECT_EQ(response.query_metas(0).meta().primary_address(), LOCAL_ADDRESS);
    EXPECT_EQ(response.query_metas(0).address(), TARGET_ADDRESS);
    EXPECT_EQ(response.query_metas(0).topology_version(), LOCATION_TOPOLOGY_VERSION);
}

TEST_F(OCMetadataManagerTopologyTest, PureQueryMetaWithholdsVersionWhenAnyReturnedLocationIsAbsent)
{
    cluster::TopologySnapshotState snapshots;
    cluster::SnapshotUpdateOutcome outcome;
    DS_ASSERT_OK(snapshots.Publish(BuildLocationEvidenceSnapshot(false), outcome));
    cluster::MembershipEndpointView membership(snapshots);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, &membership,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    manager.notifyWorkerManager_ =
        std::make_unique<OCNotifyWorkerManager>(manager.objectStore_, &manager);
    const std::string objectKey = "pure-query-location-without-membership-evidence";
    MakeTargetReadable(manager, objectKey);
    PureQueryMetaReqPb request;
    request.add_object_keys(objectKey);
    request.set_address(LOCAL_ADDRESS);
    PureQueryMetaRspPb response;

    DS_ASSERT_OK(manager.PureQueryMeta(request, response));

    ASSERT_EQ(response.query_metas_size(), 1);
    EXPECT_EQ(response.query_metas(0).address(), TARGET_ADDRESS);
    EXPECT_EQ(response.query_metas(0).topology_version(), 0U);
}

TEST_F(OCMetadataManagerTopologyTest, L2PrimaryUsesSurvivingCopyWithoutSourcePayload)
{
    cluster::TopologySnapshotState snapshots;
    cluster::SnapshotUpdateOutcome outcome;
    DS_ASSERT_OK(snapshots.Publish(BuildLocationEvidenceSnapshot(true), outcome));
    cluster::MembershipEndpointView membership(snapshots);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, &membership,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    for (const auto mode : { WriteMode::NONE_L2_CACHE, WriteMode::WRITE_THROUGH_L2_CACHE,
                             WriteMode::WRITE_BACK_L2_CACHE, WriteMode::WRITE_BACK_L2_CACHE_EVICT }) {
        const std::string objectKey = "primary_with_copy_" + std::to_string(static_cast<uint32_t>(mode));
        InsertPrimaryWithCopy(manager, objectKey);
        {
            TbbMetaTable::accessor accessor;
            auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
            ASSERT_TRUE(shard.table.find(accessor, objectKey));
            accessor->second.meta.mutable_config()->set_write_mode(static_cast<uint32_t>(mode));
        }
        RemoveMetaRspPb response;
        OCMetadataManager::PrimaryChangeMap candidates;
        DS_ASSERT_OK(manager.ProcessGiveUpPrimaryObject(objectKey, LOCAL_ADDRESS, response, candidates, true));
        ASSERT_EQ(candidates.size(), 1U);
        EXPECT_EQ(candidates.at(TARGET_ADDRESS).count(objectKey), 1U);
        EXPECT_EQ(response.need_data_ids_size(), 0);
        EXPECT_EQ(response.need_l2cache_ids_size(), 0);
        EXPECT_EQ(response.need_wait_ids_size(), 0);
        {
            TbbMetaTable::const_accessor accessor;
            auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
            ASSERT_TRUE(shard.table.find(accessor, objectKey));
            EXPECT_EQ(accessor->second.meta.primary_address(), LOCAL_ADDRESS);
        }
        DS_ASSERT_OK(manager.ChangePrimaryCopy(TARGET_ADDRESS, objectKey, "scale-in-operation"));
        TbbMetaTable::const_accessor accessor;
        auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
        ASSERT_TRUE(shard.table.find(accessor, objectKey));
        EXPECT_EQ(accessor->second.meta.primary_address(), TARGET_ADDRESS);
        EXPECT_EQ(accessor->second.locations.count(LOCAL_ADDRESS), 0U);
    }
}

TEST_F(OCMetadataManagerTopologyTest, AppendRefreshSeparatesRecoveryTtlFromLiveDeadline)
{
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    manager.expiredObjectManager_ = std::make_unique<ExpiredObjectManager>(LOCAL_ADDRESS, &manager);
    constexpr uint32_t ttl = 30;
    constexpr uint32_t age = 20;
    const auto created = std::chrono::system_clock::now().time_since_epoch() - std::chrono::seconds(age);
    const std::string key = "append-renewal";
    ObjectMetaPb meta;
    meta.set_is_append(true);
    meta.set_version(std::chrono::duration_cast<std::chrono::microseconds>(created).count());
    DS_ASSERT_OK(manager.CheckAppendExpiry(key, meta, ttl));
    const auto recoveryTtl = meta.ttl_second();
    EXPECT_GE(recoveryTtl, age + ttl);
    DS_ASSERT_OK(manager.CheckAppendExpiry(key, meta));
    EXPECT_EQ(meta.ttl_second(), recoveryTtl);
    uint32_t remaining = 0;
    DS_ASSERT_OK(manager.expiredObjectManager_->GetObjectRemainTimeAndRemove(key, remaining));
    EXPECT_GT(remaining, 0U);
    EXPECT_LE(remaining, ttl);
}

TEST_F(OCMetadataManagerTopologyTest, AppendMoveUsesRemainingTtlAndSwitchesOnlyOnce)
{
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    manager.expiredObjectManager_ = std::make_unique<ExpiredObjectManager>(LOCAL_ADDRESS, &manager);
    const std::string key = "append-directory-move";
    constexpr uint32_t ttl = 60;
    constexpr uint32_t remainingSeconds = 30;
    ObjectMetaPb meta;
    meta.set_object_key(key);
    meta.set_primary_address(LOCAL_ADDRESS);
    meta.set_is_append(true);
    meta.set_version(QUERY_META_OBJECT_VERSION);
    meta.set_ttl_second(ttl);
    MetaForMigrationPb move;
    auto *location = move.add_new_locations();
    location->set_location(LOCAL_ADDRESS);
    location->set_ack(true);
    move.set_object_key(key);
    move.set_enable_ttl(true);
    move.set_remain_ttl_second(remainingSeconds);
    ASSERT_TRUE(meta.SerializeToString(move.mutable_meta()));
    Status status;
    ASSERT_TRUE(manager.SaveOneMeta(move, status)) << status.ToString();
    ASSERT_TRUE(HasLocation(manager, key, LOCAL_ADDRESS));

    ReplacePrimaryReqPb req;
    req.set_origin_primary_addr(LOCAL_ADDRESS);
    req.set_new_primary_addr(TARGET_ADDRESS);
    req.set_remove_location(true);
    auto *item = req.add_object_infos();
    item->set_object_key(key);
    item->set_version(meta.version());
    for (int attempt = 0; attempt < 2; ++attempt) {
        ReplacePrimaryRspPb rsp;
        DS_ASSERT_OK(manager.ReplacePrimary(req, rsp));
        ASSERT_EQ(rsp.success_ids_size(), 1);
        EXPECT_EQ(rsp.success_ids(0), key);
    }
    uint32_t remaining = 0;
    DS_ASSERT_OK(manager.expiredObjectManager_->GetObjectRemainTimeAndRemove(key, remaining));
    EXPECT_GT(remaining, 0U);
    EXPECT_LE(remaining, remainingSeconds);
    TbbMetaTable::const_accessor accessor;
    ASSERT_TRUE(manager.metaShards_[manager.GetShardIndex(key)].table.find(accessor, key));
    EXPECT_EQ(accessor->second.meta.primary_address(), TARGET_ADDRESS);
    EXPECT_EQ(accessor->second.locations.size(), 1u);
    EXPECT_EQ(accessor->second.locations.count(TARGET_ADDRESS), 1u);
}

TEST_F(OCMetadataManagerTopologyTest, L2PrimaryWithoutCopyKeepsOrdinaryMigrationAndWritebackWait)
{
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    for (const auto mode : { WriteMode::NONE_L2_CACHE, WriteMode::WRITE_THROUGH_L2_CACHE,
                             WriteMode::WRITE_BACK_L2_CACHE, WriteMode::WRITE_BACK_L2_CACHE_EVICT }) {
        const std::string objectKey = "primary_without_copy_" + std::to_string(static_cast<uint32_t>(mode));
        InsertPrimaryWithCopy(manager, objectKey);
        {
            TbbMetaTable::accessor accessor;
            auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
            ASSERT_TRUE(shard.table.find(accessor, objectKey));
            accessor->second.meta.mutable_config()->set_write_mode(static_cast<uint32_t>(mode));
            accessor->second.locations.erase(TARGET_ADDRESS);
        }
        RemoveMetaRspPb response;
        OCMetadataManager::PrimaryChangeMap candidates;
        DS_ASSERT_OK(manager.ProcessGiveUpPrimaryObject(objectKey, LOCAL_ADDRESS, response, candidates, true));
        EXPECT_TRUE(candidates.empty());
        ASSERT_EQ(response.need_data_ids_size(), 1);
        EXPECT_EQ(response.need_data_ids(0), objectKey);
        EXPECT_EQ(response.need_l2cache_ids_size(), 0);
        const bool writeback = mode == WriteMode::WRITE_BACK_L2_CACHE || mode == WriteMode::WRITE_BACK_L2_CACHE_EVICT;
        EXPECT_EQ(response.need_wait_ids_size(), writeback ? 1 : 0);
        TbbMetaTable::const_accessor accessor;
        auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
        ASSERT_TRUE(shard.table.find(accessor, objectKey));
        EXPECT_EQ(accessor->second.meta.primary_address(), LOCAL_ADDRESS);
        EXPECT_EQ(accessor->second.locations.count(LOCAL_ADDRESS), 1U);
    }
}

TEST_F(OCMetadataManagerTopologyTest, L2PrimaryDoesNotHandOffToPreLeavingCopy)
{
    cluster::TopologySnapshotState snapshots;
    cluster::SnapshotUpdateOutcome outcome;
    DS_ASSERT_OK(snapshots.Publish(BuildLocationEvidenceSnapshot(true, cluster::MemberState::PRE_LEAVING), outcome));
    cluster::MembershipEndpointView membership(snapshots);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, &membership,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    const std::string objectKey = "l2_primary_with_leaving_copy";
    InsertPrimaryWithCopy(manager, objectKey);
    {
        TbbMetaTable::accessor accessor;
        auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
        ASSERT_TRUE(shard.table.find(accessor, objectKey));
        accessor->second.meta.mutable_config()->set_write_mode(
            static_cast<uint32_t>(WriteMode::WRITE_BACK_L2_CACHE_EVICT));
    }
    RemoveMetaRspPb response;
    OCMetadataManager::PrimaryChangeMap candidates;
    DS_ASSERT_OK(manager.ProcessGiveUpPrimaryObject(objectKey, LOCAL_ADDRESS, response, candidates, true));
    EXPECT_TRUE(candidates.empty());
    ASSERT_EQ(response.need_data_ids_size(), 1);
    EXPECT_EQ(response.need_data_ids(0), objectKey);
    ASSERT_EQ(response.need_wait_ids_size(), 1);
    EXPECT_EQ(response.need_wait_ids(0), objectKey);
    EXPECT_EQ(response.need_l2cache_ids_size(), 0);
}

TEST_F(OCMetadataManagerTopologyTest, TopologyGiveUpDoesNotUsePreLeavingCopyAsPrimary)
{
    localExiting_.store(false);
    cluster::TopologyState topology;
    topology.members = {
        cluster::Member{ { std::string(MEMBER_ID_SIZE, 'a'), LOCAL_ADDRESS }, cluster::MemberState::ACTIVE, { 0 } },
        cluster::Member{ { std::string(MEMBER_ID_SIZE, 'b'), TARGET_ADDRESS }, cluster::MemberState::PRE_LEAVING, { 1 } },
    };
    cluster::TopologySnapshotState snapshots;
    DS_ASSERT_OK(PublishHandoffTopology(topology, snapshots));
    cluster::MembershipEndpointView membership(snapshots);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, &membership,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string objectKey = "topology_giveup_preleaving_target";
    InsertVersionedRequesterLocation(manager, objectKey, QUERY_META_OBJECT_VERSION, AckState::ACK);
    auto request = MakeTopologyGiveUpRequest(objectKey, QUERY_META_OBJECT_VERSION);
    RemoveMetaRspPb response;

    DS_ASSERT_OK(manager.RemoveMeta(request, response));

    EXPECT_EQ(response.need_data_ids_size(), 1);
    EXPECT_EQ(response.need_data_ids(0), objectKey);
    EXPECT_EQ(response.success_ids_size(), 0);
}

TEST_F(OCMetadataManagerTopologyTest, TopologyGiveUpSelectsOnlyActiveAcknowledgedCopy)
{
    localExiting_.store(false);
    cluster::TopologyState topology;
    topology.activeBatch = cluster::ActiveBatch{ cluster::TopologyChangeType::SCALE_OUT, LOCATION_TOPOLOGY_VERSION };
    topology.members = {
        cluster::Member{ { std::string(MEMBER_ID_SIZE, 'a'), LOCAL_ADDRESS }, cluster::MemberState::ACTIVE, { 0 } },
        cluster::Member{ { std::string(MEMBER_ID_SIZE, 'b'), TARGET_ADDRESS }, cluster::MemberState::JOINING, { 1 } },
        cluster::Member{ { std::string(MEMBER_ID_SIZE, 'c'), SURVIVOR_ADDRESS }, cluster::MemberState::ACTIVE, { 2 } },
        cluster::Member{ { std::string(MEMBER_ID_SIZE, 'd'), ACTIVE_CANDIDATE_ADDRESS },
                         cluster::MemberState::ACTIVE, { 3 } },
    };
    cluster::TopologySnapshotState snapshots;
    DS_ASSERT_OK(PublishHandoffTopology(topology, snapshots));
    cluster::MembershipEndpointView membership(snapshots);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, &membership,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string objectKey = "topology_active_ack_candidate";
    InsertVersionedRequesterLocation(manager, objectKey, QUERY_META_OBJECT_VERSION, AckState::ACK);
    {
        TbbMetaTable::accessor accessor;
        auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
        bthread::RWLockWrGuard lock(shard.mutex);
        ASSERT_TRUE(shard.table.find(accessor, objectKey));
        accessor->second.locations[SURVIVOR_ADDRESS] = AckState::UNACK;
        accessor->second.locations[ACTIVE_CANDIDATE_ADDRESS] = AckState::ACK;
    }
    const std::unordered_map<std::string, uint64_t> versions{ { objectKey, QUERY_META_OBJECT_VERSION } };
    RemoveMetaRspPb response;
    std::unordered_map<std::string, std::unordered_set<std::string>> candidates;

    DS_ASSERT_OK(manager.ProcessGiveUpPrimaryObject(objectKey, LOCAL_ADDRESS, response, candidates, true, &versions,
                                                    true));

    ASSERT_EQ(candidates.size(), 1U);
    ASSERT_EQ(candidates.count(ACTIVE_CANDIDATE_ADDRESS), 1U);
    EXPECT_EQ(candidates[ACTIVE_CANDIDATE_ADDRESS].count(objectKey), 1U);
    EXPECT_EQ(response.need_data_ids_size(), 0);
}

TEST_F(OCMetadataManagerTopologyTest, TopologyGiveUpRetryConfirmsCurrentPrimaryWithExtraReplica)
{
    localExiting_.store(false);
    cluster::TopologyState topology;
    topology.members = {
        cluster::Member{ { std::string(MEMBER_ID_SIZE, 'a'), LOCAL_ADDRESS }, cluster::MemberState::ACTIVE, { 0 } },
        cluster::Member{ { std::string(MEMBER_ID_SIZE, 'b'), TARGET_ADDRESS }, cluster::MemberState::ACTIVE, { 1 } },
        cluster::Member{ { std::string(MEMBER_ID_SIZE, 'c'), SURVIVOR_ADDRESS }, cluster::MemberState::ACTIVE, { 2 } },
    };
    cluster::TopologySnapshotState snapshots;
    DS_ASSERT_OK(PublishHandoffTopology(topology, snapshots));
    cluster::MembershipEndpointView membership(snapshots);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, &membership, LOCAL_ADDRESS,
                              &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    manager.notifyWorkerManager_ = std::make_unique<OCNotifyWorkerManager>(manager.objectStore_, &manager);
    const std::string key = "topology_retry_with_extra_replica";
    InsertVersionedRequesterLocation(manager, key, QUERY_META_OBJECT_VERSION, AckState::ACK);
    std::string primary;
    {
        auto &shard = manager.GetShardFor(key);
        bthread::RWLockWrGuard lock(shard.mutex);
        TbbMetaTable::accessor accessor;
        ASSERT_TRUE(shard.table.find(accessor, key));
        auto &meta = accessor->second;
        meta.locations[SURVIVOR_ADDRESS] = AckState::ACK;
        // Assign the primary to the second replica so the extra copy is always visited first.
        const auto firstReplica = std::find_if(meta.locations.begin(), meta.locations.end(),
                                               [](const auto &location) { return location.first != LOCAL_ADDRESS; });
        ASSERT_NE(firstReplica, meta.locations.end());
        primary = firstReplica->first == TARGET_ADDRESS ? SURVIVOR_ADDRESS : TARGET_ADDRESS;
        meta.meta.set_primary_address(primary);
    }
    const std::string sourceLocation = std::string(LOCAL_ADDRESS) + "_" + key;
    DS_ASSERT_OK(rocksStore_->Put(LOCATION_TABLE, sourceLocation, "0"));
    const std::unordered_set<std::string> keys{ key };
    BINEXPECT_CALL(&OCNotifyWorkerManager::SendChangePrimaryCopy, (testing::Eq(primary), testing::Eq(keys), testing::_))
        .WillOnce(testing::DoAll(testing::SetArgReferee<2>(keys), testing::Return(Status::OK())));
    RemoveMetaRspPb response;
    DS_ASSERT_OK(manager.RemoveMeta(MakeTopologyGiveUpRequest(key, QUERY_META_OBJECT_VERSION), response));
    ASSERT_EQ(response.success_ids_size(), 1);
    EXPECT_EQ(response.success_ids(0), key);
    EXPECT_EQ(response.failed_ids_size(), 0);
    EXPECT_EQ(response.need_data_ids_size(), 0);
    ExpectPrimaryState(manager, key, false, primary, QUERY_META_OBJECT_VERSION);
    EXPECT_TRUE(HasLocation(manager, key, SURVIVOR_ADDRESS));
    EXPECT_FALSE(HasPersistedKey(LOCATION_TABLE, sourceLocation));
}

TEST_F(OCMetadataManagerTopologyTest, TopologyGiveUpMissingVersionDoesNotAcknowledgeSource)
{
    localExiting_.store(false);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string objectKey = "topology_giveup_missing_version";
    InsertPrimaryWithCopy(manager, objectKey);

    auto request = MakeTopologyGiveUpRequest(objectKey, QUERY_META_OBJECT_VERSION);
    request.clear_id_with_version();
    auto *unrelatedVersion = request.add_id_with_version();
    unrelatedVersion->set_id("unrelated-key");
    unrelatedVersion->set_version(QUERY_META_OBJECT_VERSION);
    RemoveMetaRspPb response;

    DS_ASSERT_OK(manager.RemoveMeta(request, response));

    ASSERT_EQ(response.failed_ids_size(), 1);
    EXPECT_EQ(response.failed_ids(0), objectKey);
    EXPECT_TRUE(HasRequesterLocation(manager, objectKey));
}

TEST_F(OCMetadataManagerTopologyTest, TopologyGiveUpStaleVersionCleansCommittedSourceLocation)
{
    localExiting_.store(false);
    cluster::TopologyState topology;
    topology.members = {
        cluster::Member{ { std::string(MEMBER_ID_SIZE, 'a'), LOCAL_ADDRESS }, cluster::MemberState::ACTIVE, { 0 } },
        cluster::Member{ { std::string(MEMBER_ID_SIZE, 'b'), TARGET_ADDRESS }, cluster::MemberState::ACTIVE, { 1 } },
    };
    cluster::TopologySnapshotState snapshots;
    DS_ASSERT_OK(PublishHandoffTopology(topology, snapshots));
    cluster::MembershipEndpointView membership(snapshots);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, &membership,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string objectKey = "topology_giveup_stale_version";
    InsertVersionedRequesterLocation(manager, objectKey, QUERY_META_OBJECT_VERSION + 1, AckState::ACK);
    {
        TbbMetaTable::accessor accessor;
        auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
        bthread::RWLockWrGuard lock(shard.mutex);
        ASSERT_TRUE(shard.table.find(accessor, objectKey));
        accessor->second.meta.set_primary_address(TARGET_ADDRESS);
    }
    DS_ASSERT_OK(rocksStore_->Put(LOCATION_TABLE, std::string(LOCAL_ADDRESS) + "_" + objectKey, "0"));
    auto request = MakeTopologyGiveUpRequest(objectKey, QUERY_META_OBJECT_VERSION);
    RemoveMetaRspPb response;

    DS_ASSERT_OK(inject::Set("master.rocksdb.delete", "1*return(K_KVSTORE_ERROR)"));
    EXPECT_EQ(manager.RemoveMeta(request, response).GetCode(), K_KVSTORE_ERROR);

    ASSERT_NO_FATAL_FAILURE(ExpectPrimaryState(manager, objectKey, true, TARGET_ADDRESS));
    EXPECT_TRUE(HasPersistedKey(LOCATION_TABLE, std::string(LOCAL_ADDRESS) + "_" + objectKey));

    DS_ASSERT_OK(inject::Clear("master.rocksdb.delete"));
    RemoveMetaRspPb retryResponse;
    DS_ASSERT_OK(manager.RemoveMeta(request, retryResponse));
    ASSERT_EQ(retryResponse.success_ids_size(), 1);
    ASSERT_NO_FATAL_FAILURE(ExpectPrimaryState(manager, objectKey, false, TARGET_ADDRESS));
    EXPECT_FALSE(HasPersistedKey(LOCATION_TABLE, std::string(LOCAL_ADDRESS) + "_" + objectKey));
}

TEST_F(OCMetadataManagerTopologyTest, TopologyOperationCanChangePrimaryWhileOrdinaryExitingRequestIsFenced)
{
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string objectKey = "topology_primary_handoff";
    InsertPrimaryWithCopy(manager, objectKey);

    EXPECT_EQ(manager.ChangePrimaryCopy(TARGET_ADDRESS, objectKey, "").GetCode(), K_TRY_AGAIN);
    {
        TbbMetaTable::accessor accessor;
        auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
        bthread::RWLockRdGuard lock(shard.mutex);
        ASSERT_TRUE(shard.table.find(accessor, objectKey));
        EXPECT_EQ(accessor->second.meta.primary_address(), LOCAL_ADDRESS);
    }

    DS_ASSERT_OK(manager.ChangePrimaryCopy(TARGET_ADDRESS, objectKey, "scale-in-operation"));
    {
        TbbMetaTable::accessor accessor;
        auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
        bthread::RWLockRdGuard lock(shard.mutex);
        ASSERT_TRUE(shard.table.find(accessor, objectKey));
        EXPECT_EQ(accessor->second.meta.primary_address(), TARGET_ADDRESS);
    }
}

TEST_F(OCMetadataManagerTopologyTest, OrdinaryGiveUpPrimaryKeepsNoCopySemantics)
{
    localExiting_.store(false);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string objectKey = "ordinary_giveup_without_copy";
    InsertPrimaryWithCopy(manager, objectKey);
    {
        TbbMetaTable::accessor accessor;
        auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
        bthread::RWLockWrGuard lock(shard.mutex);
        ASSERT_TRUE(shard.table.find(accessor, objectKey));
        accessor->second.locations.erase(TARGET_ADDRESS);
    }

    RemoveMetaReqPb request;
    request.set_address(LOCAL_ADDRESS);
    request.set_cause(RemoveMetaReqPb::GIVEUP_PRIMARY);
    request.add_ids(objectKey);
    RemoveMetaRspPb response;

    DS_ASSERT_OK(manager.RemoveMeta(request, response));

    ASSERT_EQ(response.need_data_ids_size(), 1);
    EXPECT_EQ(response.need_data_ids(0), objectKey);
    EXPECT_EQ(response.success_ids_size(), 0);
}

TEST_F(OCMetadataManagerTopologyTest, TopologyPrimaryCommitFailureKeepsSourcePrimaryForRetry)
{
    localExiting_.store(false);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string objectKey = "topology_commit_failure";
    InsertVersionedRequesterLocation(manager, objectKey, QUERY_META_OBJECT_VERSION, AckState::ACK);

    DS_ASSERT_OK(inject::Set("master.rocksdb.put", "1*return(K_KVSTORE_ERROR)"));
    EXPECT_EQ(manager.CommitTopologyPrimary(objectKey, LOCAL_ADDRESS, TARGET_ADDRESS, QUERY_META_OBJECT_VERSION)
                  .GetCode(),
              K_KVSTORE_ERROR);
    DS_ASSERT_OK(inject::Clear("master.rocksdb.put"));

    ASSERT_NO_FATAL_FAILURE(ExpectPrimaryState(manager, objectKey, true, LOCAL_ADDRESS));
}

TEST_F(OCMetadataManagerTopologyTest, TopologyPrimaryVersionRaceCleansSourceLocation)
{
    localExiting_.store(false);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string objectKey = "topology_version_race_cleanup";
    InsertVersionedRequesterLocation(manager, objectKey, QUERY_META_OBJECT_VERSION + 1, AckState::ACK);
    {
        TbbMetaTable::accessor accessor;
        auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
        bthread::RWLockWrGuard lock(shard.mutex);
        ASSERT_TRUE(shard.table.find(accessor, objectKey));
        accessor->second.meta.set_primary_address(TARGET_ADDRESS);
    }
    DS_ASSERT_OK(rocksStore_->Put(LOCATION_TABLE, std::string(LOCAL_ADDRESS) + "_" + objectKey, "0"));

    DS_ASSERT_OK(manager.CommitTopologyPrimary(objectKey, LOCAL_ADDRESS, TARGET_ADDRESS, QUERY_META_OBJECT_VERSION));

    EXPECT_FALSE(HasPersistedKey(LOCATION_TABLE, std::string(LOCAL_ADDRESS) + "_" + objectKey));
    ASSERT_NO_FATAL_FAILURE(
        ExpectPrimaryState(manager, objectKey, false, TARGET_ADDRESS, QUERY_META_OBJECT_VERSION + 1));
}

TEST_F(OCMetadataManagerTopologyTest, TopologyRetryCleansPersistedSourceMissingFromMemory)
{
    localExiting_.store(false);
    cluster::TopologyState topology;
    topology.members = {
        cluster::Member{ { std::string(MEMBER_ID_SIZE, 'a'), LOCAL_ADDRESS }, cluster::MemberState::ACTIVE, { 0 } },
        cluster::Member{ { std::string(MEMBER_ID_SIZE, 'b'), TARGET_ADDRESS }, cluster::MemberState::ACTIVE, { 1 } },
    };
    cluster::TopologySnapshotState snapshots;
    DS_ASSERT_OK(PublishHandoffTopology(topology, snapshots));
    cluster::MembershipEndpointView membership(snapshots);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, &membership,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string objectKey = "topology_retry_persisted_source";
    InsertVersionedRequesterLocation(manager, objectKey, QUERY_META_OBJECT_VERSION + 1, AckState::ACK);
    {
        TbbMetaTable::accessor accessor;
        auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
        bthread::RWLockWrGuard lock(shard.mutex);
        ASSERT_TRUE(shard.table.find(accessor, objectKey));
        accessor->second.meta.set_primary_address(TARGET_ADDRESS);
        accessor->second.locations.erase(LOCAL_ADDRESS);
    }
    DS_ASSERT_OK(rocksStore_->Put(LOCATION_TABLE, std::string(LOCAL_ADDRESS) + "_" + objectKey, "0"));
    auto request = MakeTopologyGiveUpRequest(objectKey, QUERY_META_OBJECT_VERSION);
    RemoveMetaRspPb response;

    DS_ASSERT_OK(manager.RemoveMeta(request, response));

    ASSERT_EQ(response.success_ids_size(), 1);
    EXPECT_FALSE(HasPersistedKey(LOCATION_TABLE, std::string(LOCAL_ADDRESS) + "_" + objectKey));
}

TEST_F(OCMetadataManagerTopologyTest, TopologyPrimaryBatchPartialAckRetriesOnlyUnconfirmedKeys)
{
    localExiting_.store(false);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    manager.notifyWorkerManager_ =
        std::make_unique<OCNotifyWorkerManager>(manager.objectStore_, &manager);
    const std::string first = "batch_ack", second = "batch_retry";
    for (const auto &key : { first, second }) {
        InsertVersionedRequesterLocation(manager, key, QUERY_META_OBJECT_VERSION, AckState::ACK);
    }
    const std::unordered_map<std::string, uint64_t> versions{
        { first, QUERY_META_OBJECT_VERSION }, { second, QUERY_META_OBJECT_VERSION } };
    std::unordered_map<std::string, std::unordered_set<std::string>> candidates{
        { TARGET_ADDRESS, { first, second } } };
    size_t calls = 0;
    BINEXPECT_CALL(&OCNotifyWorkerManager::SendChangePrimaryCopy, (testing::_, testing::_, testing::_))
        .Times(3)
        .WillRepeatedly(testing::Invoke([&](const std::string &target,
                                           const std::unordered_set<std::string> &ids,
                                           std::unordered_set<std::string> &acknowledged) {
            EXPECT_EQ(target, TARGET_ADDRESS);
            EXPECT_EQ(ids.size(), calls == 0 ? 2U : 1U);
            if (calls++ == 1) {
                return Status(K_RPC_DEADLINE_EXCEEDED, "injected batch transport failure");
            }
            acknowledged.insert(calls == 1 ? first : second);
            return Status::OK();
        }));
    RemoveMetaRspPb response;
    manager.SendChangePrimaryCopy(candidates, response, "scale-in", LOCAL_ADDRESS, &versions);
    ASSERT_EQ(response.success_ids_size(), 1);
    EXPECT_EQ(response.success_ids(0), first);
    EXPECT_EQ(response.failed_ids_size(), 0);
    ASSERT_EQ(candidates.size(), 1U);
    EXPECT_EQ(candidates.at(TARGET_ADDRESS), std::unordered_set<std::string>{ second });
    EXPECT_FALSE(HasLocation(manager, first, LOCAL_ADDRESS));
    EXPECT_TRUE(HasLocation(manager, second, LOCAL_ADDRESS));
    EXPECT_TRUE(HasLocation(manager, first, TARGET_ADDRESS));

    RemoveMetaRspPb unavailable;
    manager.SendChangePrimaryCopy(candidates, unavailable, "scale-in", LOCAL_ADDRESS, &versions);
    EXPECT_EQ(unavailable.success_ids_size(), 0);
    EXPECT_TRUE(HasLocation(manager, second, LOCAL_ADDRESS));
    EXPECT_EQ(candidates.at(TARGET_ADDRESS), std::unordered_set<std::string>{ second });
    RemoveMetaRspPb retry;
    manager.SendChangePrimaryCopy(candidates, retry, "scale-in", LOCAL_ADDRESS, &versions);
    EXPECT_TRUE(candidates.empty());
    ASSERT_EQ(retry.success_ids_size(), 1);
    EXPECT_EQ(retry.success_ids(0), second);
    EXPECT_EQ(retry.failed_ids_size(), 0);
    EXPECT_FALSE(HasLocation(manager, second, LOCAL_ADDRESS));
    EXPECT_TRUE(HasLocation(manager, second, TARGET_ADDRESS));
}

TEST_F(OCMetadataManagerTopologyTest, TopologyPrimaryCommitAllowsSharedShardAccess)
{
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string key = "handoff_shared_shard";
    InsertVersionedRequesterLocation(manager, key, QUERY_META_OBJECT_VERSION, AckState::ACK);
    std::future<Status> commit;
    {
        auto &shard = manager.metaShards_[manager.GetShardIndex(key)];
        bthread::RWLockRdGuard reader(shard.mutex);
        commit = std::async(std::launch::async, [&] {
            return manager.CommitTopologyPrimary(key, LOCAL_ADDRESS, TARGET_ADDRESS, QUERY_META_OBJECT_VERSION);
        });
        EXPECT_EQ(commit.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    }
    DS_ASSERT_OK(commit.get());
    EXPECT_FALSE(HasLocation(manager, key, LOCAL_ADDRESS));
    EXPECT_TRUE(HasLocation(manager, key, TARGET_ADDRESS));
}

TEST_F(OCMetadataManagerTopologyTest, TopologyPrimaryRecoveryConvergesAtEachPersistedStage)
{
    localExiting_.store(false);
    for (const std::string mode : { "sync", "async" }) {
        for (int stage = 0; stage < 3; ++stage) {
            SCOPED_TRACE(mode + " stage=" + std::to_string(stage));
            const std::string path = ut::GetTestCaseDataDir() + "/handoff_" + mode + std::to_string(stage);
            const std::string key = "recovered_handoff";
            FLAGS_rocksdb_write_mode = mode;
            {
                auto store = RocksStore::GetInstance(path);
                ASSERT_NE(store, nullptr);
                OCMetadataManager seed(store.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                                       LOCAL_ADDRESS, &localExiting_, "workerId");
                DS_ASSERT_OK(seed.objectStore_->Init());
                ObjectMetaPb meta;
                meta.set_object_key(key);
                meta.set_version(QUERY_META_OBJECT_VERSION);
                meta.set_primary_address(stage == 0 ? LOCAL_ADDRESS : TARGET_ADDRESS);
                meta.mutable_config()->set_write_mode(static_cast<uint32_t>(WriteMode::NONE_L2_CACHE_EVICT));
                DS_ASSERT_OK(store->Put(META_TABLE, key, meta.SerializeAsString()));
                DS_ASSERT_OK(store->PutWithOrderingKey(LOCATION_TABLE, std::string(TARGET_ADDRESS) + "_" + key,
                                                       "", key));
                if (stage != 2) {
                    DS_ASSERT_OK(store->PutWithOrderingKey(LOCATION_TABLE, std::string(LOCAL_ADDRESS) + "_" + key,
                                                           "", key));
                }
                // Wait for this key's queued writes before closing the real database.
                std::string persisted;
                DS_ASSERT_OK(store->Get(META_TABLE, key, persisted));
            }
            auto store = RocksStore::GetInstance(path);
            ASSERT_NE(store, nullptr);
            OCMetadataManager recovered(store.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                                        LOCAL_ADDRESS, &localExiting_, "workerId");
            DS_ASSERT_OK(recovered.objectStore_->Init());
            recovered.nestedRefManager_ = std::make_unique<OCNestedManager>(recovered.objectStore_);
            recovered.expiredObjectManager_ = std::make_unique<ExpiredObjectManager>(LOCAL_ADDRESS, &recovered);
            recovered.expiredObjectManager_->Init();
            DS_ASSERT_OK(inject::Set("OCMetadataManager.GetValidTopologyWorkers",
                                     FormatString("return(%s)", TARGET_ADDRESS)));
            DS_ASSERT_OK(recovered.LoadMeta());
            EXPECT_TRUE(HasLocation(recovered, key, TARGET_ADDRESS));
            DS_ASSERT_OK(recovered.CommitTopologyPrimary(key, LOCAL_ADDRESS, TARGET_ADDRESS,
                                                         QUERY_META_OBJECT_VERSION));
            EXPECT_FALSE(HasLocation(recovered, key, LOCAL_ADDRESS));
            EXPECT_TRUE(HasLocation(recovered, key, TARGET_ADDRESS));
            std::string persisted;
            DS_ASSERT_OK(store->Get(META_TABLE, key, persisted));
            ObjectMetaPb meta;
            ASSERT_TRUE(meta.ParseFromString(persisted));
            EXPECT_EQ(meta.primary_address(), TARGET_ADDRESS);
            EXPECT_EQ(meta.version(), QUERY_META_OBJECT_VERSION);
            EXPECT_EQ(store->Get(LOCATION_TABLE, std::string(LOCAL_ADDRESS) + "_" + key, persisted).GetCode(),
                      K_NOT_FOUND);
        }
    }
}

TEST_F(OCMetadataManagerTopologyTest, TopologyPrimaryUnavailableMembershipAndBackendFailureRetainSource)
{
    localExiting_.store(false);
    cluster::TopologySnapshotState snapshots;
    cluster::MembershipEndpointView membership(snapshots);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, &membership,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string key = "handoff_backend_retry";
    InsertVersionedRequesterLocation(manager, key, QUERY_META_OBJECT_VERSION, AckState::ACK);
    auto request = MakeTopologyGiveUpRequest(key, QUERY_META_OBJECT_VERSION);
    RemoveMetaRspPb unavailable;
    EXPECT_EQ(manager.RemoveMeta(request, unavailable).GetCode(), K_NOT_READY);
    EXPECT_EQ(unavailable.success_ids_size(), 0);
    EXPECT_TRUE(HasLocation(manager, key, LOCAL_ADDRESS));

    cluster::TopologyState topology;
    topology.members = {
        cluster::Member{ { std::string(MEMBER_ID_SIZE, 'a'), LOCAL_ADDRESS }, cluster::MemberState::ACTIVE, { 0 } },
        cluster::Member{ { std::string(MEMBER_ID_SIZE, 'b'), TARGET_ADDRESS }, cluster::MemberState::ACTIVE, { 1 } },
    };
    DS_ASSERT_OK(PublishHandoffTopology(topology, snapshots));
    BINEXPECT_CALL(&cluster::MembershipEndpointView::ResolveByAddress, (testing::_, testing::_))
        .Times(1)
        .WillOnce(testing::Return(Status(K_KVSTORE_ERROR, "injected topology lookup failure")));
    RemoveMetaRspPb lookupFailure;
    EXPECT_EQ(manager.RemoveMeta(request, lookupFailure).GetCode(), K_KVSTORE_ERROR);
    EXPECT_EQ(lookupFailure.success_ids_size(), 0);
    EXPECT_TRUE(HasLocation(manager, key, LOCAL_ADDRESS));
    RELEASE_STUBS
    const std::unordered_map<std::string, uint64_t> versions{ { key, QUERY_META_OBJECT_VERSION } };
    std::unordered_map<std::string, std::unordered_set<std::string>> candidates;
    RemoveMetaRspPb ready;
    DS_ASSERT_OK(manager.ProcessGiveUpPrimaryObject(key, LOCAL_ADDRESS, ready, candidates, true, &versions, true));
    EXPECT_EQ(candidates.at(TARGET_ADDRESS).count(key), 1U);

    for (const std::string point : { "master.rocksdb.put", "master.rocksdb.delete" }) {
        SCOPED_TRACE(point);
        DS_ASSERT_OK(inject::Set(point, "1*return(K_KVSTORE_ERROR)"));
        EXPECT_EQ(manager.CommitTopologyPrimary(key, LOCAL_ADDRESS, TARGET_ADDRESS, QUERY_META_OBJECT_VERSION)
                      .GetCode(), K_KVSTORE_ERROR);
        EXPECT_TRUE(HasLocation(manager, key, LOCAL_ADDRESS));
        EXPECT_TRUE(HasLocation(manager, key, TARGET_ADDRESS));
        DS_ASSERT_OK(inject::Clear(point));
    }
    DS_ASSERT_OK(manager.CommitTopologyPrimary(key, LOCAL_ADDRESS, TARGET_ADDRESS, QUERY_META_OBJECT_VERSION));
    EXPECT_FALSE(HasLocation(manager, key, LOCAL_ADDRESS));
    EXPECT_TRUE(HasLocation(manager, key, TARGET_ADDRESS));
}

TEST_F(OCMetadataManagerTopologyTest, RestartBatchRemovesAllAffectedLocationsInOneOperation)
{
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string objectKey = "restart_batch_locations";
    InsertPrimaryWithCopy(manager, objectKey);
    {
        TbbMetaTable::accessor accessor;
        auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
        bthread::RWLockRdGuard lock(shard.mutex);
        ASSERT_TRUE(shard.table.find(accessor, objectKey));
        accessor->second.locations[SURVIVOR_ADDRESS] = AckState::ACK;
        accessor->second.meta.set_primary_address(SURVIVOR_ADDRESS);
    }
    const std::map<std::string, int64_t> restartFacts{
        { LOCAL_ADDRESS, 100 },
        { TARGET_ADDRESS, 200 },
    };

    DS_ASSERT_OK(manager.RemoveMetaByWorkers(restartFacts));

    TbbMetaTable::const_accessor accessor;
    auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
    bthread::RWLockRdGuard lock(shard.mutex);
    ASSERT_TRUE(shard.table.find(accessor, objectKey));
    EXPECT_EQ(accessor->second.locations.count(LOCAL_ADDRESS), 0U);
    EXPECT_EQ(accessor->second.locations.count(TARGET_ADDRESS), 0U);
    EXPECT_EQ(accessor->second.locations.count(SURVIVOR_ADDRESS), 1U);
}

TEST_F(OCMetadataManagerTopologyTest, NormalLocationCleanupKeepsNoneL2MetaWithRemainingCopy)
{
    localExiting_.store(false);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string objectKey = "normal_cleanup_with_remaining_copy";
    InsertNoneL2PrimaryWithCopy(manager, objectKey);

    RemoveMetaReqPb request;
    request.add_ids(objectKey);
    request.set_address(LOCAL_ADDRESS);
    request.set_cause(RemoveMetaReqPb::NORMAL);
    request.set_version(UINT64_MAX);
    RemoveMetaRspPb response;

    DS_ASSERT_OK(manager.RemoveMetaLocation(request, LOCAL_ADDRESS, response));

    TbbMetaTable::const_accessor accessor;
    auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
    bthread::RWLockRdGuard lock(shard.mutex);
    ASSERT_TRUE(shard.table.find(accessor, objectKey));
    EXPECT_EQ(accessor->second.locations.count(LOCAL_ADDRESS), 0U);
    EXPECT_EQ(accessor->second.locations.count(TARGET_ADDRESS), 1U);
}

TEST_F(OCMetadataManagerTopologyTest, EvictionRemovesNoneL2MetaWithRemainingCopy)
{
    localExiting_.store(false);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string objectKey = "eviction_with_remaining_copy";
    InsertNoneL2PrimaryWithCopy(manager, objectKey);

    RemoveMetaReqPb request;
    request.add_ids(objectKey);
    request.set_address(LOCAL_ADDRESS);
    request.set_cause(RemoveMetaReqPb::EVICTION);
    request.set_version(UINT64_MAX);
    RemoveMetaRspPb response;

    DS_ASSERT_OK(manager.RemoveMetaLocation(request, LOCAL_ADDRESS, response));

    TbbMetaTable::const_accessor accessor;
    auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
    bthread::RWLockRdGuard lock(shard.mutex);
    EXPECT_FALSE(shard.table.find(accessor, objectKey));
}

TEST_F(OCMetadataManagerTopologyTest, NormalLocationCleanupRemovesNoneL2MetaWithoutCopies)
{
    localExiting_.store(false);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string objectKey = "normal_cleanup_without_copies";
    InsertNoneL2PrimaryWithCopy(manager, objectKey);
    {
        TbbMetaTable::accessor accessor;
        auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
        bthread::RWLockWrGuard lock(shard.mutex);
        ASSERT_TRUE(shard.table.find(accessor, objectKey));
        accessor->second.locations.erase(TARGET_ADDRESS);
    }

    RemoveMetaReqPb request;
    request.add_ids(objectKey);
    request.set_address(LOCAL_ADDRESS);
    request.set_cause(RemoveMetaReqPb::NORMAL);
    request.set_version(UINT64_MAX);
    RemoveMetaRspPb response;

    DS_ASSERT_OK(manager.RemoveMetaLocation(request, LOCAL_ADDRESS, response));

    TbbMetaTable::const_accessor accessor;
    auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
    bthread::RWLockRdGuard lock(shard.mutex);
    EXPECT_FALSE(shard.table.find(accessor, objectKey));
}

TEST_F(OCMetadataManagerTopologyTest, OrphanLocationCleanupFailureDoesNotBlockRecovery)
{
    OCMetadataManagerForTopologyTest manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                                             LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string key = "orphan-location";
    DS_ASSERT_OK(manager.objectStore_->AddObjectLocation(key, TARGET_ADDRESS, ""));
    DS_ASSERT_OK(inject::Set("OCMetadataManager.GetValidTopologyWorkers", FormatString("return(%s)", TARGET_ADDRESS)));
    std::unordered_map<std::string, std::vector<std::pair<std::string, AckState>>> locations;
    locations[key].emplace_back(TARGET_ADDRESS, AckState::ACK);
    DS_ASSERT_OK(inject::Set("master.rocksdb.delete", "1*return(K_KVSTORE_ERROR)"));
    DS_ASSERT_OK(manager.RecoverObjectLocations(locations));
    EXPECT_TRUE(HasPersistedKey(LOCATION_TABLE, std::string(TARGET_ADDRESS) + "_" + key));
    DS_ASSERT_OK(inject::Clear("master.rocksdb.delete"));
    DS_ASSERT_OK(manager.RecoverObjectLocations(locations));
    EXPECT_FALSE(HasPersistedKey(LOCATION_TABLE, std::string(TARGET_ADDRESS) + "_" + key));
}

TEST_F(OCMetadataManagerTopologyTest, NestedMigrationPersistenceFailureIsReturnedToCaller)
{
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    manager.nestedRefManager_ = std::make_unique<OCNestedManager>(manager.objectStore_);
    MetaForMigrationPb metadata;
    metadata.set_object_key("nested-migration-persistence-failure");
    metadata.set_nested_ref(1);
    DS_ASSERT_OK(inject::Set("master.rocksdb.put", "1*return(K_RUNTIME_ERROR)"));

    EXPECT_EQ(manager.SaveNestedMigrationMetadata(metadata).GetCode(), K_RUNTIME_ERROR);
}

TEST_F(OCMetadataManagerTopologyTest, SynchronousRestartPushReturnsDeliveryFailure)
{
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    manager.globalRefTable_ = std::make_unique<object_cache::ObjectGlobalRefTable<ImmutableString>>();
    manager.notifyWorkerManager_ =
        std::make_unique<OCNotifyWorkerManager>(manager.objectStore_, &manager);
    DS_ASSERT_OK(inject::Set("OCNotifyWorkerManager.CheckWorkerIsHealth.worker.unhealthy",
                             "return(K_WORKER_ABNORMAL)"));

    EXPECT_EQ(manager.notifyWorkerManager_->PushMetaToWorker(TARGET_ADDRESS, 1, true).GetCode(),
              K_WORKER_ABNORMAL);
}

TEST_F(OCMetadataManagerTopologyTest, RedirectableRemoveMetaWaitsInsteadOfFailingWhenLocalNodeIsExiting)
{
    cluster::TopologyState topology;
    topology.version = 2;
    topology.clusterHasInit = true;
    topology.activeBatch = cluster::ActiveBatch{ cluster::TopologyChangeType::SCALE_IN, 2 };
    topology.members = {
        cluster::Member{ { std::string(16, 'a'), LOCAL_ADDRESS }, cluster::MemberState::LEAVING,
                         { std::numeric_limits<uint32_t>::max() } },
        cluster::Member{ { std::string(16, 'b'), TARGET_ADDRESS }, cluster::MemberState::ACTIVE, { 0 } },
    };
    std::shared_ptr<const cluster::TopologySnapshot> snapshot;
    DS_ASSERT_OK(cluster::TopologySnapshot::Create(topology, 2, std::string(64, 'a'), snapshot));
    cluster::TopologySnapshotState snapshots;
    cluster::SnapshotUpdateOutcome outcome;
    DS_ASSERT_OK(snapshots.Publish(snapshot, outcome));
    cluster::HashAlgorithm algorithm;
    cluster::PlacementFacade placement(snapshots, algorithm, LOCAL_ADDRESS);
    cluster::MembershipEndpointView membership(snapshots);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, &placement, &membership,
                              LOCAL_ADDRESS, &localExiting_, "workerId");

    const std::string objectKey = "topology_remove_meta_handoff";
    InsertPrimaryWithCopy(manager, objectKey);

    RemoveMetaReqPb request;
    request.set_address(LOCAL_ADDRESS);
    request.set_cause(RemoveMetaReqPb::EVICTION);
    request.set_version(UINT64_MAX);
    request.set_redirect(true);
    request.add_ids(objectKey);
    auto *objectVersion = request.add_id_with_version();
    objectVersion->set_id(objectKey);
    objectVersion->set_version(UINT64_MAX);
    RemoveMetaRspPb response;

    DS_ASSERT_OK(manager.RemoveMetaLocation(request, LOCAL_ADDRESS, response));

    EXPECT_TRUE(response.meta_is_moving());
    EXPECT_EQ(response.failed_ids_size(), 0);
    EXPECT_EQ(response.success_ids_size(), 0);
}

TEST_F(OCMetadataManagerTopologyTest, StaleEvictionRemoveMetaDoesNotErasePromotedPrimary)
{
    localExiting_.store(false);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string objectKey = "stale_eviction_after_primary_promotion";
    constexpr uint64_t version = 123;
    InsertPrimaryWithCopy(manager, objectKey);
    {
        TbbMetaTable::accessor accessor;
        auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
        bthread::RWLockWrGuard lock(shard.mutex);
        ASSERT_TRUE(shard.table.find(accessor, objectKey));
        accessor->second.meta.set_version(version);
    }

    RemoveMetaReqPb request;
    request.set_address(LOCAL_ADDRESS);
    request.set_cause(RemoveMetaReqPb::EVICTION);
    request.set_version(UINT64_MAX);
    request.add_ids(objectKey);
    auto *objectVersion = request.add_id_with_version();
    objectVersion->set_id(objectKey);
    objectVersion->set_version(version);
    RemoveMetaRspPb response;

    DS_ASSERT_OK(manager.RemoveMetaLocation(request, LOCAL_ADDRESS, response));

    ASSERT_EQ(response.success_ids_size(), 1);
    EXPECT_EQ(response.success_ids(0), objectKey);
    EXPECT_EQ(response.failed_ids_size(), 0);
    TbbMetaTable::const_accessor accessor;
    auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
    bthread::RWLockRdGuard lock(shard.mutex);
    ASSERT_TRUE(shard.table.find(accessor, objectKey));
    EXPECT_EQ(accessor->second.meta.primary_address(), LOCAL_ADDRESS);
    EXPECT_EQ(accessor->second.locations.count(LOCAL_ADDRESS), 1U);
    EXPECT_EQ(accessor->second.locations.count(TARGET_ADDRESS), 1U);
}

TEST_F(OCMetadataManagerTopologyTest, EvictionRemoveMetaStillErasesNonPrimaryLocation)
{
    localExiting_.store(false);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    const std::string objectKey = "evicted_non_primary_location";
    constexpr uint64_t version = 456;
    InsertPrimaryWithCopy(manager, objectKey);
    {
        TbbMetaTable::accessor accessor;
        auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
        bthread::RWLockWrGuard lock(shard.mutex);
        ASSERT_TRUE(shard.table.find(accessor, objectKey));
        accessor->second.meta.set_version(version);
    }

    RemoveMetaReqPb request;
    request.set_address(TARGET_ADDRESS);
    request.set_cause(RemoveMetaReqPb::EVICTION);
    request.set_version(UINT64_MAX);
    request.add_ids(objectKey);
    auto *objectVersion = request.add_id_with_version();
    objectVersion->set_id(objectKey);
    objectVersion->set_version(version);
    RemoveMetaRspPb response;

    DS_ASSERT_OK(manager.RemoveMetaLocation(request, TARGET_ADDRESS, response));

    ASSERT_EQ(response.success_ids_size(), 1);
    EXPECT_EQ(response.success_ids(0), objectKey);
    TbbMetaTable::const_accessor accessor;
    auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
    bthread::RWLockRdGuard lock(shard.mutex);
    ASSERT_TRUE(shard.table.find(accessor, objectKey));
    EXPECT_EQ(accessor->second.meta.primary_address(), LOCAL_ADDRESS);
    EXPECT_EQ(accessor->second.locations.count(LOCAL_ADDRESS), 1U);
    EXPECT_EQ(accessor->second.locations.count(TARGET_ADDRESS), 0U);
}

TEST_F(OCMetadataManagerTopologyTest, CreateRequestsRedirectAtCapacityDuringScaleOutWait)
{
    cluster::TopologyState topology;
    topology.version = 2;
    topology.clusterHasInit = true;
    topology.activeBatch = cluster::ActiveBatch{ cluster::TopologyChangeType::SCALE_OUT, 2 };
    topology.members = {
        cluster::Member{ { std::string(16, 'a'), LOCAL_ADDRESS }, cluster::MemberState::ACTIVE, { 0 } },
        cluster::Member{ { std::string(16, 'b'), TARGET_ADDRESS }, cluster::MemberState::JOINING,
                         { std::numeric_limits<uint32_t>::max() } },
    };
    std::shared_ptr<const cluster::TopologySnapshot> snapshot;
    DS_ASSERT_OK(cluster::TopologySnapshot::Create(topology, 2, std::string(64, 'a'), snapshot));
    cluster::TopologySnapshotState snapshots;
    cluster::SnapshotUpdateOutcome outcome;
    DS_ASSERT_OK(snapshots.Publish(snapshot, outcome));
    cluster::HashAlgorithm algorithm;
    cluster::PlacementFacade placement(snapshots, algorithm, LOCAL_ADDRESS);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, &placement, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    const std::string objectKey = "scale_out_create_multi_wait";
    manager.metadataCapacity_ = 1;
    InsertPrimaryWithCopy(manager, "existing-local-key");
    ASSERT_EQ(manager.GetMetaTableSize(), manager.metadataCapacity_);
    CreateMultiMetaReqPb request;
    request.set_address(LOCAL_ADDRESS);
    request.set_redirect(true);
    request.add_metas()->set_object_key(objectKey);
    CreateMultiMetaRspPb response;

    DS_ASSERT_OK(manager.CreateMultiMeta(request, response));

    EXPECT_FALSE(response.meta_is_moving());
    ASSERT_EQ(response.info_size(), 1);
    EXPECT_EQ(response.info(0).redirect_meta_address(), TARGET_ADDRESS);
    EXPECT_EQ(response.info(0).topology_version(), 2U);
    ASSERT_EQ(response.info(0).change_meta_ids_size(), 1);
    EXPECT_EQ(response.info(0).change_meta_ids(0), objectKey);
    CreateMetaReqPb singleRequest;
    singleRequest.set_address(LOCAL_ADDRESS);
    singleRequest.set_redirect(true);
    singleRequest.mutable_meta()->set_object_key(objectKey);
    CreateMetaRspPb singleResponse;
    DS_ASSERT_OK(manager.CreateMeta(singleRequest, singleResponse));
    EXPECT_FALSE(singleResponse.meta_is_moving());
    EXPECT_EQ(singleResponse.info().redirect_meta_address(), TARGET_ADDRESS);
    EXPECT_EQ(singleResponse.info().topology_version(), 2U);
    EXPECT_EQ(manager.GetMetaTableSize(), 1U);
    auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
    TbbMetaTable::const_accessor accessor;
    bthread::RWLockRdGuard lock(shard.mutex);
    EXPECT_FALSE(shard.table.find(accessor, objectKey));
}

namespace {
std::shared_ptr<const cluster::TopologySnapshot> MakeScaleInHandoffSnapshot()
{
    cluster::TopologyState topology;
    topology.version = 2;
    topology.clusterHasInit = true;
    topology.activeBatch = cluster::ActiveBatch{ cluster::TopologyChangeType::SCALE_IN, 2 };
    topology.members = {
        cluster::Member{ { std::string(16, 'l'), LOCAL_ADDRESS }, cluster::MemberState::ACTIVE, { 0, 100 } },
        cluster::Member{ { std::string(16, 'p'), TARGET_ADDRESS }, cluster::MemberState::LEAVING, { 50 } },
        cluster::Member{ { std::string(16, 'q'), SURVIVOR_ADDRESS }, cluster::MemberState::ACTIVE, { 200 } },
    };
    std::shared_ptr<const cluster::TopologySnapshot> snapshot;
    auto rc = cluster::TopologySnapshot::Create(topology, 2, std::string(64, 'a'), snapshot);
    EXPECT_TRUE(rc.IsOk()) << rc.ToString();
    return snapshot;
}

void WireExecutableManager(OCMetadataManager &manager)
{
    DS_ASSERT_OK(manager.Init());
}
}  // namespace

TEST_F(OCMetadataManagerTopologyTest, CreateMultiMetaServesAllLocalFinalKeysWhenRedirectSetEmpty)
{
    ut::TestRoutingAlgorithm algorithm;
    const std::string keyA = "scale_in_all_local_final_a";
    const std::string keyB = "scale_in_all_local_final_b";
    for (const auto &key : { keyA, keyB }) {
        algorithm.SetHandoffOwner(key, { std::string(16, 'p'), TARGET_ADDRESS },
                                  cluster::MemberState::LEAVING, { std::string(16, 'l'), LOCAL_ADDRESS });
    }
    cluster::TopologySnapshotState snapshots;
    cluster::SnapshotUpdateOutcome outcome;
    DS_ASSERT_OK(snapshots.Publish(MakeScaleInHandoffSnapshot(), outcome));
    cluster::PlacementFacade placement(snapshots, algorithm, LOCAL_ADDRESS);
    cluster::MembershipEndpointView membership(snapshots);
    localExiting_.store(false);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, &placement, &membership,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    WireExecutableManager(manager);
    CreateMultiMetaReqPb request;
    request.set_address(LOCAL_ADDRESS);
    request.set_redirect(true);
    request.add_metas()->set_object_key(keyA);
    request.add_metas()->set_object_key(keyB);
    CreateMultiMetaRspPb response;

    // Every key passes the local-final gate, so the redirect evaluation set is empty: the batch must still
    // succeed and create the keys here instead of failing the empty-batch redirect check.
    DS_ASSERT_OK(manager.CreateMultiMeta(request, response));

    EXPECT_FALSE(response.meta_is_moving());
    EXPECT_EQ(response.info_size(), 0);
    EXPECT_NE(response.version(), 0U);
    for (const auto &key : { keyA, keyB }) {
        auto &shard = manager.metaShards_[manager.GetShardIndex(key)];
        TbbMetaTable::const_accessor accessor;
        bthread::RWLockRdGuard lock(shard.mutex);
        ASSERT_TRUE(shard.table.find(accessor, key));
    }
}

TEST_F(OCMetadataManagerTopologyTest, CreateMultiMetaNestedRedirectLeavesSubRequestUnexecuted)
{
    ut::TestRoutingAlgorithm algorithm;
    const std::string keptKey = "scale_in_nested_kept_key";
    const std::string redirectedKey = "scale_in_nested_redirected_key";
    algorithm.SetHandoffOwner(keptKey, { std::string(16, 'p'), TARGET_ADDRESS },
                              cluster::MemberState::LEAVING, { std::string(16, 'l'), LOCAL_ADDRESS });
    algorithm.SetHandoffOwner(redirectedKey, { std::string(16, 'p'), TARGET_ADDRESS },
                              cluster::MemberState::LEAVING, { std::string(16, 'q'), SURVIVOR_ADDRESS });
    cluster::TopologySnapshotState snapshots;
    cluster::SnapshotUpdateOutcome outcome;
    DS_ASSERT_OK(snapshots.Publish(MakeScaleInHandoffSnapshot(), outcome));
    cluster::PlacementFacade placement(snapshots, algorithm, LOCAL_ADDRESS);
    cluster::MembershipEndpointView membership(snapshots);
    localExiting_.store(false);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, &placement, &membership,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    WireExecutableManager(manager);
    CreateMultiMetaReqPb request;
    request.set_address(LOCAL_ADDRESS);
    request.set_redirect(true);
    request.add_metas()->set_object_key(keptKey);
    request.add_metas()->set_object_key(redirectedKey);
    CreateMultiMetaRspPb response;

    DS_ASSERT_OK(manager.CreateMultiMeta(request, response));

    // Real master contract: any redirect info aborts the whole sub-request. The kept key is NOT executed
    // either and no phantom success is reported for it.
    EXPECT_FALSE(response.meta_is_moving());
    ASSERT_EQ(response.info_size(), 1);
    EXPECT_EQ(response.info(0).redirect_meta_address(), SURVIVOR_ADDRESS);
    ASSERT_EQ(response.info(0).change_meta_ids_size(), 1);
    EXPECT_EQ(response.info(0).change_meta_ids(0), redirectedKey);
    EXPECT_EQ(response.version(), 0U);
    for (const auto &key : { keptKey, redirectedKey }) {
        auto &shard = manager.metaShards_[manager.GetShardIndex(key)];
        TbbMetaTable::const_accessor accessor;
        bthread::RWLockRdGuard lock(shard.mutex);
        EXPECT_FALSE(shard.table.find(accessor, key));
    }
}

TEST_F(OCMetadataManagerTopologyTest, ObjectRedirectProgressivelyHandlesScaleOutKeys)
{
    cluster::TopologyState topology;
    topology.version = 2;
    topology.clusterHasInit = true;
    topology.activeBatch = cluster::ActiveBatch{ cluster::TopologyChangeType::SCALE_OUT, 2 };
    topology.members = {
        cluster::Member{ { std::string(16, 'a'), LOCAL_ADDRESS }, cluster::MemberState::ACTIVE, { 0 } },
        cluster::Member{ { std::string(16, 'b'), TARGET_ADDRESS }, cluster::MemberState::JOINING,
                         { std::numeric_limits<uint32_t>::max() } },
    };
    std::shared_ptr<const cluster::TopologySnapshot> snapshot;
    DS_ASSERT_OK(cluster::TopologySnapshot::Create(topology, 2, std::string(64, 'a'), snapshot));
    cluster::TopologySnapshotState snapshots;
    cluster::SnapshotUpdateOutcome outcome;
    DS_ASSERT_OK(snapshots.Publish(snapshot, outcome));
    cluster::HashAlgorithm algorithm;
    cluster::PlacementFacade placement(snapshots, algorithm, LOCAL_ADDRESS);
    OCMetadataManagerForTopologyTest manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS,
                                             &placement, nullptr, LOCAL_ADDRESS, &localExiting_,
                                             "workerId");
    const std::string existingKey = "scale_out_existing_local";
    const std::string movingKey = "scale_out_moving_wait";
    const std::string absentKey = "scale_out_absent_redirect";
    InsertPrimaryWithCopy(manager, existingKey);
    InsertPrimaryWithCopy(manager, movingKey);
    manager.MarkMigrating(movingKey);
    std::vector<std::string> objectKeys{ existingKey, movingKey, absentKey };
    CreateMultiMetaRspPb response;

    DS_ASSERT_OK(manager.FillObjectRedirectResponses(response, objectKeys, true));

    EXPECT_TRUE(response.meta_is_moving());
    EXPECT_TRUE(response.info().empty());
    EXPECT_EQ(objectKeys.size(), 3U);

    manager.CleanMigratingItems({ movingKey });
    response.Clear();
    DS_ASSERT_OK(manager.FillObjectRedirectResponses(response, objectKeys, true));

    EXPECT_FALSE(response.meta_is_moving());
    ASSERT_EQ(response.info_size(), 1);
    EXPECT_EQ(response.info(0).redirect_meta_address(), TARGET_ADDRESS);
    EXPECT_EQ(response.info(0).topology_version(), 2U);
    ASSERT_EQ(response.info(0).change_meta_ids_size(), 1);
    EXPECT_EQ(response.info(0).change_meta_ids(0), absentKey);
    ASSERT_EQ(objectKeys.size(), 2U);
    EXPECT_EQ(objectKeys[0], existingKey);
    EXPECT_EQ(objectKeys[1], movingKey);
}

TEST_F(OCMetadataManagerTopologyTest, BatchExistsPreservesIndicesAcrossScaleOutRedirectAndMoving)
{
    constexpr uint64_t topologyVersion = 2;
    cluster::TopologyState topology;
    topology.version = topologyVersion;
    topology.clusterHasInit = true;
    topology.activeBatch = cluster::ActiveBatch{ cluster::TopologyChangeType::SCALE_OUT, topologyVersion };
    topology.members = {
        cluster::Member{ { std::string(MEMBER_ID_SIZE, 'a'), LOCAL_ADDRESS }, cluster::MemberState::ACTIVE, { 0 } },
        cluster::Member{ { std::string(MEMBER_ID_SIZE, 'b'), TARGET_ADDRESS }, cluster::MemberState::JOINING,
                         { std::numeric_limits<uint32_t>::max() } },
    };
    std::shared_ptr<const cluster::TopologySnapshot> snapshot;
    DS_ASSERT_OK(cluster::TopologySnapshot::Create(topology, topologyVersion, std::string(SHA256_HEX_SIZE, 'a'), snapshot));
    cluster::TopologySnapshotState snapshots;
    cluster::SnapshotUpdateOutcome outcome;
    DS_ASSERT_OK(snapshots.Publish(snapshot, outcome));
    cluster::HashAlgorithm algorithm;
    cluster::PlacementFacade placement(snapshots, algorithm, LOCAL_ADDRESS);
    OCMetadataManagerForTopologyTest manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS,
                                             &placement, nullptr, LOCAL_ADDRESS, &localExiting_,
                                             "workerId");
    const std::string localKey = "exists-local-pending";
    const std::string redirectKey = "exists-redirect";
    InsertPrimaryWithCopy(manager, localKey);
    {
        TbbMetaTable::accessor accessor;
        ASSERT_TRUE(manager.metaShards_[manager.GetShardIndex(localKey)].table.find(accessor, localKey));
        accessor->second.multiSetState = PENDING;
    }
    BatchExistsReqPb request;
    request.set_source_worker(LOCAL_ADDRESS);
    request.set_redirect(true);
    request.add_object_keys(redirectKey);
    request.add_object_keys(localKey);
    request.add_object_keys(localKey);
    BatchExistsRspPb response;
    DS_ASSERT_OK(manager.BatchExists(request, response));
    EXPECT_THAT(response.not_exist_indices(), testing::ElementsAre(1, 2));
    ASSERT_EQ(response.info_size(), 1);
    EXPECT_THAT(response.info(0).change_meta_ids(), testing::ElementsAre(redirectKey));
    EXPECT_EQ(response.info(0).redirect_meta_address(), TARGET_ADDRESS);

    manager.MarkMigrating(localKey);
    response.Clear();
    DS_ASSERT_OK(manager.BatchExists(request, response));
    EXPECT_TRUE(response.meta_is_moving());
    EXPECT_TRUE(response.not_exist_indices().empty());
    EXPECT_TRUE(response.info().empty());
}

TEST_F(OCMetadataManagerTopologyTest, QueryMetaRetriesWholeBatchWhenOneScaleOutKeyIsMoving)
{
    cluster::TopologyState topology;
    topology.version = 2;
    topology.clusterHasInit = true;
    topology.activeBatch = cluster::ActiveBatch{ cluster::TopologyChangeType::SCALE_OUT, 2 };
    topology.members = {
        cluster::Member{ { std::string(16, 'a'), LOCAL_ADDRESS }, cluster::MemberState::ACTIVE, { 0 } },
        cluster::Member{ { std::string(16, 'b'), TARGET_ADDRESS }, cluster::MemberState::JOINING,
                         { std::numeric_limits<uint32_t>::max() } },
    };
    std::shared_ptr<const cluster::TopologySnapshot> snapshot;
    DS_ASSERT_OK(cluster::TopologySnapshot::Create(topology, 2, std::string(64, 'a'), snapshot));
    cluster::TopologySnapshotState snapshots;
    cluster::SnapshotUpdateOutcome outcome;
    DS_ASSERT_OK(snapshots.Publish(snapshot, outcome));
    cluster::HashAlgorithm algorithm;
    cluster::PlacementFacade placement(snapshots, algorithm, LOCAL_ADDRESS);
    OCMetadataManagerForTopologyTest manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS,
                                             &placement, nullptr, LOCAL_ADDRESS, &localExiting_,
                                             "workerId");
    const std::string localKey = "scale_out_query_local";
    const std::string movingKey = "scale_out_query_moving";
    InsertPrimaryWithCopy(manager, localKey);
    InsertPrimaryWithCopy(manager, movingKey);
    manager.MarkMigrating(movingKey);
    QueryMetaReqPb request;
    request.set_address(LOCAL_ADDRESS);
    request.set_redirect(true);
    request.add_ids(localKey);
    request.add_ids(movingKey);
    QueryMetaRspPb response;
    std::vector<RpcMessage> payloads;

    DS_ASSERT_OK(manager.QueryMeta(request, response, payloads));

    EXPECT_TRUE(response.meta_is_moving());
    EXPECT_EQ(response.query_metas_size(), 0);
    EXPECT_EQ(response.info_size(), 0);
    EXPECT_EQ(response.not_exist_ids_size(), 0);
    EXPECT_TRUE(payloads.empty());
}

TEST_F(OCMetadataManagerTopologyTest, RecoveryPushReportsPerKeyFailureOnlyWhenRequested)
{
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    manager.globalRefTable_ = std::make_unique<object_cache::ObjectGlobalRefTable<ImmutableString>>();
    master::PushMetaToMasterReqPb request;
    request.set_address(SURVIVOR_ADDRESS);
    request.add_metas()->set_object_key("rejected");
    request.add_metas()->set_object_key("recovered");
    BINEXPECT_CALL(&OCMetadataManager::RecoveryMetaFromWorker, (testing::_, testing::_))
        .Times(4)
        .WillRepeatedly(testing::Invoke([](const std::string &, const ObjectMetaPb &meta) {
            return meta.object_key() == "rejected" ? Status(K_KVSTORE_ERROR, "injected persistence failure")
                                                   : Status::OK();
        }));

    request.set_report_recovery_errors(true);
    master::PushMetaToMasterRspPb strictResponse;
    DS_ASSERT_OK(manager.ProcessWorkerPushMeta(request, strictResponse));
    EXPECT_TRUE(strictResponse.recovery_errors_reported());
    EXPECT_THAT(strictResponse.failed_object_keys(), testing::ElementsAre("rejected"));

    request.set_report_recovery_errors(false);
    master::PushMetaToMasterRspPb legacyResponse;
    DS_ASSERT_OK(manager.ProcessWorkerPushMeta(request, legacyResponse));
    EXPECT_FALSE(legacyResponse.recovery_errors_reported());
    EXPECT_TRUE(legacyResponse.failed_object_keys().empty());
}

TEST_F(OCMetadataManagerTopologyTest, AsyncDeleteAllCopyMetaDoesNotQueueRedirectedKeys)
{
    cluster::TopologyState topology;
    topology.version = 2;
    topology.clusterHasInit = true;
    topology.activeBatch = cluster::ActiveBatch{ cluster::TopologyChangeType::SCALE_IN, 2 };
    topology.members = {
        cluster::Member{ { std::string(16, 'a'), LOCAL_ADDRESS }, cluster::MemberState::LEAVING,
                         { std::numeric_limits<uint32_t>::max() } },
        cluster::Member{ { std::string(16, 'b'), TARGET_ADDRESS }, cluster::MemberState::ACTIVE, { 0 } },
    };
    std::shared_ptr<const cluster::TopologySnapshot> snapshot;
    DS_ASSERT_OK(cluster::TopologySnapshot::Create(topology, 2, std::string(64, 'a'), snapshot));
    cluster::TopologySnapshotState snapshots;
    cluster::SnapshotUpdateOutcome outcome;
    DS_ASSERT_OK(snapshots.Publish(snapshot, outcome));
    cluster::HashAlgorithm algorithm;
    cluster::PlacementFacade placement(snapshots, algorithm, LOCAL_ADDRESS);
    OCMetadataManagerForTopologyTest manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS,
                                             &placement, nullptr, LOCAL_ADDRESS, &localExiting_,
                                             "workerId");
    manager.expiredObjectManager_ = std::make_unique<ExpiredObjectManager>(LOCAL_ADDRESS, &manager);
    const std::string objectKey = "async_delete_redirected_key";
    DeleteAllCopyMetaReqPb request;
    request.set_address(LOCAL_ADDRESS);
    request.set_redirect(true);
    request.set_async_delete(true);
    auto *objectVersion = request.add_ids_with_version();
    objectVersion->set_id(objectKey);
    objectVersion->set_version(1);
    DeleteAllCopyMetaRspPb response;

    DS_ASSERT_OK(manager.DeleteAllCopyMeta(request, response));

    ASSERT_EQ(response.info_size(), 1);
    EXPECT_EQ(response.info(0).redirect_meta_address(), TARGET_ADDRESS);
    EXPECT_EQ(response.info(0).topology_version(), 2U);
    ASSERT_EQ(response.info(0).change_meta_ids_size(), 1);
    EXPECT_EQ(response.info(0).change_meta_ids(0), objectKey);
    EXPECT_EQ(response.failed_object_keys_size(), 0);
    EXPECT_EQ(manager.expiredObjectManager_->GetExpiredObject().count(objectKey), 0U);
}

TEST_F(OCMetadataManagerTopologyTest, DeleteAllCopyMetaWithServerApiWritesMovingResponse)
{
    cluster::TopologyState topology;
    topology.version = 2;
    topology.clusterHasInit = true;
    topology.activeBatch = cluster::ActiveBatch{ cluster::TopologyChangeType::SCALE_OUT, 2 };
    topology.members = {
        cluster::Member{ { std::string(16, 'a'), LOCAL_ADDRESS }, cluster::MemberState::ACTIVE, { 0 } },
        cluster::Member{ { std::string(16, 'b'), TARGET_ADDRESS }, cluster::MemberState::JOINING,
                         { std::numeric_limits<uint32_t>::max() } },
    };
    std::shared_ptr<const cluster::TopologySnapshot> snapshot;
    DS_ASSERT_OK(cluster::TopologySnapshot::Create(topology, 2, std::string(64, 'a'), snapshot));
    cluster::TopologySnapshotState snapshots;
    cluster::SnapshotUpdateOutcome outcome;
    DS_ASSERT_OK(snapshots.Publish(snapshot, outcome));
    cluster::HashAlgorithm algorithm;
    cluster::PlacementFacade placement(snapshots, algorithm, LOCAL_ADDRESS);
    OCMetadataManagerForTopologyTest manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS,
                                             &placement, nullptr, LOCAL_ADDRESS, &localExiting_,
                                             "workerId");
    manager.expiredObjectManager_ = std::make_unique<ExpiredObjectManager>(LOCAL_ADDRESS, &manager);
    const std::string localKey = "scale_out_delete_local";
    const std::string movingKey = "scale_out_delete_moving";
    InsertPrimaryWithCopy(manager, localKey);
    InsertPrimaryWithCopy(manager, movingKey);
    manager.MarkMigrating(movingKey);
    DeleteAllCopyMetaReqPb request;
    request.set_address(LOCAL_ADDRESS);
    request.set_redirect(true);
    request.set_async_delete(true);
    request.add_object_keys(localKey);
    request.add_object_keys(movingKey);
    std::promise<std::pair<DeleteAllCopyMetaRspPb, Status>> responsePromise;
    auto responseFuture = responsePromise.get_future();
    DeleteAllCopyMetaReqPb serverRequest = request;
    auto serverApi = std::make_shared<LocalServerUnaryWriterReader<DeleteAllCopyMetaRspPb, DeleteAllCopyMetaReqPb>>(
        serverRequest, std::move(responsePromise));

    DS_ASSERT_OK(manager.DeleteAllCopyMetaWithServerApi(request, serverApi));

    ASSERT_EQ(responseFuture.wait_for(std::chrono::seconds(0)), std::future_status::ready);
    auto [response, status] = responseFuture.get();
    DS_ASSERT_OK(status);
    EXPECT_TRUE(response.meta_is_moving());
    EXPECT_TRUE(response.info().empty());
    EXPECT_TRUE(manager.expiredObjectManager_->GetExpiredObject().empty());
    EXPECT_TRUE(manager.MetaIsFound(localKey));
    EXPECT_TRUE(manager.MetaIsFound(movingKey));
}

TEST_F(OCMetadataManagerTopologyTest, RollbackMultiMetaRetriesWholeBatchWhenOneScaleOutKeyIsMoving)
{
    cluster::TopologyState topology;
    topology.version = 2;
    topology.clusterHasInit = true;
    topology.activeBatch = cluster::ActiveBatch{ cluster::TopologyChangeType::SCALE_OUT, 2 };
    topology.members = {
        cluster::Member{ { std::string(16, 'a'), LOCAL_ADDRESS }, cluster::MemberState::ACTIVE, { 0 } },
        cluster::Member{ { std::string(16, 'b'), TARGET_ADDRESS }, cluster::MemberState::JOINING,
                         { std::numeric_limits<uint32_t>::max() } },
    };
    std::shared_ptr<const cluster::TopologySnapshot> snapshot;
    DS_ASSERT_OK(cluster::TopologySnapshot::Create(topology, 2, std::string(64, 'a'), snapshot));
    cluster::TopologySnapshotState snapshots;
    cluster::SnapshotUpdateOutcome outcome;
    DS_ASSERT_OK(snapshots.Publish(snapshot, outcome));
    cluster::HashAlgorithm algorithm;
    cluster::PlacementFacade placement(snapshots, algorithm, LOCAL_ADDRESS);
    OCMetadataManagerForTopologyTest manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS,
                                             &placement, nullptr, LOCAL_ADDRESS, &localExiting_,
                                             "workerId");
    const std::string localKey = "scale_out_rollback_local";
    const std::string movingKey = "scale_out_rollback_moving";
    InsertPrimaryWithCopy(manager, localKey);
    InsertPrimaryWithCopy(manager, movingKey);
    manager.MarkMigrating(movingKey);
    RollbackMultiMetaReqPb request;
    request.set_address(LOCAL_ADDRESS);
    request.set_redirect(true);
    request.add_object_keys(localKey);
    request.add_object_keys(movingKey);
    RollbackMultiMetaRspPb response;

    DS_ASSERT_OK(manager.RollbackMultiMeta(request, response));

    EXPECT_TRUE(response.meta_is_moving());
    EXPECT_TRUE(response.info().empty());
    EXPECT_TRUE(manager.MetaIsFound(localKey));
    EXPECT_TRUE(manager.MetaIsFound(movingKey));
}

TEST_F(OCMetadataManagerTopologyTest, DeleteAllCopyMetaDoesNotDeleteMetadataThatReappeared)
{
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    const std::string objectKey = "delete_no_meta_reappeared";
    DeleteObjectMediator mediator(LOCAL_ADDRESS, { { objectKey, true } });
    mediator.AddHashObjsWithoutMeta(objectKey);
    InsertPrimaryWithCopy(manager, objectKey);
    std::unordered_map<std::string, DeleteStruct> deleteObjects{ { objectKey, DeleteStruct{} } };
    std::unordered_set<std::string> failedObjects;

    Status rc = manager.ClearMetaInfo(deleteObjects, false, failedObjects, mediator);

    EXPECT_EQ(rc.GetCode(), K_TRY_AGAIN);
    EXPECT_EQ(failedObjects.count(objectKey), size_t(1));
    TbbMetaTable::const_accessor accessor;
    auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
    bthread::RWLockRdGuard lock(shard.mutex);
    EXPECT_TRUE(shard.table.find(accessor, objectKey));
}

TEST_F(OCMetadataManagerTopologyTest, DeleteAllCopyMetaDoesNotDeleteObjectAlreadyClassifiedFailed)
{
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    const std::string objectKey = "delete_preclassified_failed";
    InsertPrimaryWithCopy(manager, objectKey);
    auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
    {
        TbbMetaTable::accessor accessor;
        bthread::RWLockWrGuard lock(shard.mutex);
        ASSERT_TRUE(shard.table.find(accessor, objectKey));
        accessor->second.multiSetState = PENDING;
    }
    DeleteObjectMediator mediator(LOCAL_ADDRESS, { { objectKey, true } });
    std::unordered_map<std::string, DeleteStruct> deleteObjects{ { objectKey, DeleteStruct{} } };
    EXPECT_EQ(manager.GetMetaInfoAndSetDeleting(objectKey, deleteObjects.at(objectKey), mediator).GetCode(),
              K_NOT_FOUND);
    EXPECT_EQ(mediator.GetFailedObjs().count(objectKey), size_t(1));
    {
        TbbMetaTable::accessor accessor;
        bthread::RWLockWrGuard lock(shard.mutex);
        ASSERT_TRUE(shard.table.find(accessor, objectKey));
        accessor->second.multiSetState = IDLE;
    }
    std::unordered_set<std::string> failedObjects;

    Status rc = manager.ClearMetaInfo(deleteObjects, false, failedObjects, mediator);

    EXPECT_EQ(rc.GetCode(), K_TRY_AGAIN);
    EXPECT_EQ(failedObjects.count(objectKey), size_t(1));
    TbbMetaTable::const_accessor accessor;
    bthread::RWLockRdGuard lock(shard.mutex);
    EXPECT_TRUE(shard.table.find(accessor, objectKey));
}

TEST_F(OCMetadataManagerTopologyTest, AsyncDeleteAllCopyMetaQueuesRequestVersion)
{
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    manager.expiredObjectManager_ = std::make_unique<ExpiredObjectManager>(LOCAL_ADDRESS, &manager);
    const std::string objectKey = "async_delete_request_version";
    DeleteAllCopyMetaReqPb request;
    request.set_address(LOCAL_ADDRESS);
    request.set_async_delete(true);
    auto *objectVersion = request.add_ids_with_version();
    objectVersion->set_id(objectKey);
    objectVersion->set_version(1);
    DeleteAllCopyMetaRspPb response;

    DS_ASSERT_OK(manager.DeleteAllCopyMeta(request, response));

    EXPECT_EQ(response.failed_object_keys_size(), 0);
    auto expiredObjects = manager.expiredObjectManager_->GetExpiredObject();
    ASSERT_TRUE(expiredObjects.count(objectKey) > 0);
    EXPECT_EQ(expiredObjects.at(objectKey), uint64_t(1));
}

TEST_F(OCMetadataManagerTopologyTest, FullClusterShutdownDiscardsTtlDelete)
{
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    const std::string objectKey = "full_shutdown_ttl";
    InsertPrimaryWithCopy(manager, objectKey);
    manager.expiredObjectManager_ = std::make_unique<ExpiredObjectManager>(LOCAL_ADDRESS, &manager);
    auto &expiredManager = *manager.expiredObjectManager_;
    DS_ASSERT_OK(expiredManager.InsertObject(objectKey, 1, 1));
    auto expiredObjects = expiredManager.GetExpiredObject();
    ASSERT_EQ(expiredObjects.count(objectKey), 1U);
    expiredManager.Init();

    manager.PrepareForFullClusterShutdown();
    EXPECT_TRUE(expiredManager.interruptFlag_.load());
    manager.Shutdown();

    EXPECT_FALSE(manager.ShouldContinueTtlDelete(objectKey, 1));
    DS_ASSERT_OK(expiredManager.AsyncDelete(std::move(expiredObjects)));
    EXPECT_FALSE(expiredManager.CheckObjectInAsyncDeleteWithLock(objectKey));
}

TEST_F(OCMetadataManagerTopologyTest, OrdinaryTtlWithoutMetadataDoesNotCreateL2Delete)
{
    localExiting_.store(false);
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    manager.globalCacheDeleteManager_ =
        std::make_unique<OCGlobalCacheDeleteManager>(manager.objectStore_, nullptr);
    const std::string objectKey = "ordinary_ttl_without_metadata";
    DeleteObjectMediator mediator(LOCAL_ADDRESS, { { objectKey, true } });
    std::unordered_map<std::string, DeleteStruct> deleteObjects{ { objectKey, DeleteStruct{} } };
    std::unordered_set<std::string> failedObjects;
    const auto deletingCount = manager.globalCacheDeleteManager_->GetDeletingObjectCount();

    EXPECT_TRUE(manager.ShouldContinueTtlDelete(objectKey, 1));
    DS_ASSERT_OK(manager.ClearMetaInfo(deleteObjects, true, failedObjects, mediator));

    EXPECT_EQ(manager.globalCacheDeleteManager_->GetDeletingObjectCount(), deletingCount);
}

TEST_F(OCMetadataManagerTopologyTest, FullClusterShutdownDrainsQueuedTtlDeletesAsNoOps)
{
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    manager.asyncPool_ = std::make_unique<ThreadPool>(1, 1, "TtlShutdownTest");
    ExpiredObjectManager expiredManager(LOCAL_ADDRESS, &manager);
    for (size_t i = 0; i < 3; ++i) {
        auto objectKey = "queued_ttl_" + std::to_string(i);
        InsertPrimaryWithCopy(manager, objectKey);
        auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
        TbbMetaTable::accessor accessor;
        bthread::RWLockWrGuard lock(shard.mutex);
        ASSERT_TRUE(shard.table.find(accessor, objectKey));
        accessor->second.multiSetState = PENDING;
        DS_ASSERT_OK(expiredManager.InsertObject(objectKey, 1, 1));
    }
    auto expiredObjects = expiredManager.GetExpiredObject();
    ASSERT_EQ(expiredObjects.size(), 3U);

    std::promise<void> blockerStarted;
    auto blockerStartedFuture = blockerStarted.get_future();
    std::promise<void> releaseBlocker;
    auto releaseBlockerFuture = releaseBlocker.get_future().share();
    manager.ExecuteAsyncTask([&blockerStarted, releaseBlockerFuture] {
        blockerStarted.set_value();
        releaseBlockerFuture.wait();
    });
    blockerStartedFuture.wait();
    for (const auto &[objectKey, expireTime] : expiredObjects) {
        manager.ExecuteAsyncTask([&expiredManager, objectKey, expireTime] {
            (void)expiredManager.AsyncDelete({ { objectKey, expireTime } });
        });
    }

    std::thread unblocker([&manager, &releaseBlocker] {
        while (!manager.discardTtlTasks_.load()) {
            std::this_thread::yield();
        }
        releaseBlocker.set_value();
    });
    manager.PrepareForFullClusterShutdown();
    manager.Shutdown();
    unblocker.join();

    for (const auto &[objectKey, expireTime] : expiredObjects) {
        (void)expireTime;
        EXPECT_FALSE(expiredManager.CheckObjectInAsyncDeleteWithLock(objectKey));
        uint32_t remainTimeSecond = 0;
        EXPECT_EQ(expiredManager.GetObjectRemainTimeAndRemove(objectKey, remainTimeSecond).GetCode(), K_INVALID);
    }
}

TEST_F(OCMetadataManagerTopologyTest, PartialShutdownOnlyKeepsLocallyOwnedTtlDelete)
{
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    const std::string localObjectKey = "local_ttl";
    const std::string migratedObjectKey = "migrated_ttl";
    const uint64_t objectVersion = 10;
    const uint64_t expireTime = 20;
    InsertPrimaryWithCopy(manager, localObjectKey);
    auto &shard = manager.metaShards_[manager.GetShardIndex(localObjectKey)];
    {
        TbbMetaTable::accessor accessor;
        bthread::RWLockWrGuard lock(shard.mutex);
        ASSERT_TRUE(shard.table.find(accessor, localObjectKey));
        accessor->second.meta.set_version(objectVersion);
    }

    EXPECT_TRUE(manager.ShouldContinueTtlDelete(localObjectKey, expireTime));
    {
        TbbMetaTable::accessor accessor;
        bthread::RWLockWrGuard lock(shard.mutex);
        ASSERT_TRUE(shard.table.find(accessor, localObjectKey));
        accessor->second.meta.set_version(expireTime + 1);
    }
    EXPECT_FALSE(manager.ShouldContinueTtlDelete(localObjectKey, expireTime));
    EXPECT_FALSE(manager.ShouldContinueTtlDelete(migratedObjectKey, expireTime));

    ExpiredObjectManager expiredManager(LOCAL_ADDRESS, &manager);
    DS_ASSERT_OK(expiredManager.InsertObject(migratedObjectKey, 1, 1));
    auto expiredObjects = expiredManager.GetExpiredObject();
    ASSERT_EQ(expiredObjects.count(migratedObjectKey), 1U);
    DS_ASSERT_OK(expiredManager.AsyncDelete(std::move(expiredObjects)));
    EXPECT_FALSE(expiredManager.CheckObjectInAsyncDeleteWithLock(migratedObjectKey));
}

TEST_F(OCMetadataManagerTopologyTest, PartialShutdownRequeuesLocallyOwnedFailedTtlDelete)
{
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    const std::string objectKey = "local_failed_ttl";
    InsertPrimaryWithCopy(manager, objectKey);
    auto &shard = manager.metaShards_[manager.GetShardIndex(objectKey)];
    {
        TbbMetaTable::accessor accessor;
        bthread::RWLockWrGuard lock(shard.mutex);
        ASSERT_TRUE(shard.table.find(accessor, objectKey));
        accessor->second.multiSetState = PENDING;
    }

    ExpiredObjectManager expiredManager(LOCAL_ADDRESS, &manager);
    BINEXPECT_CALL(&OCMetadataManager::FindNeedDeleteIds, (testing::_, testing::_))
        .WillRepeatedly(testing::Invoke([&objectKey](DeleteObjectMediator &mediator, DeleteAllCopyMetaRspPb *) {
            mediator.AddFailedDelId(objectKey);
            mediator.SetStatus(Status(K_RUNTIME_ERROR, "injected delete failure"));
        }));
    DS_ASSERT_OK(expiredManager.InsertObject(objectKey, 1, 1));
    auto expiredObjects = expiredManager.GetExpiredObject();
    ASSERT_EQ(expiredObjects.count(objectKey), 1U);
    const uint64_t expireTime = expiredObjects.at(objectKey);
    DS_ASSERT_OK(expiredManager.AsyncDelete(std::move(expiredObjects)));

    auto &retryShard = expiredManager.shards_[expiredManager.GetShardIndex(objectKey)];
    {
        std::lock_guard<bthread::Mutex> lock(retryShard.mutex);
        auto failedIt = retryShard.failedObjects.find(objectKey);
        ASSERT_NE(failedIt, retryShard.failedObjects.end());
        EXPECT_EQ(failedIt->second.expireTime, expireTime);
        auto timedIt = retryShard.obj2Timed.find(objectKey);
        ASSERT_NE(timedIt, retryShard.obj2Timed.end());
        (void)retryShard.timedObj.erase(timedIt->second);
        timedIt->second = retryShard.timedObj.emplace(0, objectKey);
    }
    {
        TbbMetaTable::accessor accessor;
        bthread::RWLockWrGuard lock(shard.mutex);
        ASSERT_TRUE(shard.table.find(accessor, objectKey));
        accessor->second.meta.set_version(expireTime + 1);
    }

    auto retryObjects = expiredManager.GetExpiredObject();
    ASSERT_EQ(retryObjects.at(objectKey), expireTime);
    DS_ASSERT_OK(expiredManager.AsyncDelete(std::move(retryObjects)));
    EXPECT_FALSE(expiredManager.CheckObjectInAsyncDeleteWithLock(objectKey));
    {
        std::lock_guard<bthread::Mutex> lock(retryShard.mutex);
        EXPECT_EQ(retryShard.failedObjects.count(objectKey), 0U);
    }
}

TEST_F(OCMetadataManagerTopologyTest, SuccessfulTtlRetryClearsFailedState)
{
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    const std::string objectKey = "successful_retry_ttl";
    InsertPrimaryWithCopy(manager, objectKey);
    auto &metaShard = manager.metaShards_[manager.GetShardIndex(objectKey)];
    {
        TbbMetaTable::accessor accessor;
        bthread::RWLockWrGuard lock(metaShard.mutex);
        ASSERT_TRUE(metaShard.table.find(accessor, objectKey));
        accessor->second.multiSetState = PENDING;
    }

    size_t deleteAttempts = 0;
    BINEXPECT_CALL(&OCMetadataManager::FindNeedDeleteIds, (testing::_, testing::_))
        .WillRepeatedly(testing::Invoke([&objectKey, &deleteAttempts](DeleteObjectMediator &mediator,
                                                                DeleteAllCopyMetaRspPb *) {
            if (deleteAttempts++ == 0) {
                mediator.AddFailedDelId(objectKey);
                mediator.SetStatus(Status(K_RUNTIME_ERROR, "injected delete failure"));
            }
        }));
    BINEXPECT_CALL(&OCMetadataManager::NotifyDeleteAndClearMeta, (testing::_, testing::_))
        .WillRepeatedly(testing::Invoke([](DeleteObjectMediator &, bool) {}));

    ExpiredObjectManager expiredManager(LOCAL_ADDRESS, &manager);
    DS_ASSERT_OK(expiredManager.InsertObject(objectKey, 1, 1));
    auto expiredObjects = expiredManager.GetExpiredObject();
    ASSERT_EQ(expiredObjects.count(objectKey), 1U);
    const uint64_t expireTime = expiredObjects.at(objectKey);
    DS_ASSERT_OK(expiredManager.AsyncDelete(std::move(expiredObjects)));

    auto &retryShard = expiredManager.shards_[expiredManager.GetShardIndex(objectKey)];
    {
        std::lock_guard<bthread::Mutex> lock(retryShard.mutex);
        ASSERT_EQ(retryShard.failedObjects.count(objectKey), 1U);
        auto timedIt = retryShard.obj2Timed.find(objectKey);
        ASSERT_NE(timedIt, retryShard.obj2Timed.end());
        (void)retryShard.timedObj.erase(timedIt->second);
        timedIt->second = retryShard.timedObj.emplace(0, objectKey);
    }

    auto retryObjects = expiredManager.GetExpiredObject();
    ASSERT_EQ(retryObjects.at(objectKey), expireTime);
    DS_ASSERT_OK(expiredManager.AsyncDelete(std::move(retryObjects)));
    EXPECT_FALSE(expiredManager.CheckObjectInAsyncDeleteWithLock(objectKey));
    {
        std::lock_guard<bthread::Mutex> lock(retryShard.mutex);
        EXPECT_EQ(retryShard.failedObjects.count(objectKey), 0U);
    }
}

TEST_F(OCMetadataManagerTopologyTest, AsyncDeleteByExpiredTreatsBeingDeletedAsSuccess)
{
    OCMetadataManager manager(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                              LOCAL_ADDRESS, &localExiting_, "workerId");
    DS_ASSERT_OK(manager.objectStore_->Init());
    manager.expiredObjectManager_ = std::make_unique<ExpiredObjectManager>(LOCAL_ADDRESS, &manager);
    DS_ASSERT_OK(inject::Set("master.ExpiredObjectManager.Run", "call()"));
    manager.expiredObjectManager_->Init();
    manager.notifyWorkerManager_ = std::make_unique<OCNotifyWorkerManager>(
        manager.objectStore_, &manager);
    DS_ASSERT_OK(manager.notifyWorkerManager_->Init());
    manager.globalCacheDeleteManager_ =
        std::make_unique<OCGlobalCacheDeleteManager>(manager.objectStore_, nullptr);

    const std::string objectKey = "test_key1";

    DS_ASSERT_OK(manager.expiredObjectManager_->InsertObject(objectKey, 0, 1));
    auto expired = manager.expiredObjectManager_->GetExpiredObject();
    ASSERT_FALSE(expired.empty());
    ASSERT_EQ(expired.begin()->first, objectKey);

    std::unordered_map<std::string, bool> reqObjKeyMap = { { objectKey, true } };
    DeleteObjectMediator mediator(LOCAL_ADDRESS, reqObjKeyMap);

    manager.AsyncDeleteByExpired(mediator);

    EXPECT_TRUE(mediator.GetSuccessDelIds().count(objectKey) > 0);
    EXPECT_TRUE(mediator.GetFailedObjs().count(objectKey) == 0);
    EXPECT_TRUE(mediator.GetStatus().IsOk());

    const std::string newKey = "test_key2";
    std::unordered_map<std::string, bool> reqMap2 = { { newKey, true } };
    DeleteObjectMediator mediator2(LOCAL_ADDRESS, reqMap2);
    manager.AsyncDeleteByExpired(mediator2);
    EXPECT_TRUE(mediator2.GetSuccessDelIds().count(newKey) > 0);
    EXPECT_TRUE(mediator2.GetStatus().IsOk());

    manager.Shutdown();
    (void)inject::Clear("master.ExpiredObjectManager.Run");
}
}  // namespace
}  // namespace datasystem::master
