/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0 (the "License");
 */

#include <atomic>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/util/cgroup_memory.h"
#include "datasystem/common/util/request_context.h"
#include "ut/common.h"
#include "../../../common/binmock/binmock.h"

#define private public
#include "datasystem/master/object_cache/master_oc_service_impl.h"
#include "datasystem/master/object_cache/oc_migrate_metadata_manager.h"
#undef private

DS_DECLARE_string(rocksdb_write_mode);
DS_DECLARE_uint64(shared_memory_size_mb);
DS_DECLARE_bool(enable_huge_tlb);
DS_DECLARE_bool(enable_thp);

namespace datasystem::master {
namespace {
constexpr char LOCAL_ADDRESS[] = "127.0.0.1:30001";
constexpr uint64_t MIB = 1024ULL * 1024;

class TestMetadataManagerHolder final : public MetadataManagerHolder {
public:
    TestMetadataManagerHolder() = default;
    ~TestMetadataManagerHolder() = default;

    using MetadataManagerHolder::ocMetadataManager_;
};

class OCMetadataCapacityTest : public ut::CommonTest {
public:
    void SetUp() override
    {
        oldWriteMode_ = FLAGS_rocksdb_write_mode;
        oldSharedMemoryMb_ = FLAGS_shared_memory_size_mb;
        oldHugeTlb_ = FLAGS_enable_huge_tlb;
        oldThp_ = FLAGS_enable_thp;
        FLAGS_enable_huge_tlb = false;
        FLAGS_enable_thp = false;
        FLAGS_rocksdb_write_mode = "sync";
        FLAGS_shared_memory_size_mb = 64;
        rocksStore_ = RocksStore::GetInstance(ut::GetTestCaseDataDir() + "/rocksdb");
        MakeManager();
        service_ = std::make_unique<MasterOCServiceImpl>(HostPort("127.0.0.1", 30001), nullptr, &holder_, nullptr,
                                                        membership_, LOCAL_ADDRESS, nullptr);
    }

    void TearDown() override
    {
        RELEASE_STUBS;
        (void)inject::Clear("OCMetadataManager.GetValidTopologyWorkers");
        service_.reset();
        holder_.ocMetadataManager_.reset();
        manager_.reset();
        rocksStore_.reset();
        FLAGS_shared_memory_size_mb = oldSharedMemoryMb_;
        FLAGS_enable_huge_tlb = oldHugeTlb_;
        FLAGS_enable_thp = oldThp_;
        FLAGS_rocksdb_write_mode = oldWriteMode_;
    }

    void MakeManager()
    {
        manager_ = std::make_shared<OCMetadataManager>(rocksStore_.get(), nullptr, LOCAL_ADDRESS, nullptr, nullptr,
                                                       LOCAL_ADDRESS, &exiting_, "capacity-test");
        DS_ASSERT_OK(manager_->objectStore_->Init());
        manager_->nestedRefManager_ = std::make_unique<OCNestedManager>(manager_->objectStore_);
        manager_->notifyWorkerManager_ =
            std::make_unique<OCNotifyWorkerManager>(manager_->objectStore_, manager_.get());
        manager_->expiredObjectManager_ = std::make_unique<ExpiredObjectManager>(LOCAL_ADDRESS, manager_.get());
        manager_->globalCacheDeleteManager_ =
            std::make_unique<OCGlobalCacheDeleteManager>(manager_->objectStore_, nullptr);
        manager_->masterDevOcManager_ = std::make_shared<MasterDevOcManager>();
        manager_->asyncPool_ = std::make_unique<ThreadPool>(1, 1, "CapacityTest");
        DS_ASSERT_OK(manager_->InitGlobalRef());
        holder_.ocMetadataManager_ = manager_;
    }

    Status InitCapacity(std::optional<uint64_t> bytes, Status result = Status::OK(), bool hugeTlbAccounted = true)
    {
        BINEXPECT_CALL(&ReadCgroupMemoryInfo, (testing::_))
            .WillOnce(testing::Invoke([bytes, result, hugeTlbAccounted](CgroupMemoryInfo &info) {
                info.limitBytes = bytes;
                info.hugeTlbAccounted = hugeTlbAccounted;
                return result;
            }));
        const Status status = manager_->InitMetadataCapacity();
        RELEASE_STUBS;
        return status;
    }

    CreateMetaReqPb MakeCreate(const std::string &key)
    {
        CreateMetaReqPb req;
        req.set_address(LOCAL_ADDRESS);
        req.set_timeout(1000);
        req.mutable_meta()->set_object_key(key);
        req.mutable_meta()->set_data_size(8);
        req.mutable_meta()->mutable_config()->set_write_mode(static_cast<uint32_t>(WriteMode::NONE_L2_CACHE_EVICT));
        req.mutable_meta()->mutable_config()->set_data_format(static_cast<uint32_t>(DataFormat::BINARY));
        return req;
    }

    Status Create(const std::string &key)
    {
        CreateMetaRspPb rsp;
        return service_->CreateMeta(MakeCreate(key), rsp);
    }

    Status Remove(const std::string &key)
    {
        RemoveMetaReqPb req;
        req.set_address(LOCAL_ADDRESS);
        req.add_ids(key);
        req.set_version(std::numeric_limits<uint64_t>::max());
        req.set_cause(RemoveMetaReqPb::EVICTION);
        RemoveMetaRspPb rsp;
        RETURN_IF_NOT_OK(service_->RemoveMeta(req, rsp));
        CHECK_FAIL_RETURN_STATUS(rsp.failed_ids().empty() && rsp.success_ids_size() == 1, K_RUNTIME_ERROR,
                                 "RemoveMeta did not acknowledge deletion");
        return Status::OK();
    }

    CreateMultiMetaReqPb MakeBatch(const std::vector<std::string> &keys)
    {
        CreateMultiMetaReqPb req;
        req.set_address(LOCAL_ADDRESS);
        req.set_timeout(1000);
        *req.mutable_config() = MakeCreate("unused").meta().config();
        for (const auto &key : keys) {
            req.add_metas()->set_object_key(key);
        }
        return req;
    }

    MigrateMetadataReqPb MakeMigration(const std::vector<std::string> &keys)
    {
        MigrateMetadataReqPb req;
        req.set_source_addr(LOCAL_ADDRESS);
        for (const auto &key : keys) {
            ObjectMetaPb meta = MakeCreate(key).meta();
            meta.set_primary_address(LOCAL_ADDRESS);
            meta.set_version(1);
            MetaForMigrationPb *entry = req.add_object_metas();
            entry->set_object_key(key);
            entry->set_meta(meta.SerializeAsString());
            entry->add_locations(LOCAL_ADDRESS);
        }
        return req;
    }

    std::string oldWriteMode_;
    uint64_t oldSharedMemoryMb_ = 0;
    bool oldHugeTlb_ = false;
    bool oldThp_ = false;
    std::atomic<bool> exiting_{ false };
    std::shared_ptr<RocksStore> rocksStore_;
    std::shared_ptr<OCMetadataManager> manager_;
    TestMetadataManagerHolder holder_;
    cluster::TopologySnapshotState snapshots_;
    cluster::MembershipEndpointView membership_{ snapshots_ };
    std::unique_ptr<MasterOCServiceImpl> service_;
};

TEST_F(OCMetadataCapacityTest, CalculatesDocumentedCapacityAndRoundsDown)
{
    FLAGS_shared_memory_size_mb = 14 * 1024;
    DS_ASSERT_OK(InitCapacity(16ULL * 1024 * MIB));
    EXPECT_EQ(manager_->metadataCapacity_, 622592U);
    DS_ASSERT_OK(InitCapacity(FLAGS_shared_memory_size_mb * MIB + 528 * MIB + 5119));
    EXPECT_EQ(manager_->metadataCapacity_, 1U);
    DS_ASSERT_OK(InitCapacity(FLAGS_shared_memory_size_mb * MIB + 528 * MIB + 5120));
    EXPECT_EQ(manager_->metadataCapacity_, 2U);
}

TEST_F(OCMetadataCapacityTest, FiniteBudgetBelowOneObjectFails)
{
    const uint64_t reserved = (FLAGS_shared_memory_size_mb + 528) * MIB;
    for (uint64_t limit : { uint64_t{ 0 }, 32 * MIB, reserved - 1, reserved, reserved + 2559 }) {
        EXPECT_EQ(InitCapacity(limit).GetCode(), K_OUT_OF_MEMORY);
    }
    DS_ASSERT_OK(InitCapacity(reserved + 2560));
    EXPECT_EQ(manager_->metadataCapacity_, 1U);
    FLAGS_shared_memory_size_mb = std::numeric_limits<uint64_t>::max() / MIB;
    EXPECT_EQ(InitCapacity(16ULL * 1024 * MIB).GetCode(), K_OUT_OF_MEMORY);
}

TEST_F(OCMetadataCapacityTest, IndependentHugeTlbUsesOrdinaryMemoryForMetadata)
{
    FLAGS_enable_huge_tlb = true;
    FLAGS_shared_memory_size_mb = 2048;
    DS_ASSERT_OK(InitCapacity(2304 * MIB, Status::OK(), false));
    EXPECT_EQ(manager_->metadataCapacity_, 1776 * MIB / 2560);
    EXPECT_EQ(InitCapacity(528 * MIB + 2559, Status::OK(), false).GetCode(), K_OUT_OF_MEMORY);
    DS_ASSERT_OK(InitCapacity(528 * MIB + 2560, Status::OK(), false));
    EXPECT_EQ(manager_->metadataCapacity_, 1U);
}

TEST_F(OCMetadataCapacityTest, AccountedHugeTlbStillReservesSharedMemory)
{
    FLAGS_enable_huge_tlb = true;
    FLAGS_shared_memory_size_mb = 2048;
    EXPECT_EQ(InitCapacity(2304 * MIB, Status::OK(), true).GetCode(), K_OUT_OF_MEMORY);
    EXPECT_EQ(InitCapacity(2560 * MIB, Status::OK(), true).GetCode(), K_OUT_OF_MEMORY);
    DS_ASSERT_OK(InitCapacity(2688 * MIB, Status::OK(), true));
    EXPECT_EQ(manager_->metadataCapacity_, 112 * MIB / 2560);
}

TEST_F(OCMetadataCapacityTest, OrdinaryAndTransparentHugePagesReserveSharedMemory)
{
    FLAGS_shared_memory_size_mb = 2048;
    for (const bool thp : { false, true }) {
        SCOPED_TRACE(thp);
        FLAGS_enable_thp = thp;
        EXPECT_EQ(InitCapacity(2304 * MIB, Status::OK(), false).GetCode(), K_OUT_OF_MEMORY);
        EXPECT_EQ(InitCapacity(2560 * MIB, Status::OK(), false).GetCode(), K_OUT_OF_MEMORY);
        DS_ASSERT_OK(InitCapacity(2688 * MIB, Status::OK(), false));
        EXPECT_EQ(manager_->metadataCapacity_, 112 * MIB / 2560);
    }
}

TEST_F(OCMetadataCapacityTest, HugeTlbUnlimitedAndReadFailureKeepAdmissionOpen)
{
    FLAGS_enable_huge_tlb = true;
    DS_ASSERT_OK(InitCapacity(std::nullopt, Status::OK(), false));
    EXPECT_EQ(manager_->metadataCapacity_, 0U);
    DS_ASSERT_OK(InitCapacity(std::nullopt, Status(K_IO_ERROR, "cannot read mount options")));
    EXPECT_EQ(manager_->metadataCapacity_, 0U);
}

TEST_F(OCMetadataCapacityTest, UnlimitedAndReadFailureKeepAdmissionOpen)
{
    DS_ASSERT_OK(InitCapacity(std::nullopt));
    EXPECT_EQ(manager_->metadataCapacity_, 0U);
    DS_ASSERT_OK(Create("unlimited"));
    DS_ASSERT_OK(InitCapacity(std::nullopt, Status(K_IO_ERROR, "cannot read limit")));
    EXPECT_EQ(manager_->metadataCapacity_, 0U);
    CreateMultiMetaRspPb batchRsp;
    DS_ASSERT_OK(service_->CreateMultiMeta(MakeBatch({ "batch1", "batch2" }), batchRsp));
    EXPECT_EQ(batchRsp.last_rc().error_code(), K_OK);
    MigrateMetadataRspPb migrationRsp;
    DS_ASSERT_OK(service_->MigrateMetadata(MakeMigration({ "migrated" }), migrationRsp));
    EXPECT_EQ(manager_->GetMetaTableSize(), 4U);
}

TEST_F(OCMetadataCapacityTest, InsufficientBudgetStopsManagerInitialization)
{
    BINEXPECT_CALL(&ReadCgroupMemoryInfo, (testing::_))
        .WillOnce(testing::Invoke([](CgroupMemoryInfo &info) {
            info.limitBytes = 0;
            return Status::OK();
        }));
    EXPECT_EQ(manager_->Init().GetCode(), K_OUT_OF_MEMORY);
}

TEST_F(OCMetadataCapacityTest, RejectsSingleAndOverwriteAtCapacityAndResumesAfterDelete)
{
    DS_ASSERT_OK(InitCapacity((FLAGS_shared_memory_size_mb + 528) * MIB + 2 * 2560));
    DS_ASSERT_OK(Create("first"));
    DS_ASSERT_OK(Create("second"));
    EXPECT_EQ(manager_->GetMetaTableSize(), 2U);
    EXPECT_EQ(Create("third").GetCode(), K_OUT_OF_MEMORY);
    EXPECT_EQ(Create("first").GetCode(), K_OUT_OF_MEMORY);
    DS_ASSERT_OK(Remove("second"));
    EXPECT_EQ(manager_->GetMetaTableSize(), 1U);
    DS_ASSERT_OK(Create("third"));
    EXPECT_EQ(manager_->GetMetaTableSize(), 2U);
}

TEST_F(OCMetadataCapacityTest, RejectsBatchExceedingRemainingCapacityAndAdmitsExactFit)
{
    DS_ASSERT_OK(InitCapacity((FLAGS_shared_memory_size_mb + 528) * MIB + 4 * 2560));
    DS_ASSERT_OK(Create("first"));
    CreateMultiMetaRspPb rsp;
    DS_ASSERT_OK(service_->CreateMultiMeta(MakeBatch({ "second", "third", "fourth", "fifth" }), rsp));
    EXPECT_EQ(rsp.last_rc().error_code(), K_OUT_OF_MEMORY);
    EXPECT_FALSE(rsp.last_rc().error_msg().empty());
    EXPECT_EQ(std::vector<std::string>(rsp.failed_object_keys().begin(), rsp.failed_object_keys().end()),
              (std::vector<std::string>{ "second", "third", "fourth", "fifth" }));
    EXPECT_EQ(manager_->GetMetaTableSize(), 1U);
    rsp.Clear();
    DS_ASSERT_OK(service_->CreateMultiMeta(MakeBatch({ "second", "third", "fourth" }), rsp));
    EXPECT_EQ(rsp.last_rc().error_code(), K_OK);
    EXPECT_EQ(manager_->GetMetaTableSize(), 4U);
    EXPECT_TRUE(rsp.failed_object_keys().empty());
    rsp.Clear();
    DS_ASSERT_OK(service_->CreateMultiMeta(MakeBatch({ "fifth", "sixth" }), rsp));
    EXPECT_EQ(rsp.last_rc().error_code(), K_OUT_OF_MEMORY);
    EXPECT_EQ(std::vector<std::string>(rsp.failed_object_keys().begin(), rsp.failed_object_keys().end()),
              (std::vector<std::string>{ "fifth", "sixth" }));
    EXPECT_EQ(manager_->GetMetaTableSize(), 4U);
}

TEST_F(OCMetadataCapacityTest, MigrationRejectsNewEntriesButAllowsReplayAndEmptyProbe)
{
    DS_ASSERT_OK(InitCapacity((FLAGS_shared_memory_size_mb + 528) * MIB + 3 * 2560));
    DS_ASSERT_OK(Create("first"));
    MigrateMetadataRspPb rsp;
    DS_ASSERT_OK(service_->MigrateMetadata(MakeMigration({ "second", "third", "fourth" }), rsp));
    EXPECT_EQ(manager_->GetMetaTableSize(), 1U);
    ASSERT_EQ(rsp.results_size(), 3);
    for (const auto result : rsp.results()) {
        EXPECT_EQ(result, MigrateMetadataRspPb::FAILED);
    }
    const MigrateMetadataReqPb request = MakeMigration({ "second", "third" });
    rsp.Clear();
    DS_ASSERT_OK(service_->MigrateMetadata(request, rsp));
    ASSERT_EQ(rsp.results_size(), 2);
    EXPECT_EQ(rsp.results(0), MigrateMetadataRspPb::SUCCESSFUL);
    EXPECT_EQ(rsp.results(1), MigrateMetadataRspPb::SUCCESSFUL);
    EXPECT_EQ(manager_->GetMetaTableSize(), 3U);
    rsp.Clear();
    DS_ASSERT_OK(service_->MigrateMetadata(request, rsp));
    ASSERT_EQ(rsp.results_size(), 2);
    EXPECT_EQ(rsp.results(0), MigrateMetadataRspPb::SUCCESSFUL);
    EXPECT_EQ(rsp.results(1), MigrateMetadataRspPb::SUCCESSFUL);
    rsp.Clear();
    DS_ASSERT_OK(service_->MigrateMetadata(MakeMigration({ "fourth", "fifth" }), rsp));
    ASSERT_EQ(rsp.results_size(), 2);
    EXPECT_EQ(rsp.results(0), MigrateMetadataRspPb::FAILED);
    EXPECT_EQ(rsp.results(1), MigrateMetadataRspPb::FAILED);
    EXPECT_EQ(manager_->GetMetaTableSize(), 3U);
    rsp.Clear();
    DS_ASSERT_OK(service_->MigrateMetadata(MigrateMetadataReqPb{}, rsp));
    EXPECT_EQ(rsp.results_size(), 0);
    EXPECT_TRUE(rsp.supports_task_only_worker_ops());
    DS_ASSERT_OK(Remove("second"));
    DS_ASSERT_OK(Remove("third"));
    rsp.Clear();
    DS_ASSERT_OK(service_->MigrateMetadata(MakeMigration({ "fourth" }), rsp));
    EXPECT_EQ(manager_->GetMetaTableSize(), 2U);
}

TEST_F(OCMetadataCapacityTest, FullMigrationAcceptsReplayAndControlWithoutPersistingNewEntries)
{
    DS_ASSERT_OK(InitCapacity((FLAGS_shared_memory_size_mb + 528) * MIB + 2560));
    MigrateMetadataRspPb rsp;
    DS_ASSERT_OK(service_->MigrateMetadata(MakeMigration({ "existing" }), rsp));
    std::vector<std::pair<std::string, std::string>> metasBefore;
    std::vector<std::pair<std::string, std::string>> locationsBefore;
    DS_ASSERT_OK(manager_->objectStore_->GetAllFromRocks(META_TABLE, metasBefore));
    DS_ASSERT_OK(manager_->objectStore_->GetAllFromRocks(LOCATION_TABLE, locationsBefore));
    MigrateMetadataReqPb req = MakeMigration({ "existing", "new" });
    MetaForMigrationPb *control = req.add_object_metas();
    control->set_object_key("control");
    control->set_only_ref(true);
    control->set_nested_ref(1);
    rsp.Clear();
    DS_ASSERT_OK(service_->MigrateMetadata(req, rsp));
    ASSERT_EQ(rsp.results_size(), 3);
    EXPECT_EQ(rsp.results(0), MigrateMetadataRspPb::SUCCESSFUL);
    EXPECT_EQ(rsp.results(1), MigrateMetadataRspPb::FAILED);
    EXPECT_EQ(rsp.results(2), MigrateMetadataRspPb::SUCCESSFUL);
    EXPECT_EQ(manager_->GetMetaTableSize(), 1U);
    EXPECT_EQ(manager_->nestedRefManager_->GetNestedKeyRef("control"), 1U);
    EXPECT_TRUE(rsp.supports_task_only_worker_ops());
    std::vector<std::pair<std::string, std::string>> metasAfter;
    std::vector<std::pair<std::string, std::string>> locationsAfter;
    DS_ASSERT_OK(manager_->objectStore_->GetAllFromRocks(META_TABLE, metasAfter));
    DS_ASSERT_OK(manager_->objectStore_->GetAllFromRocks(LOCATION_TABLE, locationsAfter));
    EXPECT_EQ(metasAfter, metasBefore);
    EXPECT_EQ(locationsAfter, locationsBefore);
}

TEST_F(OCMetadataCapacityTest, FullMigrationPreservesExistingMetadataAndRejectsDifferentVersions)
{
    DS_ASSERT_OK(InitCapacity((FLAGS_shared_memory_size_mb + 528) * MIB + 2560));
    MigrateMetadataReqPb req = MakeMigration({ "existing" });
    MigrateMetadataRspPb rsp;
    DS_ASSERT_OK(service_->MigrateMetadata(req, rsp));
    std::vector<std::pair<std::string, std::string>> before;
    DS_ASSERT_OK(manager_->objectStore_->GetAllFromRocks(META_TABLE, before));
    ASSERT_EQ(before.size(), 1U);
    ObjectMetaPb meta;
    ASSERT_TRUE(meta.ParseFromString(req.object_metas(0).meta()));
    meta.set_data_size(16);
    req.mutable_object_metas(0)->set_meta(meta.SerializeAsString());
    rsp.Clear();
    DS_ASSERT_OK(service_->MigrateMetadata(req, rsp));
    ASSERT_EQ(rsp.results_size(), 1);
    EXPECT_EQ(rsp.results(0), MigrateMetadataRspPb::SUCCESSFUL);
    std::vector<std::pair<std::string, std::string>> after;
    DS_ASSERT_OK(manager_->objectStore_->GetAllFromRocks(META_TABLE, after));
    EXPECT_EQ(after, before);
    meta.set_version(2);
    req.mutable_object_metas(0)->set_meta(meta.SerializeAsString());
    req.mutable_object_metas(0)->add_locations("127.0.0.1:30002");
    rsp.Clear();
    DS_ASSERT_OK(service_->MigrateMetadata(req, rsp));
    ASSERT_EQ(rsp.results_size(), 1);
    EXPECT_EQ(rsp.results(0), MigrateMetadataRspPb::FAILED);
    after.clear();
    DS_ASSERT_OK(manager_->objectStore_->GetAllFromRocks(META_TABLE, after));
    EXPECT_EQ(after, before);
    after.clear();
    DS_ASSERT_OK(manager_->objectStore_->GetAllFromRocks(LOCATION_TABLE, after));
    EXPECT_EQ(after.size(), 1U);
    EXPECT_EQ(manager_->GetMetaTableSize(), 1U);
}

TEST_F(OCMetadataCapacityTest, FullMigrationDoesNotRecreateDeletedMetadata)
{
    DS_ASSERT_OK(InitCapacity((FLAGS_shared_memory_size_mb + 528) * MIB + 2560));
    const MigrateMetadataReqPb req = MakeMigration({ "deleted" });
    MigrateMetadataRspPb rsp;
    DS_ASSERT_OK(service_->MigrateMetadata(req, rsp));
    DS_ASSERT_OK(Remove("deleted"));
    DS_ASSERT_OK(Create("replacement"));
    rsp.Clear();
    DS_ASSERT_OK(service_->MigrateMetadata(req, rsp));
    ASSERT_EQ(rsp.results_size(), 1);
    EXPECT_EQ(rsp.results(0), MigrateMetadataRspPb::FAILED);
    EXPECT_EQ(manager_->GetMetaTableSize(), 1U);
    std::vector<std::pair<std::string, std::string>> persisted;
    DS_ASSERT_OK(manager_->objectStore_->GetAllFromRocks(META_TABLE, persisted));
    ASSERT_EQ(persisted.size(), 1U);
    EXPECT_EQ(persisted.front().first, "replacement");
}

TEST_F(OCMetadataCapacityTest, FullMigrationReplayCanRetryAfterPersistenceFailure)
{
    DS_ASSERT_OK(InitCapacity((FLAGS_shared_memory_size_mb + 528) * MIB + 2560));
    const MigrateMetadataReqPb req = MakeMigration({ "existing" });
    MigrateMetadataRspPb rsp;
    DS_ASSERT_OK(service_->MigrateMetadata(req, rsp));
    BINEXPECT_CALL(&ObjectMetaStore::CreateOrUpdateMeta, (testing::_, testing::_))
        .WillOnce(testing::Return(Status(K_IO_ERROR, "injected metadata persistence failure")));
    rsp.Clear();
    DS_ASSERT_OK(service_->MigrateMetadata(req, rsp));
    ASSERT_EQ(rsp.results_size(), 1);
    EXPECT_EQ(rsp.results(0), MigrateMetadataRspPb::FAILED);
    EXPECT_EQ(manager_->GetMetaTableSize(), 1U);
    RELEASE_STUBS;
    rsp.Clear();
    DS_ASSERT_OK(service_->MigrateMetadata(req, rsp));
    ASSERT_EQ(rsp.results_size(), 1);
    EXPECT_EQ(rsp.results(0), MigrateMetadataRspPb::SUCCESSFUL);
    EXPECT_EQ(manager_->GetMetaTableSize(), 1U);
}

TEST_F(OCMetadataCapacityTest, RequestValidationPrecedesAdmission)
{
    DS_ASSERT_OK(InitCapacity((FLAGS_shared_memory_size_mb + 528) * MIB + 2560));
    DS_ASSERT_OK(Create("first"));
    EXPECT_EQ(Create("").GetCode(), K_INVALID);
    CreateMultiMetaReqPb batch = MakeBatch({ "third" });
    batch.clear_address();
    CreateMultiMetaRspPb batchRsp;
    EXPECT_EQ(service_->CreateMultiMeta(batch, batchRsp).GetCode(), K_INVALID);
    MigrateMetadataReqPb migration = MakeMigration({ "third" });
    migration.set_topology_version(1);
    MigrateMetadataRspPb migrationRsp;
    EXPECT_EQ(service_->MigrateMetadata(migration, migrationRsp).GetCode(), K_INVALID);
    EXPECT_EQ(manager_->GetMetaTableSize(), 1U);
}

TEST_F(OCMetadataCapacityTest, RecoveredTableControlsAdmission)
{
    DS_ASSERT_OK(Create("first"));
    DS_ASSERT_OK(Create("second"));
    manager_->Shutdown();
    holder_.ocMetadataManager_.reset();
    manager_.reset();
    MakeManager();
    DS_ASSERT_OK(InitCapacity((FLAGS_shared_memory_size_mb + 528) * MIB + 2560));
    DS_ASSERT_OK(inject::Set("OCMetadataManager.GetValidTopologyWorkers", FormatString("return(%s)", LOCAL_ADDRESS)));
    DS_ASSERT_OK(manager_->LoadMeta());
    EXPECT_EQ(manager_->GetMetaTableSize(), 2U);
    EXPECT_EQ(Create("third").GetCode(), K_OUT_OF_MEMORY);
    DS_ASSERT_OK(Remove("second"));
    EXPECT_EQ(Create("third").GetCode(), K_OUT_OF_MEMORY);
    DS_ASSERT_OK(Remove("first"));
    DS_ASSERT_OK(Create("third"));
}

TEST_F(OCMetadataCapacityTest, ReferenceOnlyMigrationPassesAboveCapacity)
{
    DS_ASSERT_OK(Create("first"));
    DS_ASSERT_OK(Create("second"));
    DS_ASSERT_OK(InitCapacity((FLAGS_shared_memory_size_mb + 528) * MIB + 2560));
    MigrateMetadataReqPb req;
    req.set_source_addr(LOCAL_ADDRESS);
    auto *refs = req.add_client_id_refs();
    refs->set_remote_client_id("remote-client");
    refs->add_master_addrs(LOCAL_ADDRESS);
    MigrateMetadataRspPb rsp;
    DS_ASSERT_OK(service_->MigrateMetadata(req, rsp));
    EXPECT_EQ(manager_->clientIdRefTable_.size(), 1U);
    EXPECT_EQ(manager_->GetMetaTableSize(), 2U);
    EXPECT_EQ(rsp.results_size(), 0);
}

TEST_F(OCMetadataCapacityTest, CapacityRejectionPreservesMigrationSourceUntilAcknowledged)
{
    DS_ASSERT_OK(Create("first"));
    DS_ASSERT_OK(Create("second"));
    OCMigrateMetadataManager migration;
    OCMigrateMetadataManager::MigrateMetaInfo info;
    info.destAddr = "127.0.0.1:30002";
    auto api = std::make_unique<MasterMasterOCApi>(HostPort("127.0.0.1", 30002), HostPort("127.0.0.1", 30001));
    MigrateMetadataReqPb req = MakeMigration({ "first", "second" });
    std::vector<std::string> failed;
    BINEXPECT_CALL(&MasterMasterOCApi::MigrateMetadata, (testing::_, testing::_))
        .WillOnce(testing::Return(Status(K_OUT_OF_MEMORY, "metadata capacity exceeded")))
        .WillOnce(testing::Invoke([](MigrateMetadataReqPb &, MigrateMetadataRspPb &rsp) {
            rsp.add_results(MigrateMetadataRspPb::SUCCESSFUL);
            rsp.add_results(MigrateMetadataRspPb::FAILED);
            return Status::OK();
        }));
    EXPECT_EQ(migration.BatchMigrateMetadata(api, req, manager_, failed, info).GetCode(), K_OUT_OF_MEMORY);
    EXPECT_EQ(failed, (std::vector<std::string>{ "first", "second" }));
    EXPECT_EQ(manager_->GetMetaTableSize(), 2U);
    failed.clear();
    DS_ASSERT_OK(migration.BatchMigrateMetadata(api, req, manager_, failed, info));
    EXPECT_EQ(failed, (std::vector<std::string>{ "second" }));
    EXPECT_EQ(manager_->GetMetaTableSize(), 1U);
    std::vector<std::pair<std::string, std::string>> persisted;
    DS_ASSERT_OK(manager_->objectStore_->GetAllFromRocks(META_TABLE, persisted));
    ASSERT_EQ(persisted.size(), 1U);
    EXPECT_EQ(persisted.front().first, "second");
}

TEST_F(OCMetadataCapacityTest, ConcurrentCreatesUseCurrentSizeWithoutReservation)
{
    DS_ASSERT_OK(InitCapacity((FLAGS_shared_memory_size_mb + 528) * MIB + 16 * 2560));
    std::atomic<size_t> accepted{ 0 };
    std::vector<std::thread> writers;
    for (size_t thread = 0; thread < 4; ++thread) {
        writers.emplace_back([&, thread] {
            for (size_t i = 0; i < 16; ++i) {
                const Status status = Create(std::to_string(thread) + "/" + std::to_string(i));
                if (status.IsOk()) {
                    ++accepted;
                } else {
                    EXPECT_EQ(status.GetCode(), K_OUT_OF_MEMORY);
                }
            }
        });
    }
    for (std::thread &writer : writers) {
        writer.join();
    }
    EXPECT_EQ(manager_->GetMetaTableSize(), accepted.load());
    EXPECT_GE(accepted.load(), 16U);
    EXPECT_LE(accepted.load(), 19U);
    EXPECT_EQ(Create("after-concurrent-creates").GetCode(), K_OUT_OF_MEMORY);
}
}  // namespace
}  // namespace datasystem::master
