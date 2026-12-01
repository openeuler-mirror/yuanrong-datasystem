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
 * Description: ObjRefTable test.
 */

#include <tbb/concurrent_hash_map.h>
#include <chrono>
#include <future>
#include <limits>
#include <thread>

#include "ut/common.h"
#include "datasystem/common/object_cache/object_ref_info.h"
#include "datasystem/common/shared_memory/delayed_release_shm_manager.h"
#include "datasystem/common/flags/flags.h"
#include "datasystem/common/string_intern/string_ref.h"
#include "datasystem/common/util/random_data.h"
#include "datasystem/common/object_cache/safe_table.h"
#include "datasystem/common/util/thread_pool.h"
#include "datasystem/common/log/log.h"
#include "datasystem/common/util/timer.h"
#include "datasystem/common/util/uuid_generator.h"
#include "datasystem/worker/object_cache/obj_cache_shm_unit.h"
#include "../common/binmock/binmock.h"

DS_DECLARE_uint64(shm_ref_hard_reclaim_timeout_ms);

namespace datasystem {
namespace ut {
using namespace ::testing;

template <typename F>
void ParallelFor(size_t numOfOps, F f, size_t numOfThreads)
{
    ThreadPool pool(numOfThreads);
    std::vector<std::future<void>> futures;
    for (size_t i = 0; i < numOfThreads; i++) {
        futures.emplace_back(pool.Submit([f, i, numOfOps, numOfThreads]() {
            size_t avg = numOfOps / numOfThreads + 1;
            size_t beg = avg * i;
            size_t end = std::min(avg * (i + 1), numOfOps);
            for (size_t j = beg; j < end; j++) {
                f(j);
            }
        }));
    }
    for (auto &fut : futures) {
        fut.get();
    }
}

class ObjRefTableTest : public CommonTest {
public:
    using ObjectRefInfo = datasystem::object_cache::ObjectRefInfo<std::string>;
    void SetUp() override
    {
        clientIds_.clear();
        objKeys_.clear();
        refClientSets_.clear();
    }

    // Inject points are process-global and leak into the next test unless cleared. Two of them
    // are actively dangerous when they leak: "RemoveShmUnit" sleeps 500ms per call (stretches the
    // next test past the 1s background flush tick) and "shm_ref.GetCurrentTimeMs" ends in abort()
    // once its match count runs out (kills the process from the background flush thread).
    void TearDown() override
    {
        (void)datasystem::inject::Clear("RemoveShmUnit");
        (void)datasystem::inject::Clear("shm_ref.GetCurrentTimeMs");
    }

    std::vector<std::string> GenRandomStrs(size_t dataSz, size_t arrSz);

    std::vector<std::pair<uint32_t, uint32_t>> GenMemRefIndexes(size_t numOfClients, size_t numOfObjs);

    std::vector<std::pair<uint32_t, std::vector<uint32_t>>> GenGloalRefIndexes(size_t numOfClients, size_t numOfObjs);

    std::vector<std::string> GetGlobalRefIds(const std::vector<uint32_t> &objIndexes);

    void VerifyMemRefTableMatches();

    void TestMemRefTableUniqAdd();

    void TestMemRefTableUniqRemove();

    void VerifyGlobalRefTableMatches();

    void TestGlobalRefTableAdd();

    void GlobalRefRemoveObjKeys(const std::string &clientId, const std::vector<std::string> &objKeys);

    void TestGlobalRefTableRemove();

protected:
    std::unordered_map<std::string, std::unordered_set<std::string>> refClientSets_;

    std::vector<ClientKey> clientIds_;
    std::vector<std::string> objKeys_;

    using MemRefTable = datasystem::object_cache::SharedMemoryRefTable;
    using GlobalRefTable = datasystem::object_cache::ObjectGlobalRefTable<ImmutableString>;
    using SafeObjType = datasystem::SafeObject<datasystem::ObjectInterface>;
    using ObjectTable = datasystem::SafeTable<std::string, datasystem::ObjectInterface>;

    // MemRefTable Test Related Tables.
    ObjectTable objectTable_;
    MemRefTable memRefTable_;

    // MemRefTable Test Related Indexes.
    std::vector<std::pair<uint32_t, uint32_t>> addOpsIndexes_;
    std::vector<std::pair<uint32_t, uint32_t>> rmOpsIndexes_;

    // GlobalRefTable Test Related Table.
    GlobalRefTable gRefTable_;

    // GlobalRefTable Test Related Indexes.
    std::vector<std::pair<uint32_t, std::vector<uint32_t>>> batchAddOpsIndexes_;
    std::vector<std::pair<uint32_t, std::vector<uint32_t>>> batchRmOpsIndexes_;

    size_t minNumOfAddRmOps_ = 1;
    size_t maxNumOfAddRmOps_ = 10;

    size_t numOfThreads_ = 4;
    size_t numOfClients_ = 32;
    size_t numOfObjs_ = 55;
    size_t idSz_ = 16;
    size_t numOfOps_ = numOfClients_ * numOfObjs_ * 4;

    RandomData randomData_;
};

std::vector<std::string> ObjRefTableTest::GenRandomStrs(size_t dataSz, size_t arrSz)
{
    std::vector<std::string> strs;
    strs.reserve(arrSz);
    for (size_t i = 0; i < arrSz; i++) {
        strs.emplace_back(randomData_.GetRandomString(dataSz));
    }
    return strs;
}

std::vector<std::pair<uint32_t, uint32_t>> ObjRefTableTest::GenMemRefIndexes(size_t numOfClients, size_t numOfObjs)
{
    std::vector<std::pair<uint32_t, uint32_t>> indexes;
    indexes.reserve(numOfOps_);
    for (size_t i = 0; i < numOfOps_; i++) {
        auto clientIndex = randomData_.GetRandomUint32() % numOfClients;
        auto objIndex = randomData_.GetRandomUint32() % numOfObjs;
        indexes.emplace_back(clientIndex, objIndex);
    }
    return indexes;
}

std::vector<std::pair<uint32_t, std::vector<uint32_t>>> ObjRefTableTest::GenGloalRefIndexes(size_t numOfClients,
                                                                                            size_t numOfObjs)
{
    std::vector<std::pair<uint32_t, std::vector<uint32_t>>> indexes;
    indexes.reserve(numOfOps_);
    for (size_t i = 0; i < numOfOps_; i++) {
        auto clientIndex = randomData_.GetRandomUint32() % numOfClients;
        auto choiceSize = randomData_.GetRandomUint32(minNumOfAddRmOps_, maxNumOfAddRmOps_);

        std::vector<uint32_t> choices;
        for (size_t j = 0; j < choiceSize; j++) {
            choices.emplace_back(randomData_.GetRandomUint32() % numOfObjs);
        }
        indexes.emplace_back(clientIndex, std::move(choices));
    }
    return indexes;
}

std::vector<std::string> ObjRefTableTest::GetGlobalRefIds(const std::vector<uint32_t> &objIndexes)
{
    std::vector<std::string> objKeys;
    objKeys.reserve(objIndexes.size());
    std::transform(std::begin(objIndexes), std::end(objIndexes), std::back_inserter(objKeys),
                   [this](uint32_t idx) { return objKeys_[idx]; });
    return objKeys;
}

void ObjRefTableTest::VerifyMemRefTableMatches()
{
    // Client to objects.
    std::unordered_map<std::string, std::unordered_set<ShmKey>> objects;

    // Verify Object Table and Ref Cnt.
    for (const auto &objKeyClients : refClientSets_) {
        const auto &objKey = objKeyClients.first;
        const auto &clientSet = objKeyClients.second;

        std::shared_ptr<SafeObjType> entry;
        DS_ASSERT_OK(objectTable_.Get(objKey, entry));
        DS_ASSERT_OK(entry->RLock());
        ASSERT_TRUE(entry->Get() != nullptr);
        ASSERT_TRUE((*entry)->GetShmUnit() != nullptr);
        ASSERT_EQ((*entry)->GetShmUnit()->GetRefCount(), static_cast<int>(clientSet.size()));
        entry->RUnlock();
        for (const auto &client : clientSet) {
            ASSERT_TRUE(memRefTable_.Contains(ClientKey::Intern(client), ShmKey::Intern(objKey)));
            objects[client].emplace(ShmKey::Intern(objKey));
        }
    }

    // Verify Client Table.
    for (const auto &clientObjects : objects) {
        const auto &clientId = clientObjects.first;
        const auto &objectSet = clientObjects.second;
        std::vector<ShmKey> objKeys;
        memRefTable_.GetClientRefIds(ClientKey::Intern(clientId), objKeys);
        ASSERT_EQ(objKeys.size(), objectSet.size());
        for (const auto &objKey : objKeys) {
            ASSERT_TRUE(objectSet.count(objKey) > 0);
        }
    }
}

void ObjRefTableTest::TestMemRefTableUniqAdd()
{
    ParallelFor(
        numOfOps_,
        [this](size_t j) {
            size_t clientIndex, objIndex;
            std::tie(clientIndex, objIndex) = addOpsIndexes_[j];
            std::shared_ptr<SafeObjType> entry;
            bool isInsert;
            DS_ASSERT_OK(objectTable_.ReserveGetAndLock(objKeys_[objIndex], entry, isInsert));
            if (entry->Get() == nullptr) {
                std::unique_ptr<datasystem::ObjectInterface> objPtr = nullptr;
                // Set ShmUnit.
                auto shmUnit = std::make_shared<ShmUnit>();
                shmUnit->id = ShmKey::Intern(objKeys_[objIndex]);
                auto objShmUnit = std::make_unique<datasystem::object_cache::ObjCacheShmUnit>();
                objShmUnit->SetShmUnit(shmUnit);
                entry->SetRealObject(std::move(objShmUnit));
            }
            auto shmUnit = (*entry)->GetShmUnit();
            memRefTable_.AddShmUnit(clientIds_[clientIndex], shmUnit);
            entry->WUnlock();
        },
        numOfThreads_);

    // Verify atomic count matches semantics of uniq-add.
    for (size_t i = 0; i < numOfOps_; i++) {
        size_t clientIndex, objIndex;
        std::tie(clientIndex, objIndex) = addOpsIndexes_[i];
        refClientSets_[objKeys_[objIndex]].emplace(clientIds_[clientIndex]);
    }

    // Verify Matches.
    VerifyMemRefTableMatches();
}

void ObjRefTableTest::TestMemRefTableUniqRemove()
{
    ParallelFor(
        numOfOps_,
        [this](size_t j) {
            size_t clientIndex, objIndex;
            std::tie(clientIndex, objIndex) = rmOpsIndexes_[j];
            std::shared_ptr<SafeObjType> entry;
            bool isInsert;
            DS_ASSERT_OK(objectTable_.ReserveGetAndLock(objKeys_[objIndex], entry, isInsert));
            if (entry->Get() == nullptr) {
                std::unique_ptr<datasystem::ObjectInterface> objPtr = nullptr;
                auto objShmUnit = std::make_unique<datasystem::object_cache::ObjCacheShmUnit>();
                entry->SetRealObject(std::move(objShmUnit));
            }
            memRefTable_.RemoveShmUnit(clientIds_[clientIndex], ShmKey::Intern(objKeys_[objIndex]));
            entry->WUnlock();
        },
        numOfThreads_);

    for (size_t i = 0; i < numOfOps_; i++) {
        size_t clientIndex, objIndex;
        std::tie(clientIndex, objIndex) = rmOpsIndexes_[i];
        const auto &objKey = objKeys_[objIndex];
        const auto &clientId = clientIds_[clientIndex];
        auto it = refClientSets_.find(objKey);
        if (it != refClientSets_.end()) {
            it->second.erase(clientId);
            if (it->second.empty()) {
                refClientSets_.erase(it);
            }
        }
    }

    // Verify Matches.
    VerifyMemRefTableMatches();
}

void ObjRefTableTest::VerifyGlobalRefTableMatches()
{
    // Verify Ref Cnts.
    std::vector<std::string> groundTruthIds;
    groundTruthIds.reserve(refClientSets_.size());
    std::transform(
        std::begin(refClientSets_), std::end(refClientSets_), std::back_inserter(groundTruthIds),
        [](const std::pair<std::string, std::unordered_set<std::string>> &objClients) { return objClients.first; });
    std::vector<uint32_t> refCnts;
    gRefTable_.GetRefWorkerCounts(groundTruthIds, refCnts);

    // Compare container equality later.
    std::unordered_map<std::string, std::unordered_set<std::string>> refTable;
    gRefTable_.GetAllRef(refTable);

    size_t idx = 0;
    std::unordered_map<std::string, std::unordered_set<std::string>> objects;
    for (const auto &objKeyClients : refClientSets_) {
        const auto &objKey = objKeyClients.first;
        const auto &clientSet = objKeyClients.second;

        ASSERT_EQ(gRefTable_.GetRefWorkerCount(objKey), clientSet.size());

        // Verify correctness of gRefTable_.GetRefWorkerCounts.
        ASSERT_EQ(refCnts[idx], clientSet.size());
        idx++;

        // Compare container equality.
        auto it = refTable.find(objKey);
        ASSERT_TRUE(it != refTable.end());
        auto &clients = it->second;
        ASSERT_EQ(clients, clientSet);

        for (const auto &client : clientSet) {
            objects[client].emplace(objKey);
        }
    }

    // Verify reverse index.
    for (const auto &clientObjects : objects) {
        const auto &clientId = clientObjects.first;
        const auto &objectSet = clientObjects.second;

        std::vector<std::string> objKeys;
        gRefTable_.GetClientRefIds(ClientKey::Intern(clientId), objKeys);
        ASSERT_EQ(objKeys.size(), objectSet.size());
        for (const auto &objKey : objKeys) {
            ASSERT_TRUE(objectSet.count(objKey) > 0);
        }
    }
}

void ObjRefTableTest::TestGlobalRefTableAdd()
{
    ParallelFor(
        numOfOps_,
        [this](size_t j) {
            size_t clientIndex = batchAddOpsIndexes_[j].first;
            auto objKeys = GetGlobalRefIds(batchAddOpsIndexes_[j].second);

            std::vector<std::string> failedIds;
            std::vector<std::string> firstIds;
            gRefTable_.GIncreaseRef(clientIds_[clientIndex], objKeys, failedIds, firstIds);
        },
        numOfThreads_);

    // Verify atomic count matches semantics of uniq-add.
    for (size_t i = 0; i < numOfOps_; i++) {
        size_t clientIndex = batchAddOpsIndexes_[i].first;
        auto objKeys = GetGlobalRefIds(batchAddOpsIndexes_[i].second);
        for (const auto &objKey : objKeys) {
            refClientSets_[objKey].emplace(clientIds_[clientIndex]);
        }
    }

    VerifyGlobalRefTableMatches();
}

void ObjRefTableTest::GlobalRefRemoveObjKeys(const std::string &clientId, const std::vector<std::string> &objKeys)
{
    for (const auto &objKey : objKeys) {
        auto it = refClientSets_.find(objKey);
        if (it != refClientSets_.end()) {
            it->second.erase(clientId);
            if (it->second.empty()) {
                refClientSets_.erase(it);
            }
        }
    }
}

void ObjRefTableTest::TestGlobalRefTableRemove()
{
    ParallelFor(
        numOfOps_,
        [this](size_t j) {
            size_t clientIndex = batchRmOpsIndexes_[j].first;
            auto objKeys = GetGlobalRefIds(batchRmOpsIndexes_[j].second);

            std::vector<std::string> failedIds;
            std::vector<std::string> firstIds;
            gRefTable_.GDecreaseRef(clientIds_[clientIndex], objKeys, failedIds, firstIds);
        },
        numOfThreads_);

    for (size_t i = 0; i < numOfOps_; i++) {
        size_t clientIndex = batchAddOpsIndexes_[i].first;
        const auto &clientId = clientIds_[clientIndex];
        auto objKeys = GetGlobalRefIds(batchAddOpsIndexes_[i].second);
        GlobalRefRemoveObjKeys(clientId, objKeys);
    }

    VerifyGlobalRefTableMatches();
}

TEST_F(ObjRefTableTest, ForwardedReadersUseOrdinaryCountedReferences)
{
    object_cache::SharedMemoryRefTable table;
    auto unit = std::make_shared<ShmUnit>();
    unit->id = ShmKey::Intern("source-allocation");
    const auto id = unit->GetId();
    const auto client = ClientKey::Intern("bound-client");
    DS_ASSERT_OK(table.AddReadReference(client, unit));
    DS_ASSERT_OK(table.AddReadReference(client, unit));
    std::weak_ptr<ShmUnit> alive = unit;
    unit.reset();
    DS_ASSERT_OK(table.RemoveShmUnit(client, id));
    EXPECT_FALSE(alive.expired());
    DS_ASSERT_OK(table.RemoveShmUnit(client, id));
    EXPECT_TRUE(alive.expired());
}

TEST_F(ObjRefTableTest, LostWriterAndOrphanedWriteUseTheUbReleaseDelay)
{
    using Clock = std::chrono::steady_clock;
    object_cache::SharedMemoryRefTable table;
    const auto client = ClientKey::Intern("writer");
    for (bool registered : { true, false }) {
        auto released = std::make_shared<std::promise<Clock::time_point>>();
        auto result = released->get_future();
        auto unit = std::shared_ptr<ShmUnit>(new ShmUnit(), [released](ShmUnit *ptr) {
            delete ptr;
            released->set_value(Clock::now());
        });
        const auto id = ShmKey::Intern(registered ? "bound-write" : "orphan-write");
        unit->id = id;
        table.AddShmUnit(client, unit);
        if (registered) {
            table.InitShmRefForClient(client, true);
        }
        object_cache::TbbMemoryClientRefTable::const_accessor accessor;
        table.ClientTableGetOrInsert(client, accessor, true);
        DS_ASSERT_OK(table.PinHixlWrites(accessor, { unit }, 30'000));
        accessor.release();
        unit.reset();
        EXPECT_EQ(table.CompleteHixlWrites("other-tenant", client, { id }).GetCode(), K_NOT_AUTHORIZED);
        EXPECT_EQ(table.CompleteHixlWrites("", ClientKey::Intern("other"), { id }).GetCode(), K_NOT_AUTHORIZED);
        table.FlushMaybeExpiredQueue(0);
        EXPECT_TRUE(table.ContainsShmUnit(id));
        const auto start = Clock::now();
        if (registered) {
            table.FlushMaybeExpiredQueue(UINT64_MAX);
            EXPECT_TRUE(table.ContainsShmUnit(id));
            DS_ASSERT_OK(table.RemoveClient(client));
        } else {
            table.FlushMaybeExpiredQueue(UINT64_MAX);
        }
        EXPECT_FALSE(table.ContainsShmUnit(id));
        EXPECT_EQ(table.CompleteHixlWrites("", client, { id }, [] { return Status::OK(); }).GetCode(), K_NOT_FOUND);
        DS_ASSERT_OK(table.CompleteHixlWrites("", client, { id }));
        ASSERT_EQ(result.wait_for(std::chrono::seconds(2)), std::future_status::ready);
        EXPECT_GE(result.get() - start, std::chrono::milliseconds(DEFAULT_SHM_DELAY_RELEASE_MS));
    }
}

TEST_F(ObjRefTableTest, WriterDisconnectClaimsOnlyItsOwnPins)
{
    object_cache::SharedMemoryRefTable table;
    auto pin = [&](const ClientKey &writer, const ShmKey &id) {
        auto unit = std::make_shared<ShmUnit>();
        unit->id = id;
        table.AddShmUnit(writer, unit);
        object_cache::TbbMemoryClientRefTable::const_accessor accessor;
        table.ClientTableGetOrInsert(writer, accessor, true);
        return table.PinHixlWrites(accessor, { unit }, 30'000);
    };
    auto first = ClientKey::Intern("disconnecting");
    auto second = ClientKey::Intern("publishing");
    auto a = ShmKey::Intern("a");
    auto b = ShmKey::Intern("b");
    DS_ASSERT_OK(pin(first, a));
    DS_ASSERT_OK(pin(second, b));
    DS_ASSERT_OK(table.RemoveClient(first));
    EXPECT_EQ(table.CompleteHixlWrites("", first, { a }, [] { return Status::OK(); }).GetCode(), K_NOT_FOUND);
    DS_ASSERT_OK(table.CompleteHixlWrites("", second, { b }, [] { return Status::OK(); }));
    table.FlushMaybeExpiredQueue(UINT64_MAX);
    EXPECT_FALSE(table.ContainsShmUnit(b));
}

TEST_F(ObjRefTableTest, RoutedWritePublicationClaimsOnlyPendingAllocations)
{
    object_cache::SharedMemoryRefTable table;
    const auto writer = ClientKey::Intern("writer");
    auto unit = std::make_shared<ShmUnit>();
    unit->id = ShmKey::Intern("pending");
    const auto id = unit->GetId();
    table.AddShmUnit(writer, unit);
    object_cache::TbbMemoryClientRefTable::const_accessor accessor;
    table.ClientTableGetOrInsert(writer, accessor, true);
    DS_ASSERT_OK(table.PinHixlWrites(accessor, { unit }, 30000));
    accessor.release();
    std::weak_ptr<ShmUnit> alive = unit;
    unit.reset();
    int publishes = 0;
    auto publish = [&] {
        ++publishes;
        EXPECT_FALSE(alive.expired());
        return Status(K_RUNTIME_ERROR, "publish failed");
    };
    EXPECT_EQ(table.CompleteHixlWrites("", writer, { id, ShmKey::Intern("unknown") }, publish).GetCode(),
              K_NOT_FOUND);
    EXPECT_EQ(publishes, 0);
    EXPECT_EQ(table.CompleteHixlWrites("", writer, { id }, publish).GetCode(), K_RUNTIME_ERROR);
    EXPECT_EQ(publishes, 1);
    EXPECT_TRUE(alive.expired());
    DS_ASSERT_OK(table.CompleteHixlWrites("", writer, { id }));
}

TEST_F(ObjRefTableTest, ReconciliationRecoversLateCreateAfterLostReply)
{
    object_cache::SharedMemoryRefTable table;
    const auto writer = ClientKey::Intern("writer");
    const auto id = ShmKey::Intern("late-create");
    DS_ASSERT_OK(table.CompleteHixlWrites("", writer, { id }));
    table.InitShmRefForClient(writer, true);
    auto unit = std::make_shared<ShmUnit>();
    unit->id = id;
    table.AddShmUnit(writer, unit);
    object_cache::TbbMemoryClientRefTable::const_accessor accessor;
    table.ClientTableGetOrInsert(writer, accessor);
    DS_ASSERT_OK(table.PinHixlWrites(accessor, { unit }, 30000));
    accessor.release();
    table.FlushMaybeExpiredQueue(UINT64_MAX);
    std::vector<ShmKey> candidates;
    table.ReconcileClientShmRefs(writer, {}, candidates);
    ASSERT_EQ(candidates, std::vector<ShmKey>{ id });
    EXPECT_TRUE(table.ContainsShmUnit(id));
    table.ReleaseConfirmedHixlWrites(writer, { id });
    table.ReconcileClientShmRefs(writer, { id }, candidates);
    EXPECT_FALSE(table.ContainsShmUnit(id));
    EXPECT_EQ(table.CompleteHixlWrites("", writer, { id }, [] { return Status::OK(); }).GetCode(), K_NOT_FOUND);
}

TEST_F(ObjRefTableTest, RoutedWritePinRollsBackOnlyNewAllocations)
{
    object_cache::SharedMemoryRefTable table;
    auto first = std::make_shared<ShmUnit>();
    first->id = ShmKey::Intern("in-flight");
    auto second = std::make_shared<ShmUnit>();
    second->id = ShmKey::Intern("new");
    auto writer = ClientKey::Intern("writer");
    object_cache::TbbMemoryClientRefTable::const_accessor accessor;
    table.ClientTableGetOrInsert(writer, accessor, true);
    DS_ASSERT_OK(table.PinHixlWrites(accessor, { first }, 30000));
    EXPECT_EQ(table.PinHixlWrites(accessor, { nullptr, second, first }, 30000).GetCode(), K_DUPLICATED);
    DS_ASSERT_OK(table.PinHixlWrites(accessor, { second }, 30000));
    EXPECT_EQ(table.PinHixlWrites(accessor, { first }, 30000).GetCode(), K_DUPLICATED);
    accessor.release();
    DS_ASSERT_OK(table.CompleteHixlWrites("", writer, { first->GetId(), second->GetId() }));
}

TEST_F(ObjRefTableTest, ObjRefInfoUniqBranchTest)
{
    auto clientInfo = std::make_shared<ObjectRefInfo>();
    size_t dataSz = 32;
    auto id = randomData_.GetRandomString(dataSz);
    auto id2 = randomData_.GetRandomString(dataSz);
    ASSERT_EQ(clientInfo->RemoveRef(id), false);

    ASSERT_EQ(clientInfo->AddRef(id), true);
    ASSERT_EQ(clientInfo->AddRef(id), false);

    ASSERT_EQ(clientInfo->Contains(id), true);
    ASSERT_EQ(clientInfo->CheckIsNoneRef(id), false);
    ASSERT_EQ(clientInfo->CheckIsNoneRef(id2), true);
    ASSERT_EQ(clientInfo->CheckIsRefIdsEmpty(), false);

    // Test clientInfo->GetRefIds.
    ASSERT_EQ(clientInfo->AddRef(id2), true);
    std::vector<std::string> objectKeys;
    clientInfo->GetRefIds(objectKeys);
    std::vector<std::string> groundTruth = { id, id2 };
    ASSERT_EQ(groundTruth.size(), objectKeys.size());
    std::sort(begin(objectKeys), end(objectKeys));
    std::sort(begin(groundTruth), end(groundTruth));
    for (size_t i = 0; i < objectKeys.size(); i++) {
        ASSERT_TRUE(objectKeys[i] == groundTruth[i]);
    }

    ASSERT_EQ(clientInfo->RemoveRef(id), true);
    ASSERT_EQ(clientInfo->RemoveRef(id), false);

    ASSERT_EQ(clientInfo->Contains(id), false);
    ASSERT_EQ(clientInfo->RemoveRef(id2), true);

    // Test whether container is empty.
    ASSERT_EQ(clientInfo->CheckIsRefIdsEmpty(), true);
    objectKeys.clear();
    clientInfo->GetRefIds(objectKeys);
    ASSERT_TRUE(objectKeys.empty());
}

TEST_F(ObjRefTableTest, ObjRefInfoRefCntBranchTest)
{
    auto clientInfo = std::make_shared<ObjectRefInfo>(false);
    size_t dataSz = 32;
    auto id = randomData_.GetRandomString(dataSz);

    size_t limit = 50;
    size_t num = randomData_.GetRandomUint32() % limit;
    for (size_t i = 0; i < num; i++) {
        ASSERT_EQ(clientInfo->AddRef(id), true);
    }
    for (size_t i = 0; i < num; i++) {
        ASSERT_EQ(clientInfo->RemoveRef(id), true);
    }
    ASSERT_EQ(clientInfo->RemoveRef(id), false);
}

TEST_F(ObjRefTableTest, ObjRefInfoRefCntMultiIdMultiThread)
{
    auto clientInfo = std::make_shared<ObjectRefInfo>(false);
    int threadNum = 8;
    ThreadPool threadPool(threadNum);
    std::vector<std::future<void>> futures;
    for (int i = 0; i < threadNum; i++) {
        futures.emplace_back(threadPool.Submit([&clientInfo]() {
            for (int loop = 0; loop < 10000; loop++) {
                RandomData randomData_;
                auto objectKey = randomData_.GetRandomString(32);
                size_t limit = 10;
                size_t num = randomData_.GetRandomUint32() % limit + 1;
                for (size_t i = 0; i < num; i++) {
                    ASSERT_EQ(clientInfo->AddRef(objectKey), true);
                    ASSERT_EQ(clientInfo->Contains(objectKey), true);
                    ASSERT_EQ(clientInfo->CheckIsRefIdsEmpty(), false);
                    ASSERT_EQ(clientInfo->CheckIsNoneRef(objectKey), false);
                }
                std::vector<std::string> objectKeys;
                clientInfo->GetRefIds(objectKeys);
                for (size_t i = 0; i < num; i++) {
                    ASSERT_EQ(clientInfo->RemoveRef(objectKey), true);
                }
                ASSERT_EQ(clientInfo->Contains(objectKey), false);
                ASSERT_EQ(clientInfo->RemoveRef(objectKey), false);
                ASSERT_EQ(clientInfo->CheckIsNoneRef(objectKey), true);
            }
        }));
    }
    for (auto &future : futures) {
        future.get();
    }
    ASSERT_EQ(clientInfo->CheckIsRefIdsEmpty(), true);
}

TEST_F(ObjRefTableTest, ObjRefInfoRefCntOneIdMultiThread)
{
    auto clientInfo = std::make_shared<ObjectRefInfo>(false);
    int threadNum = 8;
    ThreadPool threadPool(threadNum);
    std::vector<std::future<void>> futures;
    auto objectKey = randomData_.GetRandomString(32);
    for (int i = 0; i < threadNum; i++) {
        futures.emplace_back(threadPool.Submit([&clientInfo, objectKey]() {
            for (int loop = 0; loop < 10000; loop++) {
                RandomData randomData_;
                size_t limit = 10;
                size_t num = randomData_.GetRandomUint32() % limit + 1;
                for (size_t i = 0; i < num; i++) {
                    ASSERT_EQ(clientInfo->AddRef(objectKey), true);
                    ASSERT_EQ(clientInfo->Contains(objectKey), true);
                    ASSERT_EQ(clientInfo->CheckIsRefIdsEmpty(), false);
                    ASSERT_EQ(clientInfo->CheckIsNoneRef(objectKey), false);
                }
                std::vector<std::string> objectKeys;
                clientInfo->GetRefIds(objectKeys);
                ASSERT_TRUE(objectKeys[0] == objectKey);
                ASSERT_TRUE(objectKeys.size() == 1);
                for (size_t i = 0; i < num; i++) {
                    ASSERT_EQ(clientInfo->RemoveRef(objectKey), true);
                }
            }
        }));
    }
    for (auto &future : futures) {
        future.get();
    }
    ASSERT_EQ(clientInfo->Contains(objectKey), false);
    ASSERT_EQ(clientInfo->RemoveRef(objectKey), false);
    ASSERT_EQ(clientInfo->CheckIsNoneRef(objectKey), true);
    ASSERT_EQ(clientInfo->CheckIsRefIdsEmpty(), true);
}

TEST_F(ObjRefTableTest, ObjRefInfoRefCntMultiIdMultiThread2)
{
    auto clientInfo = std::make_shared<ObjectRefInfo>(true);
    int threadNum = 8;
    ThreadPool threadPool(threadNum);
    std::vector<std::future<void>> futures;
    for (int i = 0; i < threadNum; i++) {
        futures.emplace_back(threadPool.Submit([&clientInfo]() {
            for (int loop = 0; loop < 10000; loop++) {
                RandomData randomData_;
                auto objectKey = randomData_.GetRandomString(32);
                ASSERT_EQ(clientInfo->AddRef(objectKey), true);
                ASSERT_EQ(clientInfo->AddRef(objectKey), false);
                ASSERT_EQ(clientInfo->Contains(objectKey), true);
                ASSERT_EQ(clientInfo->CheckIsRefIdsEmpty(), false);
                ASSERT_EQ(clientInfo->CheckIsNoneRef(objectKey), false);
                ASSERT_EQ(clientInfo->UpdateRefCount(objectKey, 1).GetCode(), StatusCode::K_OK);
                ASSERT_EQ(clientInfo->UpdateRefCount(objectKey, 2).GetCode(), StatusCode::K_DUPLICATED);
                ASSERT_EQ(clientInfo->GetRefCount(objectKey), 1);
                std::vector<std::string> objectKeys;
                clientInfo->GetRefIds(objectKeys);
                ASSERT_TRUE(std::find(objectKeys.begin(), objectKeys.end(), objectKey) != objectKeys.end());
                ASSERT_EQ(clientInfo->RemoveRef(objectKey), true);
                ASSERT_EQ(clientInfo->RemoveRef(objectKey), false);
                ASSERT_EQ(clientInfo->Contains(objectKey), false);
                ASSERT_EQ(clientInfo->CheckIsNoneRef(objectKey), true);
            }
        }));
    }
    for (auto &future : futures) {
        future.get();
    }
    ASSERT_EQ(clientInfo->CheckIsRefIdsEmpty(), true);
}

TEST_F(ObjRefTableTest, ObjRefInfoRefCntOneIdMultiThread2)
{
    auto clientInfo = std::make_shared<ObjectRefInfo>(true);
    int threadNum = 8;
    ThreadPool threadPool(threadNum);
    std::vector<std::future<void>> futures;
    auto objectKey = randomData_.GetRandomString(32);
    for (int i = 0; i < threadNum; i++) {
        futures.emplace_back(threadPool.Submit([&clientInfo, objectKey]() {
            for (int loop = 0; loop < 10000; loop++) {
                clientInfo->AddRef(objectKey);
                clientInfo->Contains(objectKey);
                clientInfo->CheckIsRefIdsEmpty();
                clientInfo->CheckIsNoneRef(objectKey);
                clientInfo->UpdateRefCount(objectKey, 1);
                std::vector<std::string> objectKeys;
                clientInfo->GetRefIds(objectKeys);
                clientInfo->RemoveRef(objectKey);
            }
        }));
    }
    for (auto &future : futures) {
        future.get();
    }
    std::vector<std::string> objectKeys;
    clientInfo->GetRefIds(objectKeys);
    ASSERT_TRUE(objectKeys.size() == 0);
    ASSERT_EQ(clientInfo->Contains(objectKey), false);
    ASSERT_EQ(clientInfo->RemoveRef(objectKey), false);
    ASSERT_EQ(clientInfo->CheckIsNoneRef(objectKey), true);
    ASSERT_EQ(clientInfo->CheckIsRefIdsEmpty(), true);
}

TEST_F(ObjRefTableTest, MemRefTableUniqAddRmTest)
{
    // ClientIds and ObjKeys.
    auto tmp = this->GenRandomStrs(idSz_, numOfClients_ * 2);
    for (auto it = tmp.begin(); it != tmp.end(); it++) {
        clientIds_.emplace_back(ClientKey::Intern(*it));
    }
    objKeys_ = this->GenRandomStrs(idSz_, numOfObjs_ * 2);

    // Add Ops.
    addOpsIndexes_ = GenMemRefIndexes(numOfClients_, numOfObjs_);

    // Remove Ops.
    rmOpsIndexes_ = GenMemRefIndexes(clientIds_.size(), objKeys_.size());

    // Test Multiple clients and objects add.
    TestMemRefTableUniqAdd();

    // Test Multiple clients and objects remove.
    TestMemRefTableUniqRemove();

    // Test obj-level removal of all clients.
    TestMemRefTableUniqAdd();
    rmOpsIndexes_ = GenMemRefIndexes(clientIds_.size(), objKeys_.size());
}

TEST_F(ObjRefTableTest, GlobalRefTableAddRmTest)
{
    // ClientIds and ObjKeys.
    auto tmp = this->GenRandomStrs(idSz_, numOfClients_ * 2);
    for (auto it = tmp.begin(); it != tmp.end(); it++) {
        clientIds_.emplace_back(ClientKey::Intern(*it));
    }
    objKeys_ = this->GenRandomStrs(idSz_, numOfObjs_ * 2);

    // Batch add and remove ops.
    batchAddOpsIndexes_ = this->GenGloalRefIndexes(numOfClients_, numOfObjs_);
    batchRmOpsIndexes_ = this->GenGloalRefIndexes(clientIds_.size(), objKeys_.size());

    // Test Multiple clients and objects add.
    TestGlobalRefTableAdd();

    // Test Multiple clients and objects remove.
    TestGlobalRefTableRemove();
}

TEST_F(ObjRefTableTest, GetAllClientRefSkipsEmptyRefIds)
{
    const auto clientId = ClientKey::Intern("empty-client");
    std::vector<std::string> failedIds;
    std::vector<std::string> firstIds;
    DS_ASSERT_OK(gRefTable_.GIncreaseRef(clientId, {}, failedIds, firstIds));

    std::unordered_map<ImmutableString, std::vector<std::string>> refTable;
    gRefTable_.GetAllClientRef(refTable);
    ASSERT_TRUE(refTable.empty());
}

TEST_F(ObjRefTableTest, RemoveClientAndDecreaseShmUnit)
{
    std::vector<ShmKey> shmIds;
    auto clientId = ClientKey::Intern(GetStringUuid());
    for (int i = 0; i < 3000; i++) {  // id num is 3000
        std::shared_ptr<SafeObjType> entry;
        bool isInsert;
        auto objId = GetStringUuid();
        DS_ASSERT_OK(objectTable_.ReserveGetAndLock(objId, entry, isInsert));
        if (entry->Get() == nullptr) {
            std::unique_ptr<datasystem::ObjectInterface> objPtr = nullptr;
            // Set ShmUnit.
            auto shmUnit = std::make_shared<ShmUnit>();
            shmUnit->id = ShmKey::Intern(objId);
            auto objShmUnit = std::make_unique<datasystem::object_cache::ObjCacheShmUnit>();
            objShmUnit->SetShmUnit(shmUnit);
            entry->SetRealObject(std::move(objShmUnit));
            shmIds.emplace_back(ShmKey::Intern(objId));
        }
        auto shmUnit = (*entry)->GetShmUnit();
        memRefTable_.AddShmUnit(clientId, shmUnit);
        entry->WUnlock();
    }
    datasystem::inject::Set("RemoveShmUnit", "sleep(500)");
    std::thread t1([this, &clientId] { memRefTable_.RemoveClient(clientId); });

    std::thread t2([this, &shmIds, &clientId] {
        auto num = 0;
        for (auto &id : shmIds) {
            LOG(INFO) << id << "-----------" << num++;
            memRefTable_.RemoveShmUnit(clientId, id);
        }
    });

    t1.join();
    t2.join();
}

TEST_F(ObjRefTableTest, ReconcileClientShmRefsGetMaybeExpiredShmIds)
{
    const uint64_t fakeTickStep = 1000UL;
    uint64_t currentTimeMs = 0;
    ASSERT_TRUE(inject::Set("shm_ref.GetCurrentTimeMs", FormatString("1*return(1000)->1*return(3000)->abort()")));

    auto clientId = ClientKey::Intern(GetStringUuid());
    auto shmId1 = ShmKey::Intern(GetStringUuid());
    auto shmId2 = ShmKey::Intern(GetStringUuid());
    auto shmUnit1 = std::make_shared<ShmUnit>();  // expired at 2000
    auto shmUnit2 = std::make_shared<ShmUnit>();  // expired at 4000
    shmUnit1->id = shmId1;
    shmUnit2->id = shmId2;

    memRefTable_.AddShmUnit(clientId, shmUnit1);
    memRefTable_.AddShmUnit(clientId, shmUnit2);

    std::vector<ShmKey> maybeExpiredShmIds;
    currentTimeMs += fakeTickStep;
    currentTimeMs += fakeTickStep;
    memRefTable_.FlushMaybeExpiredQueue(currentTimeMs);  // flush at 3000
    memRefTable_.ReconcileClientShmRefs(clientId, {}, maybeExpiredShmIds);

    ASSERT_TRUE(memRefTable_.Contains(clientId, shmId1));
    ASSERT_TRUE(memRefTable_.Contains(clientId, shmId2));
    std::unordered_set<ShmKey> maybeSet(maybeExpiredShmIds.begin(), maybeExpiredShmIds.end());
    ASSERT_EQ(maybeSet.count(shmId1), 1);
    ASSERT_EQ(maybeSet.count(shmId2), 0);

    currentTimeMs += fakeTickStep;
    currentTimeMs += fakeTickStep;
    memRefTable_.FlushMaybeExpiredQueue(currentTimeMs);  // flush at 5000
    memRefTable_.ReconcileClientShmRefs(clientId, maybeExpiredShmIds, maybeExpiredShmIds);
    ASSERT_FALSE(memRefTable_.Contains(clientId, shmId1));
    ASSERT_TRUE(memRefTable_.Contains(clientId, shmId2));

    std::unordered_set<ShmKey> maybeSet2(maybeExpiredShmIds.begin(), maybeExpiredShmIds.end());
    ASSERT_EQ(maybeSet2.count(shmId1), 0);
    ASSERT_EQ(maybeSet2.count(shmId2), 1);

    currentTimeMs += fakeTickStep;
    memRefTable_.FlushMaybeExpiredQueue(currentTimeMs);  // flush at 6000
    memRefTable_.ReconcileClientShmRefs(clientId, maybeExpiredShmIds, maybeExpiredShmIds);
    ASSERT_FALSE(memRefTable_.Contains(clientId, shmId1));
    ASSERT_FALSE(memRefTable_.Contains(clientId, shmId2));

    std::unordered_set<ShmKey> maybeSet3(maybeExpiredShmIds.begin(), maybeExpiredShmIds.end());
    ASSERT_EQ(maybeSet3.count(shmId1), 0);
    ASSERT_EQ(maybeSet3.count(shmId2), 0);
}

// Hard reclaim proactively removes a reclaimable shmUnit (create path under enableLocalCache=false)
// after the soft deadline + hard timeout passed without a client ReconcileShmRef.
TEST_F(ObjRefTableTest, HardReclaimReclaimsReclaimableShmAfterTimeout)
{
    const uint64_t fakeTickStep = 1000UL;
    uint64_t currentTimeMs = 0;
    // GetMaybeExpiredDeadlineMs uses GetCurrentTimeMs at AddShmUnit time; inject a fixed base so the
    // soft deadline is deterministic, then advance past it + the hard timeout in later flushes.
    ASSERT_TRUE(inject::Set("shm_ref.GetCurrentTimeMs", FormatString("1*return(1000)->abort()")));

    auto clientId = ClientKey::Intern(GetStringUuid());
    auto shmId = ShmKey::Intern(GetStringUuid());
    auto shmUnit = std::make_shared<ShmUnit>();
    shmUnit->id = shmId;

    // requestTimeoutMs=1000 -> soft deadline = 1000(base) + 1000 = 2000. reclaimable=true.
    memRefTable_.AddShmUnit(clientId, shmUnit, 1000, true);
    ASSERT_TRUE(memRefTable_.Contains(clientId, shmId));

    // Advance to 3000: past soft deadline 2000 -> moved to maybeExpiredShmTable_, not yet hard-reclaimed.
    currentTimeMs += fakeTickStep;
    currentTimeMs += fakeTickStep;
    currentTimeMs += fakeTickStep;
    memRefTable_.FlushMaybeExpiredQueue(currentTimeMs);
    ASSERT_TRUE(memRefTable_.Contains(clientId, shmId))
        << "shmUnit must remain in shmRefTable_ before the hard timeout";

    // Advance to 7000: soft deadline 2000 + hard timeout 5000 = 7000 -> hard reclaim triggers.
    currentTimeMs += fakeTickStep;
    currentTimeMs += fakeTickStep;
    currentTimeMs += fakeTickStep;
    currentTimeMs += fakeTickStep;
    memRefTable_.FlushMaybeExpiredQueue(currentTimeMs);
    ASSERT_FALSE(memRefTable_.Contains(clientId, shmId))
        << "reclaimable shmUnit must be hard-reclaimed after soft deadline + hard timeout";
}

// Hard reclaim must NOT touch a non-reclaimable shmUnit (Get's SHM fd-passing path), even after the
// hard timeout passed. The client owns its lifetime via DecreaseReference/Reconcile.
TEST_F(ObjRefTableTest, HardReclaimSkipsNonReclaimableShm)
{
    const uint64_t fakeTickStep = 1000UL;
    uint64_t currentTimeMs = 0;
    ASSERT_TRUE(inject::Set("shm_ref.GetCurrentTimeMs", FormatString("1*return(1000)->abort()")));

    auto clientId = ClientKey::Intern(GetStringUuid());
    auto shmId = ShmKey::Intern(GetStringUuid());
    auto shmUnit = std::make_shared<ShmUnit>();
    shmUnit->id = shmId;

    // reclaimable=false (default, SHM fd-passing path). soft deadline = 2000.
    memRefTable_.AddShmUnit(clientId, shmUnit, 1000, false);
    ASSERT_TRUE(memRefTable_.Contains(clientId, shmId));

    // Advance to 7000: well past soft deadline 2000 + hard timeout 5000, but reclaimable=false.
    for (int i = 0; i < 6; i++) {
        currentTimeMs += fakeTickStep;
    }
    memRefTable_.FlushMaybeExpiredQueue(currentTimeMs);
    ASSERT_TRUE(memRefTable_.Contains(clientId, shmId))
        << "non-reclaimable shmUnit must NOT be hard-reclaimed";
}

// When the hard reclaim timeout flag is 0, proactive reclaim is disabled (passive reconcile only).
TEST_F(ObjRefTableTest, HardReclaimDisabledWhenFlagZero)
{
    const uint64_t fakeTickStep = 1000UL;
    uint64_t currentTimeMs = 0;
    ASSERT_TRUE(inject::Set("shm_ref.GetCurrentTimeMs", FormatString("1*return(1000)->abort()")));

    auto clientId = ClientKey::Intern(GetStringUuid());
    auto shmId = ShmKey::Intern(GetStringUuid());
    auto shmUnit = std::make_shared<ShmUnit>();
    shmUnit->id = shmId;

    FLAGS_shm_ref_hard_reclaim_timeout_ms = 0;
    memRefTable_.AddShmUnit(clientId, shmUnit, 1000, true);
    ASSERT_TRUE(memRefTable_.Contains(clientId, shmId));

    // Advance far past any soft+hard window; with flag=0 nothing should be reclaimed.
    for (int i = 0; i < 10; i++) {
        currentTimeMs += fakeTickStep;
    }
    memRefTable_.FlushMaybeExpiredQueue(currentTimeMs);
    ASSERT_TRUE(memRefTable_.Contains(clientId, shmId))
        << "flag=0 must disable proactive hard reclaim";
    FLAGS_shm_ref_hard_reclaim_timeout_ms = 5000;  // restore default
}

// RecordMaybeExpiredShm hands items off through a lock-free staging queue that the flush tick
// drains before popping. Concurrent producers must not lose items in that hand-off: after one
// flush past every deadline, each client must hold all of its recorded shmIds.
TEST_F(ObjRefTableTest, RecordMaybeExpiredShmStagingHandoffUnderConcurrency)
{
    const size_t numOfClients = 8;
    const size_t numOfShmPerClient = 128;
    const int64_t requestTimeoutMs = 1000;

    std::vector<ClientKey> clientIds;
    std::vector<std::vector<ShmKey>> shmIds(numOfClients);
    for (size_t i = 0; i < numOfClients; i++) {
        clientIds.emplace_back(ClientKey::Intern(GetStringUuid()));
        for (size_t j = 0; j < numOfShmPerClient; j++) {
            shmIds[i].emplace_back(ShmKey::Intern(GetStringUuid()));
        }
    }

    ParallelFor(
        numOfClients * numOfShmPerClient,
        [this, &clientIds, &shmIds, numOfShmPerClient, requestTimeoutMs](size_t k) {
            size_t clientIndex = k / numOfShmPerClient;
            auto shmUnit = std::make_shared<ShmUnit>();
            shmUnit->id = shmIds[clientIndex][k % numOfShmPerClient];
            memRefTable_.AddShmUnit(clientIds[clientIndex], shmUnit, requestTimeoutMs);
        },
        numOfThreads_);

    memRefTable_.FlushMaybeExpiredQueue(std::numeric_limits<uint64_t>::max());

    for (size_t i = 0; i < numOfClients; i++) {
        std::vector<ShmKey> maybeExpiredShmIds;
        memRefTable_.GetMaybeExpiredShmIds(clientIds[i], maybeExpiredShmIds);
        std::unordered_set<ShmKey> maybeSet(maybeExpiredShmIds.begin(), maybeExpiredShmIds.end());
        ASSERT_EQ(maybeSet.size(), numOfShmPerClient);
        for (const auto &shmId : shmIds[i]) {
            ASSERT_EQ(maybeSet.count(shmId), 1) << "shmId lost during the staging hand-off";
        }
    }
}
}  // namespace ut
}  // namespace datasystem
