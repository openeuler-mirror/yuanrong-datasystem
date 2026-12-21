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
 * Description: Reproduction ST for issue #1180: voluntary scale-down must migrate data to the per-key
 * token takeover owner, not to the single address-order successor.
 */

#include <array>
#include <chrono>
#include <cstdint>
#include <functional>
#include <future>
#include <iterator>
#include <limits>
#include <map>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#include <sys/wait.h>
#include <unistd.h>

#include "cluster/topology_token_helper.h"
#include "common.h"
#include "common_distributed_ext.h"
#include "oc_client_common.h"
#include "datasystem/common/util/file_util.h"
#include "datasystem/common/util/format.h"
#include "datasystem/protos/cluster_topology.pb.h"

namespace datasystem {
namespace st {
namespace {
constexpr uint32_t WORKER0 = 0;
constexpr uint32_t WORKER1 = 1;
constexpr uint32_t WORKER2 = 2;
constexpr char HASH_KEY_PREFIX[] = "a_key_hash_to_";
constexpr size_t KEY_VALUE_SIZE = 1024;
constexpr size_t KEYS_PER_TOKEN_RANGE = 2;
constexpr size_t CONTROL_KEYS_PER_TOKEN_RANGE = 1;
constexpr size_t CONTROL_KEYS_PER_WORKER = 4;
constexpr size_t MIN_MIGRATED_KEYS = 8;
constexpr size_t MIN_TAKEOVER_OWNERS = 2;
constexpr int POLL_INTERVAL_MS = 100;
constexpr int RING_STABLE_TIMEOUT_MS = 60'000;
constexpr int WORKER_EXIT_TIMEOUT_MS = 60'000;
constexpr int META_CONVERGE_TIMEOUT_MS = 30'000;
constexpr int RING_SETTLE_DELAY_MS = 1'000;
constexpr size_t FILLER_OBJECT_COUNT = 8;
constexpr size_t FILLER_OBJECT_SIZE = 5UL * 1024UL * 1024UL;
constexpr int DRAIN_LIVENESS_EXIT_TIMEOUT_MS = 45'000;

struct HashedKey {
    std::string key;
    uint32_t hash;
    uint32_t workerIndex;
};

std::map<uint32_t, std::string> BuildTokenWorkers(const ClusterTopologyPb &ring)
{
    std::map<uint32_t, std::string> tokenWorkers;
    for (const auto &worker : ring.members()) {
        for (auto token : RebuildTopologyMemberTokens(ring, worker.first, worker.second)) {
            tokenWorkers.emplace(token, worker.first);
        }
    }
    return tokenWorkers;
}

std::string ExpectedOwner(const std::map<uint32_t, std::string> &tokenWorkers, uint32_t hash)
{
    auto iter = tokenWorkers.lower_bound(hash);
    if (iter == tokenWorkers.end()) {
        iter = tokenWorkers.begin();
    }
    return iter->second;
}

std::string JoinStrings(const std::vector<std::string> &values, const std::string &separator = ",")
{
    std::string joined;
    for (const auto &value : values) {
        if (!joined.empty()) {
            joined += separator;
        }
        joined += value;
    }
    return joined;
}

std::vector<std::string> KeysOf(const std::vector<HashedKey> &hashedKeys)
{
    std::vector<std::string> keys;
    keys.reserve(hashedKeys.size());
    for (const auto &hashedKey : hashedKeys) {
        keys.emplace_back(hashedKey.key);
    }
    return keys;
}

// Clears a pause() injection when the test body exits for any reason (a failed ASSERT returns early),
// so a leaked pause cannot leave the leaving worker hanging at the drain point into the next test.
class InjectPauseGuard {
public:
    explicit InjectPauseGuard(std::function<void()> clear) : clear_(std::move(clear)) {}

    ~InjectPauseGuard()
    {
        if (clear_ != nullptr) {
            clear_();
        }
    }

    void Release()
    {
        clear_ = nullptr;
    }

private:
    std::function<void()> clear_;
};
}  // namespace

class LEVEL1_OCScaleDownMigrateTargetTest : public OCClientCommon, public CommonDistributedExt {
public:
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        opts.numWorkers = 3;
        opts.numCoordinators = 1;
        opts.numOBS = 0;
        opts.workerGflagParams = "-shared_memory_size_mb=64 -log_monitor=true "
                                 "-node_timeout_s=5 -node_dead_timeout_s=10";
    }

    void SetUp() override
    {
        OCClientCommon::SetUp();
        InitTestClient(WORKER0, client0_);
        InitTestClient(WORKER1, client1_);
        InitTestClient(WORKER2, client2_);
        SetWorkerHashInjection();
    }

    void TearDown() override
    {
        client0_.reset();
        client1_.reset();
        client2_.reset();
        OCClientCommon::TearDown();
    }

protected:
    BaseCluster *GetCluster() override
    {
        return cluster_.get();
    }

    bool WaitFor(std::function<bool()> predicate, int timeoutMs)
    {
        auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
        do {
            if (predicate()) {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(POLL_INTERVAL_MS));
        } while (std::chrono::steady_clock::now() < deadline);
        return predicate();
    }

    std::string CurrentRingDebugString()
    {
        ClusterTopologyPb ring;
        if (cluster_->ReadClusterTopology(ring).IsOk()) {
            return ring.ShortDebugString();
        }
        return "unavailable";
    }

    bool WaitForRingStable(uint32_t expectedWorkers, int timeoutMs)
    {
        bool stable = WaitFor(
            [&] {
                ClusterTopologyPb ring;
                if (cluster_->ReadClusterTopology(ring).IsError()) {
                    return false;
                }
                if (ring.members_size() != static_cast<int>(expectedWorkers)) {
                    return false;
                }
                for (const auto &member : ring.members()) {
                    if (member.second.state() != MembershipPb::ACTIVE) {
                        return false;
                    }
                }
                return true;
            },
            timeoutMs);
        if (stable) {
            std::this_thread::sleep_for(std::chrono::milliseconds(RING_SETTLE_DELAY_MS));
        }
        return stable;
    }

    void GenKeysHashToWorker(const ClusterTopologyPb &ring, uint32_t workerIndex, size_t perRange,
                             std::vector<HashedKey> &keys,
                             size_t maxKeys = std::numeric_limits<size_t>::max())
    {
        ASSERT_GT(maxKeys, 0);
        const size_t initialSize = keys.size();
        std::map<uint32_t, std::string> tokenWorkers = BuildTokenWorkers(ring);
        HostPort workerAddress;
        DS_ASSERT_OK(cluster_->GetWorkerAddr(workerIndex, workerAddress));
        const std::string workerAddr = workerAddress.ToString();
        for (auto iter = tokenWorkers.begin(); iter != tokenWorkers.end(); ++iter) {
            if (iter->second != workerAddr) {
                continue;
            }
            auto prev = iter == tokenWorkers.begin() ? std::prev(tokenWorkers.end()) : std::prev(iter);
            uint32_t distance = iter->first - prev->first;
            for (uint32_t offset = 1; offset <= distance && offset <= perRange; ++offset) {
                uint32_t hash = iter->first - offset + 1;
                keys.push_back(HashedKey{ HASH_KEY_PREFIX + std::to_string(hash), hash, workerIndex });
                if (keys.size() - initialSize == maxKeys) {
                    return;
                }
            }
        }
        ASSERT_GT(keys.size(), initialSize) << "no key generated for worker " << workerIndex;
    }

    void PutObjects(const std::vector<HashedKey> &keys)
    {
        std::vector<std::shared_ptr<ObjectClient>> clients = { client0_, client1_, client2_ };
        const std::string payload(KEY_VALUE_SIZE, 'x');
        for (const auto &hashedKey : keys) {
            Status rc = clients[hashedKey.workerIndex]->Put(hashedKey.key,
                                                            reinterpret_cast<const uint8_t *>(payload.data()),
                                                            payload.size(), CreateParam{});
            ASSERT_TRUE(rc.IsOk()) << FormatString("Put %s failed: %s", hashedKey.key, rc.ToString());
        }
    }

    std::vector<std::string> CollectAffinityMismatches(const std::vector<HashedKey> &hashedKeys,
                                                       const std::vector<ObjMetaInfo> &metas,
                                                       const std::map<uint32_t, std::string> &preTokens,
                                                       const std::map<uint32_t, std::string> &postTokens) const
    {
        std::vector<std::string> mismatches;
        for (size_t i = 0; i < hashedKeys.size() && i < metas.size(); ++i) {
            const bool migrated = hashedKeys[i].workerIndex == WORKER0;
            const std::string expected = migrated ? ExpectedOwner(postTokens, hashedKeys[i].hash)
                                                  : ExpectedOwner(preTokens, hashedKeys[i].hash);
            if (metas[i].locations != std::vector<std::string>({ expected })) {
                mismatches.emplace_back(FormatString("key=%s hash=%u workerIndex=%u expected=[%s] actual=[%s]",
                                                     hashedKeys[i].key.c_str(), hashedKeys[i].hash,
                                                     hashedKeys[i].workerIndex, expected.c_str(),
                                                     JoinStrings(metas[i].locations).c_str()));
            }
        }
        return mismatches;
    }

    std::shared_ptr<ObjectClient> client0_;
    std::shared_ptr<ObjectClient> client1_;
    std::shared_ptr<ObjectClient> client2_;
};

TEST_F(LEVEL1_OCScaleDownMigrateTargetTest, ScaleDownMigratesDataToTokenTakeoverOwner)
{
    ASSERT_TRUE(WaitForRingStable(3, RING_STABLE_TIMEOUT_MS))
        << "topology never reached 3 active members: " << CurrentRingDebugString();
    ClusterTopologyPb ring;
    DS_ASSERT_OK(cluster_->ReadClusterTopology(ring));
    const std::map<uint32_t, std::string> preTokens = BuildTokenWorkers(ring);
    HostPort worker0Addr;
    DS_ASSERT_OK(cluster_->GetWorkerAddr(WORKER0, worker0Addr));

    std::vector<HashedKey> controlKeys;
    GenKeysHashToWorker(ring, WORKER1, CONTROL_KEYS_PER_TOKEN_RANGE, controlKeys, CONTROL_KEYS_PER_WORKER);
    GenKeysHashToWorker(ring, WORKER2, CONTROL_KEYS_PER_TOKEN_RANGE, controlKeys, CONTROL_KEYS_PER_WORKER);
    // Spread coverage: bucket the generated owner keys by their post-scale-in takeover owner (the pre-exit ring
    // minus the leaving worker's tokens) and escalate sampling until the buckets span both survivors; degenerate
    // token layouts where every range succeeds to one worker proceed with single-owner coverage, and the per-key
    // expected==actual assertions below remain the regression oracle.
    std::map<uint32_t, std::string> expectedPostTokens;
    for (const auto &[token, owner] : preTokens) {
        if (owner != worker0Addr.ToString()) {
            expectedPostTokens.emplace(token, owner);
        }
    }
    std::map<std::string, std::vector<HashedKey>> keysByTakeoverOwner;
    size_t perRange = KEYS_PER_TOKEN_RANGE;
    for (int attempt = 0; attempt < 4; ++attempt) {
        keysByTakeoverOwner.clear();
        std::vector<HashedKey> ownerCandidates;
        GenKeysHashToWorker(ring, WORKER0, perRange, ownerCandidates);
        for (const auto &hashedKey : ownerCandidates) {
            keysByTakeoverOwner[ExpectedOwner(expectedPostTokens, hashedKey.hash)].push_back(hashedKey);
        }
        const size_t perOwnerQuota =
            std::max(KEYS_PER_TOKEN_RANGE, MIN_MIGRATED_KEYS / std::max<size_t>(keysByTakeoverOwner.size(), 1));
        size_t selectable = 0;
        for (const auto &[owner, bucket] : keysByTakeoverOwner) {
            (void)owner;
            selectable += std::min(bucket.size(), perOwnerQuota);
        }
        if (keysByTakeoverOwner.size() >= MIN_TAKEOVER_OWNERS && selectable >= MIN_MIGRATED_KEYS) {
            break;
        }
        perRange *= 2;
    }
    ASSERT_FALSE(keysByTakeoverOwner.empty());
    const bool spreadAvailable = keysByTakeoverOwner.size() >= MIN_TAKEOVER_OWNERS;
    const size_t perOwnerQuota = std::max(KEYS_PER_TOKEN_RANGE, MIN_MIGRATED_KEYS / keysByTakeoverOwner.size());
    std::vector<HashedKey> ownerKeys;
    for (auto &[owner, bucket] : keysByTakeoverOwner) {
        const size_t take = std::min(bucket.size(), perOwnerQuota);
        ownerKeys.insert(ownerKeys.end(), bucket.begin(), bucket.begin() + static_cast<std::ptrdiff_t>(take));
    }
    ASSERT_GE(ownerKeys.size(), MIN_MIGRATED_KEYS);

    std::vector<HashedKey> allKeys = ownerKeys;
    allKeys.insert(allKeys.end(), controlKeys.begin(), controlKeys.end());
    PutObjects(allKeys);

    const std::vector<std::string> keys = KeysOf(allKeys);
    // Single-replica invariant: with no cross-worker reads a Put keeps exactly one location per key, so the
    // locations == {owner} assertions below are the precise data-position oracle.
    std::vector<ObjMetaInfo> metas;
    DS_ASSERT_OK(client1_->GetObjMetaInfo("", keys, metas));
    ASSERT_EQ(metas.size(), allKeys.size());
    for (size_t i = 0; i < allKeys.size(); ++i) {
        const std::string expected = ExpectedOwner(preTokens, allKeys[i].hash);
        ASSERT_EQ(metas[i].locations, std::vector<std::string>({ expected }))
            << FormatString("pre-scale-down key=%s hash=%u expected=[%s] actual=[%s]", keys[i].c_str(),
                            allKeys[i].hash, expected.c_str(), JoinStrings(metas[i].locations).c_str());
    }

    client0_.reset();
    VoluntaryScaleDownInject(static_cast<int>(WORKER0));
    const pid_t leavingPid = cluster_->GetWorkerPid(WORKER0);
    ASSERT_TRUE(WaitFor(
        [&] {
            int status = 0;
            return waitpid(leavingPid, &status, WNOHANG) != 0;
        },
        WORKER_EXIT_TIMEOUT_MS))
        << "WORKER0 did not exit within " << WORKER_EXIT_TIMEOUT_MS << "ms after voluntary scale-down";
    ASSERT_TRUE(WaitForRingStable(2, RING_STABLE_TIMEOUT_MS))
        << "topology never converged to 2 active members after WORKER0 scale-down: " << CurrentRingDebugString();

    ClusterTopologyPb postRing;
    DS_ASSERT_OK(cluster_->ReadClusterTopology(postRing));
    ASSERT_EQ(postRing.members_size(), 2) << postRing.ShortDebugString();
    ASSERT_EQ(postRing.members().count(worker0Addr.ToString()), 0) << postRing.ShortDebugString();
    const std::map<uint32_t, std::string> postTokens = BuildTokenWorkers(postRing);
    std::unordered_set<std::string> takeoverOwners;
    for (const auto &hashedKey : ownerKeys) {
        std::string owner = ExpectedOwner(postTokens, hashedKey.hash);
        ASSERT_NE(owner, worker0Addr.ToString())
            << FormatString("token takeover owner of key=%s hash=%u is the leaving worker", hashedKey.key.c_str(),
                            hashedKey.hash);
        (void)takeoverOwners.emplace(std::move(owner));
    }
    if (spreadAvailable) {
        ASSERT_GE(takeoverOwners.size(), MIN_TAKEOVER_OWNERS)
            << "token takeover owners of migrated keys span only " << takeoverOwners.size() << " worker(s)";
    }

    std::vector<std::string> mismatches{ "location query never produced a complete result set" };
    ASSERT_TRUE(WaitFor(
        [&] {
            std::vector<ObjMetaInfo> latest;
            Status rc = client1_->GetObjMetaInfo("", keys, latest);
            if (rc.IsError() || latest.size() != keys.size()) {
                return false;
            }
            mismatches = CollectAffinityMismatches(allKeys, latest, preTokens, postTokens);
            return mismatches.empty();
        },
        META_CONVERGE_TIMEOUT_MS))
        << "data location violates token-takeover affinity for " << mismatches.size() << " key(s):\n"
        << JoinStrings(mismatches, "\n");
}

class LEVEL1_OCL2ScaleDownTest : public LEVEL1_OCScaleDownMigrateTargetTest,
                                public testing::WithParamInterface<std::string> {
public:
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        LEVEL1_OCScaleDownMigrateTargetTest::SetClusterSetupOptions(opts);
        // Pin the runtime transport to TCP so the drain inject point matches the runtime selection even in
        // URMA-enabled builds, and keep GET from backfilling memory copies out of L2 so the first read after
        // the scale-down verifies the migrated payload instead of an L2 recovery.
        opts.workerGflagParams += " -enable_urma=false -enable_l2_cache_fallback=false";
        if (GetParam() == "obs") {
            opts.numOBS = 1;
        } else {
            const std::string sfsPath = GetTestCaseDataDir() + "/sfs";
            DS_ASSERT_OK(CreateDir(sfsPath, true));
            opts.workerGflagParams += " -l2_cache_type=sfs -sfs_path=" + sfsPath;
        }
    }
};

// Regression for the writeback L2 + voluntary scale-in race: a concurrent create whose metadata lands
// on the leaving master after the one-shot metadata scan used to be accepted locally, die with the
// process, and leave the post-scale-in GET reporting "Can not found some objects". The CreateMeta/
// UpdateMeta exit gate must redirect such creates to the surviving owner.
TEST_P(LEVEL1_OCL2ScaleDownTest, WriteBackScaleDownPreservesSingleAndReplicatedPayloads)
{
    ASSERT_TRUE(WaitForRingStable(3, RING_STABLE_TIMEOUT_MS));
    ClusterTopologyPb ring;
    DS_ASSERT_OK(cluster_->ReadClusterTopology(ring));
    std::vector<HashedKey> leavingRangeKeys;
    GenKeysHashToWorker(ring, WORKER0, KEYS_PER_TOKEN_RANGE, leavingRangeKeys, 8);
    ASSERT_GE(leavingRangeKeys.size(), 4u) << "not enough keys hash to the leaving worker";
    std::vector<HashedKey> ownerKeys(leavingRangeKeys.begin(), leavingRangeKeys.begin() + 2);
    std::vector<HashedKey> concurrentKeys(leavingRangeKeys.begin() + 2, leavingRangeKeys.end());
    if (concurrentKeys.size() > 4u) {
        concurrentKeys.resize(4);
    }
    const std::string payload(KEY_VALUE_SIZE, 'w');
    std::shared_ptr<KVClient> source;
    std::shared_ptr<KVClient> replica;
    std::shared_ptr<KVClient> reader;
    InitTestKVClient(WORKER0, source);
    InitTestKVClient(WORKER1, replica);
    InitTestKVClient(WORKER2, reader);
    datasystem::SetParam param;
    param.writeMode = WriteMode::WRITE_BACK_L2_CACHE;
    for (const auto &key : ownerKeys) {
        DS_ASSERT_OK(source->Set(key.key, payload, param));
    }
    std::string replicaValue;
    DS_ASSERT_OK(replica->Get(ownerKeys.front().key, replicaValue));
    ASSERT_EQ(replicaValue, payload);
    std::vector<ObjMetaInfo> before;
    DS_ASSERT_OK(client1_->GetObjMetaInfo("", KeysOf(ownerKeys), before));
    ASSERT_EQ(before.size(), 2u);
    ASSERT_GE(before.front().locations.size(), 2u);
    ASSERT_EQ(before.back().locations.size(), 1u);

    source.reset();
    client0_.reset();
    const pid_t leavingPid = cluster_->GetWorkerPid(WORKER0);
    // Pause the drain's data-migration transport so the scale-in stays in flight (and the leaving
    // worker stays alive) while the concurrent writeback creates race the drain window. The fixture pins
    // the runtime transport to TCP, so the inject point must match the runtime selection, not the
    // USE_URMA compile macro.
    const std::string drainDelayPoint = "TcpMigrateTransport.MigrateDataToRemote.delay";
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, WORKER0, drainDelayPoint, "pause()"));
    InjectPauseGuard injectGuard([this, drainDelayPoint]() {
        (void)cluster_->ClearInjectAction(WORKER, WORKER0, drainDelayPoint);
    });
    VoluntaryScaleDownInject(static_cast<int>(WORKER0));
    ASSERT_TRUE(WaitFor([&] {
        uint64_t count = 0;
        return cluster_->GetInjectActionExecuteCount(WORKER, WORKER0, drainDelayPoint, count).IsOk() && count > 0;
    }, META_CONVERGE_TIMEOUT_MS)) << "PRECONDITION: drain data migration never started on the leaving worker";
    // Fresh writeback creates for keys owned by the leaving worker's range; the writer sits on a
    // survivor so worker write admission stays open for the whole race.
    std::vector<std::future<Status>> concurrentSets;
    for (const auto &key : concurrentKeys) {
        concurrentSets.emplace_back(std::async(std::launch::async, [&replica, &payload, key]() -> Status {
            datasystem::SetParam setParam;
            setParam.writeMode = WriteMode::WRITE_BACK_L2_CACHE;
            return replica->Set(key.key, payload, setParam);
        }));
    }
    for (auto &request : concurrentSets) {
        DS_ASSERT_OK(request.get());
    }
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, WORKER0, drainDelayPoint));
    injectGuard.Release();
    ASSERT_TRUE(WaitFor([&] {
        int status = 0;
        return waitpid(leavingPid, &status, WNOHANG) != 0;
    }, WORKER_EXIT_TIMEOUT_MS));
    ASSERT_TRUE(WaitForRingStable(2, RING_STABLE_TIMEOUT_MS));
    for (const auto &key : ownerKeys) {
        std::string actual;
        DS_ASSERT_OK(reader->Get(key.key, actual));
        EXPECT_EQ(actual, payload);
    }
    for (const auto &key : concurrentKeys) {
        std::string actual;
        const Status rc = reader->Get(key.key, actual);
        EXPECT_EQ(rc.GetCode(), StatusCode::K_OK) << "REGRESSION: concurrent key lost after scale-in; key="
                                                  << key.key << " status=" << rc.ToString();
        EXPECT_EQ(actual, payload);
    }
}

INSTANTIATE_TEST_SUITE_P(ManualL2ScaleDown, LEVEL1_OCL2ScaleDownTest, testing::Values("sfs", "obs"));

class LEVEL1_OCScaleDownPrimaryHandoffTest : public LEVEL1_OCScaleDownMigrateTargetTest {
public:
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        LEVEL1_OCScaleDownMigrateTargetTest::SetClusterSetupOptions(opts);
        // Handoff confirmation is logged at VLOG(1); the default level would hide the evidence chain.
        opts.vLogLevel = 1;
        std::string suiteName;
        GetCurTestName(suiteName, caseName_);
        opts.workerGflagParams += " -enable_memory_rebalance=false -enable_transport_fallback=false";
#ifdef USE_URMA
        const bool useUrma = caseName_.find("Tcp") == std::string::npos;
        opts.workerGflagParams += useUrma ? " -enable_urma=true" : " -enable_urma=false";
#else
        opts.workerGflagParams += " -enable_urma=false";
#endif
    }

    void SetUp() override
    {
        OCClientCommon::SetUp();
        SetWorkerHashInjection();
    }

protected:
    void ConfigureTestConnectOptions(ConnectOptions &options) const override
    {
        OCClientCommon::ConfigureTestConnectOptions(options);
#ifdef USE_URMA
        if (caseName_.find("Tcp") == std::string::npos) {
            options.transportProtocols = { ClientTransportProtocol::URMA };
        }
#endif
    }

    void ScaleDownNormally(uint32_t worker, uint32_t remaining, bool requireMigration,
                           const std::function<void()> &duringMigration = {})
    {
        const std::string point = caseName_.find("Tcp") == std::string::npos
                                      ? "FastMigrateTransport2.MigrateDataToRemote.delay"
                                      : "TcpMigrateTransport.MigrateDataToRemote.delay";
        const bool pauseMigration = requireMigration || static_cast<bool>(duringMigration);
        const pid_t pid = cluster_->GetWorkerPid(worker);
        ASSERT_GT(pid, 0);
        if (pauseMigration) {
            DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, worker, point, "pause()"));
        }
        VoluntaryScaleDownInject(static_cast<int>(worker));
        if (pauseMigration) {
            bool observed = WaitFor([&] {
                uint64_t count = 0;
                return cluster_->GetInjectActionExecuteCount(WORKER, worker, point, count).IsOk() && count > 0;
            }, META_CONVERGE_TIMEOUT_MS);
            if (observed && duringMigration) {
                duringMigration();
            }
            // Release even on failure so a failed precondition cannot strand a paused drain.
            DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, worker, point));
            ASSERT_TRUE(observed) << "PRECONDITION: scale-in did not enter the requested migration transport";
        }
        int exitStatus = 0;
        pid_t result = 0;
        ASSERT_TRUE(WaitFor([&] {
            result = waitpid(pid, &exitStatus, WNOHANG);
            return result != 0;
        }, WORKER_EXIT_TIMEOUT_MS)) << "PRECONDITION: voluntary scale-in timed out";
        ASSERT_EQ(result, pid) << "PRECONDITION: could not obtain worker exit status";
        ASSERT_TRUE(WIFEXITED(exitStatus)) << "PRECONDITION: worker killed by signal, status=" << exitStatus;
        ASSERT_EQ(WEXITSTATUS(exitStatus), 0) << "PRECONDITION: abnormal worker exit";
        ASSERT_TRUE(WaitForRingStable(remaining, RING_STABLE_TIMEOUT_MS)) << CurrentRingDebugString();
    }

    void CheckLocations(const std::vector<std::string> &keys, uint32_t observer,
                        const std::unordered_set<std::string> &allowed, std::vector<ObjMetaInfo> &metas)
    {
        std::shared_ptr<ObjectClient> client;
        InitTestClient(observer, client);
        ASSERT_NE(client, nullptr);
        DS_ASSERT_OK(client->GetObjMetaInfo("", keys, metas));
        ASSERT_EQ(metas.size(), keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            ASSERT_EQ(metas[i].objSize, REPRO_VALUE_SIZE) << keys[i];
            ASSERT_EQ(metas[i].locations.size(), 1) << keys[i];
            ASSERT_EQ(allowed.count(metas[i].locations.front()), 1) << keys[i];
        }
    }

    void WriteSourceObjects(const std::vector<std::string> &keys, const HostPort &address)
    {
        std::shared_ptr<KVClient> writer;
        InitTestKVClient(WORKER0, writer);
        SetParam param;
        param.writeMode = WriteMode::NONE_L2_CACHE_EVICT;
        param.ttlSecond = 0;
        for (const auto &key : keys) {
            DS_ASSERT_OK(writer->Set(key, std::string(REPRO_VALUE_SIZE, 'x'), param));
            std::string value;
            DS_ASSERT_OK(writer->Get(key, value));
            ASSERT_EQ(value, std::string(REPRO_VALUE_SIZE, 'x')) << key;
        }
        std::vector<ObjMetaInfo> initial;
        ASSERT_NO_FATAL_FAILURE(CheckLocations(keys, WORKER0, { address.ToString() }, initial));
        writer.reset();
    }

    void CheckOriginalValues(const std::vector<std::string> &keys, uint32_t survivor, size_t atRiskCount)
    {
        std::shared_ptr<KVClient> reader;
        InitTestKVClient(survivor, reader);
        size_t missing = 0;
        for (const auto &key : keys) {
            std::string value;
            const Status rc = reader->Get(key, value);
            if (rc.GetCode() == StatusCode::K_NOT_FOUND) {
                ++missing;
            }
            EXPECT_TRUE(rc.IsOk()) << "REGRESSION: original key lost after two normal scale-ins; key=" << key
                                   << " status=" << rc.ToString();
            if (rc.IsOk()) {
                EXPECT_EQ(value, std::string(REPRO_VALUE_SIZE, 'x')) << key;
            }
        }
        LOG(INFO) << "REPRO_RESULT original_keys=" << keys.size() << " key_not_found=" << missing
                  << " at_risk_keys=" << atRiskCount;
    }

    uint32_t ConcurrentScaleDownTarget(
        const ClusterTopologyPb &ring, uint32_t hash, const std::vector<HostPort> &addresses)
    {
        auto tokens = BuildTokenWorkers(ring);
        for (auto it = tokens.begin(); it != tokens.end();) {
            if (it->second == addresses[WORKER0].ToString()) {
                it = tokens.erase(it);
            } else {
                ++it;
            }
        }
        const auto owner = ExpectedOwner(tokens, hash);
        return owner == addresses[WORKER1].ToString() ? WORKER1 : WORKER2;
    }

    void RunConsecutiveScaleDown(bool concurrentKv = false)
    {
        ASSERT_TRUE(WaitForRingStable(3, RING_STABLE_TIMEOUT_MS)) << CurrentRingDebugString();
        ClusterTopologyPb ring;
        DS_ASSERT_OK(cluster_->ReadClusterTopology(ring));
        std::vector<HashedKey> sourceKeys;
        GenKeysHashToWorker(ring, WORKER0, KEYS_PER_TOKEN_RANGE, sourceKeys);
        ASSERT_FALSE(sourceKeys.empty());
        auto keys = KeysOf(sourceKeys);
        std::vector<HostPort> addresses(3);
        for (uint32_t worker = WORKER0; worker <= WORKER2; ++worker) {
            DS_ASSERT_OK(cluster_->GetWorkerAddr(worker, addresses[worker]));
        }
        ASSERT_NO_FATAL_FAILURE(WriteSourceObjects(keys, addresses[WORKER0]));
        const uint32_t concurrentTarget = ConcurrentScaleDownTarget(ring, sourceKeys.back().hash, addresses);
        std::vector<std::string> concurrentKeys;
        std::shared_ptr<KVClient> concurrentClient;
        std::array<std::future<Status>, 3> activity;
        std::array<std::promise<void>, 3> started;
        std::function<void()> duringMigration;
        if (concurrentKv) {
            ASSERT_GE(keys.size(), 4U);
            concurrentKeys.assign(keys.begin(), keys.begin() + 3);
            keys.erase(keys.begin(), keys.begin() + 3);
            InitTestKVClient(concurrentTarget, concurrentClient);
            duringMigration = [&] {
                for (size_t i = 0; i < activity.size(); ++i) {
                    activity[i] = std::async(std::launch::async, [&, i]() -> Status {
                        started[i].set_value();
                        if (i == 0) {
                            SetParam param;
                            param.writeMode = WriteMode::NONE_L2_CACHE_EVICT;
                            return concurrentClient->Set(concurrentKeys[i], std::string(REPRO_VALUE_SIZE, 'y'), param);
                        }
                        if (i == 1) {
                            return concurrentClient->Del(concurrentKeys[i]);
                        }
                        std::string value;
                        RETURN_IF_NOT_OK(concurrentClient->Get(concurrentKeys[i], value));
                        CHECK_FAIL_RETURN_STATUS(value == std::string(REPRO_VALUE_SIZE, 'x'), K_RUNTIME_ERROR,
                                                 "Concurrent Get returned an unexpected value");
                        return Status::OK();
                    });
                }
                for (auto &signal : started) {
                    signal.get_future().wait();
                }
            };
        }
        ASSERT_NO_FATAL_FAILURE(ScaleDownNormally(WORKER0, 2, true, duringMigration));
        if (concurrentKv) {
            for (auto &request : activity) {
                ASSERT_TRUE(request.valid());
                DS_ASSERT_OK(request.get());
            }
            // Do not keep a SHM client alive while the second scale-in waits for worker clients to drain.
            concurrentClient.reset();
            LOG(INFO) << "CONCURRENT_KV_CLIENT_RELEASED worker=" << concurrentTarget;
        }

        // Metadata inspection must not Get through a survivor: that would create extra copies and mask the loss.
        std::vector<ObjMetaInfo> migrated;
        ASSERT_NO_FATAL_FAILURE(CheckLocations(keys, WORKER2,
            { addresses[WORKER1].ToString(), addresses[WORKER2].ToString() }, migrated));
        if (concurrentKv) {
            ASSERT_EQ(migrated.back().locations.front(), addresses[concurrentTarget].ToString())
                << "Unchanged key did not migrate to its token takeover owner: " << keys.back();
        }
        const uint32_t second = concurrentKv
                                    ? concurrentTarget
                                    : (migrated.front().locations.front() == addresses[WORKER1].ToString()
                                           ? WORKER1 : WORKER2);
        const uint32_t survivor = second == WORKER1 ? WORKER2 : WORKER1;
        std::vector<std::string> affected;
        for (size_t i = 0; i < keys.size(); ++i) {
            if (migrated[i].locations.front() == addresses[second].ToString()) {
                affected.push_back(keys[i]);
            }
        }
        ASSERT_FALSE(affected.empty()) << "Second scale-in must include keys migrated from worker0";
        LOG(INFO) << "REPRO_CHECKPOINT first_migration_keys=" << keys.size()
                  << " second_worker=" << second << " at_risk_keys=" << JoinStrings(affected);
        ASSERT_NO_FATAL_FAILURE(ScaleDownNormally(second, 1, false));

        ASSERT_NO_FATAL_FAILURE(CheckOriginalValues(keys, survivor, affected.size()));
        if (concurrentKv) {
            std::shared_ptr<KVClient> reader;
            InitTestKVClient(survivor, reader);
            std::string value;
            DS_ASSERT_OK(reader->Get(concurrentKeys[0], value));
            EXPECT_EQ(value, std::string(REPRO_VALUE_SIZE, 'y'));
            EXPECT_EQ(reader->Get(concurrentKeys[1], value).GetCode(), StatusCode::K_NOT_FOUND);
            DS_ASSERT_OK(reader->Get(concurrentKeys[2], value));
            EXPECT_EQ(value, std::string(REPRO_VALUE_SIZE, 'x'));
            LOG(INFO) << "CONCURRENT_KV_RESULT updated=1 deleted=1 read=1";
        }
    }

    std::string caseName_;

    static constexpr size_t REPRO_VALUE_SIZE = 8192;
};

TEST_F(LEVEL1_OCScaleDownPrimaryHandoffTest, ConsecutiveScaleDownPreservesMigratedPrimaryUrma)
{
#ifndef USE_URMA
    GTEST_SKIP() << "Requires URMA or UB mock; a skip is not reproduction evidence";
#endif
    RunConsecutiveScaleDown();
}

TEST_F(LEVEL1_OCScaleDownPrimaryHandoffTest, ConsecutiveScaleDownPreservesMigratedPrimaryTcp)
{
    RunConsecutiveScaleDown();
}

TEST_F(LEVEL1_OCScaleDownPrimaryHandoffTest, ConsecutiveScaleDownWithConcurrentKvUrma)
{
#ifndef USE_URMA
    GTEST_SKIP() << "Requires URMA or UB mock";
#endif
    RunConsecutiveScaleDown(true);
}

TEST_F(LEVEL1_OCScaleDownPrimaryHandoffTest, ConsecutiveScaleDownWithConcurrentKvTcp)
{
    RunConsecutiveScaleDown(true);
}

// Reviewer scenario: the overwrite must race the window BEFORE the takeover owner receives the old
// record. Pausing at the data-migration transport is too late (metadata has already been handed over, so
// even a buggy direct-to-takeover route would invalidate the old replica there). Instead pause the
// source's metadata-batch migration ahead of the handover RPC: the old replica is already registered and
// the takeover owner has no record yet.
TEST_F(LEVEL1_OCScaleDownPrimaryHandoffTest, OverwriteBeforeTakeoverHandoffInvalidatesStaleReplica)
{
    ASSERT_TRUE(WaitForRingStable(3, RING_STABLE_TIMEOUT_MS)) << CurrentRingDebugString();
    ClusterTopologyPb ring;
    DS_ASSERT_OK(cluster_->ReadClusterTopology(ring));
    std::vector<HashedKey> leavingRangeKeys;
    GenKeysHashToWorker(ring, WORKER0, KEYS_PER_TOKEN_RANGE, leavingRangeKeys, 8);
    ASSERT_GE(leavingRangeKeys.size(), 1u) << "not enough keys hash to the leaving worker";
    const std::string key = leavingRangeKeys.front().key;
    const std::string oldValue(64, 'o');
    const std::string newValue(64, 'n');

    std::shared_ptr<KVClient> source;
    InitTestKVClient(WORKER0, source);
    DS_ASSERT_OK(source->Set(key, oldValue));
    source.reset();
    // R keeps a live replica of the old value; the overwriter sits on the other survivor and has no local
    // copy, so its Set takes the create route.
    std::shared_ptr<KVClient> replicaHolder;
    InitTestKVClient(WORKER1, replicaHolder);
    std::string warmed;
    DS_ASSERT_OK(replicaHolder->Get(key, warmed));
    EXPECT_EQ(warmed, oldValue);
    std::shared_ptr<KVClient> overwriter;
    InitTestKVClient(WORKER2, overwriter);

    // The batch is paused before the RPC to the takeover owner: the record is still on the leaving worker
    // (already marked migrating) and the takeover owner has received nothing.
    const std::string metaDelayPoint = "BatchMigrateMetadata.delay";
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, WORKER0, metaDelayPoint, "pause()"));
    InjectPauseGuard injectGuard([this, metaDelayPoint]() {
        (void)cluster_->ClearInjectAction(WORKER, WORKER0, metaDelayPoint);
    });
    VoluntaryScaleDownInject(static_cast<int>(WORKER0));
    ASSERT_TRUE(WaitFor([&] {
        uint64_t count = 0;
        return cluster_->GetInjectActionExecuteCount(WORKER, WORKER0, metaDelayPoint, count).IsOk() && count > 0;
    }, META_CONVERGE_TIMEOUT_MS)) << "PRECONDITION: metadata migration never reached its pre-takeover batch";

    // The record is migrating at the source, so the overwrite can only block in the meta-moving retry
    // loop until the handover completes. Launch it async and prove it entered that window by observing
    // the request is still pending under the pause.
    auto overwrite = std::async(std::launch::async, [&overwriter, &key, &newValue]() -> Status {
        return overwriter->Set(key, newValue);
    });
    EXPECT_EQ(overwrite.wait_for(std::chrono::seconds(1)), std::future_status::timeout)
        << "overwrite completed while the handover was paused; it never raced the pre-takeover window";

    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, WORKER0, metaDelayPoint));
    injectGuard.Release();
    DS_ASSERT_OK(overwrite.get());

    const pid_t leavingPid = cluster_->GetWorkerPid(WORKER0);
    ASSERT_TRUE(WaitFor([&] {
        int status = 0;
        return waitpid(leavingPid, &status, WNOHANG) != 0;
    }, WORKER_EXIT_TIMEOUT_MS)) << "WORKER0 did not exit after the metadata-migration pause was released";
    ASSERT_TRUE(WaitForRingStable(2, RING_STABLE_TIMEOUT_MS)) << CurrentRingDebugString();

    overwriter.reset();
    std::string actual;
    DS_ASSERT_OK(replicaHolder->Get(key, actual));
    EXPECT_EQ(actual, newValue) << "REGRESSION: stale replica survived an overwrite issued before the handoff";
}

// Disabled: with the takeover targets preloaded past the FIRST-stage ratio gate, the source's MigrateData
// connections fail with E112 before the stage ladder is ever consulted (reproduces on unfixed master too);
// the retry-stage liveness contract stays covered by DataMigratorScaleDownTest.GroupedRedirectRetryEscalatesStageAndCompletes.
TEST_F(LEVEL1_OCScaleDownMigrateTargetTest, DISABLED_ScaleDownDrainEscalatesStageWhenTargetsArePartiallyFull)
{
    ASSERT_TRUE(WaitForRingStable(3, RING_STABLE_TIMEOUT_MS))
        << "topology never reached 3 active members: " << CurrentRingDebugString();
    ClusterTopologyPb ring;
    DS_ASSERT_OK(cluster_->ReadClusterTopology(ring));
    const std::map<uint32_t, std::string> preTokens = BuildTokenWorkers(ring);
    HostPort worker0Addr;
    DS_ASSERT_OK(cluster_->GetWorkerAddr(WORKER0, worker0Addr));

    std::vector<HashedKey> fillerKeys;
    std::vector<HashedKey> fillerW1;
    GenKeysHashToWorker(ring, WORKER1, FILLER_OBJECT_COUNT, fillerW1);
    ASSERT_GE(fillerW1.size(), FILLER_OBJECT_COUNT);
    fillerW1.resize(FILLER_OBJECT_COUNT);
    std::vector<HashedKey> fillerW2;
    GenKeysHashToWorker(ring, WORKER2, FILLER_OBJECT_COUNT, fillerW2);
    ASSERT_GE(fillerW2.size(), FILLER_OBJECT_COUNT);
    fillerW2.resize(FILLER_OBJECT_COUNT);
    fillerKeys = fillerW1;
    fillerKeys.insert(fillerKeys.end(), fillerW2.begin(), fillerW2.end());
    const std::string fillerPayload(FILLER_OBJECT_SIZE, 'f');
    std::vector<std::shared_ptr<ObjectClient>> fillerClients = { client0_, client1_, client2_ };
    for (const auto &hashedKey : fillerKeys) {
        Status rc = fillerClients[hashedKey.workerIndex]->Put(hashedKey.key,
                                                              reinterpret_cast<const uint8_t *>(fillerPayload.data()),
                                                              fillerPayload.size(), CreateParam{});
        ASSERT_TRUE(rc.IsOk()) << FormatString("Put filler %s failed: %s", hashedKey.key.c_str(), rc.ToString());
    }

    std::vector<HashedKey> ownerKeys;
    GenKeysHashToWorker(ring, WORKER0, KEYS_PER_TOKEN_RANGE, ownerKeys);
    ASSERT_GE(ownerKeys.size(), MIN_MIGRATED_KEYS);
    PutObjects(ownerKeys);

    client0_.reset();
    VoluntaryScaleDownInject(static_cast<int>(WORKER0));
    const pid_t leavingPid = cluster_->GetWorkerPid(WORKER0);
    ASSERT_TRUE(WaitFor(
        [&] {
            int status = 0;
            return waitpid(leavingPid, &status, WNOHANG) != 0;
        },
        DRAIN_LIVENESS_EXIT_TIMEOUT_MS))
        << "WORKER0 did not exit within " << DRAIN_LIVENESS_EXIT_TIMEOUT_MS
        << "ms after voluntary scale-down; drain lost liveness on partially-full takeover targets";
    ASSERT_TRUE(WaitForRingStable(2, RING_STABLE_TIMEOUT_MS))
        << "topology never converged to 2 active members after WORKER0 scale-down: " << CurrentRingDebugString();

    ClusterTopologyPb postRing;
    DS_ASSERT_OK(cluster_->ReadClusterTopology(postRing));
    ASSERT_EQ(postRing.members_size(), 2) << postRing.ShortDebugString();
    ASSERT_EQ(postRing.members().count(worker0Addr.ToString()), 0) << postRing.ShortDebugString();
    const std::map<uint32_t, std::string> postTokens = BuildTokenWorkers(postRing);

    const std::vector<std::string> keys = KeysOf(ownerKeys);
    std::vector<std::string> mismatches{ "location query never produced a complete result set" };
    ASSERT_TRUE(WaitFor(
        [&] {
            std::vector<ObjMetaInfo> latest;
            Status rc = client1_->GetObjMetaInfo("", keys, latest);
            if (rc.IsError() || latest.size() != keys.size()) {
                return false;
            }
            mismatches = CollectAffinityMismatches(ownerKeys, latest, preTokens, postTokens);
            return mismatches.empty();
        },
        META_CONVERGE_TIMEOUT_MS))
        << "drained data violates token-takeover affinity for " << mismatches.size() << " key(s):\n"
        << JoinStrings(mismatches, "\n");
}
}  // namespace st
}  // namespace datasystem
