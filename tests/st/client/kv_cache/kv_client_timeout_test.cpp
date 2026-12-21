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
 * Description: Request timeout tree (issue-599) KV-level integration tests.
 * Validates: KVClient Set, Get, MSet, Exist with short requestTimeoutMs fail fast
 * and return explicit deadline/error codes rather than falling back to 60s.
 */

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "common.h"
#include "datasystem/common/ak_sk/ak_sk_manager.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/log/log.h"
#include "datasystem/common/object_cache/object_bitmap.h"
#include "datasystem/common/rpc/rpc_stub_cache_mgr.h"
#include "datasystem/common/util/format.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/timer.h"
#include "datasystem/kv_client.h"
#include "datasystem/utils/status.h"
#include "datasystem/worker/object_cache/worker_master_oc_api.h"
#include "kv_client_common.h"

namespace datasystem {
namespace st {

class KVClientTimeoutTest : public KVClientCommon {
public:
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        opts.numWorkers = 2;
        opts.numCoordinators = 1;
        opts.workerGflagParams = FormatString(" -shared_memory_size_mb=500 -v=2");
    }

protected:
    void CreateKeyWithMissingPrimary(std::string &key)
    {
        constexpr uint32_t META_OWNER = 0;
        DS_ASSERT_OK(FindKeyRoutedToWorker(META_OWNER, "missing_primary_", key));
        ConnectOptions options;
        ASSERT_NO_FATAL_FAILURE(InitConnectOpt(META_OWNER, options));
        static const auto credentials = std::make_shared<AkSkManager>();
        DS_ASSERT_OK(credentials->SetClientAkSk(options.accessKey, options.secretKey));
        DS_ASSERT_OK(RpcStubCacheMgr::Instance().Init(100, HostPort(), credentials));
        // Model the sole ACKed copy left in metadata after its Worker has departed.
        const HostPort missingPrimary("127.0.0.1", GetFreePort());
        worker::WorkerRemoteMasterOCApi masterApi(HostPort(options.host, options.port), missingPrimary);
        DS_ASSERT_OK(masterApi.Init());
        master::CreateMetaReqPb request;
        master::CreateMetaRspPb response;
        request.set_address(missingPrimary.ToString());
        auto *meta = request.mutable_meta();
        meta->set_object_key(key);
        meta->set_data_size(1);
        meta->set_life_state(static_cast<uint32_t>(ObjectLifeState::OBJECT_PUBLISHED));
        meta->mutable_config()->set_write_mode(static_cast<uint32_t>(WriteMode::NONE_L2_CACHE));
        DS_ASSERT_OK(masterApi.CreateMeta(request, response));
    }
};

TEST_F(KVClientTimeoutTest, GetReturnsPromptlyWhenOnlyPrimaryHasLeft)
{
    constexpr int32_t REQUEST_TIMEOUT_MS = 5'000;
    constexpr int32_t MAX_GET_LATENCY_MS = 1'000;
    std::string key;
    ASSERT_NO_FATAL_FAILURE(CreateKeyWithMissingPrimary(key));
    std::shared_ptr<KVClient> client;
    ASSERT_NO_FATAL_FAILURE(InitTestKVClient(1, client, 60'000, REQUEST_TIMEOUT_MS));
    std::vector<bool> exists;
    DS_ASSERT_OK(client->Exist({ key }, exists));
    ASSERT_EQ(exists.size(), 1U);
    ASSERT_TRUE(exists.front());

    std::string value;
    Timer timer;
    const Status status = client->Get(key, value);
    const double elapsedMs = timer.ElapsedMilliSecond();
    LOG(INFO) << "KVClient::Get took " << elapsedMs << " ms with a " << REQUEST_TIMEOUT_MS
              << " ms request timeout, status " << status.ToString();
    EXPECT_EQ(status.GetCode(), K_NOT_FOUND) << status.ToString();
    EXPECT_LT(elapsedMs, MAX_GET_LATENCY_MS);
}

TEST_F(KVClientTimeoutTest, KVGetShortTimeoutFailsFastWithDeadlineExceeded)
{
    std::shared_ptr<KVClient> client;
    InitTestKVClient(0, client, 60000, 500);

    // A failed local attempt is re-routed to another replica, so the injection has to cover every
    // worker and both read paths (legacy Get and the routed QueryAndGet) for the call to observe an
    // exhausted deadline.
    for (size_t i = 0; i < cluster_->GetWorkerNum(); ++i) {
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, i, "WorkerOCServiceImpl.Get.Timeout", "call(0)"));
        DS_ASSERT_OK(
            cluster_->SetInjectAction(WORKER, i, "worker.QueryAndGet.Begin", "return(K_RPC_DEADLINE_EXCEEDED)"));
    }

    std::string key = ObjectKey();
    std::string val;
    Timer timer;
    Status rc = client->Get(key, val);
    int64_t elapsedMs = timer.ElapsedMilliSecond();

    EXPECT_FALSE(rc.IsOk());
    EXPECT_EQ(rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_LT(elapsedMs, 5000);

    for (size_t i = 0; i < cluster_->GetWorkerNum(); ++i) {
        DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, i, "WorkerOCServiceImpl.Get.Timeout"));
        DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, i, "worker.QueryAndGet.Begin"));
    }
}

TEST_F(KVClientTimeoutTest, KVMSetShortTimeoutDeadlineExceeded)
{
    std::shared_ptr<KVClient> client;
    InitTestKVClient(0, client, 60000, 500);

    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, "worker.before_CreateMultiMetaToMaster", "1*sleep(600)"));

    std::vector<std::string> keys;
    std::vector<StringView> values;
    for (int i = 0; i < 3; ++i) {
        keys.emplace_back(ObjectKey());
        values.emplace_back("AB");
    }

    MSetParam param;
    std::vector<std::string> failedKeys;
    Timer timer;
    Status rc = client->MSet(keys, values, failedKeys, param);
    int64_t elapsedMs = timer.ElapsedMilliSecond();

    EXPECT_FALSE(rc.IsOk());
    EXPECT_EQ(rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_LT(elapsedMs, 5000);

    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 0, "worker.before_CreateMultiMetaToMaster"));
}

TEST_F(KVClientTimeoutTest, KVExistShortTimeoutDeadlineExceeded)
{
    std::shared_ptr<KVClient> client;
    InitTestKVClient(0, client, 60000, 500);

    // Exist is routed straight to the meta owner, not to the client's local worker, so every worker
    // has to be slowed down for the call to observe an exhausted deadline.
    for (size_t i = 0; i < cluster_->GetWorkerNum(); ++i) {
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, i, "Exist.Sleep", "1*sleep(600)"));
    }

    std::string key = ObjectKey();
    std::vector<bool> exists;
    Timer timer;
    Status rc = client->Exist({ key }, exists);
    int64_t elapsedMs = timer.ElapsedMilliSecond();

    EXPECT_FALSE(rc.IsOk());
    EXPECT_EQ(rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_LT(elapsedMs, 5000);

    for (size_t i = 0; i < cluster_->GetWorkerNum(); ++i) {
        DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, i, "Exist.Sleep"));
    }
}

TEST_F(KVClientTimeoutTest, Set3msCreateSlowExhaustsSharedBudget)
{
    // A 5ms Create delay deterministically exhausts the 3ms shared budget before the master RPC.
    // Verifies budget is shared across the Set chain, not reinflated on retry.
    std::shared_ptr<KVClient> client;
    InitTestKVClient(0, client, 60000, 3);

    constexpr int createDelayMs = 5;
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, "worker.before_CreateMultiMetaToMaster",
                                           FormatString("1*sleep(%d)", createDelayMs)));

    std::vector<std::string> keys;
    std::vector<StringView> values;
    for (int i = 0; i < 3; ++i) {
        keys.emplace_back(ObjectKey());
        values.emplace_back("AB");
    }

    MSetParam param;
    std::vector<std::string> failedKeys;
    Timer timer;
    Status rc = client->MSet(keys, values, failedKeys, param);
    int64_t elapsedMs = timer.ElapsedMilliSecond();

    EXPECT_FALSE(rc.IsOk());
    EXPECT_EQ(rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_LT(elapsedMs, 50);

    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 0, "worker.before_CreateMultiMetaToMaster"));
}

TEST_F(KVClientTimeoutTest, ShortTimeoutThresholdDecayBoundary)
{
    // 1ms budget: even a 1ms sleep in the Create phase exhausts the entire budget.
    // If the client->worker hop already exhausts the budget, the admission check
    // rejects before the injection fires. Either path yields K_RPC_DEADLINE_EXCEEDED.
    {
        std::shared_ptr<KVClient> client;
        InitTestKVClient(0, client, 60000, 1);

        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0,
            "worker.before_CreateMultiMetaToMaster", "1*sleep(1)"));

        std::vector<std::string> keys;
        std::vector<StringView> values;
        for (int i = 0; i < 3; ++i) {
            keys.emplace_back(ObjectKey());
            values.emplace_back("AB");
        }
        MSetParam param;
        std::vector<std::string> failedKeys;
        Timer timer;
        Status rc = client->MSet(keys, values, failedKeys, param);
        int64_t elapsedMs = timer.ElapsedMilliSecond();

        EXPECT_FALSE(rc.IsOk());
        EXPECT_EQ(rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
        EXPECT_LT(elapsedMs, 50);

        DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 0, "worker.before_CreateMultiMetaToMaster"));
    }

    // Exact threshold arithmetic is covered by TimeoutDuration unit tests. At the ST boundary, scheduler and RPC
    // overhead may consume the entire 10ms budget, so either completion or deadline exhaustion is valid.
    {
        std::shared_ptr<KVClient> client;
        InitTestKVClient(0, client, 60000, 10);

        std::vector<std::string> keys;
        std::vector<StringView> values;
        for (int i = 0; i < 3; ++i) {
            keys.emplace_back(ObjectKey());
            values.emplace_back("AB");
        }
        MSetParam param;
        std::vector<std::string> failedKeys;
        Timer timer;
        Status rc = client->MSet(keys, values, failedKeys, param);
        EXPECT_TRUE(rc.IsOk() || rc.GetCode() == K_RPC_DEADLINE_EXCEEDED) << rc.ToString();
        EXPECT_LT(timer.ElapsedMilliSecond(), 100);
    }

    // >10ms applies decay: after client->worker hop (~1ms), remaining is at the
    // SHORT_TIMEOUT_THRESHOLD_US=10000us boundary. If remaining >10000us, 0.8x decay
    // gives ~8400-8800us -> CeilUsToMs=9ms. If remaining <=10000us, no decay gives
    // CeilUsToMs=10ms. In both cases RPC timeout <=10ms, so sleep(11) always exceeds it.
    // minOnceRpcTimeoutMs=10 prevents retry after the first timeout.
    {
        std::shared_ptr<KVClient> client;
        InitTestKVClient(0, client, 60000, 11);

        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, "master.CreateMultiMeta.begin", "1*sleep(11)"));
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1, "master.CreateMultiMeta.begin", "1*sleep(11)"));

        std::vector<std::string> keys;
        std::vector<StringView> values;
        for (int i = 0; i < 3; ++i) {
            keys.emplace_back(ObjectKey());
            values.emplace_back("AB");
        }
        MSetParam param;
        std::vector<std::string> failedKeys;
        Timer timer;
        Status rc = client->MSet(keys, values, failedKeys, param);
        int64_t elapsedMs = timer.ElapsedMilliSecond();

        EXPECT_FALSE(rc.IsOk());
        EXPECT_EQ(rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
        EXPECT_LT(elapsedMs, 100);

        DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 0, "master.CreateMultiMeta.begin"));
        DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 1, "master.CreateMultiMeta.begin"));
    }
}

TEST_F(KVClientTimeoutTest, RetryDoesNotReinflateSharedBudget)
{
    std::shared_ptr<KVClient> client;
    InitTestKVClient(0, client, 60000, 50);

    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0,
        "worker.before_CreateMultiMetaToMaster", "1*sleep(48)"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0,
        "master.CreateMultiMeta.begin", "2*return(K_RPC_DEADLINE_EXCEEDED)"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1,
        "master.CreateMultiMeta.begin", "2*return(K_RPC_DEADLINE_EXCEEDED)"));

    std::vector<std::string> keys = { ObjectKey() };
    std::vector<StringView> values = { "AB" };

    MSetParam param;
    std::vector<std::string> failedKeys;
    Timer timer;
    Status rc = client->MSet(keys, values, failedKeys, param);
    int64_t elapsedMs = timer.ElapsedMilliSecond();
    EXPECT_EQ(rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_LT(elapsedMs, 200);

    uint64_t count0 = 0;
    uint64_t count1 = 0;
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 0, "master.CreateMultiMeta.begin", count0));
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 1, "master.CreateMultiMeta.begin", count1));
    // Depending on scheduling, the shared budget may expire before or during the first master attempt.
    // More than one attempt would prove that a retry incorrectly re-inflated the original budget.
    EXPECT_LE(count0 + count1, 1u);

    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 0, "worker.before_CreateMultiMetaToMaster"));
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 0, "master.CreateMultiMeta.begin"));
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 1, "master.CreateMultiMeta.begin"));
}

TEST_F(KVClientTimeoutTest, KVMSetMemoryCopySlowDeadlineExceeded)
{
    // 3ms budget: MultiCreate for tiny values finishes within budget, then the
    // MemoryCopyParallel.slow inject stalls the copy past the remaining budget.
    // Exercises the deadline check + slow-path log added around MemoryCopyParallel
    // (mirrors single Set's TimedMemoryCopyWithDeadline) so MSet fails fast instead
    // of completing a slow copy silently.
    std::shared_ptr<KVClient> client;
    InitTestKVClient(0, client, 60000, 3);

    DS_ASSERT_OK(inject::Set("ObjectClientImpl.MemoryCopyParallel.slow", "1*sleep(20)"));

    std::vector<std::string> keys;
    std::vector<StringView> values;
    for (int i = 0; i < 3; ++i) {
        keys.emplace_back(ObjectKey());
        values.emplace_back("AB");
    }

    MSetParam param;
    std::vector<std::string> failedKeys;
    Timer timer;
    Status rc = client->MSet(keys, values, failedKeys, param);
    int64_t elapsedMs = timer.ElapsedMilliSecond();

    EXPECT_FALSE(rc.IsOk());
    EXPECT_EQ(rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_LT(elapsedMs, 5000);

    (void)inject::Clear("ObjectClientImpl.MemoryCopyParallel.slow");
}

}  // namespace st
}  // namespace datasystem
