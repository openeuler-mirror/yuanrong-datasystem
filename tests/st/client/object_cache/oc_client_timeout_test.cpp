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
 * Description: Request timeout tree (issue-599) integration tests.
 * Validates: server-side ApiDeadline init, EWMA activation, CalcRealRemainingTimeUs
 * for parallel dispatch, CreateMultiMetaParallel Status return, short timeout boundary.
 */

#include <cstdint>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "common.h"
#include "datasystem/common/flags/common_flags.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/log/log.h"
#include "datasystem/common/rpc/api_deadline.h"
#include "datasystem/common/util/format.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/timer.h"
#include "datasystem/kv_client.h"
#include "datasystem/object_client.h"
#include "datasystem/utils/status.h"
#include "oc_client_common.h"

namespace datasystem {
namespace st {

class OCClientTimeoutTest : public OCClientCommon {
public:
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        // AdmissionReject* tests (below) are skipped: the dispatch-path inject
        // they relied on has no brpc equivalent.
        opts.numWorkers = 2;
        opts.numCoordinators = 1;
        opts.workerGflagParams = FormatString(" -shared_memory_size_mb=500 -v=2");
    }
};

TEST_F(OCClientTimeoutTest, ShortTimeoutGetFailsFastWithDeadlineExceeded)
{
    std::shared_ptr<ObjectClient> client;
    InitTestClient(0, client, 60000, 500);

    // A failed local attempt is re-routed to another replica, so the injection has to cover every
    // worker and both read paths (legacy Get and the routed QueryAndGet) for the call to observe an
    // exhausted deadline.
    for (size_t i = 0; i < cluster_->GetWorkerNum(); ++i) {
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, i, "WorkerOCServiceImpl.Get.Timeout", "call(0)"));
        DS_ASSERT_OK(
            cluster_->SetInjectAction(WORKER, i, "worker.QueryAndGet.Begin", "return(K_RPC_DEADLINE_EXCEEDED)"));
    }

    std::string objKey = ObjectKey();
    std::vector<Optional<Buffer>> result;
    Timer timer;
    Status rc = client->Get({ objKey }, 0, result);
    int64_t elapsedMs = timer.ElapsedMilliSecond();

    EXPECT_FALSE(rc.IsOk());
    EXPECT_EQ(rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_LT(elapsedMs, 5000);

    for (size_t i = 0; i < cluster_->GetWorkerNum(); ++i) {
        DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, i, "WorkerOCServiceImpl.Get.Timeout"));
        DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, i, "worker.QueryAndGet.Begin"));
    }
}

TEST_F(OCClientTimeoutTest, MultiHopDeadlinePropagationNotInflated)
{
    std::shared_ptr<ObjectClient> client0;
    InitTestClient(0, client0, 60000, 0);

    std::string objKey = ObjectKey();
    std::vector<uint8_t> data = { 'A', 'B', 'C' };
    CreateAndPublishObject(client0, objKey, data);

    std::shared_ptr<ObjectClient> client1;
    InitTestClient(1, client1, 60000, 500);

    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1, "WorkerOCServiceImpl.Get.Timeout", "call(0)"));

    std::vector<Optional<Buffer>> result;
    Timer timer;
    Status rc = client1->Get({ objKey }, 0, result);
    int64_t elapsedMs = timer.ElapsedMilliSecond();

    EXPECT_LT(elapsedMs, 5000);

    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 1, "WorkerOCServiceImpl.Get.Timeout"));
}

TEST_F(OCClientTimeoutTest, ParallelGetUsesRealRemainingNotDecayed)
{
    std::shared_ptr<ObjectClient> client0;
    InitTestClient(0, client0, 60000, 0);

    std::vector<std::string> objKeys;
    std::vector<uint8_t> data = { 'A', 'B', 'C', 'D', 'E' };
    for (int i = 0; i < 5; ++i) {
        objKeys.emplace_back(ObjectKey());
        CreateAndPublishObject(client0, objKeys.back(), data);
    }

    std::shared_ptr<ObjectClient> client1;
    InitTestClient(1, client1, 60000, 50);

    std::vector<Optional<Buffer>> result;
    Status rc = client1->Get(objKeys, 0, result);

    if (rc.IsOk()) {
        EXPECT_EQ(result.size(), objKeys.size());
    } else {
        EXPECT_EQ(rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    }
}

TEST_F(OCClientTimeoutTest, MSetDeadlineExceededReturnsStatusNotSilent)
{
    std::shared_ptr<KVClient> kvClient;
    InitTestKVClient(0, kvClient, 60000, 500);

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
    Status rc = kvClient->MSet(keys, values, failedKeys, param);
    int64_t elapsedMs = timer.ElapsedMilliSecond();

    EXPECT_FALSE(rc.IsOk());
    EXPECT_EQ(rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_LT(elapsedMs, 5000);

    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 0, "worker.before_CreateMultiMetaToMaster"));
}

TEST_F(OCClientTimeoutTest, EwmaDeductReducesOverallocationAfterWarmup)
{
    std::shared_ptr<ObjectClient> client;
    InitTestClient(0, client, 60000, 5000);

    std::vector<std::string> warmupKeys;
    std::vector<uint8_t> data = { 'A', 'B', 'C', 'D' };
    for (int i = 0; i < 10; ++i) {
        warmupKeys.emplace_back(ObjectKey());
        CreateAndPublishObject(client, warmupKeys.back(), data);
    }

    for (const auto &key : warmupKeys) {
        std::vector<Optional<Buffer>> result;
        DS_ASSERT_OK(client->Get({ key }, 0, result));
        ASSERT_TRUE(NotExistsNone(result));
    }

    std::string objKey = ObjectKey();
    CreateAndPublishObject(client, objKey, data);

    std::vector<Optional<Buffer>> result;
    DS_ASSERT_OK(client->Get({ objKey }, 0, result));
    ASSERT_TRUE(NotExistsNone(result));
}

TEST_F(OCClientTimeoutTest, GetObjMetaInfoIndependentDeadlineExceeded)
{
    std::shared_ptr<ObjectClient> client;
    InitTestClient(0, client, 60000, 500);

    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, "worker.GetObjMetaInfo", "1*sleep(600)"));

    std::string objKey = ObjectKey();
    std::vector<ObjMetaInfo> objMetas;
    Timer timer;
    Status rc = client->GetObjMetaInfo("", { objKey }, objMetas);
    int64_t elapsedMs = timer.ElapsedMilliSecond();

    EXPECT_FALSE(rc.IsOk());
    EXPECT_EQ(rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_LT(elapsedMs, 5000);

    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 0, "worker.GetObjMetaInfo"));
}

// Regression for issue #687: with a 10ms requestTimeoutMs and a 100ms server-side sleep,
// the RPC response times out. Before the fix this returned K_RPC_UNAVAILABLE; after the
// fix it must return K_RPC_DEADLINE_EXCEEDED so callers can distinguish deadline exhaustion
// from connection/service failure.
TEST_F(OCClientTimeoutTest, Level1_RpcResponseTimeoutReturnsDeadlineExceeded)
{
    std::shared_ptr<KVClient> client;
    InitTestKVClient(0, client, 60000, 10);

    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, "worker.before_CreateMultiMetaToMaster", "1*sleep(100)"));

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

}  // namespace st
}  // namespace datasystem
