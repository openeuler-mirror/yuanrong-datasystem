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

#include <cstdint>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include "client/kv_cache/append_st_rpc.h"
#include "client/object_cache/oc_client_common.h"
#include "datasystem/client/mmap_manager/host_memory_pin_manager.h"
#include "datasystem/client/object_cache/transport/rpc/worker_rpc_client.h"
#include "datasystem/common/ak_sk/signature.h"
#include "datasystem/common/rpc/api_deadline.h"
#include "datasystem/common/util/request_context.h"
#include "datasystem/common/util/thread_pool.h"

namespace datasystem::st {
namespace {
constexpr uint32_t WORKER_ID = 0;
constexpr uint32_t MIB = 1024 * 1024;
constexpr uint32_t PRESSURE_BYTES = 36 * MIB;
constexpr int WAIT_SECONDS = 30;
constexpr int RPC_TIMEOUT_MS = 90000;
constexpr int CASE_TIMEOUT_SECONDS = 150;
constexpr char DEFERRED[] = "WorkerOcEvictionManager.CandidateDeferred";
constexpr char RPC_FINISHED[] = "WorkerOcEvictionManager.EndLifeRpcFinished";
constexpr char LOCAL_FINISHED[] = "WorkerOcEvictionManager.LocalEndLifeFinished";
constexpr char MASTER_DELETE[] = "master.ExpiredObjectManager.AsyncDelete";
}  // namespace

class WorkerAppendEvictionTest : public OCClientCommon {
protected:
    int GetTestCaseTimeoutSecs() const override
    {
        return CASE_TIMEOUT_SECONDS;
    }

    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        opts.numCoordinators = 1;
        opts.numWorkers = 1;
        opts.waitWorkerReady = true;
        opts.workerGflagParams = "-shared_memory_size_mb=64 -arena_per_tenant=1 -ipc_through_shared_memory=true"
                                 " -enable_urma=false -authorization_enable=false -eviction_high_watermark_ratio=0.5"
                                 " -eviction_low_watermark_ratio=0.25";
    }

    void SetUp() override
    {
        ASSERT_NO_FATAL_FAILURE(ExternalClusterTest::SetUp());
        ConnectOptions options;
        InitConnectOpt(WORKER_ID, options);
        HostPort addr;
        DS_ASSERT_OK(cluster_->GetWorkerAddr(WORKER_ID, addr));
        auto credentials = std::make_shared<Signature>(options.accessKey, options.secretKey);
        rpc_ = std::make_shared<client::WorkerRpcClient>(addr, credentials);
        DS_ASSERT_OK(rpc_->Init());
        pool_ = std::make_shared<ThreadPool>(1, 1, "AppendEvictSt");
        connection_ = std::make_unique<client::ShmConnection>(addr, rpc_, pool_,
                                                              std::make_shared<client::HostMemoryPinManager>(), pool_);
        ScopedRequestContext scope;
        ApiDeadlineGuard deadline(RPC_TIMEOUT_MS);
        DS_ASSERT_OK(connection_->Acquire(context_, session_));
        context_.clientId = session_->ClientId();
        key_ = NewObjectKey();
        evictable_.writeMode = WriteMode::NONE_L2_CACHE_EVICT;
        evictable_.initialCapacityBytes = 1024;
        DS_ASSERT_OK(Write(key_, "A", evictable_));
    }

    void TearDown() override
    {
        for (const auto &point : armed_) {
            (void)cluster_->ClearInjectAction(WORKER, WORKER_ID, point);
        }
        session_.reset();
        connection_.reset();
        pool_.reset();
        rpc_.reset();
        ExternalClusterTest::TearDown();
    }

    Status Arm(const std::string &point, const std::string &action)
    {
        RETURN_IF_NOT_OK(cluster_->SetInjectAction(WORKER, WORKER_ID, point, action));
        armed_.insert(point);
        return Status::OK();
    }

    Status Release(const std::string &point)
    {
        RETURN_IF_NOT_OK(cluster_->ClearInjectAction(WORKER, WORKER_ID, point));
        armed_.erase(point);
        return Status::OK();
    }

    Status WaitForCount(const std::string &point, uint64_t minimum = 1)
    {
        return cluster_->WaitForExpectedResult([&] {
            uint64_t count = 0;
            RETURN_IF_NOT_OK(cluster_->GetInjectActionExecuteCount(WORKER, WORKER_ID, point, count));
            return count >= minimum ? Status::OK() : Status(K_TRY_AGAIN, point);
        }, WAIT_SECONDS, K_OK);
    }

    Status Write(const std::string &key, const std::string &value, const AppendParam &param)
    {
        ScopedRequestContext scope;
        ApiDeadlineGuard deadline(RPC_TIMEOUT_MS);
        return PublishSuffix(*rpc_, context_, key, value, param);
    }

    Status ApplyPressure()
    {
        // Only key_ can reach END_LIFE. The retained block keeps the patrol above its watermark.
        AppendParam retained;
        retained.writeMode = WriteMode::NONE_L2_CACHE;
        retained.initialCapacityBytes = PRESSURE_BYTES;
        return Write(NewObjectKey(), "pressure", retained);
    }

    Status ReserveB(AppendReservation &reserved)
    {
        ScopedRequestContext scope;
        ApiDeadlineGuard deadline(RPC_TIMEOUT_MS);
        RETURN_IF_NOT_OK(ReserveSuffix(*rpc_, context_, key_, 1, evictable_, RPC_TIMEOUT_MS, reserved));
        return UploadSuffix(*session_, context_, "B", reserved);
    }

    Status PublishB(const AppendReservation &reserved)
    {
        ScopedRequestContext scope;
        ApiDeadlineGuard deadline(RPC_TIMEOUT_MS);
        return PublishSuffix(*rpc_, context_, key_, "B", evictable_, &reserved);
    }

    Status ReadLocal(std::string &value, int64_t &version)
    {
        ScopedRequestContext scope;
        ApiDeadlineGuard deadline(RPC_TIMEOUT_MS);
        GetObjectRemoteReqPb req;
        req.set_object_key(key_);
        req.set_try_lock(true);
        GetObjectRemoteRspPb rsp;
        std::vector<RpcMessage> payloads;
        RETURN_IF_NOT_OK(rpc_->InvokeGetObject(req, rsp, payloads));
        RETURN_IF_NOT_OK(Status(static_cast<StatusCode>(rsp.error().error_code()), rsp.error().error_msg()));
        CHECK_FAIL_RETURN_STATUS(rsp.data_source() == DATA_IN_PAYLOAD && payloads.size() == 1, K_RUNTIME_ERROR,
                                 "Missing local Append payload");
        value.assign(static_cast<const char *>(payloads.front().Data()), payloads.front().Size());
        version = rsp.create_time();
        return Status::OK();
    }

    void ExpectLocal(const std::string &expected)
    {
        std::string value;
        int64_t version = 0;
        DS_ASSERT_OK(ReadLocal(value, version));
        EXPECT_EQ(value, expected);
    }

    Status DirectoryContains(bool expected)
    {
        ScopedRequestContext scope;
        ApiDeadlineGuard deadline(RPC_TIMEOUT_MS);
        QueryAndGetReqPb req;
        req.add_object_keys(key_);
        QueryAndGetRspPb rsp;
        std::vector<RpcMessage> payloads;
        RETURN_IF_NOT_OK(rpc_->InvokeQueryAndGet(req, rsp, payloads));
        CHECK_FAIL_RETURN_STATUS(rsp.results_size() == 1 && !rsp.results(0).has_data_result(), K_RUNTIME_ERROR,
                                 "Expected a metadata-only QAG result");
        const bool present = !rsp.results(0).location().object_locations().empty();
        return present == expected ? Status::OK() : Status(K_TRY_AGAIN, "Directory membership differs");
    }

    Status WaitForLocalRemoval()
    {
        return cluster_->WaitForExpectedResult([&] {
            std::string value;
            int64_t version = 0;
            const auto rc = ReadLocal(value, version);
            return rc.GetCode() == K_WORKER_PULL_OBJECT_NOT_FOUND || rc.GetCode() == K_NOT_FOUND
                       ? Status::OK() : Status(K_TRY_AGAIN, "Waiting for local Append removal");
        }, WAIT_SECONDS, K_OK);
    }

    Status WaitForDirectoryRemoval()
    {
        return cluster_->WaitForExpectedResult([&] { return DirectoryContains(false); }, WAIT_SECONDS, K_OK);
    }

    std::string key_;
    AppendParam evictable_;

private:
    std::set<std::string> armed_;
    client::TransportRequestContext context_;
    std::shared_ptr<client::WorkerRpcClient> rpc_;
    std::shared_ptr<ThreadPool> pool_;
    std::unique_ptr<client::ShmConnection> connection_;
    std::shared_ptr<client::ShmSession> session_;
};

TEST_F(WorkerAppendEvictionTest, LEVEL1_InflightReservationSkipsCandidateBeforeMetadataRpc)
{
    DS_ASSERT_OK(Arm(DEFERRED, "call()"));
    DS_ASSERT_OK(Arm(RPC_FINISHED, "pause()"));
    DS_ASSERT_OK(Arm(MASTER_DELETE, "pause()"));
    AppendReservation reserved;
    DS_ASSERT_OK(ReserveB(reserved));
    DS_ASSERT_OK(ApplyPressure());
    DS_ASSERT_OK(WaitForCount(DEFERRED));
    uint64_t calls = 0;
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, WORKER_ID, RPC_FINISHED, calls));
    ASSERT_EQ(calls, 0u);
    ASSERT_NO_FATAL_FAILURE(ExpectLocal("A"));
    DS_ASSERT_OK(PublishB(reserved));
    ASSERT_NO_FATAL_FAILURE(ExpectLocal("AB"));
}

TEST_F(WorkerAppendEvictionTest, LEVEL1_ReservationDuringMetadataRpcDefersLocalEraseWithoutAnotherRpc)
{
    DS_ASSERT_OK(Arm(MASTER_DELETE, "pause()"));
    DS_ASSERT_OK(Arm(RPC_FINISHED, "pause()"));
    DS_ASSERT_OK(Arm(LOCAL_FINISHED, "call()"));
    DS_ASSERT_OK(ApplyPressure());
    DS_ASSERT_OK(WaitForCount(RPC_FINISHED));
    AppendReservation reserved;
    DS_ASSERT_OK(ReserveB(reserved));
    DS_ASSERT_OK(Release(RPC_FINISHED));
    DS_ASSERT_OK(WaitForCount(LOCAL_FINISHED));
    DS_ASSERT_OK(Arm(RPC_FINISHED, "call()"));
    ASSERT_NO_FATAL_FAILURE(ExpectLocal("A"));
    DS_ASSERT_OK(PublishB(reserved));
    DS_ASSERT_OK(WaitForCount(LOCAL_FINISHED, 2));
    DS_ASSERT_OK(WaitForLocalRemoval());
    uint64_t repeats = 0;
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, WORKER_ID, RPC_FINISHED, repeats));
    EXPECT_EQ(repeats, 0u);
    DS_ASSERT_OK(DirectoryContains(true));
}

TEST_F(WorkerAppendEvictionTest, LEVEL1_AcceptedEvictionRemovesLocalGenerationBeforeMasterNotification)
{
    DS_ASSERT_OK(Arm(MASTER_DELETE, "pause()"));
    DS_ASSERT_OK(Arm(LOCAL_FINISHED, "call()"));
    std::string value;
    int64_t oldVersion = 0;
    DS_ASSERT_OK(ReadLocal(value, oldVersion));
    DS_ASSERT_OK(ApplyPressure());
    DS_ASSERT_OK(WaitForCount(LOCAL_FINISHED));
    DS_ASSERT_OK(WaitForLocalRemoval());
    DS_ASSERT_OK(DirectoryContains(true));
    DS_ASSERT_OK(Release(MASTER_DELETE));
    DS_ASSERT_OK(WaitForDirectoryRemoval());
    DS_ASSERT_OK(Write(key_, "new", {}));
    int64_t newVersion = 0;
    DS_ASSERT_OK(ReadLocal(value, newVersion));
    EXPECT_NE(newVersion, oldVersion);
    EXPECT_EQ(value, "new");
}

TEST_F(WorkerAppendEvictionTest, LEVEL1_LateOldVersionCleanupPreservesRecreatedAppend)
{
    DS_ASSERT_OK(Arm(RPC_FINISHED, "pause()"));
    DS_ASSERT_OK(Arm(LOCAL_FINISHED, "call()"));
    std::string value;
    int64_t oldVersion = 0;
    DS_ASSERT_OK(ReadLocal(value, oldVersion));
    DS_ASSERT_OK(ApplyPressure());
    DS_ASSERT_OK(WaitForCount(RPC_FINISHED));
    DS_ASSERT_OK(WaitForDirectoryRemoval());
    DS_ASSERT_OK(WaitForLocalRemoval());
    DS_ASSERT_OK(Write(key_, "new", {}));
    int64_t newVersion = 0;
    DS_ASSERT_OK(ReadLocal(value, newVersion));
    ASSERT_NE(newVersion, oldVersion);
    DS_ASSERT_OK(Release(RPC_FINISHED));
    DS_ASSERT_OK(WaitForCount(LOCAL_FINISHED));
    int64_t survivedVersion = 0;
    DS_ASSERT_OK(ReadLocal(value, survivedVersion));
    EXPECT_EQ(survivedVersion, newVersion);
    EXPECT_EQ(value, "new");
}
}  // namespace datasystem::st
