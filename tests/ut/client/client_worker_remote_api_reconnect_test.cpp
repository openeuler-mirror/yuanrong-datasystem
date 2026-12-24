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
 * Description: Unit tests for ClientWorkerRemoteApi OC-session recovery.
 *
 * Verifies:
 *   - Publish fast-fails with K_RPC_PEER_DEAD when the worker process is gone.
 *   - Publish recovers within the request budget after the worker restarts, without
 *     an explicit ReconnectWorker call (session rebuild + bounded retry).
 *   - ReconnectWorker rebuilds the OC session so subsequent Publish succeeds.
 *
 * The fake worker hosts the real generated brpc adapters (WorkerOCServiceBrpcAdapter /
 * WorkerServiceBrpcAdapter) on an in-process RpcServer, so the client runs the real
 * brpc channel + stub path. GetSocketPath returns an empty endpoint so the client
 * stays on pure TCP (no SHM fd handshake). AkSkManager has no keys configured, so
 * requests without signatures are accepted.
 */
#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "datasystem/client/object_cache/client_worker_api/client_worker_remote_api.h"
#include "datasystem/common/ak_sk/signature.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/rpc/rpc_server.h"
#include "datasystem/common/rpc/brpc_auth.h"
#include "datasystem/protos/share_memory.auth.pb.h"
#include "datasystem/common/util/net_util.h"
#include "datasystem/common/util/request_context.h"
#include "datasystem/common/util/rpc_util.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/timer.h"
#include "datasystem/hetero_client.h"
#include "datasystem/protos/object_posix.brpc.pb.h"
#include "datasystem/protos/object_posix.pb.h"
#include "datasystem/protos/share_memory.brpc.pb.h"
#include "datasystem/protos/share_memory.pb.h"
#include "ut/common.h"

namespace datasystem {
namespace ut {
namespace {

int GetFreeTcpPort()
{
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) {
        return 0;
    }
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = 0;
    if (bind(sock, reinterpret_cast<struct sockaddr *>(&addr), sizeof(addr)) < 0) {
        close(sock);
        return 0;
    }
    socklen_t len = sizeof(addr);
    if (getsockname(sock, reinterpret_cast<struct sockaddr *>(&addr), &len) < 0) {
        close(sock);
        return 0;
    }
    int port = ntohs(addr.sin_port);
    close(sock);
    return port;
}

class FakeWorkerOcService : public IWorkerOCService {
public:
    Status HealthCheck(const HealthCheckRequestPb &req, HealthCheckReplyPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status Publish(const PublishReqPb &req, PublishRspPb &rsp, std::vector<RpcMessage> payload) override
    {
        (void)req;
        (void)payload;
        publishCount_.fetch_add(1, std::memory_order_relaxed);
        rsp.Clear();
        return Status::OK();
    }

    Status Create(const CreateReqPb &req, CreateRspPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status Get(std::shared_ptr<ServerUnaryWriterReader<GetRspPb, GetReqPb>> writer) override
    {
        const auto status = getStatus_.load(std::memory_order_relaxed);
        if (status != K_OK) {
            return writer->SendStatus(Status(status, "injected worker Get status"));
        }
        GetRspPb rsp;
        return writer->Write(rsp);
    }

    Status QueryAndGet(std::shared_ptr<ServerUnaryWriterReader<QueryAndGetRspPb, QueryAndGetReqPb>> writer) override
    {
        (void)writer;
        return Status::OK();
    }

    Status DecreaseReference(const DecreaseReferenceRequest &req, DecreaseReferenceResponse &rsp) override
    {
        (void)rsp;
        releasedAllocations_.fetch_add(req.object_keys_size(), std::memory_order_relaxed);
        return Status::OK();
    }

    Status ReconcileShmRef(const ReconcileShmRefReqPb &req, ReconcileShmRefRspPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status GIncreaseRef(const GIncreaseReqPb &req, GIncreaseRspPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status GDecreaseRef(const GDecreaseReqPb &req, GDecreaseRspPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status DeleteAllCopy(const DeleteAllCopyReqPb &req, DeleteAllCopyRspPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status InvalidateBuffer(const InvalidateBufferReqPb &req, InvalidateBufferRspPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status ReleaseGRefs(const ReleaseGRefsReqPb &req, ReleaseGRefsRspPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status QueryGlobalRefNum(const QueryGlobalRefNumReqPb &req, QueryGlobalRefNumRspCollectionPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status PublishDeviceObject(const PublishDeviceObjectReqPb &req, PublishDeviceObjectRspPb &rsp,
                               std::vector<RpcMessage> payload) override
    {
        (void)req;
        (void)rsp;
        (void)payload;
        return Status::OK();
    }

    Status GetDeviceObject(
        std::shared_ptr<ServerUnaryWriterReader<GetDeviceObjectRspPb, GetDeviceObjectReqPb>> writer) override
    {
        (void)writer;
        return Status::OK();
    }

    Status MultiPublish(const MultiPublishReqPb &req, MultiPublishRspPb &rsp,
                        std::vector<RpcMessage> payload) override
    {
        (void)req;
        (void)rsp;
        (void)payload;
        return Status::OK();
    }

    Status PutP2PMeta(const PutP2PMetaReqPb &req, PutP2PMetaRspPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status SubscribeReceiveEvent(
        std::shared_ptr<ServerUnaryWriterReader<SubscribeReceiveEventRspPb, SubscribeReceiveEventReqPb>> writer)
        override
    {
        (void)writer;
        return Status::OK();
    }

    Status GetP2PMeta(std::shared_ptr<ServerUnaryWriterReader<GetP2PMetaRspPb, GetP2PMetaReqPb>> writer) override
    {
        (void)writer;
        return Status::OK();
    }

    Status SendRootInfo(const SendRootInfoReqPb &req, SendRootInfoRspPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status RecvRootInfo(
        std::shared_ptr<ServerUnaryWriterReader<RecvRootInfoRspPb, RecvRootInfoReqPb>> writer) override
    {
        (void)writer;
        return Status::OK();
    }

    Status GetDataInfo(std::shared_ptr<ServerUnaryWriterReader<GetDataInfoRspPb, GetDataInfoReqPb>> writer) override
    {
        (void)writer;
        return Status::OK();
    }

    Status AckRecvFinish(const AckRecvFinishReqPb &req, AckRecvFinishRspPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status RemoveP2PLocation(const RemoveP2PLocationReqPb &req, RemoveP2PLocationRspPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status GetObjMetaInfo(const GetObjMetaInfoReqPb &req, GetObjMetaInfoRspPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status MultiCreate(const MultiCreateReqPb &req, MultiCreateRspPb &rsp) override
    {
        ++multiCreateCount_;
        if (rejectMultiCreate_) {
            return Status(K_NO_SPACE, "Batch exceeds memory limit");
        }
        if (req.has_physical_device_id()) {
            return Status(K_INVALID, "Expected ordinary shared-memory MultiCreate");
        }
        for (int i = 0; i < req.object_key_size(); ++i) {
            auto *item = rsp.add_results();
            if (!req.skip_check_existence() && req.object_key(i) == "nx-existing") {
                rsp.add_exists(true);
                continue;
            }
            item->set_shm_id(req.object_key(i));
            item->set_store_fd(1);
            item->set_mmap_size(req.data_size(i));
            item->set_offset(invalidCreateRange_.load(std::memory_order_relaxed) ? 1 : 0);
            rsp.add_exists(false);
        }
        return Status::OK();
    }

    Status QuerySize(const QuerySizeReqPb &req, QuerySizeRspPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status Exist(const ExistReqPb &req, ExistRspPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status Expire(const ExpireReqPb &req, ExpireRspPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status GetMetaInfo(const GetMetaInfoReqPb &req, GetMetaInfoRspPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status GetHashRing(const GetHashRingReqPb &req, GetHashRingRspPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status IncrSeqNo(const IncrSeqNoReqPb &req, IncrSeqNoRspPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status GetSeqNo(const GetSeqNoReqPb &req, GetSeqNoRspPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status DelSeqNo(const DelSeqNoReqPb &req, DelSeqNoRspPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status Lpush(const LpushRequestPb &req, LpushReplyPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status Lpop(const LpopRequestPb &req, LpopReplyPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status Lindex(const LindexRequestPb &req, LindexReplyPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status Llen(const LlenRequestPb &req, LlenReplyPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status Hget(const HgetRequestPb &req, HgetReplyPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status Hset(const HsetRequestPb &req, HsetReplyPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status Hdel(const HdelRequestPb &req, HdelReplyPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status Hgetall(const HgetallRequestPb &req, HgetallReplyPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    std::atomic<uint32_t> multiCreateCount_{ 0 };
    std::atomic<bool> rejectMultiCreate_{ false };
    std::atomic<uint32_t> publishCount_{ 0 };
    std::atomic<bool> invalidCreateRange_{ false };
    std::atomic<uint32_t> releasedAllocations_{ 0 };
    std::atomic<StatusCode> getStatus_{ K_OK };
};

class FakeWorkerService : public IWorkerService {
public:
    explicit FakeWorkerService(std::string workerStartId) : workerStartId_(std::move(workerStartId)) {}

    Status GetClientFd(const GetClientFdReqPb &req, GetClientFdRspPb &rsp) override
    {
        (void)req;
        (void)rsp;
        return Status::OK();
    }

    Status GetSocketPath(const GetSocketPathReqPb &req, GetSocketPathRspPb &rsp) override
    {
        (void)req;
        (void)rsp;
        // Empty path + port 0: the client detects no SHM capability and stays on TCP.
        return Status::OK();
    }

    Status RegisterClient(const RegisterClientReqPb &req, RegisterClientRspPb &rsp) override
    {
        registerCount_.fetch_add(1, std::memory_order_relaxed);
        rsp.set_client_id(req.client_id().empty() ? "ut-client-id" : req.client_id());
        rsp.set_worker_start_id(workerStartId_);
        rsp.set_worker_uuid("ut-worker-uuid");
        rsp.set_lock_id(1);
        rsp.set_client_dead_timeout_s(60);
        if (advertiseLegacyPool_.load()) {
            rsp.set_ascend_transfer_type("HccsBufferPool");
        }
        return Status::OK();
    }

    Status DisconnectClient(const DisconnectClientReqPb &req, DisconnectClientRspPb &rsp) override
    {
        (void)req;
        (void)rsp;
        ++disconnectCount_;
        return Status::OK();
    }

    Status Heartbeat(const HeartbeatReqPb &req, HeartbeatRspPb &rsp) override
    {
        (void)req;
        rsp.set_worker_start_id(workerStartId_);
        return Status::OK();
    }

    std::atomic<uint32_t> registerCount_{ 0 };
    std::atomic<uint32_t> disconnectCount_{ 0 };
    std::atomic<bool> advertiseLegacyPool_{ false };
    std::string workerStartId_;
};

class ClientWorkerRemoteApiReconnectTest : public ::testing::Test {
protected:
    void SetUp() override
    {
        port_ = GetFreeTcpPort();
        ASSERT_GT(port_, 0);
        ASSERT_TRUE(StartFakeWorker().IsOk());
        signature_ = std::make_shared<Signature>();
        auto api = std::make_shared<object_cache::ClientWorkerRemoteApi>(
            HostPort("127.0.0.1", port_), HeartbeatType::NO_HEARTBEAT, "", signature_);
        ASSERT_TRUE(api->Init(kRequestTimeoutMs, kConnectTimeoutMs).IsOk());
        api_ = std::move(api);
    }

    void TearDown() override
    {
        api_.reset();
        StopFakeWorker();
    }

    Status StartFakeWorker()
    {
        ocService_ = std::make_unique<FakeWorkerOcService>();
        workerService_ = std::make_unique<FakeWorkerService>("ut-start-id-1");
        ocAdapter_ = std::make_unique<WorkerOCServiceBrpcAdapter>(*ocService_);
        workerAdapter_ = std::make_unique<WorkerServiceBrpcAdapter>(*workerService_);
        RpcServer::Builder builder;
        RETURN_IF_NOT_OK(builder.SetBrpcAddr("127.0.0.1", port_).Init(server_));
        RETURN_IF_NOT_OK(server_->AddBrpcService(ocAdapter_.get()));
        RETURN_IF_NOT_OK(server_->AddBrpcService(workerAdapter_.get()));
        RETURN_IF_NOT_OK(server_->StartBrpcServer("127.0.0.1", port_));
        return Status::OK();
    }

    void StopFakeWorker()
    {
        if (server_ != nullptr) {
            server_->StopBrpcServer();
            server_.reset();
        }
        workerAdapter_.reset();
        ocAdapter_.reset();
        workerService_.reset();
        ocService_.reset();
    }

    static std::shared_ptr<ObjectBufferInfo> MakeBufferInfo()
    {
        auto info = std::make_shared<ObjectBufferInfo>();
        info->objectKey = "issue1190-publish-key";
        info->dataSize = 1;
        return info;
    }

    Status PublishOnce(int32_t timeoutMs)
    {
        ScopedRequestContext requestCtx;
        ApiDeadlineGuard deadlineGuard(timeoutMs);
        GetRequestContext()->reqTimeoutDuration.Init(timeoutMs);
        return api_->Publish(MakeBufferInfo(), false, {}, 0, 0, timeoutMs);
    }

    Status GetOnce(int32_t timeoutMs, Status &ingressRpcStatus)
    {
        ScopedRequestContext requestCtx;
        ApiDeadlineGuard deadlineGuard(timeoutMs);
        GetRequestContext()->reqTimeoutDuration.Init(timeoutMs);
        const std::vector<std::string> objectKeys{ "get-key" };
        const std::vector<object_cache::ReadRangeParam> readParams;
        object_cache::GetParam getParam{ .objectKeys = objectKeys,
                                         .subTimeoutMs = timeoutMs,
                                         .readParams = readParams,
                                         .queryL2Cache = false,
                                         .requestTimeoutMs = timeoutMs };
        uint32_t version = 0;
        GetRspPb rsp;
        std::vector<RpcMessage> payloads;
        return api_->Get(getParam, version, rsp, payloads, &ingressRpcStatus);
    }

    static constexpr int32_t kRequestTimeoutMs = 5000;
    static constexpr int32_t kConnectTimeoutMs = 3000;

    std::shared_ptr<Signature> signature_;
    int port_ = 0;
    std::unique_ptr<FakeWorkerOcService> ocService_;
    std::unique_ptr<FakeWorkerService> workerService_;
    std::unique_ptr<WorkerOCServiceBrpcAdapter> ocAdapter_;
    std::unique_ptr<WorkerServiceBrpcAdapter> workerAdapter_;
    std::unique_ptr<RpcServer> server_;
    std::shared_ptr<object_cache::ClientWorkerRemoteApi> api_;
};

TEST_F(ClientWorkerRemoteApiReconnectTest, HeteroInitReleasesRegistrationWhenWorkerOmitsPool)
{
    workerService_->advertiseLegacyPool_.store(true);
    ConnectOptions options;
    options.host = "127.0.0.1";
    options.port = port_;
    options.connectTimeoutMs = kConnectTimeoutMs;
    HeteroClient client(options);
    const auto rc = client.Init();
    EXPECT_EQ(rc.GetCode(), K_NOT_SUPPORTED) << rc.ToString();
    EXPECT_NE(rc.GetMsg().find("ascend_hccs_buffer_pool"), std::string::npos);
    EXPECT_EQ(workerService_->disconnectCount_.load(), 1u);
}

// With the worker process gone, Publish keeps the K_RPC_PEER_DEAD failure class
// (the caller must still see peer-dead, not a budget-expiry rewrite) and stays
// bounded by the request budget.
TEST_F(ClientWorkerRemoteApiReconnectTest, HeartbeatProbeDoesNotAcceptUnavailableWorker)
{
    StopFakeWorker();
    bool reboot = true;
    bool removed = true;
    bool scaleDown = true;
    std::vector<int64_t> expired;
    auto status = api_->SendHeartbeat(reboot, removed, 200, scaleDown, {}, expired);
    EXPECT_FALSE(status.IsOk());
    EXPECT_FALSE(reboot);
    EXPECT_FALSE(removed);
}

TEST_F(ClientWorkerRemoteApiReconnectTest, HeartbeatProbesRestartAfterPooledChannelFailure)
{
    workerService_->workerStartId_ = "ut-start-id-2";
    const std::string point = "ClientWorkerRemoteCommonApi.Heartbeat.peerDead";
    ASSERT_TRUE(inject::Set(point, "1*call()").IsOk());
    bool reboot = false;
    bool removed = false;
    bool scaleDown = false;
    std::vector<int64_t> expired;
    auto status = api_->SendHeartbeat(reboot, removed, kRequestTimeoutMs, scaleDown, {}, expired);
    EXPECT_TRUE(inject::Clear(point).IsOk());
    ASSERT_TRUE(status.IsOk()) << status.ToString();
    EXPECT_TRUE(reboot);
}

TEST_F(ClientWorkerRemoteApiReconnectTest, PublishFailsFastWhenWorkerDown)
{
    StopFakeWorker();

    Timer timer;
    const auto rc = PublishOnce(kRequestTimeoutMs);
    const auto elapsedMs = timer.ElapsedMilliSecond();

    ASSERT_EQ(rc.GetCode(), StatusCode::K_RPC_PEER_DEAD) << rc.ToString();
    ASSERT_LT(elapsedMs, kRequestTimeoutMs + 500) << rc.ToString();
}

TEST_F(ClientWorkerRemoteApiReconnectTest, MultiCreateDoesNotRetryNoSpace)
{
    ScopedRequestContext ctx;
    ApiDeadlineGuard deadline(kRequestTimeoutMs);
    GetRequestContext()->reqTimeoutDuration.Init(kRequestTimeoutMs);
    api_->shmEnableType_ = ShmEnableType::UDS;
    ocService_->rejectMultiCreate_ = true;
    const std::string key = "oversized";
    constexpr size_t size = 64;
    std::vector<object_cache::MultiCreateParam> params{ { 0, key, size } };
    uint32_t version = 0;
    std::vector<bool> exists;
    bool usesShm = false;
    EXPECT_EQ(api_->MultiCreate(false, params, size, version, exists, usesShm).GetCode(), K_NO_SPACE);
    EXPECT_EQ(ocService_->multiCreateCount_.load(), 1u);
}

TEST_F(ClientWorkerRemoteApiReconnectTest, MultiCreateUsesOrdinaryShmAndReleasesInvalidRanges)
{
    ScopedRequestContext ctx;
    ApiDeadlineGuard deadline(kRequestTimeoutMs);
    GetRequestContext()->reqTimeoutDuration.Init(kRequestTimeoutMs);
    api_->shmEnableType_ = ShmEnableType::UDS;
    const std::string good = "valid-shm", bad = "bad-shm";
    constexpr size_t size = 64;
    std::vector<object_cache::MultiCreateParam> valid{ { 0, good, size } }, invalid{ { 0, bad, size } };
    uint32_t version = 0;
    std::vector<bool> exists;
    bool usesShm = false;
    DS_ASSERT_OK(api_->MultiCreate(false, valid, size, version, exists, usesShm));
    EXPECT_TRUE(usesShm);
    EXPECT_EQ(valid.front().shmBuf->id, ShmKey::Intern(good));
    EXPECT_EQ(ocService_->releasedAllocations_.load(), 0u);

    ocService_->invalidCreateRange_ = true;
    EXPECT_EQ(api_->MultiCreate(false, invalid, size, version, exists, usesShm).GetCode(), K_INVALID);
    EXPECT_EQ(ocService_->releasedAllocations_.load(), 1u);
}

TEST_F(ClientWorkerRemoteApiReconnectTest, TcpMultiCreateReturnsUnusedAllocationsForBatchRelease)
{
    ScopedRequestContext ctx;
    ApiDeadlineGuard deadline(kRequestTimeoutMs);
    GetRequestContext()->reqTimeoutDuration.Init(kRequestTimeoutMs);
    api_->shmEnableType_ = ShmEnableType::NONE;
    const std::string first = "first", existing = "nx-existing", second = "second";
    std::vector<object_cache::MultiCreateParam> params{ { 0, first, 64 }, { 1, existing, 64 }, { 2, second, 64 } };
    std::vector<bool> exists;
    std::vector<ShmKey> unused;
    bool transfer = true;
    uint32_t version = 0;
    DS_ASSERT_OK(api_->MultiCreate(false, params, false, version, exists, transfer, &unused));
    EXPECT_FALSE(transfer);
    EXPECT_EQ(exists, (std::vector<bool>{ false, true, false }));
    EXPECT_EQ(unused, (std::vector<ShmKey>{ ShmKey::Intern(first), ShmKey::Intern(second) }));
    EXPECT_EQ(ocService_->releasedAllocations_.load(), 0u);
    DS_ASSERT_OK(api_->DecreaseWorkerRef(unused));
    EXPECT_EQ(ocService_->releasedAllocations_.load(), 2u);
}

TEST_F(ClientWorkerRemoteApiReconnectTest, GetSeparatesServerStatusFromIngressFailure)
{
    ocService_->getStatus_.store(K_RPC_PEER_DEAD, std::memory_order_relaxed);
    Status ingressRpcStatus(K_UNKNOWN_ERROR, "not initialized");

    const auto downstreamRc = GetOnce(1000, ingressRpcStatus);

    EXPECT_EQ(downstreamRc.GetCode(), K_RPC_PEER_DEAD) << downstreamRc.ToString();
    EXPECT_TRUE(ingressRpcStatus.IsOk()) << ingressRpcStatus.ToString();

    ocService_->getStatus_.store(K_CLIENT_WORKER_DISCONNECT, std::memory_order_relaxed);
    const auto sessionRc = GetOnce(1000, ingressRpcStatus);
    EXPECT_EQ(sessionRc.GetCode(), K_CLIENT_WORKER_DISCONNECT) << sessionRc.ToString();
    EXPECT_EQ(ingressRpcStatus.GetCode(), K_CLIENT_WORKER_DISCONNECT) << ingressRpcStatus.ToString();

    StopFakeWorker();
    const auto ingressRc = GetOnce(1000, ingressRpcStatus);
    EXPECT_EQ(ingressRc.GetCode(), K_RPC_PEER_DEAD) << ingressRc.ToString();
    EXPECT_EQ(ingressRpcStatus.GetCode(), K_RPC_PEER_DEAD) << ingressRpcStatus.ToString();
}

// After the worker process restarts, Publish recovers inside the same call's
// request budget — no explicit ReconnectWorker from the caller. The never-restarts
// tail also proves the bounded-retry budget is respected.
TEST_F(ClientWorkerRemoteApiReconnectTest, PublishRecoversAfterServerRestartWithinBudget)
{
    StopFakeWorker();

    Status restartRc;
    std::thread restarter([this, &restartRc] {
        constexpr int restartDelayMs = 800;
        std::this_thread::sleep_for(std::chrono::milliseconds(restartDelayMs));
        restartRc = StartFakeWorker();
    });

    const auto rc = PublishOnce(kRequestTimeoutMs);
    restarter.join();
    ASSERT_TRUE(restartRc.IsOk()) << restartRc.ToString();
    EXPECT_TRUE(rc.IsOk()) << rc.ToString();

    // Bounded retry: a worker that never comes back must fail within the budget,
    // not hang past the deadline.
    StopFakeWorker();
    Timer timer;
    const auto deadRc = PublishOnce(1000);
    const auto elapsedMs = timer.ElapsedMilliSecond();
    ASSERT_EQ(deadRc.GetCode(), StatusCode::K_RPC_PEER_DEAD) << deadRc.ToString();
    ASSERT_LT(elapsedMs, 1500) << deadRc.ToString();
}

// ReconnectWorker rebuilds the OC session so Publish succeeds right after the
// worker restarts, without any Publish-level retry.
TEST_F(ClientWorkerRemoteApiReconnectTest, ReconnectWorkerRebuildsOcSession)
{
    StopFakeWorker();
    ASSERT_TRUE(StartFakeWorker().IsOk());

    ASSERT_TRUE(api_->ReconnectWorker({}).IsOk());
    const auto rc = PublishOnce(kRequestTimeoutMs);
    EXPECT_TRUE(rc.IsOk()) << rc.ToString();
    EXPECT_EQ(workerService_->registerCount_.load(), 1u);
    EXPECT_EQ(ocService_->publishCount_.load(), 1u);
}
class ClientRpcCredentialOwnershipTest : public CommonTest {};

class ClientRpcAuthModeProbe : public object_cache::ClientWorkerRemoteApi {
public:
    ClientRpcAuthModeProbe(const HostPort &host, HeartbeatType heartbeat, SensitiveValue token,
                           const std::shared_ptr<Signature> &provider)
        : client::IClientWorkerCommonApi(host, heartbeat, false, provider.get()),
          object_cache::ClientWorkerRemoteApi(host, heartbeat, std::move(token), provider)
    {
    }
    ClientRpcAuthModeProbe(const HostPort &host, HeartbeatType heartbeat, SensitiveValue token, Signature *provider)
        : client::IClientWorkerCommonApi(host, heartbeat, false, provider),
          object_cache::ClientWorkerRemoteApi(host, heartbeat, std::move(token), provider)
    {
    }
    using client::ClientWorkerRemoteCommonApi::InitializeRpcAuthMode;
    using client::ClientWorkerRemoteCommonApi::CreateRpcChannel;
};

TEST_F(ClientRpcCredentialOwnershipTest, FixedModeRejectsFirstEnableAndCloneKeepsRotationOwner)
{
    auto empty = std::make_shared<Signature>();
    ClientRpcAuthModeProbe plain(HostPort("127.0.0.1", 1), HeartbeatType::NO_HEARTBEAT, "", empty);
    ASSERT_TRUE(plain.InitializeRpcAuthMode().IsOk());
    BrpcChannelConfig config;
    config.endpoint = "127.0.0.1:1";
    std::unique_ptr<brpc::Channel> plainChannel;
    ASSERT_TRUE(plain.CreateRpcChannel(config, nullptr, nullptr, plainChannel).IsOk());
    EXPECT_EQ(dynamic_cast<BrpcAuthChannel *>(plainChannel.get()), nullptr);
    SensitiveValue secret("test-only-new-secret");
    EXPECT_EQ(plain.UpdateAkSk("", secret).GetCode(), K_INVALID);
    SensitiveValue emptySecret;
    EXPECT_EQ(plain.UpdateAkSk("test-only-new-access", emptySecret).GetCode(), K_INVALID);
    EXPECT_EQ(plain.UpdateAkSk("test-only-new-access", secret).GetCode(), K_NOT_SUPPORTED);
    AkSkData snapshot;
    ASSERT_TRUE(empty->SnapshotClientKey(snapshot).IsOk());
    EXPECT_TRUE(snapshot.NotComplete());
    auto plainClone = plain.CloneWith(HostPort("127.0.0.1", 2));
    ASSERT_NE(plainClone, nullptr);
    EXPECT_EQ(plainClone->UpdateAkSk("test-only-new-access", secret).GetCode(), K_NOT_SUPPORTED);

    auto provider = std::make_shared<Signature>("test-only-old-access", SensitiveValue("test-only-old-secret"));
    ClientRpcAuthModeProbe signedApi(HostPort("127.0.0.1", 1), HeartbeatType::NO_HEARTBEAT, "", provider);
    ASSERT_TRUE(signedApi.InitializeRpcAuthMode().IsOk());
    std::unique_ptr<brpc::Channel> signedChannel;
    const auto *nativeService = google::protobuf::DescriptorPool::generated_pool()->FindServiceByName(
        "datasystem.WorkerService");
    ASSERT_TRUE(signedApi.CreateRpcChannel(config, nativeService, WorkerServiceAuth::descriptor(),
                                          signedChannel).IsOk());
    EXPECT_NE(dynamic_cast<BrpcAuthChannel *>(signedChannel.get()), nullptr);
    auto signedClone = signedApi.CloneWith(HostPort("127.0.0.1", 2));
    ASSERT_NE(signedClone, nullptr);
    ASSERT_TRUE(signedClone->UpdateAkSk("test-only-new-access", secret).IsOk());
    ASSERT_TRUE(provider->SnapshotClientKey(snapshot).IsOk());
    EXPECT_EQ(snapshot.accessKey, "test-only-new-access");
    EXPECT_EQ(std::string(snapshot.secretKey.GetData(), snapshot.secretKey.GetSize()),
              std::string(secret.GetData(), secret.GetSize()));

    Signature borrowed("test-only-raw-access", SensitiveValue("test-only-raw-secret"));
    ClientRpcAuthModeProbe raw(HostPort("127.0.0.1", 1), HeartbeatType::NO_HEARTBEAT, "", &borrowed);
    EXPECT_EQ(raw.InitializeRpcAuthMode().GetCode(), K_INVALID);
}

}  // namespace
}  // namespace ut
}  // namespace datasystem
