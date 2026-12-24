/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2024. All rights reserved.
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
 * Description: RpcStubCacheMgr class test.
 */

#include <gtest/gtest.h>

#include <chrono>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <brpc/socket.h>
#include <brpc/socket_map.h>

#include "ut/common.h"
#include "datasystem/common/rpc/rpc_stub_base.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/rpc/rpc_stub_cache_mgr.h"
#include "datasystem/common/util/format.h"
#include "datasystem/common/flags/common_flags.h"
#include "datasystem/common/util/net_util.h"
#include "datasystem/common/util/random_data.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/utils/status.h"
#include "common/rpc_stub_cache_mgr/rpc_stub_cache_mgr_test_helper.h"

namespace datasystem {
namespace ut {
class RpcStubCacheMgrTest : public CommonTest {
public:
    void BasicTest()
    {
        RandomData rand;
        int loopNum = 10000;
        int rangeMax = 10;
        int typNum = 2;
        int removeInterval = 10;
        for (auto i = 0; i < loopNum; i++) {
            int startNum = rand.GetRandomUint64(0, rangeMax - 1);
            int endNum = rand.GetRandomUint64(startNum + 1, rangeMax);
            int typeId = rand.GetRandomIndex(typNum);
            StubType type;
            if (typeId == 0) {
                type = StubType::TEST_TYPE_1;
            } else {
                type = StubType::TEST_TYPE_2;
            }
            TestHelper(startNum, endNum, type);
            if (i != 0 && i % removeInterval == 0) {
                int removeIndex = rand.GetRandomIndex(rangeMax);
                HostPort hostPort("127.0.0.1", removeIndex);
                auto status1 = RpcStubCacheMgrForTest::Instance().Remove(hostPort, StubType::TEST_TYPE_1);
                auto status2 = RpcStubCacheMgrForTest::Instance().Remove(hostPort, StubType::TEST_TYPE_2);
                ASSERT_TRUE(status1.GetCode() == K_OK || status1.GetCode() == K_NOT_FOUND);
                ASSERT_TRUE(status2.GetCode() == K_OK || status2.GetCode() == K_NOT_FOUND);
            }
        }
    }

private:
    void TestHelper(int startNum, int endNum, StubType type)
    {
        for (auto i = startNum; i < endNum; i++) {
            HostPort hostPort("127.0.0.1", i);
            std::shared_ptr<RpcStubBase> rpcStub;
            DS_ASSERT_OK(RpcStubCacheMgrForTest::Instance().GetStub(hostPort, type, rpcStub));
            auto ptr = std::dynamic_pointer_cast<RpcStubForTest>(rpcStub);
            ASSERT_NE(ptr, nullptr);
            ASSERT_EQ(ptr->GetMsg(), hostPort.ToString() + std::to_string(static_cast<int>(type)));
        }
    }
};

class RpcAuthCacheProbe : public RpcStubCacheMgr {
public:
    size_t CreatorCount() const { return creators_.size(); }
    Status Create(StubType type, std::shared_ptr<RpcStubBase> &out)
    {
        return creators_.at(type)(HostPort("127.0.0.1", 1), out);
    }
};

TEST_F(RpcStubCacheMgrTest, AuthenticationCreatorsFreezeOwnerAndRetainItOnlyForSignedChannels)
{
    auto provider = std::make_shared<Signature>("test-only-cache-access", SensitiveValue("test-only-cache-secret"));
    {
        RpcAuthCacheProbe reference;
        ASSERT_TRUE(reference.Init(8, HostPort(), provider).IsOk());
        RpcAuthCacheProbe retry;
        ASSERT_TRUE(inject::Set("RpcStubCacheMgr.InitCreators", "return(K_OUT_OF_MEMORY)").IsOk());
        Raii clear([] { (void)inject::Clear("RpcStubCacheMgr.InitCreators"); });
        EXPECT_EQ(retry.Init(8, HostPort(), provider).GetCode(), K_OUT_OF_MEMORY);
        EXPECT_EQ(retry.CreatorCount(), 0);
        ASSERT_TRUE(inject::Clear("RpcStubCacheMgr.InitCreators").IsOk());
        EXPECT_TRUE(retry.Init(8, HostPort(), provider).IsOk());
        EXPECT_EQ(retry.CreatorCount(), reference.CreatorCount());
    }
    const std::weak_ptr<Signature> weak = provider;
    std::shared_ptr<RpcStubBase> worker;
    std::shared_ptr<RpcStubBase> coordinator;
    {
        RpcAuthCacheProbe plain;
        ASSERT_TRUE(plain.Init(8).IsOk());
        EXPECT_EQ(plain.Init(8, HostPort(), provider).GetCode(), K_NOT_SUPPORTED);
        RpcAuthCacheProbe authenticated;
        ASSERT_TRUE(authenticated.Init(8, HostPort(), provider).IsOk());
        EXPECT_TRUE(authenticated.Init(8).IsOk());
        auto other = std::make_shared<Signature>("test-only-other-access", SensitiveValue("test-only-other-secret"));
        EXPECT_EQ(authenticated.Init(8, HostPort(), other).GetCode(), K_NOT_SUPPORTED);
        ASSERT_TRUE(authenticated.Create(StubType::WORKER_WORKER_OC_SVC, worker).IsOk());
        ASSERT_TRUE(authenticated.Create(StubType::TO_COORDINATOR_SVC, coordinator).IsOk());
        provider.reset();
    }
    EXPECT_TRUE(worker->GetInitStatus().IsOk());
    EXPECT_TRUE(coordinator->GetInitStatus().IsOk());
    EXPECT_FALSE(weak.expired());
    worker.reset();
    EXPECT_TRUE(weak.expired());
    coordinator.reset();
}

TEST_F(RpcStubCacheMgrTest, MasterStubReusesRecoveredChannelWhileDefaultSocketIsDown)
{
    constexpr int cacheSize = 4;
    const HostPort peer("127.0.0.1", 1);
    RpcAuthCacheProbe cache;
    DS_ASSERT_OK(cache.Init(cacheSize));
    std::shared_ptr<RpcStubBase> original;
    DS_ASSERT_OK(cache.GetStub(peer, StubType::WORKER_MASTER_OC_SVC, original));
    butil::EndPoint endpoint;
    ASSERT_EQ(butil::str2endpoint(peer.Host().c_str(), peer.Port(), &endpoint), 0);
    brpc::SocketId socketId;
    ASSERT_EQ(brpc::SocketMapFind(brpc::SocketMapKey(endpoint), &socketId), 0);
    ASSERT_EQ(brpc::Socket::SetFailed(socketId), 0);

    std::shared_ptr<RpcStubBase> recovered;
    DS_ASSERT_OK(cache.GetStub(peer, StubType::WORKER_MASTER_OC_SVC, recovered));
    ASSERT_NE(recovered, original);
    std::shared_ptr<RpcStubBase> reused;
    DS_ASSERT_OK(cache.GetStub(peer, StubType::WORKER_MASTER_OC_SVC, reused));
    EXPECT_EQ(reused, recovered);
    EXPECT_EQ(cache.Size(), 1u);
}

TEST_F(RpcStubCacheMgrTest, ConcurrentMasterRecoveryPublishesOneChannel)
{
    constexpr int cacheSize = 4;
    constexpr auto waitTimeout = std::chrono::seconds(3);
    constexpr auto peerPort = 2;
    constexpr auto type = StubType::WORKER_MASTER_OC_SVC;
    constexpr char recovery[] = "RpcStubCacheMgr.CreateMasterRecoveryChannel";
    const HostPort peer("127.0.0.1", peerPort);
    RpcAuthCacheProbe cache;
    DS_ASSERT_OK(cache.Init(cacheSize));
    std::shared_ptr<RpcStubBase> original;
    DS_ASSERT_OK(cache.GetStub(peer, type, original));
    butil::EndPoint endpoint;
    ASSERT_EQ(butil::str2endpoint(peer.Host().c_str(), peer.Port(), &endpoint), 0);
    brpc::SocketId socketId;
    ASSERT_EQ(brpc::SocketMapFind(brpc::SocketMapKey(endpoint), &socketId), 0);
    ASSERT_EQ(brpc::Socket::SetFailed(socketId), 0);

    constexpr char observed[] = "RpcStubCacheMgr.MasterStaleObserved";
    std::promise<bool> paused;
    auto ready = paused.get_future();
    bool entered = false;
    std::shared_ptr<RpcStubBase> late;
    std::future<Status> request;
    // Release the paused call before the async future is joined, including on assertion failure.
    Raii clear([&] {
        (void)inject::Clear(observed);
        (void)inject::Clear(recovery);
    });
    DS_ASSERT_OK(inject::Set(recovery, "off"));
    DS_ASSERT_OK(inject::Set(observed, "1*pause()"));
    DS_ASSERT_OK(inject::SetPauseEnteredHook(observed, [&] {
        entered = true;
        paused.set_value(true);
    }));
    request = std::async(std::launch::async, [&] {
        // Clearing before pause is armed can lose the wakeup. Report an early return on this same thread.
        Raii notify([&] {
            if (!entered) {
                paused.set_value(false);
            }
        });
        return cache.GetStub(peer, type, late, std::chrono::steady_clock::now() + waitTimeout);
    });
    ASSERT_TRUE(ready.get());
    std::shared_ptr<RpcStubBase> recovered;
    DS_ASSERT_OK(cache.GetStub(peer, type, recovered, std::chrono::steady_clock::now() + waitTimeout));
    DS_ASSERT_OK(inject::Clear(observed));
    DS_ASSERT_OK(request.get());
    ASSERT_NE(recovered, nullptr);
    EXPECT_NE(recovered, original);
    EXPECT_EQ(late, recovered);
    EXPECT_EQ(inject::GetExecuteCount(recovery), 1u);
}

TEST_F(RpcStubCacheMgrTest, BasicTest)
{
    int cacheNum = 5;
    DS_ASSERT_OK(RpcStubCacheMgrForTest::Instance().InitForTest(cacheNum));
    BasicTest();
}

TEST_F(RpcStubCacheMgrTest, BoundaryTest)
{
    int cacheNum = 1;
    DS_ASSERT_OK(RpcStubCacheMgrForTest::Instance().InitForTest(cacheNum));
    BasicTest();
}

TEST_F(RpcStubCacheMgrTest, TestSomeStubsAlwaysHeldByUser)
{
    int cacheNum = 5;
    DS_ASSERT_OK(RpcStubCacheMgrForTest::Instance().InitForTest(cacheNum));
    HostPort hostPort("127.0.0.2", 0);
    std::shared_ptr<RpcStubBase> rpcStub;
    DS_ASSERT_OK(RpcStubCacheMgrForTest::Instance().GetStub(hostPort, StubType::TEST_TYPE_1, rpcStub));
    BasicTest();
}

TEST_F(RpcStubCacheMgrTest, TestCacheFullAndCannotEvict)
{
    int cacheNum = 2;
    int keyIndex0 = 0, keyIndex1 = 1, keyIndex2 = 2;
    DS_ASSERT_OK(RpcStubCacheMgrForTest::Instance().InitForTest(cacheNum));
    HostPort hostPort0("127.0.0.1", keyIndex0);
    std::shared_ptr<RpcStubBase> rpcStub0;
    DS_ASSERT_OK(RpcStubCacheMgrForTest::Instance().GetStub(hostPort0, StubType::TEST_TYPE_1, rpcStub0));
    HostPort hostPort1("127.0.0.1", keyIndex1);
    std::shared_ptr<RpcStubBase> rpcStub1;
    DS_ASSERT_OK(RpcStubCacheMgrForTest::Instance().GetStub(hostPort1, StubType::TEST_TYPE_1, rpcStub1));
    HostPort hostPort2("127.0.0.1", keyIndex2);
    std::shared_ptr<RpcStubBase> rpcStub2;
    auto rc = RpcStubCacheMgrForTest::Instance().GetStub(hostPort2, StubType::TEST_TYPE_1, rpcStub2);
    ASSERT_EQ(rc.GetCode(), K_RUNTIME_ERROR);
}

TEST_F(RpcStubCacheMgrTest, CachePressureFailsFastWithoutSleep)
{
    constexpr int cacheNum = 1;
    constexpr auto schedulingTolerance = std::chrono::milliseconds(50);
    DS_ASSERT_OK(RpcStubCacheMgrForTest::Instance().InitForTest(cacheNum));
    std::shared_ptr<RpcStubBase> heldStub;
    DS_ASSERT_OK(RpcStubCacheMgrForTest::Instance().GetStub(
        HostPort("127.0.0.1", 1), StubType::TEST_TYPE_1, heldStub));

    std::shared_ptr<RpcStubBase> unavailableStub;
    const auto start = std::chrono::steady_clock::now();
    const auto rc = RpcStubCacheMgrForTest::Instance().GetStub(
        HostPort("127.0.0.1", 2), StubType::TEST_TYPE_1, unavailableStub,
        start + std::chrono::milliseconds(20));
    EXPECT_EQ(rc.GetCode(), K_RUNTIME_ERROR);
    EXPECT_LT(std::chrono::steady_clock::now() - start, schedulingTolerance);
    EXPECT_EQ(RpcStubCacheMgrForTest::Instance().Size(), 1);
    std::shared_ptr<RpcStubBase> observedHeldStub;
    DS_ASSERT_OK(RpcStubCacheMgrForTest::Instance().GetStub(
        HostPort("127.0.0.1", 1), StubType::TEST_TYPE_1, observedHeldStub));
    EXPECT_NE(observedHeldStub, nullptr);
    EXPECT_EQ(RpcStubCacheMgrForTest::Instance().Size(), 1);
}

TEST_F(RpcStubCacheMgrTest, TestParallelGetStub)
{
    int threadNum = 20, cacheNum = threadNum, loopNum = 10000;
    int maxFdNum = cacheNum + threadNum;
    DS_ASSERT_OK(RpcStubCacheMgrForTest::Instance().InitForTest(cacheNum, maxFdNum));

    auto func = [&loopNum](int threadNum) {
        for (auto i = 0; i < loopNum; i++) {
            HostPort hostPort("127.0.0." + std::to_string(threadNum), i);
            std::shared_ptr<RpcStubBase> rpcStub;
            DS_ASSERT_OK(RpcStubCacheMgrForTest::Instance().GetStub(hostPort, StubType::TEST_TYPE_1, rpcStub));
            auto ptr = std::dynamic_pointer_cast<RpcStubForTest>(rpcStub);
            ASSERT_NE(ptr, nullptr);
            ASSERT_EQ(ptr->GetMsg(), hostPort.ToString() + std::to_string(static_cast<int>(StubType::TEST_TYPE_1)));
        }
    };

    std::vector<std::thread> threads;
    for (int i = 0; i < threadNum; i++) {
        threads.push_back(std::thread(func, i));
    }
    for (auto &t : threads) {
        t.join();
    }
}

TEST_F(RpcStubCacheMgrTest, TestCoordinatorCreatorsRemainRegisteredWhenBrpcEnabled)
{
    constexpr int cacheNum = 10;
    DS_ASSERT_OK(RpcStubCacheMgrForTest::Instance().InitForTest(cacheNum));
    EXPECT_TRUE(RpcStubCacheMgrForTest::Instance().HasCreatorForTest(StubType::TO_COORDINATOR_SVC));
    EXPECT_TRUE(RpcStubCacheMgrForTest::Instance().HasCreatorForTest(StubType::COORDINATOR_WORKER_SVC));
}

TEST_F(RpcStubCacheMgrTest, TestCreateStubFailed)
{
    int cacheNum = 10;
    DS_ASSERT_OK(RpcStubCacheMgrForTest::Instance().InitForTest(cacheNum));
    HostPort hostPort("127.0.0.1", 0);
    std::shared_ptr<RpcStubBase> rpcStub;
    DS_ASSERT_NOT_OK(RpcStubCacheMgrForTest::Instance().GetStub(hostPort, StubType::TEST_TYPE_3, rpcStub));
    ASSERT_EQ(0, RpcStubCacheMgrForTest::Instance().Size());
}

TEST_F(RpcStubCacheMgrTest, TcpPortProbeDistinguishesListeningAndRefused)
{
    constexpr int kProbeTimeoutMs = 100;
    constexpr int kInvalidFd = -1;
    int listener = socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(listener, 0);
    Raii listenerCloser([&listener]() {
        if (listener >= 0) {
            close(listener);
        }
    });

    struct sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = 0;
    ASSERT_EQ(bind(listener, reinterpret_cast<struct sockaddr *>(&address), sizeof(address)), 0);
    ASSERT_EQ(listen(listener, 1), 0);
    socklen_t addressLength = sizeof(address);
    ASSERT_EQ(getsockname(listener, reinterpret_cast<struct sockaddr *>(&address), &addressLength), 0);

    HostPort endpoint("127.0.0.1", ntohs(address.sin_port));
    EXPECT_EQ(ProbeTcpPort(endpoint, kProbeTimeoutMs), TcpPortProbeResult::AVAILABLE);

    ASSERT_EQ(close(listener), 0);
    listener = kInvalidFd;
    EXPECT_EQ(ProbeTcpPort(endpoint, kProbeTimeoutMs), TcpPortProbeResult::PEER_DEAD);
}

TEST_F(RpcStubCacheMgrTest, TestParallelCreateStubFailedAndGetStub)
{
    int cacheNum = 10;
    DS_ASSERT_OK(RpcStubCacheMgrForTest::Instance().InitForTest(cacheNum));
    auto func = []() {
        int loopNum = 10000;
        for (int i = 0; i < loopNum; ++i) {
            HostPort hostPort("127.0.0.1", 0);
            std::shared_ptr<RpcStubBase> rpcStub;
            DS_ASSERT_NOT_OK(RpcStubCacheMgrForTest::Instance().GetStub(hostPort, StubType::TEST_TYPE_3, rpcStub));
        }
    };

    std::vector<std::thread> threads;
    int threadNum = 2;
    for (int i = 0; i < threadNum; i++) {
        threads.push_back(std::thread(func));
    }
    for (auto &t : threads) {
        t.join();
    }

    ASSERT_EQ(0, RpcStubCacheMgrForTest::Instance().Size());
}
}  // namespace ut
}  // namespace datasystem
