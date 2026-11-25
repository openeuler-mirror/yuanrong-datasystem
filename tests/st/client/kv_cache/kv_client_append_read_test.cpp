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

/** Description: Tests routed KVClient Append. */

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "client/object_cache/oc_client_common.h"
#include "datasystem/common/flags/flags.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/log/access_recorder.h"
#include "datasystem/common/rdma/fast_transport_base.h"
#include "datasystem/kv_client.h"

DS_DECLARE_bool(enable_urma);

namespace datasystem {
namespace st {
namespace {
constexpr uint32_t WORKER_INDEX = 0;
constexpr int APPEND_RECORD_COUNT = 1000;
constexpr size_t TCP_INLINE_LIMIT = 512 * 1024;
constexpr char SKIP_WARMUP_INJECT[] = "ObjectClientImpl.ClientWorkerWarmup.skip";
constexpr char SHM_HOST_ID_ENV[] = "kv_client_append_test_host_id";
constexpr char QUERY_AND_GET_INJECT[] = "client.transport.query_and_get";
constexpr char GET_OBJECT_REMOTE_INJECT[] = "client.transport.get_object_remote";
constexpr char BATCH_GET_OBJECT_REMOTE_INJECT[] = "client.transport.batch_get_object_remote";
constexpr char WORKER_OC_GET_INJECT[] = "client.transport.worker_oc_get";
constexpr char TCP_ENCODE_INJECT[] = "worker.QueryAndGet.EncodeTcp";
constexpr char SHM_ENCODE_INJECT[] = "worker.QueryAndGet.EncodeShm";
constexpr char AFTER_TTL_UPDATE[] = "master.update_meta_failure";
constexpr char ALLOCATE_MEMORY_INJECT[] = "worker.Allocator.AllocateMemory";
constexpr char QUERY_METADATA_INJECT[] = "worker.QueryAndGet.QueryMissMetadata";
}  // namespace

class KVClientAppendTest : public OCClientCommon {
protected:
    explicit KVClientAppendTest(bool useShm = false) : useShm_(useShm)
    {
    }

    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        opts.numCoordinators = 1;
        opts.numWorkers = 1;
        opts.workerGflagParams = " -shared_memory_size_mb=512 -arena_per_tenant=1 -enable_urma=false"
                                 " -authorization_enable=false";
        if (useShm_) {
            opts.workerGflagParams +=
                " -ipc_through_shared_memory=true -host_id_env_name=" + std::string(SHM_HOST_ID_ENV);
        } else {
            opts.workerGflagParams += " -ipc_through_shared_memory=false -host_id_env_name=";
        }
    }

    void SetUp() override
    {
        previousEnableUrma_ = FLAGS_enable_urma;
        FLAGS_enable_urma = false;
        if (!useShm_ && IsUrmaEnabled()) {
            GTEST_SKIP() << "Run the TCP Append tests in a process without an initialized UB runtime";
        }

        if (useShm_) {
            ASSERT_EQ(setenv(SHM_HOST_ID_ENV, SHM_HOST_ID_ENV, 1), 0);
        }
        DS_ASSERT_OK(inject::Set(SKIP_WARMUP_INJECT, "call()"));
        ASSERT_NO_FATAL_FAILURE(ExternalClusterTest::SetUp());
        ASSERT_NO_FATAL_FAILURE(InitRoutedClient(client_));
    }

    void InitRoutedClient(std::unique_ptr<KVClient> &client)
    {
        ConnectOptions options;
        InitConnectOpt(WORKER_INDEX, options);
        options.enableLocalCache = false;
        options.dataPlacementPolicy = DataPlacementPolicy::PREFERRED_META_OWNER;
        client = std::make_unique<KVClient>(options);
        DS_ASSERT_OK(client->Init());
    }

    void TearDown() override
    {
        client_.reset();
        if (cluster_ != nullptr) {
            ExternalClusterTest::TearDown();
        }
        for (const char *point : { SKIP_WARMUP_INJECT, QUERY_AND_GET_INJECT, GET_OBJECT_REMOTE_INJECT,
                                  BATCH_GET_OBJECT_REMOTE_INJECT, WORKER_OC_GET_INJECT }) {
            (void)inject::Clear(point);
        }
        if (useShm_) {
            (void)unsetenv(SHM_HOST_ID_ENV);
        }
        FLAGS_enable_urma = previousEnableUrma_;
    }

    const char *ExpectedTransport() const
    {
        return useShm_ ? "SHM" : "TCP";
    }

    void AssertValue(const std::string &key, const std::string &expected)
    {
        std::string actual;
        DS_ASSERT_OK(client_->Get(key, actual));
        ASSERT_EQ(AccessTransportTracker::ToString(), ExpectedTransport());
        ASSERT_EQ(actual, expected);
    }

    void AssertExpires(const std::string &key, std::chrono::steady_clock::time_point deadline)
    {
        std::string value;
        Status status;
        do {
            status = client_->Get(key, value);
            if (status.GetCode() == K_NOT_FOUND) {
                return;
            }
            DS_ASSERT_OK(status);
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        } while (std::chrono::steady_clock::now() < deadline);
        ASSERT_EQ(status.GetCode(), K_NOT_FOUND) << "Key still visible: " << key;
    }

    void WatchInlineReads(const char *encodePoint)
    {
        for (const char *point : { QUERY_AND_GET_INJECT, GET_OBJECT_REMOTE_INJECT, BATCH_GET_OBJECT_REMOTE_INJECT,
                                  WORKER_OC_GET_INJECT }) {
            DS_ASSERT_OK(inject::Set(point, "call()"));
        }
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, WORKER_INDEX, encodePoint, "call()"));
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, WORKER_INDEX, QUERY_METADATA_INJECT, "call()"));
    }

    void AssertInlineRead(const std::string &key, const std::string &expected, const char *encodePoint)
    {
        const auto qag = inject::GetExecuteCount(QUERY_AND_GET_INJECT);
        const auto get = inject::GetExecuteCount(GET_OBJECT_REMOTE_INJECT);
        const auto batchGet = inject::GetExecuteCount(BATCH_GET_OBJECT_REMOTE_INJECT);
        const auto shmGet = inject::GetExecuteCount(WORKER_OC_GET_INJECT);
        uint64_t encodeBefore = 0;
        uint64_t queryBefore = 0;
        DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, WORKER_INDEX, encodePoint, encodeBefore));
        DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, WORKER_INDEX, QUERY_METADATA_INJECT, queryBefore));

        ASSERT_NO_FATAL_FAILURE(AssertValue(key, expected));

        ASSERT_EQ(inject::GetExecuteCount(QUERY_AND_GET_INJECT), qag + 1);
        ASSERT_EQ(inject::GetExecuteCount(GET_OBJECT_REMOTE_INJECT), get);
        ASSERT_EQ(inject::GetExecuteCount(BATCH_GET_OBJECT_REMOTE_INJECT), batchGet);
        ASSERT_EQ(inject::GetExecuteCount(WORKER_OC_GET_INJECT), shmGet);
        uint64_t encodeAfter = 0;
        uint64_t queryAfter = 0;
        DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, WORKER_INDEX, encodePoint, encodeAfter));
        DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, WORKER_INDEX, QUERY_METADATA_INJECT, queryAfter));
        ASSERT_EQ(encodeAfter, encodeBefore + 1);
        ASSERT_EQ(queryAfter, queryBefore);
    }

    void AssertMixedMultiGet()
    {
        const auto appendKey = ObjectKey();
        const auto ordinaryKey = ObjectKey();
        const auto missingKey = ObjectKey();
        const std::string first("a\0", 2);
        const std::string second("\0b", 2);
        const std::string ordinary = "ordinary value";
        DS_ASSERT_OK(client_->Append(appendKey, first, AppendParam{}));
        DS_ASSERT_OK(client_->Append(appendKey, second, AppendParam{}));
        DS_ASSERT_OK(client_->Set(ordinaryKey, ordinary));

        std::vector<std::string> actual;
        DS_ASSERT_OK(client_->Get({ ordinaryKey, missingKey, appendKey }, actual));
        ASSERT_EQ(AccessTransportTracker::ToString(), ExpectedTransport());
        ASSERT_EQ(actual, (std::vector<std::string>{ ordinary, "", first + second }));
    }

    std::unique_ptr<KVClient> client_;
    const bool useShm_;
    bool previousEnableUrma_ = false;
};

class KVClientShmAppendTest : public KVClientAppendTest {
protected:
    KVClientShmAppendTest() : KVClientAppendTest(true)
    {
    }
};

class KVClientAppendEvictTest : public KVClientAppendTest {
protected:
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        opts.numCoordinators = 1;
        opts.numWorkers = 1;
        opts.workerGflagParams = "-shared_memory_size_mb=48 -arena_per_tenant=1 -enable_urma=false"
                                 " -ipc_through_shared_memory=false -authorization_enable=false";
    }
};

TEST_F(KVClientAppendTest, AppendRejectsInvalidParametersBeforePublishing)
{
    const auto key = ObjectKey();
    AppendParam param;
    EXPECT_EQ(client_->Append("invalid/key", "x", param).GetCode(), K_INVALID);
    EXPECT_EQ(client_->Append(key, "", param).GetCode(), K_INVALID);
    param.writeMode = WriteMode::WRITE_THROUGH_L2_CACHE;
    EXPECT_EQ(client_->Append(key, "x", param).GetCode(), K_NOT_SUPPORTED);
    constexpr uint32_t capacity = 8;
    param.writeMode = WriteMode::NONE_L2_CACHE_EVICT;
    param.initialCapacityBytes = capacity + 1;
    param.maxTotalSizeBytes = capacity;
    EXPECT_EQ(client_->Append(key, "x", param).GetCode(), K_INVALID);
    std::string actual;
    EXPECT_EQ(client_->Get(key, actual).GetCode(), K_NOT_FOUND);

    param.initialCapacityBytes = capacity;
    DS_ASSERT_OK(client_->Append(key, "x", param));
    ASSERT_NO_FATAL_FAILURE(AssertValue(key, "x"));
}

TEST_F(KVClientAppendTest, LocalCacheClientRejectsAppendAndStillSupportsSetGet)
{
    ConnectOptions options;
    InitConnectOpt(WORKER_INDEX, options);
    options.enableLocalCache = true;
    KVClient bound(options);
    DS_ASSERT_OK(bound.Init());
    const auto key = ObjectKey();
    ASSERT_EQ(bound.Append(key, "suffix", {}).GetCode(), K_NOT_SUPPORTED);
    std::string actual;
    ASSERT_EQ(client_->Get(key, actual).GetCode(), K_NOT_FOUND);

    DS_ASSERT_OK(bound.Set(key, "ordinary value"));
    DS_ASSERT_OK(bound.Get(key, actual));
    EXPECT_EQ(actual, "ordinary value");
}

TEST_F(KVClientAppendTest, ConcurrentSetAndAppendPublishOnlyOneType)
{
    std::unique_ptr<KVClient> other;
    ASSERT_NO_FATAL_FAILURE(InitRoutedClient(other));
    const auto key = ObjectKey();
    std::promise<void> setReady;
    std::promise<void> start;
    auto gate = start.get_future();
    auto set = std::async(std::launch::async, [&] {
        setReady.set_value();
        gate.wait();
        return other->Set(key, "set");
    });
    setReady.get_future().wait();
    start.set_value();
    const auto append = client_->Append(key, "append", {});
    const auto setStatus = set.get();
    ASSERT_NE(setStatus.IsOk(), append.IsOk()) << setStatus.ToString() << ", " << append.ToString();
    EXPECT_EQ(setStatus.IsOk() ? append.GetCode() : setStatus.GetCode(), K_INVALID);
    ASSERT_NO_FATAL_FAILURE(AssertValue(key, setStatus.IsOk() ? "set" : "append"));
}

TEST_F(KVClientAppendTest, TcpAppendPreservesBinaryDataAcrossCapacityGrowth)
{
    const auto key = ObjectKey();
    const std::string first("a\0b", 3);
    std::string suffix(TCP_INLINE_LIMIT, 'x');
    suffix.front() = '\0';
    suffix.back() = '\0';
    AppendParam param;
    param.initialCapacityBytes = static_cast<uint32_t>(first.size());

    DS_ASSERT_OK(client_->Append(key, first, param));
    ASSERT_EQ(AccessTransportTracker::ToString(), "TCP");
    ASSERT_NO_FATAL_FAILURE(AssertValue(key, first));

    DS_ASSERT_OK(client_->Append(key, suffix, AppendParam{}));
    ASSERT_EQ(AccessTransportTracker::ToString(), "TCP");
    // The combined size exceeds the QueryAndGet inline TCP limit and requires a second data RPC.
    ASSERT_NO_FATAL_FAILURE(AssertValue(key, first + suffix));
}

TEST_F(KVClientAppendTest, TcpAppendReadsOneThousandRecordsInOrder)
{
    const auto key = ObjectKey();
    std::string expected;
    for (int i = 0; i < APPEND_RECORD_COUNT; ++i) {
        SCOPED_TRACE(i);
        const auto suffix = std::to_string(i) + ",";
        DS_ASSERT_OK(client_->Append(key, suffix, AppendParam{}));
        expected += suffix;
        if ((i + 1) % 250 == 0) {
            ASSERT_NO_FATAL_FAILURE(AssertValue(key, expected));
        }
    }
}

TEST_F(KVClientAppendTest, TcpMultiGetPreservesAppendOrdinaryAndMissingSlots)
{
    ASSERT_NO_FATAL_FAILURE(AssertMixedMultiGet());
}

TEST_F(KVClientAppendTest, TcpAppendAfterAnotherClientReadsPriorSuffix)
{
    std::unique_ptr<KVClient> otherClient;
    ASSERT_NO_FATAL_FAILURE(InitRoutedClient(otherClient));
    const auto key = ObjectKey();
    const std::string first("A\0a", 3);
    const std::string second("\0Bb", 3);
    DS_ASSERT_OK(client_->Append(key, first, AppendParam{}));

    std::string actual;
    DS_ASSERT_OK(otherClient->Get(key, actual));
    ASSERT_EQ(actual, first);
    DS_ASSERT_OK(otherClient->Append(key, second, AppendParam{}));
    ASSERT_NO_FATAL_FAILURE(AssertValue(key, first + second));
    DS_ASSERT_OK(otherClient->Get(key, actual));
    ASSERT_EQ(actual, first + second);
}

TEST_F(KVClientAppendTest, TcpQueryAndGetInlinesLocalAppendAndOrdinaryObjects)
{
    const auto appendKey = ObjectKey();
    const auto ordinaryKey = ObjectKey();
    const std::string first("A\0", 2);
    const std::string second("\0B", 2);
    DS_ASSERT_OK(client_->Append(appendKey, first, AppendParam{}));
    DS_ASSERT_OK(client_->Append(appendKey, second, AppendParam{}));
    DS_ASSERT_OK(client_->Set(ordinaryKey, "ordinary value"));

    ASSERT_NO_FATAL_FAILURE(WatchInlineReads(TCP_ENCODE_INJECT));
    ASSERT_NO_FATAL_FAILURE(AssertInlineRead(appendKey, first + second, TCP_ENCODE_INJECT));
    ASSERT_NO_FATAL_FAILURE(AssertInlineRead(ordinaryKey, "ordinary value", TCP_ENCODE_INJECT));
}

TEST_F(KVClientShmAppendTest, ShmAppendCreatesAndPreservesBinaryDataInQueryAndGet)
{
    const auto appendKey = ObjectKey();
    const auto ordinaryKey = ObjectKey();
    const std::string first("A\0a", 3);
    const std::string second("\0Bb", 3);
    DS_ASSERT_OK(client_->Set(ordinaryKey, "ordinary value"));
    ASSERT_NO_FATAL_FAILURE(WatchInlineReads(SHM_ENCODE_INJECT));

    DS_ASSERT_OK(client_->Append(appendKey, first, AppendParam{}));
    ASSERT_EQ(AccessTransportTracker::ToString(), "SHM");
    ASSERT_NO_FATAL_FAILURE(AssertInlineRead(appendKey, first, SHM_ENCODE_INJECT));
    DS_ASSERT_OK(client_->Append(appendKey, second, AppendParam{}));
    ASSERT_EQ(AccessTransportTracker::ToString(), "SHM");
    ASSERT_NO_FATAL_FAILURE(AssertInlineRead(appendKey, first + second, SHM_ENCODE_INJECT));
    ASSERT_NO_FATAL_FAILURE(AssertInlineRead(ordinaryKey, "ordinary value", SHM_ENCODE_INJECT));
}

TEST_F(KVClientShmAppendTest, ShmMultiGetPreservesAppendOrdinaryAndMissingSlots)
{
    ASSERT_NO_FATAL_FAILURE(AssertMixedMultiGet());
}
TEST_F(KVClientAppendEvictTest, OnlyEvictableAppendKeysCanBeRecreatedUnderMemoryPressure)
{
    const auto retained = ObjectKey();
    DS_ASSERT_OK(client_->Append(retained, "keep", {}));
    AppendParam evictable;
    evictable.writeMode = WriteMode::NONE_L2_CACHE_EVICT;
    evictable.initialCapacityBytes = 4 * 1024 * 1024;
    std::vector<std::string> published;
    for (size_t i = 0; i < 24; ++i) {
        const auto key = ObjectKey();
        const auto rc = client_->Append(key, "data", evictable);
        if (rc.GetCode() == K_OUT_OF_MEMORY) {
            break;
        }
        DS_ASSERT_OK(rc);
        published.push_back(key);
    }
    ASSERT_FALSE(published.empty());
    // A successful Set proves that both the Append directory and the old local entry have been removed.
    DS_ASSERT_OK(cluster_->WaitForExpectedResult([&] {
        for (const auto &key : published) {
            auto rc = client_->Set(key, "replacement");
            if (rc.IsOk()) {
                return rc;
            }
            if (rc.GetCode() != K_INVALID && rc.GetCode() != K_TRY_AGAIN && rc.GetCode() != K_OUT_OF_MEMORY) {
                return rc;
            }
        }
        return Status(K_TRY_AGAIN, "Waiting for Append eviction");
    }, 10, K_OK));
    EXPECT_EQ(client_->Set(retained, "replacement").GetCode(), K_INVALID);
    ASSERT_NO_FATAL_FAILURE(AssertValue(retained, "keep"));
}

TEST_F(KVClientAppendTest, TcpAppendBindsLogicalSizeLimit)
{
    constexpr uint64_t FOUR_MIB = 4 * 1024 * 1024;
    constexpr uint64_t TWELVE_MIB = 3 * FOUR_MIB;
    for (uint64_t requested : { FOUR_MIB, uint64_t{ 0 }, TWELVE_MIB }) {
        SCOPED_TRACE(requested);
        const auto key = ObjectKey();
        const auto totalSize = requested == 0 ? TWELVE_MIB : requested;
        const std::string first(totalSize / 2, 'a');
        const std::string second(totalSize / 2, 'b');
        AppendParam param;
        param.maxTotalSizeBytes = requested;
        DS_ASSERT_OK(client_->Append(key, first, param));

        param.maxTotalSizeBytes = 1;
        DS_ASSERT_OK(client_->Append(key, second, param));
        auto expected = first + second;
        if (requested == 0) {
            DS_ASSERT_OK(client_->Append(key, "x", param));
            expected += "x";
        } else {
            param.maxTotalSizeBytes = 2 * TWELVE_MIB;
            EXPECT_EQ(client_->Append(key, "x", param).GetCode(), K_OUT_OF_RANGE);
        }
        ASSERT_NO_FATAL_FAILURE(AssertValue(key, expected));
    }
}

TEST_F(KVClientAppendTest, TcpSetAndMSetKeepAppendObjectsUnchanged)
{
    const auto appendKey = ObjectKey();
    const auto ordinaryKey = ObjectKey();
    const std::string appendValue = "append value";
    const std::string ordinaryValue = "ordinary value";
    const std::string newOrdinaryValue = "updated ordinary value";
    DS_ASSERT_OK(client_->Append(appendKey, appendValue, AppendParam{}));
    DS_ASSERT_OK(client_->Set(ordinaryKey, ordinaryValue));

    ASSERT_EQ(client_->Append(ordinaryKey, "forbidden", AppendParam{}).GetCode(), K_INVALID);
    ASSERT_NO_FATAL_FAILURE(AssertValue(ordinaryKey, ordinaryValue));
    ASSERT_EQ(client_->Set(appendKey, "forbidden").GetCode(), K_INVALID);
    ASSERT_NO_FATAL_FAILURE(AssertValue(appendKey, appendValue));

    const std::vector<std::string> keys{ appendKey, ordinaryKey };
    const std::vector<StringView> values{ "forbidden", newOrdinaryValue };
    std::vector<std::string> failedKeys;
    DS_ASSERT_OK(client_->MSet(keys, values, failedKeys));
    ASSERT_EQ(failedKeys, (std::vector<std::string>{ appendKey }));
    ASSERT_NO_FATAL_FAILURE(AssertValue(appendKey, appendValue));
    ASSERT_NO_FATAL_FAILURE(AssertValue(ordinaryKey, newOrdinaryValue));
}

TEST_F(KVClientAppendTest, TcpAppendCreatesPositiveAndZeroTtlAndPreservesOriginalExpiry)
{
    constexpr auto ttl = std::chrono::seconds(6);
    constexpr auto cleanupGrace = std::chrono::seconds(2);
    const auto finiteKey = ObjectKey();
    const auto persistentKey = ObjectKey();
    AppendParam createParam;
    createParam.ttlSecond = static_cast<uint32_t>(ttl.count());
    DS_ASSERT_OK(client_->Append(finiteKey, "A", createParam));
    const auto originalExpiry = std::chrono::steady_clock::now() + ttl;
    DS_ASSERT_OK(client_->Append(persistentKey, "kept", AppendParam{}));
    ASSERT_NO_FATAL_FAILURE(AssertValue(finiteKey, "A"));

    std::this_thread::sleep_for(std::chrono::seconds(3));
    AppendParam preserveParam;
    preserveParam.ttlSecond = 60;
    DS_ASSERT_OK(client_->Append(finiteKey, "B", preserveParam));
    ASSERT_NO_FATAL_FAILURE(AssertValue(finiteKey, "AB"));
    ASSERT_NO_FATAL_FAILURE(AssertExpires(finiteKey, originalExpiry + cleanupGrace));
    ASSERT_NO_FATAL_FAILURE(AssertValue(persistentKey, "kept"));
}

TEST_F(KVClientAppendTest, TcpAppendRefreshesTheSameTtlOnEachSuccessfulPublish)
{
    constexpr auto ttl = std::chrono::seconds(6);
    constexpr auto cleanupGrace = std::chrono::seconds(2);
    constexpr auto cleanupMargin = std::chrono::milliseconds(250);
    const auto key = ObjectKey();
    const auto originalExpiryControl = ObjectKey();
    const auto firstRefreshControl = ObjectKey();
    AppendParam param;
    param.ttlSecond = static_cast<uint32_t>(ttl.count());
    DS_ASSERT_OK(client_->Append(key, "A", param));
    DS_ASSERT_OK(client_->Append(originalExpiryControl, "timer", param));
    const auto originalExpiry = std::chrono::steady_clock::now() + ttl;

    std::this_thread::sleep_for(std::chrono::seconds(3));
    param.isUpdateTtl = true;
    DS_ASSERT_OK(client_->Append(key, "B", param));
    DS_ASSERT_OK(client_->Append(firstRefreshControl, "timer", param));
    const auto firstRefreshExpiry = std::chrono::steady_clock::now() + ttl;
    ASSERT_NO_FATAL_FAILURE(AssertExpires(originalExpiryControl, originalExpiry + cleanupGrace));
    std::this_thread::sleep_for(cleanupMargin);
    ASSERT_NO_FATAL_FAILURE(AssertValue(key, "AB"));

    DS_ASSERT_OK(client_->Append(key, "C", param));
    const auto secondRefreshExpiry = std::chrono::steady_clock::now() + ttl;
    ASSERT_NO_FATAL_FAILURE(AssertExpires(firstRefreshControl, firstRefreshExpiry + cleanupGrace));
    std::this_thread::sleep_for(cleanupMargin);
    ASSERT_NO_FATAL_FAILURE(AssertValue(key, "ABC"));
    ASSERT_NO_FATAL_FAILURE(AssertExpires(key, secondRefreshExpiry + cleanupGrace));
}

TEST_F(KVClientAppendTest, UnconfirmedTtlRefreshKeepsSuffixInvisible)
{
    constexpr auto ttl = std::chrono::seconds(6);
    constexpr auto cleanupGrace = std::chrono::seconds(2);
    const auto key = ObjectKey();
    const auto control = ObjectKey();
    AppendParam param;
    param.ttlSecond = static_cast<uint32_t>(ttl.count());
    DS_ASSERT_OK(client_->Append(key, "A", param));
    DS_ASSERT_OK(client_->Append(control, "timer", param));
    const auto oldExpiry = std::chrono::steady_clock::now() + ttl;
    std::this_thread::sleep_for(ttl / 2);

    // The hook is after Master applied the TTL, before Worker received its acknowledgement.
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, WORKER_INDEX, AFTER_TTL_UPDATE, "return(K_RPC_PEER_DEAD)"));
    param.isUpdateTtl = true;
    ASSERT_TRUE(client_->Append(key, "lost", param).IsError());
    const auto refreshedExpiry = std::chrono::steady_clock::now() + ttl;
    uint64_t refreshes = 0;
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, WORKER_INDEX, AFTER_TTL_UPDATE, refreshes));
    ASSERT_GE(refreshes, 1u);
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, WORKER_INDEX, AFTER_TTL_UPDATE));
    ASSERT_NO_FATAL_FAILURE(AssertValue(key, "A"));

    ASSERT_NO_FATAL_FAILURE(AssertExpires(control, oldExpiry + cleanupGrace));
    param.isUpdateTtl = false;
    DS_ASSERT_OK(client_->Append(key, "B", param));
    ASSERT_NO_FATAL_FAILURE(AssertValue(key, "AB"));
    ASSERT_NO_FATAL_FAILURE(AssertExpires(key, refreshedExpiry + cleanupGrace));
}

TEST_F(KVClientAppendTest, ZeroTtlRefreshClearsExistingExpiry)
{
    constexpr auto ttl = std::chrono::seconds(3);
    constexpr auto cleanupGrace = std::chrono::seconds(2);
    const auto key = ObjectKey();
    const auto control = ObjectKey();
    AppendParam param;
    param.ttlSecond = static_cast<uint32_t>(ttl.count());
    DS_ASSERT_OK(client_->Append(key, "A", param));
    DS_ASSERT_OK(client_->Append(control, "timer", param));
    const auto oldExpiry = std::chrono::steady_clock::now() + ttl;

    param.ttlSecond = 0;
    param.isUpdateTtl = true;
    DS_ASSERT_OK(client_->Append(key, "B", param));
    ASSERT_NO_FATAL_FAILURE(AssertExpires(control, oldExpiry + cleanupGrace));
    ASSERT_NO_FATAL_FAILURE(AssertValue(key, "AB"));
}

TEST_F(KVClientAppendTest, TcpAppendAllocationFailureKeepsCommittedValue)
{
    const auto key = ObjectKey();
    AppendParam param;
    param.initialCapacityBytes = 3;
    DS_ASSERT_OK(client_->Append(key, "old", param));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, WORKER_INDEX, ALLOCATE_MEMORY_INJECT, "1*return(K_RUNTIME_ERROR)"));
    const std::string suffix(TCP_INLINE_LIMIT, 'x');

    ASSERT_EQ(client_->Append(key, suffix, AppendParam{}).GetCode(), K_RUNTIME_ERROR);
    uint64_t attempts = 0;
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, WORKER_INDEX, ALLOCATE_MEMORY_INJECT, attempts));
    ASSERT_EQ(attempts, 1u);
    ASSERT_NO_FATAL_FAILURE(AssertValue(key, "old"));
    DS_ASSERT_OK(client_->Append(key, suffix, AppendParam{}));
    ASSERT_NO_FATAL_FAILURE(AssertValue(key, "old" + suffix));
}

}  // namespace st
}  // namespace datasystem
