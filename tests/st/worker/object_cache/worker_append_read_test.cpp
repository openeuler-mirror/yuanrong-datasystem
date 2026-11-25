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

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "client/object_cache/oc_client_common.h"
#include "datasystem/client/mmap_manager/host_memory_pin_manager.h"
#include "datasystem/client/object_cache/transport/data_plane/shm_connection.h"
#include "client/kv_cache/append_st_rpc.h"
#include "datasystem/client/object_cache/transport/rpc/worker_rpc_client.h"
#include "datasystem/common/ak_sk/signature.h"
#include "datasystem/common/flags/flags.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/log/access_recorder.h"
#include "datasystem/common/rpc/api_deadline.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/request_context.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/thread_pool.h"
#include "datasystem/kv_client.h"

DS_DECLARE_string(host_id_env_name);

namespace datasystem {
namespace st {
namespace {
constexpr int32_t APPEND_RPC_TIMEOUT_MS = 5000;
constexpr char APPEND_SHM_HOST_ENV[] = "DS_APPEND_ST_SHM_HOST_ID";
constexpr char APPEND_SHM_HOST_ID[] = "append-st-worker-host";
constexpr char MMAP_UPLOAD_POINT[] = "IMmapTableEntry.mmap";
constexpr char SHM_ENCODE_POINT[] = "worker.QueryAndGet.EncodeShm";
constexpr char WORKER_CREATE_POINT[] = "worker.Create.begin";
constexpr char WORKER_ALLOCATE_POINT[] = "worker.Allocator.AllocateMemory";
constexpr char AFTER_CREATE_META[] = "MasterOCServiceImpl.CreateMeta.idempotence";
constexpr char AFTER_PUBLISH[] = "worker.after_publish";
constexpr char AFTER_TTL_REFRESH[] = "master.update_meta_failure";

}  // namespace

class WorkerAppendPublishTest : public OCClientCommon {
public:
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        opts.numCoordinators = 1;
        opts.numWorkers = 1;
        opts.waitWorkerReady = true;
        opts.workerGflagParams = "-shared_memory_size_mb=128 -arena_per_tenant=1 -ipc_through_shared_memory=true"
                                 " -enable_urma=false -host_id_env_name=" + std::string(APPEND_SHM_HOST_ENV);
    }

    void SetUp() override
    {
        previousHostFlag_ = FLAGS_host_id_env_name;
        if (const char *host = std::getenv(APPEND_SHM_HOST_ENV)) {
            previousHostValue_ = host;
        }
        FLAGS_host_id_env_name = APPEND_SHM_HOST_ENV;
        ASSERT_EQ(setenv(APPEND_SHM_HOST_ENV, APPEND_SHM_HOST_ID, 1), 0);
        OCClientCommon::SetUp();
        if (HasFatalFailure()) {
            return;
        }
        ConnectOptions options;
        InitConnectOpt(0, options);
        options.enableLocalCache = false;
        options.requestTimeoutMs = APPEND_RPC_TIMEOUT_MS;
        reader_ = std::make_unique<KVClient>(options);
        DS_ASSERT_OK(reader_->Init());

        DS_ASSERT_OK(cluster_->GetWorkerAddr(0, workerAddress_));
        auto signature = std::make_shared<Signature>(options.accessKey, options.secretKey);
        BrpcChannelConfig rpcConfig;
        rpcConfig.timeout_ms = APPEND_RPC_TIMEOUT_MS;
        rpc_ = std::make_shared<client::WorkerRpcClient>(workerAddress_, signature, rpcConfig);
        DS_ASSERT_OK(rpc_->Init());
        shmPool_ = std::make_shared<ThreadPool>(1, 1, "AppendStShm");
    }

    void TearDown() override
    {
        reader_.reset();
        shmPool_.reset();
        rpc_.reset();
        if (cluster_ != nullptr) {
            OCClientCommon::TearDown();
        }
        FLAGS_host_id_env_name = previousHostFlag_;
        if (previousHostValue_.has_value()) {
            (void)setenv(APPEND_SHM_HOST_ENV, previousHostValue_->c_str(), 1);
        } else {
            (void)unsetenv(APPEND_SHM_HOST_ENV);
        }
    }

protected:
    struct Writer {
        std::unique_ptr<client::ShmConnection> connection;
        std::shared_ptr<client::ShmSession> session;
        client::TransportRequestContext context;
    };

    Status InitWriter(Writer &writer)
    {
        ScopedRequestContext requestContext;
        ApiDeadlineGuard deadline(APPEND_RPC_TIMEOUT_MS);
        writer.connection = std::make_unique<client::ShmConnection>(workerAddress_, rpc_, shmPool_,
                                                                  std::make_shared<client::HostMemoryPinManager>(),
                                                                  shmPool_);
        RETURN_IF_NOT_OK(writer.connection->Acquire(writer.context, writer.session));
        writer.context.clientId = writer.session->ClientId();
        return Status::OK();
    }

    Status Reserve(const std::string &key, size_t suffixSize, const AppendParam &param, const Writer &writer,
                   AppendReservation &reservation, int64_t reservationTimeoutMs = APPEND_RPC_TIMEOUT_MS)
    {
        ScopedRequestContext scope;
        ApiDeadlineGuard deadline(APPEND_RPC_TIMEOUT_MS);
        return ReserveSuffix(*rpc_, writer.context, key, suffixSize, param, reservationTimeoutMs, reservation);
    }

    Status Upload(const std::string &suffix, const Writer &writer, const AppendReservation &reservation)
    {
        ScopedRequestContext requestContext;
        ApiDeadlineGuard deadline(APPEND_RPC_TIMEOUT_MS);
        return UploadSuffix(*writer.session, writer.context, suffix, reservation);
    }

    Status ReserveAndUpload(const std::string &key, const std::string &suffix, const AppendParam &param,
                            const Writer &writer, AppendReservation &reservation,
                            int64_t reservationTimeoutMs = APPEND_RPC_TIMEOUT_MS)
    {
        RETURN_IF_NOT_OK(Reserve(key, suffix.size(), param, writer, reservation, reservationTimeoutMs));
        return Upload(suffix, writer, reservation);
    }

    Status Publish(const std::string &key, const std::string &suffix, const AppendParam &param, const Writer &writer,
                   const AppendReservation &reservation)
    {
        ScopedRequestContext requestContext;
        ApiDeadlineGuard deadline(APPEND_RPC_TIMEOUT_MS);
        return PublishSuffix(*rpc_, writer.context, key, suffix, param, &reservation);
    }

    Status ReadLocalShmDescriptor(const std::string &key, const Writer &writer, QueryAndGetShmInfoPb &descriptor)
    {
        ScopedRequestContext requestContext;
        ApiDeadlineGuard deadline(APPEND_RPC_TIMEOUT_MS);
        QueryAndGetReqPb request;
        request.add_object_keys(key);
        request.mutable_data_request()->mutable_shm()->set_client_id(writer.context.clientId);
        QueryAndGetRspPb response;
        std::vector<RpcMessage> payloads;
        RETURN_IF_NOT_OK(rpc_->InvokeQueryAndGet(request, response, payloads));
        CHECK_FAIL_RETURN_STATUS(response.results_size() == 1 && response.results(0).data_result().has_shm_info(),
                                 K_INVALID, "Expected an inline SHM descriptor");
        descriptor = response.results(0).data_result().shm_info();
        return rpc_->InvokeDecreaseReference(writer.context, ShmKey::Intern(descriptor.shm_id()));
    }

    Status QueryLocalTcp(const std::string &key, QueryAndGetRspPb &response, std::vector<RpcMessage> &payloads)
    {
        ScopedRequestContext requestContext;
        ApiDeadlineGuard deadline(APPEND_RPC_TIMEOUT_MS);
        QueryAndGetReqPb request;
        request.add_object_keys(key);
        request.mutable_data_request()->mutable_tcp();
        return rpc_->InvokeQueryAndGet(request, response, payloads);
    }

    Status ReadLocalTcp(const std::string &key, std::string &value)
    {
        QueryAndGetRspPb response;
        std::vector<RpcMessage> payloads;
        RETURN_IF_NOT_OK(QueryLocalTcp(key, response, payloads));
        CHECK_FAIL_RETURN_STATUS(response.results_size() == 1 && response.results(0).has_data_result() &&
                                 response.results(0).data_result().payload_indexes_size() == 1 &&
                                 response.results(0).data_result().payload_indexes(0) == 0 &&
                                 payloads.size() == 1 && payloads[0].Data() != nullptr,
                                 K_INVALID, "Expected an inline TCP payload");
        value.assign(static_cast<const char *>(payloads[0].Data()), payloads[0].Size());
        return Status::OK();
    }

    Status AwaitWorkerPoint(const char *point, uint64_t expected = 1)
    {
        return cluster_->WaitForExpectedResult([&] {
            uint64_t count = 0;
            RETURN_IF_NOT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 0, point, count));
            return count < expected ? Status(K_TRY_AGAIN, point) : Status::OK();
        }, 3, K_OK);
    }

    void CheckSnapshotDuringPublish(const std::string &key, const AppendParam &param, Writer &firstWriter,
                                    const AppendReservation &first)
    {
        std::string value;
        std::future<Status> oldRead;
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, SHM_ENCODE_POINT, "1*pause()"));
        Raii releaseRead([&] { (void)cluster_->ClearInjectAction(WORKER, 0, SHM_ENCODE_POINT); });
        oldRead = std::async(std::launch::async, [&] { return reader_->Get(key, value); });
        DS_ASSERT_OK(AwaitWorkerPoint(SHM_ENCODE_POINT));
        DS_ASSERT_OK(Publish(key, "A", param, firstWriter, first));
        DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 0, SHM_ENCODE_POINT));
        DS_ASSERT_OK(oldRead.get());
        EXPECT_EQ(value, "seed");
    }

    void ExpectNoPublishedData(const std::string &key)
    {
        QueryAndGetRspPb response;
        std::vector<RpcMessage> payloads;
        DS_ASSERT_OK(QueryLocalTcp(key, response, payloads));
        ASSERT_EQ(response.results_size(), 1);
        const auto &result = response.results(0);
        ASSERT_TRUE(result.location().is_append());
        ASSERT_EQ(result.location().object_locations_size(), 1);
        EXPECT_EQ(result.location().object_locations(0), workerAddress_.ToString());
        EXPECT_FALSE(result.has_data_result());
        EXPECT_TRUE(payloads.empty());
    }

    void ExpectWorkerPointCount(const char *point, uint64_t expected)
    {
        uint64_t count = 0;
        DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 0, point, count));
        EXPECT_EQ(count, expected) << point;
    }

    void ExpectValue(const std::string &key, const std::string &expected)
    {
        std::string value;
        DS_ASSERT_OK(reader_->Get(key, value));
        EXPECT_EQ(value, expected);
    }

    void ExpectGrowthToTimeOut(const std::string &key, const Writer &writer, size_t suffixSize)
    {
        constexpr int64_t blockedReservationMs = 200;
        AppendReservation attempt;
        EXPECT_EQ(Reserve(key, suffixSize, {}, writer, attempt, blockedReservationMs).GetCode(),
                  K_RPC_DEADLINE_EXCEEDED);
        ASSERT_NO_FATAL_FAILURE(ExpectWorkerPointCount(WORKER_ALLOCATE_POINT, 0));
    }

    void ExpectCapacity(const std::string &key, const Writer &writer, const AppendReservation &current,
                        uint64_t publishedSize, uint64_t capacity)
    {
        ASSERT_LE(publishedSize, capacity);
        if (publishedSize < capacity) {
            const std::string padding(capacity - publishedSize, 'p');
            AppendReservation fill;
            DS_ASSERT_OK(ReserveAndUpload(key, padding, {}, writer, fill));
            ASSERT_EQ(fill.block.shm_id(), current.block.shm_id());
            EXPECT_EQ(fill.block.append_offset(), publishedSize);
            DS_ASSERT_OK(Publish(key, padding, {}, writer, fill));
        }
        AppendReservation next;
        DS_ASSERT_OK(ReserveAndUpload(key, "x", {}, writer, next));
        EXPECT_NE(next.block.shm_id(), current.block.shm_id());
        EXPECT_EQ(next.block.append_offset(), capacity);
        DS_ASSERT_OK(Publish(key, "x", {}, writer, next));
    }

    void RaceForQuota(const std::string &key, const AppendParam &param, int64_t timeoutMs,
                      std::array<Writer, 2> &writers, std::array<AppendReservation, 2> &reservations, size_t &winner)
    {
        for (auto &writer : writers) {
            DS_ASSERT_OK(InitWriter(writer));
        }
        std::promise<void> start;
        auto ready = start.get_future().share();
        std::array<std::future<Status>, 2> requests;
        {
            Raii release([&] { start.set_value(); });
            for (size_t i = 0; i < requests.size(); ++i) {
                requests[i] = std::async(std::launch::async, [&, i] {
                    ready.wait();
                    return Reserve(key, 4, param, writers[i], reservations[i], timeoutMs);
                });
            }
        }
        const auto first = requests.front().get();
        const auto second = requests.back().get();
        ASSERT_NE(first.IsOk(), second.IsOk()) << first.ToString() << ", " << second.ToString();
        ASSERT_EQ((first.IsOk() ? second : first).GetCode(), K_TRY_AGAIN);
        winner = first.IsOk() ? 0 : 1;
    }

    std::unique_ptr<KVClient> reader_;

private:
    HostPort workerAddress_;
    std::shared_ptr<client::WorkerRpcClient> rpc_;
    std::shared_ptr<ThreadPool> shmPool_;
    std::string previousHostFlag_;
    std::optional<std::string> previousHostValue_;
};

TEST_F(WorkerAppendPublishTest, LEVEL1_SharedMemoryReservationsBecomeVisibleInPublicationOrder)
{
    const std::string key = NewObjectKey();
    const std::string first("A\0a", 3);
    const std::string second("B\0b", 3);
    AppendParam param;
    param.initialCapacityBytes = 64;

    Writer firstWriter;
    Writer secondWriter;
    DS_ASSERT_OK(InitWriter(firstWriter));
    DS_ASSERT_OK(InitWriter(secondWriter));
    ASSERT_NE(firstWriter.context.clientId, secondWriter.context.clientId);

    AppendReservation firstReservation;
    AppendReservation secondReservation;
    DS_ASSERT_OK(ReserveAndUpload(key, first, param, firstWriter, firstReservation));
    DS_ASSERT_OK(ReserveAndUpload(key, second, param, secondWriter, secondReservation));
    ASSERT_EQ(firstReservation.block.shm_id(), secondReservation.block.shm_id());
    ASSERT_GE(secondReservation.block.append_offset(), firstReservation.block.append_offset() + first.size());

    std::string value;
    const auto unpublished = reader_->Get(key, value);
    ASSERT_EQ(unpublished.GetCode(), K_NOT_FOUND) << unpublished.ToString();
    DS_ASSERT_OK(Publish(key, second, param, secondWriter, secondReservation));
    DS_ASSERT_OK(reader_->Get(key, value));
    EXPECT_EQ(value, second);

    DS_ASSERT_OK(Publish(key, first, param, firstWriter, firstReservation));
    DS_ASSERT_OK(reader_->Get(key, value));
    EXPECT_EQ(value, second + first);
}

TEST_F(WorkerAppendPublishTest, LEVEL1_BlockSwapPreservesCommittedOffsetsAndHoles)
{
    const std::string key = NewObjectKey();
    AppendParam param;
    param.initialCapacityBytes = 6;
    Writer writer;
    DS_ASSERT_OK(InitWriter(writer));
    AppendReservation aa;
    AppendReservation hole;
    AppendReservation bb;
    DS_ASSERT_OK(ReserveAndUpload(key, "AA", param, writer, aa));
    constexpr auto holeLifetime = std::chrono::seconds(1);
    DS_ASSERT_OK(ReserveAndUpload(key, "xx", param, writer, hole,
                                std::chrono::duration_cast<std::chrono::milliseconds>(holeLifetime).count()));
    const auto holeExpiredAt = std::chrono::steady_clock::now() + holeLifetime;
    DS_ASSERT_OK(ReserveAndUpload(key, "BB", param, writer, bb));
    ASSERT_EQ(aa.block.append_offset(), 0U);
    ASSERT_EQ(hole.block.append_offset(), 2U);
    ASSERT_EQ(bb.block.append_offset(), 4U);
    ASSERT_EQ(aa.block.shm_id(), bb.block.shm_id());
    DS_ASSERT_OK(Publish(key, "BB", param, writer, bb));
    DS_ASSERT_OK(Publish(key, "AA", param, writer, aa));

    std::this_thread::sleep_until(holeExpiredAt);
    AppendReservation growth;
    DS_ASSERT_OK(ReserveAndUpload(key, "CC", AppendParam{}, writer, growth));
    ASSERT_NE(growth.block.shm_id(), aa.block.shm_id());
    ASSERT_EQ(growth.block.append_offset(), 6U);
    QueryAndGetShmInfoPb descriptor;
    DS_ASSERT_OK(ReadLocalShmDescriptor(key, writer, descriptor));
    ASSERT_EQ(descriptor.shm_id(), growth.block.shm_id());
    ASSERT_EQ(descriptor.append_record_size(), 2);
    EXPECT_EQ(descriptor.append_record(0).offset(), bb.block.append_offset());
    EXPECT_EQ(descriptor.append_record(0).data_size(), 2u);
    EXPECT_EQ(descriptor.append_record(1).offset(), aa.block.append_offset());
    EXPECT_EQ(descriptor.append_record(1).data_size(), 2u);

    std::string value;
    DS_ASSERT_OK(reader_->Get(key, value));
    EXPECT_EQ(value, "BBAA");
    DS_ASSERT_OK(Publish(key, "CC", AppendParam{}, writer, growth));
    DS_ASSERT_OK(reader_->Get(key, value));
    EXPECT_EQ(value, "BBAACC");
}

TEST_F(WorkerAppendPublishTest, LEVEL1_ReadSkipsFailedUploadAndLiveReservation)
{
    const std::string key = NewObjectKey();
    AppendParam param;
    param.initialCapacityBytes = 64;
    Writer writer;
    Writer failedWriter;
    DS_ASSERT_OK(InitWriter(writer));
    DS_ASSERT_OK(InitWriter(failedWriter));

    AppendReservation committed;
    DS_ASSERT_OK(ReserveAndUpload(key, "C", param, writer, committed));
    DS_ASSERT_OK(Publish(key, "C", param, writer, committed));
    AppendReservation live;
    DS_ASSERT_OK(ReserveAndUpload(key, "inflight", param, writer, live));
    AppendReservation failed;
    const std::string failedSuffix = "failed";
    DS_ASSERT_OK(Reserve(key, failedSuffix.size(), param, failedWriter, failed));
    {
        DS_ASSERT_OK(inject::Set(MMAP_UPLOAD_POINT, "1*return(K_RUNTIME_ERROR)"));
        Raii clear([] { (void)inject::Clear(MMAP_UPLOAD_POINT); });
        const auto rc = Upload(failedSuffix, failedWriter, failed);
        ASSERT_EQ(rc.GetCode(), K_RUNTIME_ERROR) << rc.ToString();
        EXPECT_EQ(inject::GetExecuteCount(MMAP_UPLOAD_POINT), 1U);
    }
    AppendReservation last;
    DS_ASSERT_OK(ReserveAndUpload(key, "D", param, writer, last));
    ASSERT_EQ(failed.block.shm_id(), last.block.shm_id());
    ASSERT_GT(last.block.append_offset(), failed.block.append_offset());
    DS_ASSERT_OK(Publish(key, "D", param, writer, last));

    std::string value;
    DS_ASSERT_OK(reader_->Get(key, value));
    ASSERT_EQ(AccessTransportTracker::ToString(), "SHM");
    EXPECT_EQ(value, "CD");
    DS_ASSERT_OK(ReadLocalTcp(key, value));
    EXPECT_EQ(value, "CD");
    DS_ASSERT_OK(Publish(key, "inflight", param, writer, live));
    DS_ASSERT_OK(reader_->Get(key, value));
    EXPECT_EQ(value, "CDinflight");
}

TEST_F(WorkerAppendPublishTest, LEVEL1_ConcurrentWritersReserveWhileGetReadsCommittedData)
{
    const std::string key = NewObjectKey();
    AppendParam param;
    param.initialCapacityBytes = 64;
    Writer firstWriter;
    Writer secondWriter;
    DS_ASSERT_OK(InitWriter(firstWriter));
    DS_ASSERT_OK(InitWriter(secondWriter));
    AppendReservation seed;
    DS_ASSERT_OK(ReserveAndUpload(key, "seed", param, firstWriter, seed));
    DS_ASSERT_OK(Publish(key, "seed", param, firstWriter, seed));

    AppendReservation first;
    AppendReservation second;
    std::promise<void> start;
    auto ready = start.get_future().share();
    auto upload = [&](const char *suffix, Writer &writer, AppendReservation &reservation) {
        ready.wait();
        return ReserveAndUpload(key, suffix, param, writer, reservation);
    };
    std::future<Status> firstUpload;
    std::future<Status> secondUpload;
    {
        Raii release([&] { start.set_value(); });
        firstUpload = std::async(std::launch::async, upload, "A", std::ref(firstWriter), std::ref(first));
        secondUpload = std::async(std::launch::async, upload, "B", std::ref(secondWriter), std::ref(second));
    }
    std::string value;
    DS_ASSERT_OK(reader_->Get(key, value));
    EXPECT_EQ(value, "seed");
    DS_ASSERT_OK(firstUpload.get());
    DS_ASSERT_OK(secondUpload.get());
    ASSERT_EQ(first.block.shm_id(), seed.block.shm_id());
    ASSERT_EQ(second.block.shm_id(), seed.block.shm_id());
    ASSERT_NE(first.block.append_offset(), second.block.append_offset());
    DS_ASSERT_OK(reader_->Get(key, value));
    EXPECT_EQ(value, "seed");

    ASSERT_NO_FATAL_FAILURE(CheckSnapshotDuringPublish(key, param, firstWriter, first));

    DS_ASSERT_OK(reader_->Get(key, value));
    EXPECT_EQ(value, "seedA");
    DS_ASSERT_OK(Publish(key, "B", param, secondWriter, second));
    DS_ASSERT_OK(reader_->Get(key, value));
    EXPECT_EQ(value, "seedAB");
}

TEST_F(WorkerAppendPublishTest, LEVEL1_InitialCapacityBindsThePhysicalPayload)
{
    Writer writer;
    DS_ASSERT_OK(InitWriter(writer));
    const std::string first(10, 'a');
    struct CapacityCase {
        uint32_t initial;
        uint64_t expected;
    };
    constexpr std::array<CapacityCase, 4> cases{{ { 0, 20 }, { 3, 10 }, { 10, 10 }, { 30, 30 } }};
    for (const auto &test : cases) {
        SCOPED_TRACE(test.initial);
        const auto key = NewObjectKey();
        AppendParam param;
        param.initialCapacityBytes = test.initial;
        AppendReservation initial;
        DS_ASSERT_OK(ReserveAndUpload(key, first, param, writer, initial));
        DS_ASSERT_OK(Publish(key, first, param, writer, initial));
        ASSERT_NO_FATAL_FAILURE(ExpectCapacity(key, writer, initial, first.size(), test.expected));
    }
}

TEST_F(WorkerAppendPublishTest, LEVEL1_GrowthBelowAtAndAboveOneMiB)
{
    constexpr size_t mib = 1024 * 1024;
    constexpr size_t originalSize = 3 * mib / 4;
    struct GrowthCase {
        size_t suffixSize;
        uint64_t capacity;
    };
    constexpr std::array<GrowthCase, 4> cases{{
        { mib / 4 - 1, 2 * mib - 2 },
        { mib / 4, 2 * mib },
        { mib / 4 + 1, 2 * mib + 1 },
        { mib + 1, originalSize + 2 * mib + 2 },
    }};
    Writer writer;
    DS_ASSERT_OK(InitWriter(writer));
    const std::string first(originalSize, 'a');
    AppendParam param;
    param.initialCapacityBytes = originalSize;
    for (const auto &test : cases) {
        SCOPED_TRACE(test.suffixSize);
        const auto key = NewObjectKey();
        AppendReservation initial;
        DS_ASSERT_OK(ReserveAndUpload(key, first, param, writer, initial));
        DS_ASSERT_OK(Publish(key, first, param, writer, initial));
        AppendReservation growth;
        const std::string suffix(test.suffixSize, 'b');
        DS_ASSERT_OK(ReserveAndUpload(key, suffix, {}, writer, growth));
        ASSERT_NE(growth.block.shm_id(), initial.block.shm_id());
        ASSERT_EQ(growth.block.append_offset(), first.size());
        DS_ASSERT_OK(Publish(key, suffix, {}, writer, growth));
        ASSERT_NO_FATAL_FAILURE(ExpectCapacity(key, writer, growth, first.size() + suffix.size(), test.capacity));
    }
}

TEST_F(WorkerAppendPublishTest, LEVEL1_OneThousandContiguousPublicationsHaveOnePhysicalRange)
{
    constexpr uint64_t count = 1000;
    constexpr size_t suffixSize = 1024;
    const auto key = NewObjectKey();
    AppendParam param;
    param.initialCapacityBytes = count * suffixSize;
    const std::string suffix(suffixSize, 'x');
    for (uint64_t i = 0; i < count; ++i) {
        DS_ASSERT_OK(reader_->Append(key, suffix, param));
    }
    Writer writer;
    DS_ASSERT_OK(InitWriter(writer));
    QueryAndGetShmInfoPb descriptor;
    DS_ASSERT_OK(ReadLocalShmDescriptor(key, writer, descriptor));
    ASSERT_EQ(descriptor.append_record_size(), 1);
    EXPECT_EQ(descriptor.append_record(0).offset(), 0u);
    EXPECT_EQ(descriptor.append_record(0).data_size(), count * suffix.size());
    EXPECT_EQ(descriptor.data_size(), static_cast<int64_t>(count * suffix.size()));
}

TEST_F(WorkerAppendPublishTest, LEVEL1_TwoGrowersWaitForTheSameReservationAndAllocateOneBlock)
{
    const auto key = NewObjectKey();
    AppendParam param;
    param.initialCapacityBytes = 4;
    Writer writer;
    DS_ASSERT_OK(InitWriter(writer));
    std::array<Writer, 2> growers;
    for (auto &grower : growers) {
        DS_ASSERT_OK(InitWriter(grower));
    }
    AppendReservation seed;
    AppendReservation live;
    DS_ASSERT_OK(ReserveAndUpload(key, "AA", param, writer, seed));
    DS_ASSERT_OK(Publish(key, "AA", param, writer, seed));
    DS_ASSERT_OK(ReserveAndUpload(key, "BB", param, writer, live));
    ASSERT_EQ(live.block.shm_id(), seed.block.shm_id());

    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, WORKER_CREATE_POINT, "call()"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, WORKER_ALLOCATE_POINT, "call()"));
    std::array<AppendReservation, 2> growth;
    const std::array<std::string, 2> suffixes{ "CC", "DD" };
    std::array<std::future<Status>, 2> requests;
    for (size_t i = 0; i < growth.size(); ++i) {
        requests[i] = std::async(std::launch::async, [&, i] {
            return ReserveAndUpload(key, suffixes[i], {}, growers[i], growth[i]);
        });
    }
    DS_ASSERT_OK(AwaitWorkerPoint(WORKER_CREATE_POINT, requests.size()));
    for (const auto &request : requests) {
        EXPECT_EQ(request.wait_for(std::chrono::seconds(0)), std::future_status::timeout);
    }
    ASSERT_NO_FATAL_FAILURE(ExpectValue(key, "AA"));
    ASSERT_NO_FATAL_FAILURE(ExpectGrowthToTimeOut(key, writer, suffixes.front().size()));
    DS_ASSERT_OK(Publish(key, "BB", param, writer, live));
    for (auto &request : requests) {
        DS_ASSERT_OK(request.get());
    }
    ASSERT_NO_FATAL_FAILURE(ExpectWorkerPointCount(WORKER_ALLOCATE_POINT, 1));
    EXPECT_NE(growth.front().block.shm_id(), seed.block.shm_id());
    EXPECT_EQ(growth.front().block.shm_id(), growth.back().block.shm_id());
    const auto firstOffset = growth.front().block.append_offset();
    const auto secondOffset = growth.back().block.append_offset();
    EXPECT_EQ(std::min(firstOffset, secondOffset), 4u);
    EXPECT_EQ(std::max(firstOffset, secondOffset), 4u + suffixes.front().size());
    ASSERT_NO_FATAL_FAILURE(ExpectValue(key, "AABB"));
    for (size_t i = 0; i < growth.size(); ++i) {
        DS_ASSERT_OK(Publish(key, suffixes[i], {}, growers[i], growth[i]));
    }
    ASSERT_NO_FATAL_FAILURE(ExpectValue(key, "AABBCCDD"));
}

TEST_F(WorkerAppendPublishTest, LEVEL1_DisconnectedShmWriterLeavesOnlyItsReservationUntilTimeout)
{
    const auto key = NewObjectKey();
    AppendParam param;
    param.initialCapacityBytes = 6;
    param.maxTotalSizeBytes = 6;
    DS_ASSERT_OK(reader_->Append(key, "AA", param));
    Writer writer;
    Writer departed;
    DS_ASSERT_OK(InitWriter(writer));
    DS_ASSERT_OK(InitWriter(departed));
    constexpr int64_t reservationMs = 1000;
    AppendReservation abandoned;
    DS_ASSERT_OK(ReserveAndUpload(key, "lost", param, departed, abandoned, reservationMs));
    departed.session->Close(true);
    ASSERT_FALSE(departed.session->IsAlive());
    ASSERT_NO_FATAL_FAILURE(ExpectValue(key, "AA"));

    AppendReservation replacement;
    DS_ASSERT_OK(cluster_->WaitForExpectedResult([&] {
        return Reserve(key, 4, param, writer, replacement);
    }, 3, K_OK));
    ASSERT_NE(replacement.block.shm_id(), abandoned.block.shm_id());
    ASSERT_EQ(replacement.block.append_offset(), abandoned.block.append_offset() + 4);
    DS_ASSERT_OK(Upload("BBBB", writer, replacement));
    DS_ASSERT_OK(Publish(key, "BBBB", param, writer, replacement));
    EXPECT_EQ(reader_->Append(key, "X", param).GetCode(), K_OUT_OF_RANGE);
    ASSERT_NO_FATAL_FAILURE(ExpectValue(key, "AABBBB"));
}

TEST_F(WorkerAppendPublishTest, LEVEL1_LostCreateMetaReplyCanConfirmTheLocalDirectory)
{
    const auto key = NewObjectKey();
    Writer writer;
    DS_ASSERT_OK(InitWriter(writer));
    AppendReservation reservation;
    DS_ASSERT_OK(ReserveAndUpload(key, "A", {}, writer, reservation));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, AFTER_CREATE_META, "1*return(K_RPC_PEER_DEAD)"));
    const auto publish = Publish(key, "A", {}, writer, reservation);
    DS_ASSERT_OK(AwaitWorkerPoint(AFTER_CREATE_META));
    DS_ASSERT_OK(publish);
    ASSERT_NO_FATAL_FAILURE(ExpectValue(key, "A"));
}

TEST_F(WorkerAppendPublishTest, LEVEL1_CreateMetaRetryPublishesOnlyAfterOwnershipConfirmation)
{
    const auto key = NewObjectKey();
    Writer writer;
    DS_ASSERT_OK(InitWriter(writer));
    Writer secondWriter;
    DS_ASSERT_OK(InitWriter(secondWriter));
    AppendReservation reservation;
    AppendParam param;
    param.initialCapacityBytes = 16;
    DS_ASSERT_OK(ReserveAndUpload(key, "A", param, writer, reservation));
    AppendReservation second;
    DS_ASSERT_OK(ReserveAndUpload(key, "B", param, secondWriter, second));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, AFTER_CREATE_META, "1*return(K_TRY_AGAIN)->1*pause()"));
    std::future<Status> publish;
    std::future<Status> publishSecond;
    Raii release([&] { (void)cluster_->ClearInjectAction(WORKER, 0, AFTER_CREATE_META); });
    publish = std::async(std::launch::async, [&] { return Publish(key, "A", {}, writer, reservation); });
    DS_ASSERT_OK(AwaitWorkerPoint(AFTER_CREATE_META, 2));
    ASSERT_NO_FATAL_FAILURE(ExpectNoPublishedData(key));
    publishSecond = std::async(std::launch::async, [&] { return Publish(key, "B", param, secondWriter, second); });
    ASSERT_EQ(publishSecond.wait_for(std::chrono::seconds(2)), std::future_status::ready);
    DS_ASSERT_OK(publishSecond.get());
    ASSERT_EQ(publish.wait_for(std::chrono::seconds(0)), std::future_status::timeout);
    ASSERT_NO_FATAL_FAILURE(ExpectValue(key, "B"));
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 0, AFTER_CREATE_META));
    DS_ASSERT_OK(publish.get());
    ASSERT_NO_FATAL_FAILURE(ExpectValue(key, "BA"));
}

TEST_F(WorkerAppendPublishTest, LEVEL1_LostPublishReplyDoesNotReplayCommittedSuffix)
{
    const auto key = NewObjectKey();
    ConnectOptions options;
    InitConnectOpt(0, options);
    options.enableLocalCache = false;
    options.requestTimeoutMs = 2000;
    KVClient writer(options);
    DS_ASSERT_OK(writer.Init());
    DS_ASSERT_OK(writer.Append(key, "seed", AppendParam{}));

    std::future<Status> pending;
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, AFTER_PUBLISH, "pause()"));
    Raii clear([&] { (void)cluster_->ClearInjectAction(WORKER, 0, AFTER_PUBLISH); });
    pending = std::async(std::launch::async, [&] { return writer.Append(key, "A", AppendParam{}); });
    DS_ASSERT_OK(AwaitWorkerPoint(AFTER_PUBLISH));
    std::string value;
    DS_ASSERT_OK(ReadLocalTcp(key, value));
    EXPECT_EQ(value, "seedA");
    EXPECT_TRUE(pending.get().IsError());
    ASSERT_NO_FATAL_FAILURE(ExpectWorkerPointCount(AFTER_PUBLISH, 1));
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 0, AFTER_PUBLISH));
    DS_ASSERT_OK(ReadLocalTcp(key, value));
    EXPECT_EQ(value, "seedA");
}

TEST_F(WorkerAppendPublishTest, LEVEL1_InFlightQuotaIsRefundedOnceOnExpiryOrFailedPublish)
{
    for (bool expire : { false, true }) {
        SCOPED_TRACE(expire);
        const auto key = NewObjectKey();
        AppendParam param;
        param.initialCapacityBytes = 6;
        param.maxTotalSizeBytes = 6;
        param.ttlSecond = 60;
        DS_ASSERT_OK(reader_->Append(key, "AA", param));
        std::array<Writer, 2> writers;
        std::array<AppendReservation, 2> reservations;
        constexpr int64_t expiryMs = 2000;
        size_t winner = 0;
        ASSERT_NO_FATAL_FAILURE(RaceForQuota(key, param, expire ? expiryMs : APPEND_RPC_TIMEOUT_MS,
                                             writers, reservations, winner));
        auto &reservation = reservations[winner];
        auto &writer = writers[winner];
        DS_ASSERT_OK(Upload("lost", writer, reservation));
        if (!expire) {
            DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, AFTER_TTL_REFRESH, "1*return(K_RPC_PEER_DEAD)"));
            param.isUpdateTtl = true;
            EXPECT_TRUE(Publish(key, "lost", param, writer, reservation).IsError());
            DS_ASSERT_OK(AwaitWorkerPoint(AFTER_TTL_REFRESH));
            param.isUpdateTtl = false;
        }
        ASSERT_NO_FATAL_FAILURE(ExpectValue(key, "AA"));
        AppendReservation recovered;
        DS_ASSERT_OK(cluster_->WaitForExpectedResult([&] {
            return Reserve(key, 4, param, writer, recovered);
        }, 4, K_OK));
        EXPECT_EQ(Publish(key, "lost", param, writer, reservation).GetCode(), K_NOT_FOUND);
        AppendReservation rejected;
        EXPECT_EQ(Reserve(key, 1, param, writers[1 - winner], rejected).GetCode(), K_TRY_AGAIN);
        DS_ASSERT_OK(Upload("BBBB", writer, recovered));
        DS_ASSERT_OK(Publish(key, "BBBB", param, writer, recovered));
        EXPECT_EQ(reader_->Append(key, "x", param).GetCode(), K_OUT_OF_RANGE);
        ASSERT_NO_FATAL_FAILURE(ExpectValue(key, "AABBBB"));
    }
}

TEST_F(WorkerAppendPublishTest, LEVEL1_DuplicatePublishDoesNotPublishOrRefundTwice)
{
    const auto key = NewObjectKey();
    AppendParam param;
    param.initialCapacityBytes = 8;
    param.maxTotalSizeBytes = 8;
    param.ttlSecond = 60;
    DS_ASSERT_OK(reader_->Append(key, "seed", param));
    Writer writer;
    DS_ASSERT_OK(InitWriter(writer));
    AppendReservation reservation;
    DS_ASSERT_OK(ReserveAndUpload(key, "A", param, writer, reservation));

    param.isUpdateTtl = true;
    std::future<Status> original;
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, AFTER_TTL_REFRESH, "1*pause()"));
    Raii clear([&] { (void)cluster_->ClearInjectAction(WORKER, 0, AFTER_TTL_REFRESH); });
    original = std::async(std::launch::async, [&] { return Publish(key, "A", param, writer, reservation); });
    DS_ASSERT_OK(AwaitWorkerPoint(AFTER_TTL_REFRESH));
    std::string before;
    DS_ASSERT_OK(reader_->Get(key, before));
    EXPECT_EQ(before, "seed");
    EXPECT_EQ(Publish(key, "A", param, writer, reservation).GetCode(), K_DUPLICATED);
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 0, AFTER_TTL_REFRESH));
    DS_ASSERT_OK(original.get());
    EXPECT_EQ(Publish(key, "A", param, writer, reservation).GetCode(), K_NOT_FOUND);

    param.isUpdateTtl = false;
    DS_ASSERT_OK(reader_->Append(key, "BBB", param));
    EXPECT_EQ(reader_->Append(key, "x", param).GetCode(), K_OUT_OF_RANGE);
    ASSERT_NO_FATAL_FAILURE(ExpectValue(key, "seedABBB"));
}

TEST_F(WorkerAppendPublishTest, LEVEL1_SteadyAppendDoesNotContactMasterForPublication)
{
    const auto key = NewObjectKey();
    AppendParam param;
    param.initialCapacityBytes = 64;
    param.isUpdateTtl = false;
    DS_ASSERT_OK(reader_->Append(key, "seed", param));
    const std::array<const char *, 2> points{ "master.CreateMeta.begin", AFTER_TTL_REFRESH };
    for (const auto *point : points) {
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, point, "return(K_RUNTIME_ERROR)"));
    }
    DS_ASSERT_OK(reader_->Append(key, "A", param));
    DS_ASSERT_OK(reader_->Append(key, "B", param));
    ASSERT_NO_FATAL_FAILURE(ExpectValue(key, "seedAB"));
    for (const auto *point : points) {
        ASSERT_NO_FATAL_FAILURE(ExpectWorkerPointCount(point, 0));
    }
}

}  // namespace st
}  // namespace datasystem
