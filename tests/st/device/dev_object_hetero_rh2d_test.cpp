/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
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
 * Description: device rh2d test.
 */

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <cstdlib>
#include <unistd.h>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include "common.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/perf/perf_manager.h"
#include "datasystem/common/rpc/rpc_constants.h"
#include "datasystem/common/shared_memory/allocator.h"
#include "datasystem/common/shared_memory/arena_group_key.h"
#include "datasystem/common/shared_memory/shm_unit.h"
#include "datasystem/common/transfer/hixl/hixl_runtime.h"
#include "datasystem/common/util/format.h"
#include "datasystem/common/util/memory.h"
#include "datasystem/common/util/random_data.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/strings_util.h"
#include "datasystem/common/util/timer.h"
#include "datasystem/common/util/uuid_generator.h"
#include "datasystem/common/log/log.h"
#include "datasystem/hetero_client.h"
#include "datasystem/client/object_cache/client_worker_api/client_worker_remote_api.h"
#include "datasystem/client/object_cache/transport/rpc/worker_rpc_client.h"
#include "datasystem/client/hetero_cache/device_util.h"
#include "datasystem/utils/status.h"
#include "device/dev_test_helper.h"

using datasystem::memory::AllocatorFuncRegister;

namespace datasystem {
using namespace acl;
namespace st {

namespace {
// NPU range [BASE_DEV_ID, BASE_DEV_ID + 8).
constexpr int32_t BASE_DEV_ID = 0;
constexpr int32_t DEVICE_NUM = 8;

int32_t GetDeviceIdWithOffset(int32_t startDeviceId, int32_t offset)
{
    // Treat DS_TEST_DEVICE_ID as the start point and wrap within the test NPU range.
    return BASE_DEV_ID + (startDeviceId - BASE_DEV_ID + offset) % DEVICE_NUM;
}

std::string DevIdsFlag(std::initializer_list<int> offsets)
{
    std::string flag = " -ascend_device_ids=";
    bool first = true;
    for (int off : offsets) {
        if (!first) {
            flag += ",";
        }
        flag += std::to_string(BASE_DEV_ID + off);
        first = false;
    }
    flag += " ";
    return flag;
}

std::string Rh2dWorkerFlags()
{
    std::string flags;
    const char *linkType = std::getenv("DS_TEST_ASCEND_TRANSFER_TYPE");
    if (linkType && strlen(linkType) > 0) {
        flags += std::string(" -ascend_transfer_type=") + linkType + " ";
    }
    const char *bufferPool = std::getenv("DS_TEST_ASCEND_HCCS_BUFFER_POOL");
    if (bufferPool && strlen(bufferPool) > 0) {
        flags += std::string(" -ascend_hccs_buffer_pool=") + bufferPool + " ";
    }
    const char *hixlCsEnable = std::getenv("DS_TEST_HIXL_CS_ENABLE");
    if (hixlCsEnable && strlen(hixlCsEnable) > 0) {
        flags += std::string(" -hixl_cs_enable=") + hixlCsEnable + " ";
    }
    return flags;
}

bool IsExplicitHixlType()
{
    const auto *type = std::getenv("DS_TEST_ASCEND_TRANSFER_TYPE");
    return type && transfer::UsesHixl(transfer::ParseAscendTransferType(type));
}

std::vector<DeviceBlobList> DeviceViews(uint8_t *base, int32_t device, size_t objects, size_t blobs, size_t bytes)
{
    std::vector<DeviceBlobList> result(objects);
    for (auto &object : result) {
        object.deviceIdx = device;
        for (size_t i = 0; i < blobs; ++i, base += bytes) {
            object.blobs.push_back({ base, bytes });
        }
    }
    return result;
}

void FillRandomDeviceViews(const std::vector<DeviceBlobList> &views, std::vector<std::vector<std::string>> &expected)
{
    RandomData random;
    for (const auto &object : views) {
        auto &values = expected.emplace_back();
        for (const auto &blob : object.blobs) {
            auto &value = values.emplace_back(random.GetRandomString(blob.size));
            DS_ASSERT_OK(GetDefaultDeviceManager()->MemCopyH2D(blob.pointer, blob.size, value.data(), blob.size));
        }
    }
}
}  // namespace

class DevObjectHeteroRH2DTest : public DevTestHelper {
public:
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        opts.numWorkers = DEFAULT_WORKER_NUM;
        opts.workerGflagParams =
            " -v=1 -authorization_enable=true -shared_memory_size_mb=4096 -enable_fallocate=false -arena_per_tenant=1 "
            "-client_dead_timeout_s=15" + Rh2dWorkerFlags();
        opts.workerSpecifyGflagParams[0] += DevIdsFlag({ 7 });
        opts.workerSpecifyGflagParams[1] += DevIdsFlag({ 5 });
        opts.numCoordinators = 1;
        opts.injectActions =
            "RH2D.ManageHeartbeats.heartbeat_interval_s:call(5);"
            "RH2D.ManageHeartbeats.heartbeat_timeout_s:call(10)";
        FLAGS_v = 0;
    }

    void SetUp() override
    {
        UseAclMockIfNoDeviceBackend();
        deviceId_ = GetDeviceIdFromEnv("DS_TEST_DEVICE_ID", deviceId_);
        LOG(INFO) << "Set deviceId to " << deviceId_;
        std::random_device rd;
        std::mt19937 gen(rd());
        gen_ = gen;
        ExternalClusterTest::SetUp();
    }

    void TearDown() override
    {
        // Test-body clients (including thread-local clients) have released their registrations.
        for (const auto &[device, base] : devicePools_) {
            DS_EXPECT_OK(GetDefaultDeviceManager()->SetDevice(device));
            DS_EXPECT_OK(GetDefaultDeviceManager()->FreeDeviceMemory(base));
        }
        ExternalClusterTest::TearDown();
    }

    void PrepareDevicePool(const std::vector<size_t> &counts, const std::vector<size_t> &sizes, size_t blobs,
                           int32_t device, const std::shared_ptr<HeteroClient> &reader,
                           const std::vector<std::shared_ptr<HeteroClient>> &writers, uint8_t *&src, uint8_t *&dst)
    {
        ASSERT_EQ(counts.size(), sizes.size());
        size_t capacity = 0;
        for (size_t i = 0; i < counts.size(); ++i) {
            capacity = std::max(capacity, counts[i] * blobs * sizes[i]);
        }
        ASSERT_GT(capacity, 0u);
        void *base = nullptr;
        DS_ASSERT_OK(GetDefaultDeviceManager()->MallocDeviceMemory(2 * capacity, base));
        {
            std::lock_guard<std::mutex> lock(poolMutex_);
            devicePools_.emplace_back(device, base);
        }
        src = static_cast<uint8_t *>(base);
        dst = src + capacity;
        DS_ASSERT_OK(reader->PreRegisterDeviceMemory({ base }, { 2 * capacity }));
        for (const auto &writer : writers) {
            if (writer != reader) {
                DS_ASSERT_OK(writer->PreRegisterDeviceMemory({ base }, { 2 * capacity }));
            }
        }
    }

    void InitTestHeteroClientForRemoteH2D(uint32_t workerIndex, std::shared_ptr<HeteroClient> &client);

    void InitTestKVClientForRemoteH2D(uint32_t workerIndex, std::shared_ptr<KVClient> &client);

    void AssertBoundWorkerRejectsDeviceIo(uint32_t workerIndex)
    {
        std::shared_ptr<HeteroClient> client;
        InitTestHeteroClientForRemoteH2D(workerIndex, client);
        void *ptr = nullptr;
        DS_ASSERT_OK(AclDeviceManager::Instance()->MallocDeviceMemory(8, ptr));
        Raii release([&] { DS_EXPECT_OK(GetDefaultDeviceManager()->FreeDeviceMemory(ptr)); });
        const std::vector<DeviceBlobList> blobs{ DeviceBlobList{ { { ptr, 8 } }, deviceId_ } };
        const std::vector<std::string> keys{ GetStringUuid() };
        std::vector<std::string> failed;
        EXPECT_EQ(client->MSetD2H(keys, blobs).GetCode(), K_NOT_SUPPORTED);
        EXPECT_EQ(client->MGetH2D(keys, blobs, failed, 0).GetCode(), K_NOT_SUPPORTED);
        EXPECT_EQ(failed, keys);
    }

    void RunMGetH2DTest(const std::shared_ptr<HeteroClient> &client1, const std::shared_ptr<HeteroClient> &client2,
                        const std::vector<size_t> &numObjChoices, const std::vector<size_t> &blkSzChoices,
                        size_t deviceId, const size_t blksPerObj = 31, int loopsNum = 5);

    void RunDistributedMGetH2DTest(const int numSetWorkers, const std::vector<size_t> &numObjChoices,
                                   const std::vector<size_t> &blkSzChoices, const size_t blksPerObj);

    // Runs forked set/get clients against selected workers.
    void RunMGetMultiProcessH2DTest(int setWorkerIndex, int getWorkerIndex, int objPerProcess = 40, int clientNum = 4,
                                    size_t blkSz = 28800, size_t blksPerObj = 1);

public:
    std::mt19937 gen_;
    std::mutex poolMutex_;
    std::vector<std::pair<int32_t, void *>> devicePools_;
    int32_t deviceId_ = BASE_DEV_ID;
};

class DevObjectHeteroRH2DMismatchTest : public DevObjectHeteroRH2DTest {
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        opts.numWorkers = DEFAULT_WORKER_NUM;
        opts.workerGflagParams =
            " -v=1 -authorization_enable=true -shared_memory_size_mb=4096 -enable_fallocate=false -arena_per_tenant=1 "
            "-client_dead_timeout_s=15";
        opts.workerSpecifyGflagParams[0] += Rh2dWorkerFlags() + DevIdsFlag({ 7 });
        opts.numCoordinators = 1;
        opts.injectActions =
            "RH2D.ManageHeartbeats.heartbeat_interval_s:call(5);"
            "RH2D.ManageHeartbeats.heartbeat_timeout_s:call(10)";
        FLAGS_v = 0;
    }
};

class DevObjectHeteroRH2DDistributedTest : public DevObjectHeteroRH2DTest {
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        DevObjectHeteroRH2DTest::SetClusterSetupOptions(opts);
        opts.injectActions =
            "RH2D.ManageHeartbeats.heartbeat_interval_s:call(5);"
            "RH2D.ManageHeartbeats.heartbeat_timeout_s:call(10)";
    }
};

class DevObjectHeteroRH2DNoNpuTest : public DevObjectHeteroRH2DTest {
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        opts.numWorkers = DEFAULT_WORKER_NUM;
        opts.workerGflagParams =
            " -v=1 -authorization_enable=true -shared_memory_size_mb=4096 -enable_fallocate=false -arena_per_tenant=1 "
            "-client_dead_timeout_s=15";
        opts.numCoordinators = 1;
        opts.injectActions =
            "RH2D.ManageHeartbeats.heartbeat_interval_s:call(5);"
            "RH2D.ManageHeartbeats.heartbeat_timeout_s:call(10)";
        FLAGS_v = 0;
    }
};

class DevObjectHeteroRH2DTwoSetWorkersTest : public DevObjectHeteroRH2DTest {
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        opts.numWorkers = 3;
        opts.workerGflagParams =
            " -v=1 -authorization_enable=true -shared_memory_size_mb=4096 -enable_fallocate=false -arena_per_tenant=1 "
            "-client_dead_timeout_s=15" + Rh2dWorkerFlags();
        opts.workerSpecifyGflagParams[0] += DevIdsFlag({ 7 });
        opts.workerSpecifyGflagParams[1] += DevIdsFlag({ 5 });
        opts.workerSpecifyGflagParams[2] += DevIdsFlag({ 3 });
        opts.numCoordinators = 1;
        FLAGS_v = 0;
    }
};

class DevObjectHeteroRH2DSixSetWorkersTest : public DevObjectHeteroRH2DTest {
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        opts.numWorkers = 7;
        opts.workerGflagParams =
            " -v=1 -authorization_enable=true -shared_memory_size_mb=4096 -enable_fallocate=false -arena_per_tenant=1 "
            "-client_dead_timeout_s=15" + Rh2dWorkerFlags();
        opts.workerSpecifyGflagParams[0] += DevIdsFlag({ 7 });
        opts.workerSpecifyGflagParams[1] += DevIdsFlag({ 5 });
        opts.workerSpecifyGflagParams[2] += DevIdsFlag({ 3 });
        opts.workerSpecifyGflagParams[3] += DevIdsFlag({ 2 });
        opts.workerSpecifyGflagParams[4] += DevIdsFlag({ 1 });
        opts.workerSpecifyGflagParams[5] += DevIdsFlag({ 0 });
        opts.workerSpecifyGflagParams[6] += DevIdsFlag({ 4 });
        opts.numCoordinators = 1;
        FLAGS_v = 0;
    }
};

class DevObjectHeteroRH2DMultiDevTest : public DevObjectHeteroRH2DTest {
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        opts.numWorkers = 2;
        opts.workerGflagParams =
            " -v=1 -authorization_enable=true -shared_memory_size_mb=4096 -enable_fallocate=false -arena_per_tenant=1 "
            "-client_dead_timeout_s=15" + Rh2dWorkerFlags();
        opts.workerSpecifyGflagParams[0] += DevIdsFlag({ 4, 5, 6, 7 });
        opts.workerSpecifyGflagParams[1] += DevIdsFlag({ 3 });
        opts.numCoordinators = 1;
        FLAGS_v = 0;
    }
};

class FabricOwnerRegistrationTest : public DevObjectHeteroRH2DTest {
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        opts.numCoordinators = 1;
        opts.numWorkers = 2;
        opts.workerGflagParams = " -shared_memory_size_mb=2048 -enable_fallocate=false"
                                 " -ascend_fabric_mem_register_owner_only=true" + Rh2dWorkerFlags();
        opts.workerSpecifyGflagParams[0] += DevIdsFlag({ 1, 2 });
        opts.workerSpecifyGflagParams[1] += DevIdsFlag({ 3 });
    }
};

TEST_F(FabricOwnerRegistrationTest, DISABLED_MSetAndLocalOrForwardedMGetAcrossTwoArenas)
{
    const char *type = std::getenv("DS_TEST_ASCEND_TRANSFER_TYPE");
    if (!type || transfer::ParseAscendTransferType(type) != transfer::AscendTransferType::HCCS_FABRIC_MEM) {
        GTEST_SKIP() << "Requires DS_TEST_ASCEND_TRANSFER_TYPE=HccsFabricMem and four visible NPUs";
    }
    InitAcl(deviceId_);
    std::shared_ptr<HeteroClient> writer, peer;
    InitTestHeteroClientForRemoteH2D(0, writer);
    InitTestHeteroClientForRemoteH2D(1, peer);
    for (const auto &reader : { writer, peer }) {
        RunMGetH2DTest(writer, reader, { 4 }, { 4096 }, deviceId_, 2, 1);
    }
}

void DevObjectHeteroRH2DTest::InitTestHeteroClientForRemoteH2D(uint32_t workerIndex, std::shared_ptr<HeteroClient> &client)
{
    ConnectOptions connectOptions;
    const int32_t timeoutMs = 60000;
    InitConnectOpt(workerIndex, connectOptions, timeoutMs);
    client = std::make_shared<HeteroClient>(connectOptions);
    DS_ASSERT_OK(client->Init());
    datasystem::inject::Set("RH2D.ManageHeartbeats.heartbeat_interval_s", "call(5)");
}

void DevObjectHeteroRH2DTest::InitTestKVClientForRemoteH2D(uint32_t workerIndex, std::shared_ptr<KVClient> &client)
{
    ConnectOptions connectOptions;
    const int32_t timeoutMs = 60000;
    InitConnectOpt(workerIndex, connectOptions, timeoutMs);
    client = std::make_shared<KVClient>(connectOptions);
    DS_ASSERT_OK(client->Init());
}

void DevObjectHeteroRH2DTest::RunMGetH2DTest(const std::shared_ptr<HeteroClient> &client1,
                                             const std::shared_ptr<HeteroClient> &client2,
                                             const std::vector<size_t> &numObjChoices,
                                             const std::vector<size_t> &blkSzChoices, size_t deviceId,
                                             const size_t blksPerObj, int loopsNum)
{
    uint8_t *src = nullptr, *dst = nullptr;
    ASSERT_NO_FATAL_FAILURE(PrepareDevicePool(numObjChoices, blkSzChoices, blksPerObj, deviceId,
                                             client2, { client1 }, src, dst));
    for (size_t vecIdx = 0; vecIdx < numObjChoices.size(); vecIdx++) {
        auto blkSz = blkSzChoices[vecIdx];
        auto numOfObjs = numObjChoices[vecIdx];

        auto setBlobList = DeviceViews(src, deviceId, numOfObjs, blksPerObj, blkSz);
        auto getBlobList = DeviceViews(dst, deviceId, numOfObjs, blksPerObj, blkSz);

        std::vector<std::string> inObjectIds;
        for (auto i = 0ul; i < numOfObjs; i++) {
            inObjectIds.emplace_back(GetStringUuid());
        }

        auto verifyFunc = [&](std::vector<std::vector<std::string>> &verifyList) {
            for (size_t j = 0; j < numOfObjs; j++) {
                for (size_t k = 0; k < blksPerObj; k++) {
                    LOG(INFO) << "Check object " << j << ", blob " << k;
                    CheckDevPtrContent(getBlobList[j].blobs[k].pointer, getBlobList[j].blobs[k].size, verifyList[j][k]);
                }
            }
        };

        for (int i = 0; i < loopsNum; i++) {
            std::vector<std::vector<std::string>> verifyList;
            ASSERT_NO_FATAL_FAILURE(FillRandomDeviceViews(setBlobList, verifyList));
            DS_ASSERT_OK(client1->MSetD2H(inObjectIds, setBlobList));
            std::vector<std::string> failedList;
            DS_ASSERT_OK(client2->MGetH2D(inObjectIds, getBlobList, failedList, DEFAULT_GET_TIMEOUT));
            ASSERT_TRUE(failedList.empty());
            verifyFunc(verifyList);
            DS_ASSERT_OK(client1->Delete(inObjectIds, failedList));
            ASSERT_TRUE(failedList.empty());
        }
    }
}

void DevObjectHeteroRH2DTest::RunDistributedMGetH2DTest(const int numSetWorkers,
                                                        const std::vector<size_t> &numObjChoices,
                                                        const std::vector<size_t> &blkSzChoices,
                                                        const size_t blksPerObj)
{
    InitAcl(deviceId_);

    std::vector<std::shared_ptr<HeteroClient>> setClients(numSetWorkers);
    std::shared_ptr<HeteroClient> getClient;
    for (int i = 0; i < numSetWorkers; i++) {
        InitTestHeteroClientForRemoteH2D(i, setClients[i]);
    }
    InitTestHeteroClientForRemoteH2D(numSetWorkers, getClient);
    uint8_t *src = nullptr, *dst = nullptr;
    ASSERT_NO_FATAL_FAILURE(PrepareDevicePool(numObjChoices, blkSzChoices, blksPerObj, deviceId_,
                                             getClient, setClients, src, dst));

    for (size_t vecIdx = 0; vecIdx < numObjChoices.size(); vecIdx++) {
        auto blkSz = blkSzChoices[vecIdx];
        auto numOfObjs = numObjChoices[vecIdx];

        auto getBlobList = DeviceViews(dst, deviceId_, numOfObjs, blksPerObj, blkSz);

        auto verifyFunc = [&](std::vector<std::vector<std::string>> &verifyList) {
            for (size_t j = 0; j < numOfObjs; j++) {
                for (size_t k = 0; k < blksPerObj; k++) {
                    LOG(INFO) << "Check object " << j << ", blob " << k;
                    CheckDevPtrContent(getBlobList[j].blobs[k].pointer, getBlobList[j].blobs[k].size, verifyList[j][k]);
                }
            }
        };

        std::vector<std::string> inObjectIds;
        std::vector<std::vector<std::string>> splitInObjectIds(numSetWorkers);
        for (auto i = 0ul; i < numOfObjs; i++) {
            std::string uuid = GetStringUuid();
            inObjectIds.emplace_back(uuid);
            splitInObjectIds[i % numSetWorkers].emplace_back(uuid);
        }
        auto setBlobList = DeviceViews(src, deviceId_, numOfObjs, blksPerObj, blkSz);
        std::vector<std::vector<DeviceBlobList>> splitSetBlobList(numSetWorkers);
        std::vector<std::vector<std::string>> verifyList;
        ASSERT_NO_FATAL_FAILURE(FillRandomDeviceViews(setBlobList, verifyList));
        for (size_t i = 0; i < setBlobList.size(); i++) {
            splitSetBlobList[i % numSetWorkers].emplace_back(setBlobList[i]);
        }

        for (int i = 0; i < numSetWorkers; i++) {
            DS_ASSERT_OK(setClients[i]->MSetD2H(splitInObjectIds[i], splitSetBlobList[i]));
        }
        std::vector<std::string> failedList;
        DS_ASSERT_OK(getClient->MGetH2D(inObjectIds, getBlobList, failedList, DEFAULT_GET_TIMEOUT));
        ASSERT_TRUE(failedList.empty());
        verifyFunc(verifyList);
        for (int i = 0; i < numSetWorkers; i++) {
            DS_ASSERT_OK(setClients[i]->Delete(splitInObjectIds[i], failedList));
            ASSERT_TRUE(failedList.empty());
        }
    }
}

void DevObjectHeteroRH2DTest::RunMGetMultiProcessH2DTest(int setWorkerIndex, int getWorkerIndex, int objPerProcess,
                                                         int clientNum, size_t blkSz, size_t blksPerObj)
{
    std::vector<int> pids;
    std::vector<std::vector<std::string>> inObjectIds(clientNum);
    std::vector<std::vector<std::string>> verifyList;
    std::vector<std::string> inObjectIdsConcat;
    for (uint32_t i = 0; i < static_cast<uint32_t>(clientNum * objPerProcess); i++) {
        verifyList.emplace_back();
        for (uint32_t j = 0; j < blksPerObj; j++) {
            verifyList[i].emplace_back(RandomData().GetRandomString(blkSz));
        }
    }
    for (int i = 0; i < clientNum; i++) {
        for (int j = 0; j < objPerProcess; j++) {
            inObjectIds[i].emplace_back(GetStringUuid());
        }
        inObjectIdsConcat.insert(inObjectIdsConcat.end(), inObjectIds[i].begin(), inObjectIds[i].end());
        // idx: 0..clientNum-1, used as logical index into inObjectIds/verifyList.
        pids.emplace_back(ForkForTest([&, idx = i]() {
            const int32_t devId = GetDeviceIdWithOffset(deviceId_, idx);
            InitAcl(devId);
            std::shared_ptr<HeteroClient> client;
            InitTestHeteroClientForRemoteH2D(setWorkerIndex, client);
            std::vector<DeviceBlobList> setBlobList;
            for (auto k = static_cast<uint32_t>(idx * objPerProcess);
                 k < static_cast<uint32_t>(idx * objPerProcess + objPerProcess); k++) {
                DeviceBlobList blobList;
                blobList.deviceIdx = devId;
                for (uint32_t j = 0; j < blksPerObj; j++) {
                    void *devPtr = nullptr;
                    AclDeviceManager::Instance()->MallocDeviceMemory(blkSz, devPtr);
                    AclDeviceManager::Instance()->MemCopyH2D(devPtr, blkSz, verifyList[k][j].data(), blkSz);
                    blobList.blobs.emplace_back(Blob{ devPtr, blkSz });
                }
                setBlobList.emplace_back(blobList);
            }
            DS_ASSERT_OK(client->MSetD2H(inObjectIds[idx], setBlobList));
        }));
    }
    for (auto pid : pids) {
        DS_ASSERT_TRUE(WaitForChildFork(pid), 0);
    }
    pids.clear();

    for (int i = 0; i < clientNum; i++) {
        pids.emplace_back(ForkForTest([&, idx = i]() {
            const int32_t devId = GetDeviceIdWithOffset(deviceId_, idx);
            InitAcl(devId);
            std::shared_ptr<HeteroClient> client;
            InitTestHeteroClientForRemoteH2D(getWorkerIndex, client);
            std::vector<DeviceBlobList> setBlobListUseless;
            std::vector<DeviceBlobList> getBlobList;
            PrePareDevData(inObjectIdsConcat.size(), blksPerObj, blkSz, setBlobListUseless, getBlobList, devId);

            std::vector<std::string> failedList;
            DS_ASSERT_OK(client->MGetH2D(inObjectIdsConcat, getBlobList, failedList, DEFAULT_GET_TIMEOUT));
            ASSERT_TRUE(failedList.empty());
            for (size_t j = 0; j < inObjectIdsConcat.size(); j++) {
                for (size_t k = 0; k < blksPerObj; k++) {
                    LOG(INFO) << "Check object " << j << ", blob " << k;
                    CheckDevPtrContent(getBlobList[j].blobs[k].pointer, getBlobList[j].blobs[k].size, verifyList[j][k]);
                }
            }
            LOG(INFO) << "MGet done for devId = " << devId;
        }));
    }
    for (auto pid : pids) {
        DS_ASSERT_TRUE(WaitForChildFork(pid), 0);
    }
}

TEST_F(DevObjectHeteroRH2DTest, DISABLED_RemoteH2DTest1)
{
    // Test that Remote H2D works for clients and workers on the same node.
    InitAcl(deviceId_);

    std::vector<size_t> numObjChoices = { 1, 5, 20u, 50u };
    std::vector<size_t> blkSzChoices = { 73 * 1024, 73 * 1024, 73 * 1024, 73 * 1024 };

    std::shared_ptr<HeteroClient> client1;
    std::shared_ptr<HeteroClient> client2;
    InitTestHeteroClientForRemoteH2D(0, client1);
    InitTestHeteroClientForRemoteH2D(1, client2);

    RunMGetH2DTest(client1, client2, numObjChoices, blkSzChoices, deviceId_);
}

class BoundShmCopyTest : public DevObjectHeteroRH2DTest {
    static constexpr auto hostIdEnv = "DS_TEST_BOUND_HCCS_HOST_ID";
    bool addedHostId = false;

    void SetUp() override
    {
        addedHostId = std::getenv(hostIdEnv) == nullptr;
        ASSERT_EQ(setenv(hostIdEnv, "test-host", 0), 0);
        DevObjectHeteroRH2DTest::SetUp();
    }

    void TearDown() override
    {
        DevObjectHeteroRH2DTest::TearDown();
        if (addedHostId) {
            unsetenv(hostIdEnv);
        }
    }

    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        opts.numCoordinators = 1;
        opts.numWorkers = 2;
        opts.workerGflagParams = " -authorization_enable=true -shared_memory_size_mb=128 -enable_fallocate=false";
        opts.workerGflagParams += std::string(" -host_id_env_name=") + hostIdEnv;
        opts.workerGflagParams += " -ascend_transfer_type=HccsBufferPool -ascend_hccs_buffer_pool=4:8";
        opts.workerGflagParams += DevIdsFlag({ 0 });
        if (ShouldUseAclMock()) {
            opts.workerGflagParams += " -inject_actions=HixlRuntime.BeforeStartWorkerEngine:return(K_OK)";
        }
    }

protected:
    void CheckParallelSubscriptions(HeteroClient &reader, const std::vector<DeviceBlobList> &destinations)
    {
        std::string atA, atB;
        DS_ASSERT_OK(FindKeyRoutedToWorker(0, "wait_a", atA));
        DS_ASSERT_OK(FindKeyRoutedToWorker(1, "wait_b", atB));
        std::shared_ptr<KVClient> writerA, writerB;
        InitTestKVClientForRemoteH2D(0, writerA);
        InitTestKVClientForRemoteH2D(1, writerB);
        const std::string afterQuery = "worker.after_query_meta";
        for (int worker : { 0, 1 }) {
            DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, worker, afterQuery, "print"));
        }
        Raii clear([&] {
            for (int worker : { 0, 1 }) {
                (void)cluster_->ClearInjectAction(WORKER, worker, afterQuery);
            }
        });
        std::vector<std::string> failed;
        auto pending = std::async(std::launch::async, [&] {
            return reader.MGetH2D({ atB, atA }, { destinations[0], destinations[1] }, failed, 8'000);
        });
        auto bothWaiting = [&]() -> Status {
            for (int worker : { 0, 1 }) {
                uint64_t count = 0;
                RETURN_IF_NOT_OK(cluster_->GetInjectActionExecuteCount(WORKER, worker, afterQuery, count));
                CHECK_FAIL_RETURN_STATUS(count > 0, K_NOT_READY, "Both metadata owners must receive Get before Set");
            }
            return Status::OK();
        };
        DS_ASSERT_OK(cluster_->WaitForExpectedResult(bothWaiting, 5, K_OK));
        DS_ASSERT_OK(writerB->Set(atB, "remote_B"));
        DS_ASSERT_OK(writerA->Set(atA, "local__A"));
        DS_ASSERT_OK(pending.get());
        EXPECT_EQ(failed, ShouldUseAclMock() ? std::vector<std::string>{ atB } : std::vector<std::string>{});
        CheckDevPtrContent(destinations[1].blobs[0].pointer, 4, "loca");
        CheckDevPtrContent(destinations[1].blobs[1].pointer, 4, "l__A");
    }

    void CheckRoutedOwnerReply(const HostPort &a, const HostPort &b, const std::shared_ptr<Signature> &signature,
                               const client::TransportRequestContext &context, int32_t device,
                               const std::string &keyAtA, const std::string &keyAtB)
    {
        ApiDeadlineGuard deadline(5000);
        client::WorkerRpcClient ingress(b, signature), ownerA(a, signature);
        DS_ASSERT_OK(ingress.Init());
        DS_ASSERT_OK(ownerA.Init());
        GetReqPb req;
        req.set_client_id(context.clientId);  // Registered only at A.
        req.set_tenant_id(context.tenantId);
        req.set_token(context.token);
        req.set_routed_hixl_read(true);
        req.set_return_object_index(true);
        for (const auto *key : { &keyAtA, &keyAtB, &keyAtA }) {
            req.add_object_keys(*key);
        }
        GetRspPb reply;
        std::vector<RpcMessage> payload;
        EXPECT_EQ(ingress.InvokeClientGet(req, reply, payload).GetCode(), K_INVALID);
        req.set_physical_device_id(device);
        DS_ASSERT_OK(ingress.InvokeClientGet(req, reply, payload));
        ASSERT_EQ(reply.objects_size(), 3);
        ASSERT_EQ(reply.hixl_sources_size(), 2);
        EXPECT_TRUE(payload.empty() && reply.payload_info().empty());
        for (int i = 0; i < reply.objects_size(); ++i) {
            const auto &object = reply.objects(i);
            EXPECT_EQ(object.object_index(), static_cast<uint32_t>(i));
            ASSERT_TRUE(object.has_hixl_region() && object.has_hixl_source_index());
            ASSERT_LT(object.hixl_source_index(), 2u);
            EXPECT_EQ(reply.hixl_sources(object.hixl_source_index()).worker_address(), (i == 1 ? b : a).ToString());
            EXPECT_EQ(object.shm_id().empty(), i == 2);
            if (!object.shm_id().empty()) {
                auto &owner = i == 1 ? ingress : ownerA;
                DS_ASSERT_OK(owner.InvokeDecreaseReference(context, ShmKey::Intern(object.shm_id())));
            }
        }
        req.clear_object_keys();
        req.add_object_keys(keyAtA);
        reply.Clear();
        DS_ASSERT_OK(ownerA.InvokeClientGet(req, reply, payload));
        ASSERT_EQ(reply.objects_size(), 1);
        ASSERT_TRUE(reply.objects(0).has_hixl_region());  // Even A must not return its local FD for a routed Get.
        DS_ASSERT_OK(ownerA.InvokeDecreaseReference(context, ShmKey::Intern(reply.objects(0).shm_id())));
        req.set_routed_hixl_read(false);
        EXPECT_EQ(ingress.InvokeClientGet(req, reply, payload).GetCode(), K_CLIENT_WORKER_DISCONNECT);
    }

    void CheckTwoSourceReply(const HostPort &a, const HostPort &b, const ConnectOptions &options,
                             const std::shared_ptr<Signature> &signature, const std::vector<std::string> &keys,
                             int32_t physicalDevice)
    {
        // An SDK without an FD channel needs DMA descriptors for A's own key as well as B's.
        DS_ASSERT_OK(inject::Set("client.get_sock.fail", "1*return(K_OK)"));
        Raii clear([] { (void)inject::Clear("client.get_sock.fail"); });
        object_cache::ClientWorkerRemoteApi reader(a, HeartbeatType::RPC_HEARTBEAT, options.token, signature,
                                                   options.tenantId);
        DS_ASSERT_OK(reader.Init(30'000, 30'000));
        Raii disconnect([&] { (void)reader.Disconnect(true); });
        ASSERT_FALSE(reader.IsShmEnable());
        object_cache::GetParam param{ .objectKeys = keys, .subTimeoutMs = 0, .readParams = {}, .queryL2Cache = false,
                                     .hixlPhysicalDevice = physicalDevice };
        GetRspPb reply;
        std::vector<RpcMessage> payload;
        uint32_t version = 0;
        DS_ASSERT_OK(reader.Get(param, version, reply, payload));
        ASSERT_EQ(reply.objects_size(), 2);
        ASSERT_EQ(reply.hixl_sources_size(), 2);
        EXPECT_TRUE(payload.empty());
        EXPECT_NE(reply.hixl_sources(0).hixl_endpoint(), reply.hixl_sources(1).hixl_endpoint());
        int i = 0;
        for (const auto &worker : { a, b }) {
            const auto &item = reply.objects(i);
            ASSERT_TRUE(item.has_hixl_source_index());
            ASSERT_LT(item.hixl_source_index(), 2u);
            EXPECT_EQ(item.object_index(), static_cast<uint32_t>(i++));
            EXPECT_EQ(item.hixl_region().size(), 8u);
            EXPECT_EQ(reply.hixl_sources(item.hixl_source_index()).worker_address(), worker.ToString());
            client::WorkerRpcClient owner(worker, signature);
            DS_ASSERT_OK(owner.Init());
            DS_ASSERT_OK(owner.InvokeDecreaseReference({ reader.clientId_, "", options.tenantId }, ShmKey::Intern(item.shm_id())));
        }
        client::WorkerRpcClient target(a, signature);
        DS_ASSERT_OK(target.Init());
        MultiCreateReqPb create;
        create.set_client_id(reader.clientId_);
        create.set_tenant_id(options.tenantId);
        create.set_physical_device_id(physicalDevice);
        create.add_object_key(GetStringUuid());
        create.add_data_size(8);
        create.add_allocation_ids(GetStringUuid());
        create.set_request_timeout(30'000);
        create.set_protect_hixl_write(true);
        MultiCreateRspPb allocation;
        DS_ASSERT_OK(target.InvokeMultiCreate(30'000, create, allocation, version));
        ASSERT_TRUE(allocation.hixl_write_protected());
        ASSERT_EQ(allocation.results_size(), 1);
        ASSERT_EQ(allocation.hixl_endpoints_size(), 1);
        ASSERT_EQ(allocation.hixl_registration_epoch_size(), 1);
        ASSERT_TRUE(allocation.results(0).has_hixl_endpoint_index());
        EXPECT_EQ(allocation.results(0).hixl_endpoint_index(), 0u);
        const auto &source = reply.hixl_sources(reply.objects(0).hixl_source_index());
        EXPECT_EQ(allocation.hixl_endpoints(0), source.hixl_endpoint());
        EXPECT_EQ(allocation.hixl_registration_epoch(0), source.hixl_registration_epoch());
        EXPECT_EQ(allocation.results(0).hixl_region().size(), 8u);
        ASSERT_FALSE(allocation.results(0).shm_id().empty());
        DS_ASSERT_OK(target.ReleaseHixlWrites({ reader.clientId_, "", options.tenantId },
                                             { ShmKey::Intern(allocation.results(0).shm_id()) }, false));

        std::shared_ptr<KVClient> publisher;
        InitTestKVClientForRemoteH2D(1, publisher);
        object_cache::ClientWorkerRemoteApi secondReader(a, HeartbeatType::RPC_HEARTBEAT, options.token, signature,
                                                         options.tenantId);
        DS_ASSERT_OK(secondReader.Init(30'000, 30'000));
        Raii disconnectSecond([&] { (void)secondReader.Disconnect(true); });
        ASSERT_NE(reader.clientId_, secondReader.clientId_);
        const std::vector<std::string> lateKey{ GetStringUuid() };
        const std::array readers{ &reader, &secondReader };
        std::array<GetRspPb, readers.size()> replies;
        std::vector<std::future<Status>> pending;
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, "worker.after_query_meta", "print"));
        Raii clearQuery([&] { (void)cluster_->ClearInjectAction(WORKER, 0, "worker.after_query_meta"); });
        for (size_t i = 0; i < readers.size(); ++i) {
            pending.emplace_back(std::async(std::launch::async, [&, i] {
                ApiDeadlineGuard deadline(10'000);
                object_cache::GetParam waiting{ .objectKeys = lateKey, .subTimeoutMs = 8'000, .readParams = {},
                                                .queryL2Cache = false, .hixlPhysicalDevice = physicalDevice };
                uint32_t localVersion = 0;
                std::vector<RpcMessage> localPayload;
                return readers[i]->Get(waiting, localVersion, replies[i], localPayload);
            }));
        }
        auto subscribed = [&]() {
            uint64_t count = 0;
            RETURN_IF_NOT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 0, "worker.after_query_meta", count));
            return count >= readers.size() ? Status::OK() : Status(K_NOT_READY, "Waiting for both subscriptions");
        };
        DS_ASSERT_OK(cluster_->WaitForExpectedResult(subscribed, 5, K_OK));
        DS_ASSERT_OK(publisher->Set(lateKey.front(), "late-key"));
        client::WorkerRpcClient lateOwner(b, signature);
        DS_ASSERT_OK(lateOwner.Init());
        for (size_t i = 0; i < readers.size(); ++i) {
            DS_ASSERT_OK(pending[i].get());
            const auto &reply = replies[i];
            ASSERT_EQ(reply.hixl_sources_size(), 1);
            ASSERT_EQ(reply.objects_size(), 1);
            EXPECT_EQ(reply.hixl_sources(0).worker_address(), b.ToString());
            EXPECT_EQ(reply.objects(0).hixl_region().size(), 8u);
            ASSERT_FALSE(reply.objects(0).shm_id().empty());
            DS_ASSERT_OK(lateOwner.InvokeDecreaseReference({ readers[i]->clientId_, "", options.tenantId },
                                                           ShmKey::Intern(reply.objects(0).shm_id())));
        }
        EXPECT_EQ(replies[0].objects(0).shm_id(), replies[1].objects(0).shm_id());
    }
};

TEST_F(DevObjectHeteroRH2DTwoSetWorkersTest, DISABLED_RoceDirectRoutedRoundTrip)
{
    const char *type = std::getenv("DS_TEST_ASCEND_TRANSFER_TYPE");
    if (ShouldUseAclMock() || !type || transfer::ParseAscendTransferType(type) != transfer::AscendTransferType::ROCE) {
        GTEST_SKIP() << "Requires Ascend devices with direct RoCE configured on both peers";
    }
    ConnectOptions options;
    InitConnectOpt(0, options);
    options.dataPlacementPolicy = DataPlacementPolicy::PREFERRED_META_OWNER;
    InitAcl(deviceId_);
    std::vector<DeviceBlobList> src, dst;
    PrePareDevData(2, 2, 8, src, dst, deviceId_);
    Raii freeBuffers([&] {
        for (const auto *batch : { &src, &dst }) {
            for (const auto &object : *batch) {
                for (const auto &blob : object.blobs) {
                    DS_EXPECT_OK(GetDefaultDeviceManager()->FreeDeviceMemory(blob.pointer));
                }
            }
        }
    });
    HeteroClient client(options);
    DS_ASSERT_OK(client.Init());
    std::vector<void *> devicePointers;
    std::vector<uint64_t> allocationSizes;
    for (const auto *batch : { &src, &dst }) {
        for (const auto &object : *batch) {
            for (const auto &blob : object.blobs) {
                devicePointers.push_back(blob.pointer);
                allocationSizes.push_back(blob.size);
            }
        }
    }
    DS_ASSERT_OK(client.PreRegisterDeviceMemory(devicePointers, allocationSizes));
    for (size_t i = 0; i < 2; ++i) {
        src[i].blobs[0].size = 3;
        src[i].blobs[1].size = 5;
        SetContentToDevPtr(src[i].blobs[0].pointer, 3, i ? "123" : "abc");
        SetContentToDevPtr(src[i].blobs[1].pointer, 5, i ? "45678" : "defgh");
        dst[i].blobs[0].size = dst[i].blobs[1].size = 4;
    }
    const std::array<std::string, 2> probes{ "worker.before_CreateMultiMetaToMaster", "WorkerOCServiceImpl.Get.Retry" };
    for (const auto &probe : probes) {
        for (int worker : { 0, 1, 2 }) {
            DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, worker, probe, "print"));
        }
    }
    for (bool async : { false, true }) {
        std::vector<std::string> keys(2), failed;
        DS_ASSERT_OK(FindKeyRoutedToWorker(1, async ? "async_b" : "sync_b", keys[0]));
        DS_ASSERT_OK(FindKeyRoutedToWorker(2, async ? "async_c" : "sync_c", keys[1]));
        if (async) {
            DS_ASSERT_OK(client.AsyncMSetD2H(keys, src).get().status);
        } else {
            std::vector<std::string> local;
            DS_ASSERT_OK(client.MSetD2H(keys, src, {}, &local));
            EXPECT_TRUE(local.empty());
        }
        std::reverse(keys.begin(), keys.end());
        for (auto &object : dst) {
            for (const auto &blob : object.blobs) {
                SetContentToDevPtr(blob.pointer, 4, "----");
            }
        }
        if (async) {
            auto result = client.AsyncMGetH2D(keys, dst, 0).get();
            DS_ASSERT_OK(result.status);
            failed = result.failedList;
        } else {
            DS_ASSERT_OK(client.MGetH2D(keys, dst, failed, 0));
        }
        EXPECT_TRUE(failed.empty());
        CheckDevPtrContent(dst[0].blobs[0].pointer, 4, "1234");
        CheckDevPtrContent(dst[0].blobs[1].pointer, 4, "5678");
        CheckDevPtrContent(dst[1].blobs[0].pointer, 4, "abcd");
        CheckDevPtrContent(dst[1].blobs[1].pointer, 4, "efgh");
        for (const auto &probe : probes) {
            for (int worker : { 0, 1, 2 }) {
                uint64_t calls = 0;
                DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, worker, probe, calls));
                EXPECT_EQ(calls, worker == 0 ? 0u : (async ? 2u : 1u)) << probe << " on worker " << worker;
            }
        }
    }
    // Bind to one data worker so the same call exercises SHM and HiXL in both directions.
    ConnectOptions mixedOptions;
    InitConnectOpt(1, mixedOptions);
    mixedOptions.dataPlacementPolicy = DataPlacementPolicy::PREFERRED_META_OWNER;
    HeteroClient mixed(mixedOptions);
    DS_ASSERT_OK(mixed.Init());
    DS_ASSERT_OK(mixed.PreRegisterDeviceMemory(devicePointers, allocationSizes));
    for (bool async : { false, true }) {
        std::vector<std::string> keys(2), failed;
        DS_ASSERT_OK(FindKeyRoutedToWorker(1, async ? "mixed_async_b" : "mixed_sync_b", keys[0]));
        DS_ASSERT_OK(FindKeyRoutedToWorker(2, async ? "mixed_async_c" : "mixed_sync_c", keys[1]));
        if (async) {
            DS_ASSERT_OK(mixed.AsyncMSetD2H(keys, src).get().status);
        } else {
            std::vector<std::string> local;
            SetParam nx;
            nx.existence = ExistenceOpt::NX;
            DS_ASSERT_OK(mixed.MSetD2H(keys, src, nx, &local));
            EXPECT_EQ(local, std::vector<std::string>{ keys[0] });
            DS_ASSERT_OK(mixed.MSetD2H(keys, src, nx, &local));
            EXPECT_TRUE(local.empty());  // NX: neither local nor remote objects were newly published.
        }
        std::reverse(keys.begin(), keys.end());
        for (auto &object : dst) {
            for (const auto &blob : object.blobs) {
                SetContentToDevPtr(blob.pointer, 4, "----");
            }
        }
        if (async) {
            const auto result = mixed.AsyncMGetH2D(keys, dst, 0).get();
            DS_ASSERT_OK(result.status);
            failed = result.failedList;
        } else {
            DS_ASSERT_OK(mixed.MGetH2D(keys, dst, failed, 0));
        }
        EXPECT_TRUE(failed.empty());
        CheckDevPtrContent(dst[0].blobs[0].pointer, 4, "1234");
        CheckDevPtrContent(dst[0].blobs[1].pointer, 4, "5678");
        CheckDevPtrContent(dst[1].blobs[0].pointer, 4, "abcd");
        CheckDevPtrContent(dst[1].blobs[1].pointer, 4, "efgh");
        std::vector<MetaInfo> meta;
        DS_ASSERT_OK(mixed.GetMetaInfo(keys, false, meta, failed));
        EXPECT_TRUE(failed.empty());
        ASSERT_EQ(meta.size(), keys.size());
        for (const auto &item : meta) {
            EXPECT_EQ(item.blobSizeList, (std::vector<uint64_t>{ 3, 5 }));
        }
    }
}

TEST_F(BoundShmCopyTest, DISABLED_LocalBufferPoolRoundTripWithoutRegistration)
{
    ConnectOptions first, second;
    InitConnectOpt(0, first);
    InitConnectOpt(1, second);
    first.dataPlacementPolicy = second.dataPlacementPolicy = DataPlacementPolicy::PREFERRED_META_OWNER;
    auto client = std::make_shared<HeteroClient>(first);
    auto other = std::make_shared<HeteroClient>(second);
    DS_ASSERT_OK(client->Init());
    DS_ASSERT_OK(other->Init());
    InitAcl(deviceId_);  // The SDK connection is already ready; binding the application NPU must not require re-init.
    std::string hit, otherHit, missing;
    DS_ASSERT_OK(FindKeyRoutedToWorker(0, "local_hit", hit));
    DS_ASSERT_OK(FindKeyRoutedToWorker(1, "remote_hit", otherHit));
    DS_ASSERT_OK(FindKeyRoutedToWorker(1, "remote_miss", missing));
    std::vector<DeviceBlobList> sources, destinations;
    PrePareDevData(3, 2, 8, sources, destinations, deviceId_);
    Raii releaseBuffers([&] {
        client.reset();  // Deregister HBM before freeing the allocations.
        other.reset();
        for (const auto *batch : { &sources, &destinations }) {
            for (const auto &object : *batch) {
                for (const auto &blob : object.blobs) {
                    DS_EXPECT_OK(GetDefaultDeviceManager()->FreeDeviceMemory(blob.pointer));
                }
            }
        }
    });
    auto write = [&](HeteroClient &writer, const std::string &key, DeviceBlobList &object,
                     const std::string &first, const std::string &second) {
        object.blobs[0].size = first.size();
        object.blobs[1].size = second.size();
        SetContentToDevPtr(object.blobs[0].pointer, first.size(), first);
        SetContentToDevPtr(object.blobs[1].pointer, second.size(), second);
        return writer.MSetD2H({ key }, { object });
    };
    DS_ASSERT_OK(write(*client, hit, sources[1], "abc", "DEFGH"));
    DS_ASSERT_OK(write(*other, otherHit, sources[2], "12", "345678"));
    for (auto &dest : destinations) {
        for (auto &blob : dest.blobs) {
            blob.size = 4;
        }
    }

    if (ShouldUseAclMock()) {
        DS_ASSERT_OK(inject::Set("HixlRuntime.ClientPhysicalDevice", "return(0)"));
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, "HixlRuntime.DescribeSource", "return(192.0.2.1:30001)"));
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1, "HixlRuntime.DescribeSource", "return(192.0.2.2:30002)"));
    }
    Raii clearDevice([] { (void)inject::Clear("HixlRuntime.ClientPhysicalDevice"); });
    std::vector<std::string> failed;
    DS_ASSERT_OK(client->MGetH2D({ missing, hit }, { destinations[0], destinations[1] }, failed, 0));
    EXPECT_EQ(failed, (std::vector<std::string>{ missing }));
    CheckDevPtrContent(destinations[0].blobs[0].pointer, 4, "bbbb");
    CheckDevPtrContent(destinations[1].blobs[0].pointer, 4, "abcD");
    CheckDevPtrContent(destinations[1].blobs[1].pointer, 4, "EFGH");
    auto tooSmall = destinations[0];
    tooSmall.blobs[0].size = 3;
    EXPECT_EQ(client->MGetH2D({ hit }, { tooSmall }, failed, 0).GetCode(), K_INVALID);
    CheckDevPtrContent(tooSmall.blobs[0].pointer, 4, "bbbb");
    // Inspect one authenticated Get at A. Only the advertised vendor endpoint is mocked; A must fetch it from B.
    HostPort a, b;
    DS_ASSERT_OK(cluster_->GetWorkerAddr(0, a));
    DS_ASSERT_OK(cluster_->GetWorkerAddr(1, b));
    ConnectOptions options;
    InitConnectOpt(0, options);
    auto signature = std::make_shared<Signature>(options.accessKey, options.secretKey);
    object_cache::ClientWorkerRemoteApi reader(a, HeartbeatType::NO_HEARTBEAT, options.token, signature, options.tenantId);
    DS_ASSERT_OK(reader.Init(30'000, 30'000));
    Raii disconnect([&] { (void)reader.Disconnect(true); });
    const std::vector<std::string> keys{ otherHit, hit, otherHit };
    object_cache::GetParam param{ .objectKeys = keys, .subTimeoutMs = 0, .readParams = {}, .queryL2Cache = false };
    DS_ASSERT_OK(transfer::ClientPhysicalDevice(deviceId_, param.hixlPhysicalDevice));
    GetRspPb reply;
    std::vector<RpcMessage> payload;
    uint32_t version = 0;
    DS_ASSERT_OK(reader.Get(param, version, reply, payload));
    ASSERT_EQ(reply.objects_size(), 3);
    EXPECT_TRUE(payload.empty() && reply.payload_info().empty());
    ASSERT_EQ(reply.hixl_sources_size(), 1);
    EXPECT_EQ(reply.hixl_sources(0).worker_address(), b.ToString());
    if (ShouldUseAclMock()) {
        EXPECT_EQ(reply.hixl_sources(0).hixl_endpoint(), "192.0.2.2:30002");
    }
    EXPECT_GT(reply.objects(1).store_fd(), 0);
    EXPECT_FALSE(reply.objects(1).has_hixl_region());
    ASSERT_FALSE(reply.objects(0).shm_id().empty());
    EXPECT_TRUE(reply.objects(2).shm_id().empty());
    for (int i : { 0, 2 }) {
        EXPECT_TRUE(reply.objects(i).has_hixl_source_index());
        EXPECT_EQ(reply.objects(i).hixl_source_index(), 0u);
        EXPECT_EQ(reply.objects(i).hixl_region().size(), 8u);
        EXPECT_NE(reply.objects(i).hixl_region().address(), 0u);
    }
    DS_ASSERT_OK(reader.DecreaseWorkerRef({ ShmKey::Intern(reply.objects(1).shm_id()) }));
    client::WorkerRpcClient owner(b, signature);
    DS_ASSERT_OK(owner.Init());
    client::TransportRequestContext context{ reader.clientId_, "", options.tenantId };
    DS_ASSERT_OK(owner.InvokeDecreaseReference(context, ShmKey::Intern(reply.objects(0).shm_id())));
    CheckTwoSourceReply(a, b, options, signature, { hit, otherHit }, param.hixlPhysicalDevice);
    CheckRoutedOwnerReply(a, b, signature, context, param.hixlPhysicalDevice, hit, otherHit);
    HeteroClient boundReader(options);  // Default placement; both readers are bound to A.
    DS_ASSERT_OK(boundReader.Init());
    const std::string peerGet = "worker.BatchGetObjectRemote.afterRead";
    const std::string sdkGet = "WorkerOCServiceImpl.Get.Retry";
    for (int worker : { 0, 1 }) {
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, worker, peerGet, "print"));
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, worker, sdkGet, "print"));
    }
    if (!ShouldUseAclMock()) {
        std::vector<void *> pointers;
        std::vector<uint64_t> sizes;
        for (const auto &object : destinations) {
            for (const auto &blob : object.blobs) {
                pointers.push_back(blob.pointer);
                sizes.push_back(blob.size);
            }
        }
        DS_ASSERT_OK(client->PreRegisterDeviceMemory(pointers, sizes));
        DS_ASSERT_OK(boundReader.PreRegisterDeviceMemory(pointers, sizes));
    }
    // B owns otherHit and missing. A must not coordinate this group; two occurrences still use one Get.
    const std::vector<std::string> remoteKeys{ otherHit, missing, otherHit };
    auto read = client->MGetH2D(remoteKeys, destinations, failed, 0);
    if (ShouldUseAclMock()) {
        EXPECT_TRUE(read.IsError());  // The mock has no DMA engine, but metadata was fetched from B.
        EXPECT_EQ(failed, remoteKeys);
    } else {
        DS_ASSERT_OK(read);
        EXPECT_EQ(failed, (std::vector<std::string>{ missing }));
        CheckDevPtrContent(destinations[0].blobs[0].pointer, 4, "1234");
        CheckDevPtrContent(destinations[2].blobs[0].pointer, 4, "1234");
        CheckDevPtrContent(destinations[2].blobs[1].pointer, 4, "5678");
    }
    const auto expectCalls = [&](int worker, uint64_t sdkCalls, bool receivedPeerGet) {
        uint64_t fromPeer = 0, fromSdk = 0;
        DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, worker, peerGet, fromPeer));
        DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, worker, sdkGet, fromSdk));
        EXPECT_EQ(fromPeer > 0, receivedPeerGet);
        EXPECT_EQ(fromSdk, sdkCalls);
    };
    expectCalls(0, 0, false);
    expectCalls(1, 1, false);
    const std::vector<std::string> mixedKeys{ missing, hit, otherHit };
    const std::vector<std::string> expectedFailed = ShouldUseAclMock() ? std::vector<std::string>{ missing, otherHit }
                                                                       : std::vector<std::string>{ missing };
    DS_ASSERT_OK(client->MGetH2D(mixedKeys, destinations, failed, 0));
    EXPECT_EQ(failed, expectedFailed);
    expectCalls(0, 1, false);
    expectCalls(1, 2, false);

    auto asyncRead = [&](HeteroClient &reader) {
        auto result = reader.AsyncMGetH2D(mixedKeys, destinations, 0).get();
        DS_ASSERT_OK(result.status);
        EXPECT_EQ(result.failedList, expectedFailed);
    };
    asyncRead(*client);
    expectCalls(0, 2, false);
    expectCalls(1, 3, false);

    DS_ASSERT_OK(boundReader.MGetH2D(mixedKeys, destinations, failed, 0));
    EXPECT_EQ(failed, expectedFailed);
    expectCalls(0, 3, false);
    expectCalls(1, 3, true);
    asyncRead(boundReader);
    expectCalls(0, 4, false);
    expectCalls(1, 3, true);
    CheckDevPtrContent(destinations[1].blobs[0].pointer, 4, "abcD");
    CheckDevPtrContent(destinations[1].blobs[1].pointer, 4, "EFGH");
    for (int worker : { 0, 1 }) {
        DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, worker, peerGet));
        DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, worker, sdkGet));
    }
    CheckParallelSubscriptions(*client, destinations);
    std::shared_ptr<KVClient> kv;
    InitTestKVClientForRemoteH2D(0, kv);
    std::string value;
    DS_ASSERT_OK(kv->Get(hit, value));
    EXPECT_EQ(value, "abcDEFGH");
    EXPECT_TRUE(kv->Get(missing, value).IsError());
    DS_ASSERT_OK(kv->Get(otherHit, value));
    EXPECT_EQ(value, "12345678");
    DS_ASSERT_OK(client->Delete({ hit, otherHit }, failed));
}

namespace {
void MeasureHixlGetMetadata(client::WorkerRpcClient &bound, client::WorkerRpcClient &owner, GetReqPb &req)
{
    constexpr size_t warmup = 8, samples = 100;
    std::array<std::vector<double>, 2> latency;
    for (size_t i = 0; i < warmup + samples; ++i) {
        for (size_t j = 0; j < latency.size(); ++j) {
            const auto direct = (i + j) % latency.size();
            req.set_routed_hixl_read(direct != 0);
            auto &ingress = direct ? owner : bound;
            ApiDeadlineGuard deadline(req.request_timeout());
            GetRspPb reply;
            std::vector<RpcMessage> payload;
            Timer timer;
            auto rc = ingress.InvokeClientGet(req, reply, payload);
            const auto elapsedUs = timer.ElapsedMicroSecond();
            DS_ASSERT_OK(rc);
            if (i >= warmup) {
                latency[direct].push_back(elapsedUs);
            }
            ASSERT_EQ(reply.objects_size(), req.object_keys_size());
            ASSERT_EQ(reply.hixl_sources_size(), 1);
            ASSERT_EQ(reply.hixl_sources(0).worker_address(), owner.WorkerAddress().ToString());
            ASSERT_TRUE(payload.empty() && reply.payload_info().empty());
            std::vector<ShmKey> refs;
            for (const auto &object : reply.objects()) {
                ASSERT_TRUE(object.has_hixl_region() && !object.shm_id().empty());
                refs.push_back(ShmKey::Intern(object.shm_id()));
            }
            DS_ASSERT_OK(owner.InvokeDecreaseReferences({ req.client_id(), req.token(), req.tenant_id() }, refs));
        }
    }
    for (size_t i = 0; i < latency.size(); ++i) {
        auto &times = latency[i];
        std::sort(times.begin(), times.end());
        auto percentile = [&](size_t p) { return times.at((times.size() * p + 99) / 100 - 1); };
        std::cout << "HIXL metadata " << (i ? "direct_owner" : "via_bound") << " keys=" << req.object_keys_size()
                  << " samples=" << samples << " p50_us=" << percentile(50) << " p95_us=" << percentile(95) << '\n';
    }
}
}  // namespace

TEST_F(BoundShmCopyTest, DISABLED_CompareHixlGetMetadataIngress)
{
    HostPort a, b;
    DS_ASSERT_OK(cluster_->GetWorkerAddr(0, a));
    DS_ASSERT_OK(cluster_->GetWorkerAddr(1, b));
    ConnectOptions options;
    InitConnectOpt(0, options);
    auto signature = std::make_shared<Signature>(options.accessKey, options.secretKey);
    object_cache::ClientWorkerRemoteApi reader(a, HeartbeatType::RPC_HEARTBEAT, options.token, signature,
                                               options.tenantId);
    DS_ASSERT_OK(reader.Init(30'000, 30'000));
    Raii disconnect([&] { (void)reader.Disconnect(true); });
    client::WorkerRpcClient bound(a, signature), owner(b, signature);
    DS_ASSERT_OK(bound.Init());
    DS_ASSERT_OK(owner.Init());
    std::shared_ptr<KVClient> writer;
    InitTestKVClientForRemoteH2D(1, writer);
    constexpr size_t batchSize = 32;
    std::vector<std::string> keys;
    DS_ASSERT_OK(FindKeysRoutedToWorker(1, "meta_bench", batchSize, keys));
    GetReqPb req;
    for (const auto &key : keys) {
        DS_ASSERT_OK(writer->Set(key, "abcdefgh"));
        req.add_object_keys(key);
    }
    req.set_client_id(reader.clientId_);
    req.set_tenant_id(options.tenantId);
    req.set_return_object_index(true);
    req.set_no_query_l2cache(true);
    req.set_request_timeout(5000);
    int32_t physical = 0;
    if (ShouldUseAclMock()) {
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1, "HixlRuntime.DescribeSource", "return(192.0.2.2:30002)"));
    } else {
        InitAcl(deviceId_);
        DS_ASSERT_OK(transfer::ClientPhysicalDevice(deviceId_, physical));
    }
    req.set_physical_device_id(physical);
    MeasureHixlGetMetadata(bound, owner, req);
}

TEST_F(BoundShmCopyTest, DISABLED_RegistrationAdvertisesWorkerBufferPool)
{
    ConnectOptions options;
    InitConnectOpt(0, options);
    auto signature = std::make_shared<Signature>(options.accessKey, options.secretKey);
    object_cache::ClientWorkerRemoteApi api(HostPort(options.host, options.port), HeartbeatType::RPC_HEARTBEAT,
                                            options.token, signature, options.tenantId);
    DS_ASSERT_OK(api.Init(30'000, 30'000));
    Raii disconnect([&] { (void)api.Disconnect(true); });
    ASSERT_TRUE(api.InitialAscendConfig());
    EXPECT_EQ(api.InitialAscendConfig()->type, transfer::AscendTransferType::HCCS_BUFFER_POOL);
    EXPECT_EQ(api.InitialAscendConfig()->bufferPool, "4:8");
    EXPECT_FALSE(api.InitialAscendConfig()->aicpuUnfold.has_value());
    EXPECT_EQ(api.InitialAscendConfig()->csEnable, false);
}

TEST_F(DevObjectHeteroRH2DTest, DISABLED_RemoteH2DPreRegisterDeviceMemory)
{
    if (!IsExplicitHixlType()) {
        GTEST_SKIP() << "Select an Ascend HiXL transfer type before pre-registration.";
    }
    InitAcl(deviceId_);

    constexpr size_t numOfObjs = 4;
    constexpr size_t blksPerObj = 8;
    constexpr size_t blkSz = 73 * 1024;
    constexpr int loopsNum = 2;
    const size_t preRegisterSize = numOfObjs * blksPerObj * blkSz;

    std::shared_ptr<HeteroClient> setClient;
    std::shared_ptr<HeteroClient> getClient;
    InitTestHeteroClientForRemoteH2D(0, setClient);
    InitTestHeteroClientForRemoteH2D(1, getClient);

    void *getBasePtr = nullptr;
    DS_ASSERT_OK(AclDeviceManager::Instance()->MallocDeviceMemory(preRegisterSize, getBasePtr));
    ASSERT_NE(getBasePtr, nullptr);
    // Pre-registered memory is kept by the RemoteH2D client until process shutdown.
    DS_ASSERT_OK(
        getClient->PreRegisterDeviceMemory(std::vector<void *>{ getBasePtr },
                                                     std::vector<uint64_t>{ preRegisterSize }));

    std::vector<DeviceBlobList> getBlobList;
    getBlobList.reserve(numOfObjs);
    auto *getBase = static_cast<uint8_t *>(getBasePtr);
    for (size_t i = 0; i < numOfObjs; i++) {
        DeviceBlobList blobList;
        blobList.deviceIdx = deviceId_;
        for (size_t j = 0; j < blksPerObj; j++) {
            auto offset = (i * blksPerObj + j) * blkSz;
            blobList.blobs.emplace_back(Blob{ getBase + offset, blkSz });
        }
        getBlobList.emplace_back(std::move(blobList));
    }

    std::vector<std::string> objectKeys;
    for (size_t i = 0; i < numOfObjs; i++) {
        objectKeys.emplace_back(GetStringUuid());
    }

    for (int loop = 0; loop < loopsNum; loop++) {
        std::vector<DeviceBlobList> setBlobList;
        std::vector<std::vector<std::string>> verifyList;
        PrePareRandomData(numOfObjs, blksPerObj, blkSz, deviceId_, setBlobList, verifyList);
        DS_ASSERT_OK(setClient->MSetD2H(objectKeys, setBlobList));

        std::vector<std::string> failedList;
        DS_ASSERT_OK(getClient->MGetH2D(objectKeys, getBlobList, failedList, DEFAULT_GET_TIMEOUT));
        ASSERT_TRUE(failedList.empty());
        for (size_t i = 0; i < numOfObjs; i++) {
            for (size_t j = 0; j < blksPerObj; j++) {
                LOG(INFO) << "Check loop " << loop << ", object " << i << ", blob " << j;
                CheckDevPtrContent(getBlobList[i].blobs[j].pointer, getBlobList[i].blobs[j].size, verifyList[i][j]);
            }
        }

        failedList.clear();
        DS_ASSERT_OK(setClient->Delete(objectKeys, failedList));
        ASSERT_TRUE(failedList.empty());
    }
}

TEST_F(DevObjectHeteroRH2DTest, DISABLED_RemoteH2DTestFFTSContextLimit)
{
    // Test that it splits ScatterBatch to avoid FFTS context limit issue.
    InitAcl(deviceId_);

    std::vector<size_t> numObjChoices = { 64 };
    std::vector<size_t> blkSzChoices = { 16 * 1024 };

    std::shared_ptr<HeteroClient> client1;
    std::shared_ptr<HeteroClient> client2;
    InitTestHeteroClientForRemoteH2D(0, client1);
    InitTestHeteroClientForRemoteH2D(1, client2);

    RunMGetH2DTest(client1, client2, numObjChoices, blkSzChoices, deviceId_, 1000, 1);
}

TEST_F(DevObjectHeteroRH2DTest, DISABLED_RemoteH2DTestShmDisabled)
{
    // Test that Remote H2D works for get client and its corresponding worker not on the same node.
    // That is, shm is disabled when client and worker are not on the same node.
    InitAcl(deviceId_);
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1, "worker.AddEntryToGetResponse.shmDisabled", "call()"));

    std::vector<size_t> numObjChoices = { 1, 5, 20u, 50u };
    std::vector<size_t> blkSzChoices = { 73 * 1024, 73 * 1024, 73 * 1024, 73 * 1024 };

    std::shared_ptr<HeteroClient> client1;
    std::shared_ptr<HeteroClient> client2;
    InitTestHeteroClientForRemoteH2D(0, client1);
    InitTestHeteroClientForRemoteH2D(1, client2);

    RunMGetH2DTest(client1, client2, numObjChoices, blkSzChoices, deviceId_);
}

TEST_F(DevObjectHeteroRH2DTest, DISABLED_RemoteH2DTestCompatibility1)
{
    // Test compatibility when non-RH2D requests are sent when RH2D is enabled on workers.
    InitAcl(deviceId_);

    std::shared_ptr<KVClient> client1;
    std::shared_ptr<KVClient> client2;
    InitTestKVClientForRemoteH2D(0, client1);
    InitTestKVClientForRemoteH2D(1, client2);

    std::string setKey = "testKey";
    std::string setValue = "testValue";
    DS_ASSERT_OK(client1->Set(setKey, setValue));

    std::string getValue;
    DS_ASSERT_OK(client2->Get(setKey, getValue));
    ASSERT_EQ(getValue, setValue);

    DS_ASSERT_OK(client2->Del(setKey));
    DS_ASSERT_NOT_OK(client1->Get(setKey, getValue));
}

TEST_F(DevObjectHeteroRH2DTest, DISABLED_RemoteH2DTestCompatibility2)
{
    // Test compatibility when workers are RH2D enabled, while the client does not.
    InitAcl(deviceId_);

    std::vector<size_t> numObjChoices = { 1, 5, 20u, 50u };
    std::vector<size_t> blkSzChoices = { 73 * 1024, 73 * 1024, 73 * 1024, 73 * 1024 };

    std::shared_ptr<HeteroClient> client1;
    std::shared_ptr<HeteroClient> client2;
    InitTestHeteroClient(0, client1);
    InitTestHeteroClient(1, client2);

    RunMGetH2DTest(client1, client2, numObjChoices, blkSzChoices, deviceId_);
}

TEST_F(DevObjectHeteroRH2DTest, DISABLED_RemoteH2DTestMultiProcess1)
{
    // Test that multiple client processes get the same keys is supported.
    RunMGetMultiProcessH2DTest(0, 1);
}

TEST_F(DevObjectHeteroRH2DMultiDevTest, DISABLED_RemoteH2DTestMultiProcess2)
{
    // Test that multiple client processes get the same keys is supported
    // when worker nodes sets up multiple RH2D devices.
    RunMGetMultiProcessH2DTest(0, 1);
}

TEST_F(DevObjectHeteroRH2DMultiDevTest, DISABLED_RemoteH2DTestMultiProcess3)
{
    // Test that MGetH2D works with 600 keys per mget call
    // when worker nodes sets up multiple RH2D devices.
    RunMGetMultiProcessH2DTest(0, 1, 600, 1);
}

TEST_F(DevObjectHeteroRH2DMismatchTest, DISABLED_WorkerWithoutDevicesRejectsBothDirections)
{
    InitAcl(deviceId_);
    AssertBoundWorkerRejectsDeviceIo(1);
}

TEST_F(DevObjectHeteroRH2DDistributedTest, DISABLED_RemoteH2DTest2)
{
    // Test that Remote H2D works when some of the data is local, some of the data is remote.
    // Note that the local data is fetched at Query Meta.
    InitAcl(deviceId_);

    std::vector<size_t> numObjChoices = { 1, 5, 20u, 50u };
    std::vector<size_t> blkSzChoices = { 73 * 1024, 73 * 1024, 73 * 1024, 73 * 1024 };

    std::shared_ptr<HeteroClient> client1;
    std::shared_ptr<HeteroClient> client2;
    InitTestHeteroClientForRemoteH2D(0, client1);
    InitTestHeteroClientForRemoteH2D(1, client2);

    const size_t blksPerObj = 6;
    RunMGetH2DTest(client1, client2, numObjChoices, blkSzChoices, deviceId_, blksPerObj);
}

TEST_F(DevObjectHeteroRH2DDistributedTest, DISABLED_MSetD2HNxReturnsOnlyLocallyPublishedKeys)
{
    InitAcl(deviceId_);

    std::shared_ptr<HeteroClient> d2hClient;
    std::shared_ptr<KVClient> existingKVClient;
    InitTestHeteroClientForRemoteH2D(0, d2hClient);
    InitTestKVClientForRemoteH2D(1, existingKVClient);

    const std::string existingKey = GetStringUuid();
    const std::string newKey = GetStringUuid();
    const std::vector<std::string> keys{ existingKey, newKey };
    std::vector<DeviceBlobList> unusedGetBlobList;
    std::vector<DeviceBlobList> setBlobList;
    PrePareDevData(keys.size(), 1, 1024, unusedGetBlobList, setBlobList, deviceId_);

    SetParam nxParam;
    nxParam.writeMode = WriteMode::NONE_L2_CACHE_EVICT;
    nxParam.existence = ExistenceOpt::NX;

    const std::string injectPoint = "worker.before_CreateMultiMetaToMaster";
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, injectPoint, "1*sleep(1000)"));

    Status d2hStatus;
    std::vector<std::string> localPublishedKeys;
    std::thread d2hThread([&]() {
        d2hStatus = d2hClient->MSetD2H(keys, setBlobList, nxParam, &localPublishedKeys);
    });

    uint64_t executeCount = 0;
    Status pollStatus;
    constexpr int maxWaitTimes = 100;
    for (int i = 0; i < maxWaitTimes; ++i) {
        pollStatus = cluster_->GetInjectActionExecuteCount(WORKER, 0, injectPoint, executeCount);
        if (pollStatus.IsError()) {
            break;
        }
        if (executeCount > 0) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    const std::string oldValue = "existing-causal-value";
    Status existingSetStatus;
    if (pollStatus.IsOk() && executeCount > 0) {
        existingSetStatus = existingKVClient->Set(existingKey, oldValue, nxParam);
    }

    d2hThread.join();
    auto clearStatus = cluster_->ClearInjectAction(WORKER, 0, injectPoint);
    DS_ASSERT_OK(pollStatus);
    ASSERT_GT(executeCount, 0U);
    DS_ASSERT_OK(existingSetStatus);
    DS_ASSERT_OK(clearStatus);
    DS_ASSERT_OK(d2hStatus);
    ASSERT_EQ(localPublishedKeys, (std::vector<std::string>{ newKey }));

    std::string actualValue;
    DS_ASSERT_OK(existingKVClient->Get(existingKey, actualValue));
    ASSERT_EQ(actualValue, oldValue);
}

TEST_F(DevObjectHeteroRH2DNoNpuTest, DISABLED_RemoteH2DTestNoNpu)
{
    InitAcl(deviceId_);
    AssertBoundWorkerRejectsDeviceIo(0);
    AssertBoundWorkerRejectsDeviceIo(1);
}

TEST_F(DevObjectHeteroRH2DTest, DISABLED_RemoteH2DTestNoUpdateOnExistingKey)
{
    // Test that MSetD2H does not update data when key already exists.
    // Scenario: First set succeeds, subsequent sets with same key do not update.
    InitAcl(deviceId_);

    const size_t numOfObjs = 2;
    const size_t blksPerObj = 1;
    const size_t blkSz = 1024 * sizeof(float);  // 1024 floats

    std::shared_ptr<HeteroClient> client0;
    std::shared_ptr<HeteroClient> client1;
    InitTestHeteroClientForRemoteH2D(0, client0);
    InitTestHeteroClientForRemoteH2D(1, client1);

    // Generate object keys
    std::vector<std::string> objectKeys;
    for (size_t i = 0; i < numOfObjs; i++) {
        objectKeys.emplace_back(GetStringUuid());
    }

    // ========== Phase 1: Initial MSetD2H with 'a' data ==========
    std::vector<DeviceBlobList> setBlobList1;
    std::vector<std::vector<std::string>> verifyList1;
    for (size_t i = 0; i < numOfObjs; i++) {
        DeviceBlobList blobList;
        blobList.deviceIdx = deviceId_;
        std::vector<std::string> blobInfos;

        for (size_t j = 0; j < blksPerObj; j++) {
            // Fill with 'a' character
            std::string dataStr(blkSz, 'a');
            void *devPtr = nullptr;
            AclDeviceManager::Instance()->MallocDeviceMemory(blkSz, devPtr);
            AclDeviceManager::Instance()->MemCopyH2D(devPtr, blkSz, dataStr.data(), blkSz);
            Blob blob{ devPtr, blkSz };
            blobList.blobs.emplace_back(std::move(blob));
            blobInfos.emplace_back(std::move(dataStr));
        }
        setBlobList1.emplace_back(blobList);
        verifyList1.emplace_back(blobInfos);
    }

    // Set data with client0
    DS_ASSERT_OK(client0->MSetD2H(objectKeys, setBlobList1));
    LOG(INFO) << "First MSetD2H completed with client0";

    // ========== Phase 2: MGetH2D from client1 to verify initial data ==========
    std::vector<DeviceBlobList> getBlobList1;
    for (size_t i = 0; i < numOfObjs; i++) {
        DeviceBlobList blobList;
        blobList.deviceIdx = deviceId_;
        for (size_t j = 0; j < blksPerObj; j++) {
            void *devPtr = nullptr;
            AclDeviceManager::Instance()->MallocDeviceMemory(blkSz, devPtr);
            Blob blob{ devPtr, blkSz };
            blobList.blobs.emplace_back(std::move(blob));
        }
        getBlobList1.emplace_back(blobList);
    }

    std::vector<std::string> failedList;
    DS_ASSERT_OK(client1->MGetH2D(objectKeys, getBlobList1, failedList, DEFAULT_GET_TIMEOUT));
    ASSERT_TRUE(failedList.empty());
    LOG(INFO) << "First MGetH2D completed with client1";

    // Verify data is 'a'
    for (size_t i = 0; i < numOfObjs; i++) {
        for (size_t j = 0; j < blksPerObj; j++) {
            CheckDevPtrContent(getBlobList1[i].blobs[j].pointer, getBlobList1[i].blobs[j].size, verifyList1[i][j]);
        }
    }
    LOG(INFO) << "Verified initial data contains 'a'";

    // ========== Phase 3: Try to update with 'b' data using client1 ==========
    std::vector<DeviceBlobList> setBlobList2;
    std::vector<std::vector<std::string>> verifyList2;
    for (size_t i = 0; i < numOfObjs; i++) {
        DeviceBlobList blobList;
        blobList.deviceIdx = deviceId_;
        std::vector<std::string> blobInfos;

        for (size_t j = 0; j < blksPerObj; j++) {
            // Fill with 'b' character
            std::string dataStr(blkSz, 'b');
            void *devPtr = nullptr;
            AclDeviceManager::Instance()->MallocDeviceMemory(blkSz, devPtr);
            AclDeviceManager::Instance()->MemCopyH2D(devPtr, blkSz, dataStr.data(), blkSz);
            Blob blob{ devPtr, blkSz };
            blobList.blobs.emplace_back(std::move(blob));
            blobInfos.emplace_back(std::move(dataStr));
        }
        setBlobList2.emplace_back(blobList);
        verifyList2.emplace_back(blobInfos);
    }

    // Try to set data again with client1 (should not update)
    DS_ASSERT_OK(client1->MSetD2H(objectKeys, setBlobList2));
    LOG(INFO) << "Second MSetD2H completed with client1 (should not update)";

    // ========== Phase 4: MGetH2D again to verify data is still 'a' ==========
    std::vector<DeviceBlobList> getBlobList2;
    for (size_t i = 0; i < numOfObjs; i++) {
        DeviceBlobList blobList;
        blobList.deviceIdx = deviceId_;
        for (size_t j = 0; j < blksPerObj; j++) {
            void *devPtr = nullptr;
            AclDeviceManager::Instance()->MallocDeviceMemory(blkSz, devPtr);
            Blob blob{ devPtr, blkSz };
            blobList.blobs.emplace_back(std::move(blob));
        }
        getBlobList2.emplace_back(blobList);
    }

    failedList.clear();
    DS_ASSERT_OK(client1->MGetH2D(objectKeys, getBlobList2, failedList, DEFAULT_GET_TIMEOUT));
    ASSERT_TRUE(failedList.empty());
    LOG(INFO) << "Second MGetH2D completed with client1";

    // Verify data is still 'a', not 'b'
    for (size_t i = 0; i < numOfObjs; i++) {
        for (size_t j = 0; j < blksPerObj; j++) {
            CheckDevPtrContent(getBlobList2[i].blobs[j].pointer, getBlobList2[i].blobs[j].size, verifyList1[i][j]);
        }
    }
    LOG(INFO) << "Verified data is still 'a' after second MSetD2H (no update occurred)";

    // Cleanup
    DS_ASSERT_OK(client0->Delete(objectKeys, failedList));
    ASSERT_TRUE(failedList.empty());
}

TEST_F(DevObjectHeteroRH2DTest, DISABLED_RemoteH2DTestMultiThread1)
{
    // Test that Remote H2D supports multiple threads.
    InitAcl(deviceId_);

    const int objPerThread = 40;
    const int threadNum = 4;
    const size_t blkSz = 28800;
    const size_t blksPerObj = 1;
    std::vector<std::thread> threads;
    std::vector<std::vector<std::string>> inObjectIds(threadNum);
    std::vector<std::vector<std::string>> verifyList;
    std::vector<std::string> inObjectIdsConcat;
    for (uint32_t i = 0; i < threadNum * objPerThread; i++) {
        verifyList.emplace_back();
        for (uint32_t j = 0; j < blksPerObj; j++) {
            verifyList[i].emplace_back(RandomData().GetRandomString(blkSz));
        }
    }
    std::shared_ptr<HeteroClient> setClient;
    InitTestHeteroClientForRemoteH2D(0, setClient);

    for (int i = 0; i < threadNum; i++) {
        for (int j = 0ul; j < objPerThread; j++) {
            inObjectIds[i].emplace_back(GetStringUuid());
        }
        inObjectIdsConcat.insert(inObjectIdsConcat.end(), inObjectIds[i].begin(), inObjectIds[i].end());
        threads.emplace_back([&, threadId = i]() {
            DS_ASSERT_OK(AclDeviceManager::Instance()->aclrtSetDevice(deviceId_));
            std::vector<DeviceBlobList> setBlobList;
            for (auto i = threadId * objPerThread; i < threadId * objPerThread + objPerThread; i++) {
                DeviceBlobList blobList;
                blobList.deviceIdx = deviceId_;
                for (uint32_t j = 0; j < blksPerObj; j++) {
                    void *devPtr = nullptr;
                    AclDeviceManager::Instance()->MallocDeviceMemory(blkSz, devPtr);
                    AclDeviceManager::Instance()->MemCopyH2D(devPtr, blkSz, verifyList[i][j].data(), blkSz);
                    blobList.blobs.emplace_back(Blob{ devPtr, blkSz });
                }
                setBlobList.emplace_back(blobList);
            }
            DS_ASSERT_OK(setClient->MSetD2H(inObjectIds[threadId], setBlobList));
        });
    }

    for (auto &thread : threads) {
        thread.join();
    }
    threads.clear();

    std::shared_ptr<HeteroClient> getClient;
    InitTestHeteroClientForRemoteH2D(1, getClient);
    for (int i = 0; i < threadNum; i++) {
        threads.emplace_back([&, threadId = i]() {
            DS_ASSERT_OK(AclDeviceManager::Instance()->aclrtSetDevice(deviceId_));
            std::vector<DeviceBlobList> setBlobListUseless;
            std::vector<DeviceBlobList> getBlobList;
            PrePareDevData(inObjectIdsConcat.size(), blksPerObj, blkSz, setBlobListUseless, getBlobList, deviceId_);

            std::vector<std::string> failedList;
            DS_ASSERT_OK(getClient->MGetH2D(inObjectIdsConcat, getBlobList, failedList, DEFAULT_GET_TIMEOUT));
            ASSERT_TRUE(failedList.empty());
            for (size_t j = 0; j < inObjectIdsConcat.size(); j++) {
                for (size_t k = 0; k < blksPerObj; k++) {
                    LOG(INFO) << "Thread " << threadId << ": Check object " << j << ", blob " << k;
                    CheckDevPtrContent(getBlobList[j].blobs[k].pointer, getBlobList[j].blobs[k].size, verifyList[j][k]);
                }
            }
            LOG(INFO) << "MGet done for thread " << threadId;
        });
    }
    for (auto &thread : threads) {
        thread.join();
    }
}

TEST_F(DevObjectHeteroRH2DTest, DISABLED_RemoteH2DTestReliability1)
{
    // Test that P2PComm data is cleared by creating over 100 connections
    std::vector<size_t> clientBatches = { 33, 33, 34 };
    std::vector<size_t> numObjChoices = { 5 };
    std::vector<size_t> blkSzChoices = { 5 * 1024 };
    std::vector<int> pids;

    for (size_t j = 0; j < clientBatches.size(); j++) {
        for (size_t i = 0; i < clientBatches[j]; i++) {
            pids.emplace_back(ForkForTest([&, idx = static_cast<int32_t>(i % DEVICE_NUM)]() {
                const int32_t devId = GetDeviceIdWithOffset(deviceId_, idx);
                InitAcl(devId);

                std::shared_ptr<HeteroClient> client1;
                std::shared_ptr<HeteroClient> client2;
                InitTestHeteroClientForRemoteH2D(0, client1);
                InitTestHeteroClientForRemoteH2D(1, client2);

                RunMGetH2DTest(client1, client2, numObjChoices, blkSzChoices, devId);
            }));
        }
        for (auto pid : pids) {
            DS_ASSERT_TRUE(WaitForChildFork(pid), 0);
        }
        pids.clear();
    }

    // Create connection 101
    InitAcl(deviceId_);

    std::shared_ptr<HeteroClient> client1;
    std::shared_ptr<HeteroClient> client2;
    InitTestHeteroClientForRemoteH2D(0, client1);
    InitTestHeteroClientForRemoteH2D(1, client2);

    RunMGetH2DTest(client1, client2, numObjChoices, blkSzChoices, deviceId_);
}

TEST_F(DevObjectHeteroRH2DTest, DISABLED_TestSkipCopyMeta)
{
    InitAcl(deviceId_);

    constexpr uint32_t ownerWorkerIndex = 0;
    constexpr uint32_t getWorkerIndex = 1;
    constexpr size_t numOfObjs = 1;
    constexpr size_t blksPerObj = 31;
    constexpr size_t blkSz = 73 * 1024;
    constexpr int retryTimes = 50;
    constexpr int waitMs = 100;
    const std::string copyMetaInject = "CreateCopyMeta.skip";
    const std::vector<std::string> objectKeys = { GetStringUuid() };

    std::shared_ptr<HeteroClient> ownerClient;
    std::shared_ptr<HeteroClient> getClient;
    InitTestHeteroClientForRemoteH2D(ownerWorkerIndex, ownerClient);
    InitTestHeteroClientForRemoteH2D(getWorkerIndex, getClient);

    std::vector<DeviceBlobList> setBlobList;
    std::vector<std::vector<std::string>> verifyList;
    PrePareRandomData(numOfObjs, blksPerObj, blkSz, deviceId_, setBlobList, verifyList);
    DS_ASSERT_OK(ownerClient->MSetD2H(objectKeys, setBlobList));

    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, getWorkerIndex, copyMetaInject, "call()"));
    uint64_t executeCount = 0;
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, getWorkerIndex, copyMetaInject, executeCount));
    ASSERT_EQ(executeCount, 0ul);

    std::vector<DeviceBlobList> getBlobListUseless;
    std::vector<DeviceBlobList> getBlobList;
    PrePareDevData(numOfObjs, blksPerObj, blkSz, getBlobListUseless, getBlobList, deviceId_);
    std::vector<std::string> failedList;
    DS_ASSERT_OK(getClient->MGetH2D(objectKeys, getBlobList, failedList, DEFAULT_GET_TIMEOUT));
    ASSERT_TRUE(failedList.empty());
    for (size_t i = 0; i < blksPerObj; i++) {
        CheckDevPtrContent(getBlobList[0].blobs[i].pointer, getBlobList[0].blobs[i].size, verifyList[0][i]);
    }

    for (int i = 0; i < retryTimes; i++) {
        DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, getWorkerIndex, copyMetaInject, executeCount));
        if (executeCount > 0) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(waitMs));
    }
    ASSERT_EQ(executeCount, 0ul);

    failedList.clear();
    DS_ASSERT_OK(ownerClient->Delete(objectKeys, failedList));
    ASSERT_TRUE(failedList.empty());
}

TEST_F(DevObjectHeteroRH2DTwoSetWorkersTest, DISABLED_RemoteH2DTestMultiSetWorkers1)
{
    // Test that MGetH2D works when getting from 2 seperate workers
    const int numSetWorkers = 2;
    const std::vector<size_t> numObjChoices = { 5, 20u, 50u };
    const std::vector<size_t> blkSzChoices = { 73 * 1024, 73 * 1024, 73 * 1024 };
    const size_t blksPerObj = 31;

    RunDistributedMGetH2DTest(numSetWorkers, numObjChoices, blkSzChoices, blksPerObj);
}

TEST_F(DevObjectHeteroRH2DSixSetWorkersTest, DISABLED_RemoteH2DTestMultiSetWorkers2)
{
    // Test that MGetH2D works when getting from 6 seperate workers
    const int numSetWorkers = 6;
    const std::vector<size_t> numObjChoices = { 15, 50, 100 };
    const std::vector<size_t> blkSzChoices = { 73 * 1024, 73 * 1024, 73 * 1024 };
    const size_t blksPerObj = 31;

    RunDistributedMGetH2DTest(numSetWorkers, numObjChoices, blkSzChoices, blksPerObj);
}

TEST_F(DevObjectHeteroRH2DTest, DISABLED_RemoteH2DTestClientInitDelay)
{
    // Test Remote H2D when there is a delay in client's initiation.
    InitAcl(deviceId_);
    inject::Set("RemoteH2DManager.P2PCommInitRootInfo.delay", "1*sleep(45000)");

    std::shared_ptr<HeteroClient> client1;
    std::shared_ptr<HeteroClient> client2;
    InitTestHeteroClientForRemoteH2D(0, client1);
    InitTestHeteroClientForRemoteH2D(1, client2);

    const size_t blkSz = 73 * 1024;
    const size_t numOfObjs = 1;
    const size_t blksPerObj = 31;

    std::vector<DeviceBlobList> setBlobListUseless;
    std::vector<DeviceBlobList> getBlobList;
    PrePareDevData(numOfObjs, blksPerObj, blkSz, setBlobListUseless, getBlobList, deviceId_);
    std::vector<std::string> inObjectIds;

    for (auto i = 0ul; i < numOfObjs; i++) {
        inObjectIds.emplace_back(GetStringUuid());
    }

    std::vector<DeviceBlobList> setBlobList;
    std::vector<std::vector<std::string>> verifyList;
    std::vector<std::string> failedList;
    PrePareRandomData(numOfObjs, blksPerObj, blkSz, deviceId_, setBlobList, verifyList);
    DS_ASSERT_OK(client1->MSetD2H(inObjectIds, setBlobList));
    DS_ASSERT_NOT_OK(client2->MGetH2D(inObjectIds, getBlobList, failedList, DEFAULT_GET_TIMEOUT));
}

TEST_F(DevObjectHeteroRH2DTest, DISABLED_RemoteH2DTestWorkerInitDelay)
{
    // Test Remote H2D when there is a delay in worker's initiation.
    InitAcl(deviceId_);
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, "RemoteH2DManager.P2PCommInitRootInfo.delay", "1*sleep(45000)"));
    std::shared_ptr<HeteroClient> client1;
    std::shared_ptr<HeteroClient> client2;
    InitTestHeteroClientForRemoteH2D(0, client1);
    InitTestHeteroClientForRemoteH2D(1, client2);

    const size_t blkSz = 73 * 1024;
    const size_t numOfObjs = 1;
    const size_t blksPerObj = 31;

    std::vector<DeviceBlobList> setBlobListUseless;
    std::vector<DeviceBlobList> getBlobList;
    PrePareDevData(numOfObjs, blksPerObj, blkSz, setBlobListUseless, getBlobList, deviceId_);
    std::vector<std::string> inObjectIds;

    for (auto i = 0ul; i < numOfObjs; i++) {
        inObjectIds.emplace_back(GetStringUuid());
    }

    std::vector<DeviceBlobList> setBlobList;
    std::vector<std::vector<std::string>> verifyList;
    std::vector<std::string> failedList;
    PrePareRandomData(numOfObjs, blksPerObj, blkSz, deviceId_, setBlobList, verifyList);
    DS_ASSERT_OK(client1->MSetD2H(inObjectIds, setBlobList));
    DS_ASSERT_OK(client2->MGetH2D(inObjectIds, getBlobList, failedList, DEFAULT_GET_TIMEOUT));
}

}  // namespace st
}  // namespace datasystem
