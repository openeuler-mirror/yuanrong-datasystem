/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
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
 * Description: hetero client scale tests.
 */
#include <string>

#include <google/protobuf/util/json_util.h>
#include <gtest/gtest.h>

#include "client/object_cache/oc_client_common.h"
#include "cluster/base_cluster.h"
#include "cluster/topology_token_helper.h"
#include "common.h"
#include "datasystem/common/rpc/rpc_constants.h"
#include "datasystem/common/device/ascend/acl_device_manager.h"
#include "datasystem/common/device/device_helper.h"
#include "datasystem/common/util/format.h"
#include "datasystem/common/flags/dynamic_flag_config.h"
#include "datasystem/common/util/hash_algorithm.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/file_util.h"
#include "datasystem/common/util/uuid_generator.h"
#include "datasystem/master/object_cache/store/object_meta_store.h"
#include "datasystem/object_client.h"
#include "datasystem/object/object_enum.h"
#include "datasystem/utils/optional.h"
#include "datasystem/utils/status.h"
#include "device/dev_test_helper.h"

namespace datasystem {
namespace st {

const std::string HOST_IP_PREFIX = "127.0.0.1";
class DevOCScaleTest : public DevTestHelper {
public:
    void SetUp() override
    {
        CommonTest::SetUp();
        DS_ASSERT_OK(Init());
        ASSERT_TRUE(cluster_ != nullptr);
        DS_ASSERT_OK(cluster_->StartCoordinatorCluster());
        externalCluster_ = dynamic_cast<ExternalCluster *>(cluster_.get());
    }

    void TearDown() override
    {
        ExternalClusterTest::TearDown();
    }

    Status WaitForMembers(size_t expected, const std::string &removed = {})
    {
        auto check = [&]() {
            ClusterTopologyPb topology;
            RETURN_IF_NOT_OK(cluster_->ReadClusterTopology(topology));
            CHECK_FAIL_RETURN_STATUS(!topology.has_active_batch() && topology.members().size() == expected
                                         && topology.members().count(removed) == 0,
                                     K_NOT_READY, "Waiting for Coordinator topology to converge");
            for (const auto &member : topology.members()) {
                CHECK_FAIL_RETURN_STATUS(member.second.state() == MembershipPb::ACTIVE, K_NOT_READY,
                                         "Waiting for active members");
            }
            return Status::OK();
        };
        return cluster_->WaitForExpectedResult(check, 60, K_OK);
    }

    void GetHashOnWorker(size_t workerNum)
    {
        ClusterTopologyPb ring;
        DS_ASSERT_OK(cluster_->ReadClusterTopology(ring));
        for (size_t i = 0; i < workerNum; ++i) {
            const auto &member = ring.members().at(workerAddress_[i]);
            auto tokens = RebuildTopologyMemberTokens(ring, workerAddress_[i], member);
            ASSERT_FALSE(tokens.empty());
            workerHashValue_.emplace_back(*tokens.begin() - 1);
        }
        ASSERT_EQ(workerHashValue_.size(), workerNum);
    }

protected:
    ExternalCluster *externalCluster_ = nullptr;
    std::vector<uint32_t> workerHashValue_;
    std::vector<std::string> workerAddress_;
};

class DevOCScaleDownTest : public DevOCScaleTest {
public:
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        opts.numCoordinators = 1;
        opts.numWorkers = 3;  // worker num is 3
        opts.numOBS = 1;
        opts.workerGflagParams =
            FormatString(" -v=0 -node_timeout_s=%d -node_dead_timeout_s=%d", nodeTimeout_,
                         nodeDeadTimeout_);
        opts.coordinatorGflagParams = opts.workerGflagParams;
        opts.waitWorkerReady = false;
        for (size_t i = 0; i < opts.numWorkers; i++) {
            opts.workerConfigs.emplace_back(HOST_IP_PREFIX + std::to_string(i), GetFreePort());
            workerAddress_.emplace_back(opts.workerConfigs.back().ToString());
        }
    }

    void SetWorker(int metaMasterIdx)
    {
        DS_ASSERT_OK(externalCluster_->StartWorkerAndWaitReady({ 0, 1, 2 }));
        DS_ASSERT_OK(WaitForMembers(workerAddress_.size()));
        ASSERT_NO_FATAL_FAILURE(GetHashOnWorker(workerAddress_.size()));
        for (size_t i = 0; i < workerAddress_.size(); i++) {
            DS_ASSERT_OK(cluster_->SetInjectAction(
                ClusterNodeType::WORKER, i, "MurmurHash3SpecifyKey",
                FormatString("return(%s,%lu)", P2P_DEFAULT_MASTER, workerHashValue_[metaMasterIdx] - 1)));
        }
    }

protected:
    const int nodeTimeout_ = 3;
    const int nodeDeadTimeout_ = 8;
};

TEST_F(DevOCScaleDownTest, DISABLED_TestWorkerScaleDown2ClearClientMetaDFX)
{
    size_t blkSz = 100, numOfObjs = 1, blksPerObj = 1;
    std::vector<std::string> objectIds, failedIdList;
    std::vector<DeviceBlobList> devGetBlobList, devSetBlobList;
    std::shared_ptr<HeteroClient> producer, firstReader, secondReader;
    for (auto j = 0ul; j < numOfObjs; j++) {
        objectIds.emplace_back(GetStringUuid());
    }
    auto initDev = [this, blksPerObj, numOfObjs, &blkSz, &devGetBlobList, &devSetBlobList](int id) {
        devGetBlobList.clear();
        devSetBlobList.clear();
        InitAcl(id);
        PrePareDevData(numOfObjs, blksPerObj, blkSz, devGetBlobList, devSetBlobList, deviceIdx_);
    };

    ASSERT_NO_FATAL_FAILURE(SetWorker(0));

    auto childProcess1 = ForkForTest([&]() {
        int deviceId = 1;
        ASSERT_NO_FATAL_FAILURE(initDev(deviceId));
        InitTestHeteroClient(0, producer);
        DS_ASSERT_OK(producer->DevMSet(objectIds, devSetBlobList, failedIdList));
        DS_ASSERT_TRUE(failedIdList.empty(), true);
    });
    DS_ASSERT_TRUE(WaitForChildFork(childProcess1), 0);
    ASSERT_FALSE(HasFatalFailure());
    auto childProcess2 = ForkForTest([&]() {
        int deviceId = 2;
        ASSERT_NO_FATAL_FAILURE(initDev(deviceId));
        InitTestHeteroClient(1, firstReader);
        DS_ASSERT_OK(firstReader->DevMGet(objectIds, devGetBlobList, failedIdList, RPC_TIMEOUT));
        ASSERT_EQ(failedIdList.size(), 0);
        std::string value(devSetBlobList[0].blobs[0].size, 'b');
        for (size_t j = 0; j < numOfObjs; j++) {
            for (size_t k = 0; k < blksPerObj; k++) {
                CheckDevPtrContent(devGetBlobList[j].blobs[k].pointer, devGetBlobList[j].blobs[k].size, value);
            }
        }
        DS_ASSERT_OK(cluster_->KillWorker(1));
    });
    DS_ASSERT_TRUE(WaitForChildFork(childProcess2), 0);
    ASSERT_FALSE(HasFatalFailure());
    DS_ASSERT_OK(WaitForMembers(2, workerAddress_[1]));

    auto childProcess3 = ForkForTest([&]() {
        int deviceId = 3;
        ASSERT_NO_FATAL_FAILURE(initDev(deviceId));
        InitTestHeteroClient(2, secondReader);
        DS_ASSERT_OK(secondReader->DevMGet(objectIds, devGetBlobList, failedIdList, 10 * 1000));
        ASSERT_EQ(failedIdList.size(), 0);
        std::string value(devSetBlobList[0].blobs[0].size, 'b');
        for (size_t j = 0; j < numOfObjs; j++) {
            for (size_t k = 0; k < blksPerObj; k++) {
                CheckDevPtrContent(devGetBlobList[j].blobs[k].pointer, devGetBlobList[j].blobs[k].size, value);
            }
        }
    });
    DS_ASSERT_TRUE(WaitForChildFork(childProcess3), 0);
}
}  // namespace st
}  // namespace datasystem
