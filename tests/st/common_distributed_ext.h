/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2024. All rights reserved.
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
 * Description: Datasystem unit test base class, each testcases files need include this head file.
 */
#ifndef DATASYSTEM_TEST_ST_COMMON_DISTRIBUTED_EXT_H
#define DATASYSTEM_TEST_ST_COMMON_DISTRIBUTED_EXT_H

#include <map>
#include <memory>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include "cluster/topology_token_helper.h"
#include "common.h"
#include "datasystem/common/kvstore/coordination_keys.h"
#include "datasystem/common/log/log.h"
#include "datasystem/common/util/format.h"
#include "datasystem/common/util/hash_algorithm.h"
#include "datasystem/common/util/strings_util.h"
#include "datasystem/common/util/uuid_generator.h"
#include "datasystem/protos/cluster_topology.pb.h"


namespace datasystem {
namespace st {
const int WORKER_RECEIVE_DELAY = 1;
const int RETRY_TIMEOUT_MS = 30000;

template <typename Container>
typename Container::iterator LoopNext(Container &container, typename Container::iterator iter)
{
    ++iter;
    return iter == container.end() ? container.begin() : iter;
}

struct WorkerEntry {
    std::string uuid;
    HostPort addr;
    int index;
    int nextIndex;
    std::string nextUuid;
};

class CommonDistributedExt {
public:
    void GetClusterTopologyPb(ClusterTopologyPb &ring)
    {
        DS_ASSERT_OK(GetCluster()->ReadClusterTopology(ring));
    }

    void ObtainTokens()
    {
        ClusterTopologyPb ring;
        GetClusterTopologyPb(ring);
        hashTokens_.clear();
        for (const auto &kv : ring.members()) {
            if (kv.second.state() != MembershipPb::ACTIVE && kv.second.state() != MembershipPb::LEAVING) {
                continue;
            }
            const auto &workerId = kv.first;
            for (auto token : RebuildTopologyMemberTokens(ring, workerId, kv.second)) {
                hashTokens_.insert({ token, workerId });
            }
        }
    }

    void WaitAllMembersJoinClusterTopology(int num, uint64_t timeoutSec = 60)
    {
        int S2Ms = 1000;
        WaitClusterTopologyChange(
            [&](const ClusterTopologyPb &hashRing) {
                if (hashRing.members_size() != num) {
                    return false;
                }
                for (auto &worker : hashRing.members()) {
                    if (worker.second.state() != MembershipPb::ACTIVE) {
                        return false;
                    }
                }
                return true;
            },
            timeoutSec * S2Ms);
        sleep(WORKER_RECEIVE_DELAY);
    }

    template <typename F>
    void WaitClusterTopologyChange(F &&f, uint64_t timeoutMs = shutdownTimeoutMs)
    {
        auto timeOut = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
        bool flag = false;
        ClusterTopologyPb ring;
        while (std::chrono::steady_clock::now() < timeOut) {
            DS_ASSERT_OK(GetCluster()->ReadClusterTopology(ring));
            if (f(ring)) {
                flag = true;
                break;
            }
            const int interval = 100;  // 100ms;
            std::this_thread::sleep_for(std::chrono::milliseconds(interval));
        }
        LOG(INFO) << "Check " << (flag ? "success" : "failed") << ", Ring info:" << ring.ShortDebugString();
        ASSERT_TRUE(flag);
    }

    void VoluntaryScaleDownInject(int workerIdx)
    {
        kill(GetCluster()->GetWorkerPid(workerIdx), SIGTERM);
    }

    void GetMemberIdMap(std::map<std::string, std::string> &workerUuids)
    {

        ClusterTopologyPb ring;
        DS_ASSERT_OK(GetCluster()->ReadClusterTopology(ring));
        workerUuids.clear();
        for (auto &kv : ring.members()) {
            workerUuids.emplace(BytesUuidToString(kv.second.id()), kv.first);
        }
    }

    void InitWorkersInfoMap(const std::vector<int> &indexes)
    {
        auto cluster = GetCluster();
        std::map<std::string, std::string> workerUuids;
        std::map<std::string, std::pair<HostPort, int>> workerUuidWithIndex;
        GetMemberIdMap(workerUuids);
        for (auto index : indexes) {
            workersInfo_.erase(index);
            HostPort addr;
            DS_ASSERT_OK(cluster->GetWorkerAddr(index, addr));
            for (auto &kv : workerUuids) {
                if (addr.ToString() != kv.second) {
                    continue;
                }

                workerUuidWithIndex.emplace(kv.first, std::make_pair(addr, index));
            }
        }

        for (auto &kv : workerUuidWithIndex) {
            auto index = kv.second.second;
            auto workerUuid = kv.first;
            auto iter = workerUuidWithIndex.find(workerUuid);
            if (iter != workerUuidWithIndex.end()) {
                iter = LoopNext(workerUuidWithIndex, iter);
                workersInfo_.emplace(index, WorkerEntry{ .uuid = workerUuid,
                                                         .addr = kv.second.first,
                                                         .index = index,
                                                         .nextIndex = iter->second.second,
                                                         .nextUuid = iter->first });
            }
        }
    }

    void GetMetaLocationById(const std::string &id, const std::vector<int> &indexes, WorkerEntry &entry)
    {
        auto hash = MurmurHash3_32(id);
        if (hashTokens_.empty()) {
            ObtainTokens();
        }
        if (workersInfo_.empty()) {
            InitWorkersInfoMap(indexes);
        }
        ASSERT_TRUE(!hashTokens_.empty()) << "hashToken_ not init.";
        auto iter = hashTokens_.upper_bound(hash);
        auto addr = iter == hashTokens_.end() ? hashTokens_.begin()->second : iter->second;
        for (auto &kv : workersInfo_) {
            if (kv.second.addr.ToString() == addr) {
                entry = kv.second;
                return;
            }
        }
        ASSERT_TRUE(false) << "not found addr " << addr << " from workersInfo_ ";
    }

protected:
    virtual BaseCluster *GetCluster() = 0;
    const static uint64_t shutdownTimeoutMs = 60000;  // 1min
    std::map<int, WorkerEntry> workersInfo_;
    std::map<uint32_t, std::string> hashTokens_;
};
}  // namespace st
}  // namespace datasystem
#endif
