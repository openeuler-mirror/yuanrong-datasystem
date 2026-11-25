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
 * Description: Util function for state client scale tests.
 */
#ifndef DATASYSTEM_TEST_ST_CLIENT_KV_CACHE_KV_CLIENT_SCALE_COMMON_H
#define DATASYSTEM_TEST_ST_CLIENT_KV_CACHE_KV_CLIENT_SCALE_COMMON_H

#include <unistd.h>
#include <chrono>
#include <csignal>
#include <initializer_list>
#include <string>

#include <gtest/gtest.h>

#include "client/kv_cache/kv_client_common.h"
#include "client/object_cache/oc_client_common.h"
#include "common.h"
#include "datasystem/common/kvstore/coordination_keys.h"
#include "datasystem/common/util/format.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/protos/cluster_topology.pb.h"
#include "datasystem/utils/status.h"


namespace datasystem {
namespace st {
constexpr int SCALE_UP_ADD_TIME = 3;
constexpr int SCALE_DOWN_ADD_TIME = 5;
constexpr int WORKER_RECEIVE_DELAY = 1;
class KVClientScaleCommon : virtual public OCClientCommon, public KVClientCommon {
public:
    void WaitAllMembersJoinClusterTopology(int num, uint64_t timeoutSec = 60, std::string azName = "")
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
            timeoutSec * S2Ms, azName);
        sleep(WORKER_RECEIVE_DELAY);
    }

    void WaitNodeVoluntaryScaleDownDone(const std::string &workerAddr, uint64_t timeoutSec = 60,
                                        std::string azName = "")
    {
        int S2Ms = 1000;
        WaitClusterTopologyChange(
            [&](const ClusterTopologyPb &hashRing) {
                for (auto &worker : hashRing.members()) {
                    if (worker.first == workerAddr) {
                        return false;
                    }
                }
                return true;
            },
            timeoutSec * S2Ms, azName);
        sleep(WORKER_RECEIVE_DELAY);
    }

    template <typename F>
    void WaitClusterTopologyChange(F &&f, uint64_t timeoutMs = shutdownTimeoutMs, std::string azName = "")
    {
        auto timeOut = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
        bool flag = false;
        ClusterTopologyPb ring;
        while (std::chrono::steady_clock::now() < timeOut) {
            DS_ASSERT_OK(cluster_->ReadClusterTopology(ring, azName));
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

    void CheckMaster(std::initializer_list<uint32_t> indexes)
    {
        std::vector<std::shared_ptr<KVClient>> clients;
        for (auto index : indexes) {
            std::shared_ptr<KVClient> client;
            InitTestKVClient(index, client);
            clients.emplace_back(std::move(client));
        }
        // the assertion will fail if the hash ring on any worker is not inconsistent with the others.
        const auto testCount = 50;
        std::string outVal;
        for (auto i = 0; i < testCount; i++) {
            std::string hashKey = std::to_string(i);
            DS_ASSERT_OK(clients[i % indexes.size()]->Set(hashKey, "val"));
            std::string workeridKey = clients[i % indexes.size()]->Set("val");
            for (auto &client : clients) {
                DS_ASSERT_OK(client->Get(hashKey, outVal));
                DS_ASSERT_OK(client->Get(workeridKey, outVal));
            }
        }
    }

    void WaitTopologyTasksDrained(std::initializer_list<uint32_t>, uint64_t timeoutSec = 60)
    {
        constexpr uint64_t millisecondsPerSecond = 1'000;
        WaitClusterTopologyChange(
            [](const ClusterTopologyPb &topology) { return !topology.has_active_batch(); },
            timeoutSec * millisecondsPerSecond);
    }

protected:
    const static uint64_t shutdownTimeoutMs = 60'000;  // 1min
};
}  // namespace st
}  // namespace datasystem
#endif  // DATASYSTEM_TEST_ST_CLIENT_KV_CACHE_KV_CLIENT_SCALE_COMMON_H
