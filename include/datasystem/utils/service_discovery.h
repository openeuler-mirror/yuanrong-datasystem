/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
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
 * Description: When the SDK does not know which worker to connect to,
 * it can use this feature to obtain an available worker for connection.
 */

#ifndef DATASYSTEM_SERVICE_DISCOVERY_H
#define DATASYSTEM_SERVICE_DISCOVERY_H

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "datasystem/utils/coordinator_discovery.h"
#include "datasystem/utils/status.h"

namespace datasystem {
class ICoordinatorServiceProxy;
class RandomData;
}  // namespace datasystem

namespace datasystem {

enum class ServiceAffinityPolicy : uint8_t {
    PREFERRED_SAME_NODE = 0,
    REQUIRED_SAME_NODE = 1,
    RANDOM = 2,
};

class __attribute((visibility("default"))) IServiceDiscovery {
public:
    virtual ~IServiceDiscovery() = default;

    /**
     * @brief Initialize service discovery.
     * @return Status of the call.
     */
    virtual Status Init() = 0;

    /**
     * @brief Select a worker address.
     * @param[out] workerIp
     * @param[out] workerPort
     * @param[out] isSameNode If non-null, set to true when the selected worker is on the same node.
     * @param[out] isNoAvailableWorker If non-null, set to true when no ready worker can be selected.
     * @return Status of the call.
     */
    virtual Status SelectWorker(std::string &workerIp, int &workerPort, bool *isSameNode = nullptr,
                                bool *isNoAvailableWorker = nullptr) = 0;

    /**
     * @brief Select a same-node worker address only.
     * @param[out] workerIp
     * @param[out] workerPort
     * @return Status of the call.
     */
    virtual Status SelectSameNodeWorker(std::string &workerIp, int &workerPort) = 0;

    /**
     * @brief Return every ready worker ("host:port") visible through the implementation.
     * @param[out] sameHostAddrs Addresses of workers whose hostId matches the local hostId.
     * @param[out] otherAddrs    Addresses of all remaining workers.
     * @return Status of the call.
     */
    virtual Status GetAllWorkers(std::vector<std::string> &sameHostAddrs, std::vector<std::string> &otherAddrs) = 0;

    /**
     * @brief Return every ready worker ("host:port") with an explicit RPC budget.
     * The base default forwards to the budget-less overload, so custom implementations that
     * cannot honor a deadline keep their previous behavior.
     * @param[out] sameHostAddrs Addresses of workers whose hostId matches the local hostId.
     * @param[out] otherAddrs    Addresses of all remaining workers.
     * @param[in] timeoutMs RPC budget in milliseconds; zero or negative selects the implementation default.
     * @return Status of the call.
     */
    virtual Status GetAllWorkers(std::vector<std::string> &sameHostAddrs, std::vector<std::string> &otherAddrs,
                                 int32_t timeoutMs)
    {
        (void)timeoutMs;
        return GetAllWorkers(sameHostAddrs, otherAddrs);
    }

    /**
     * @brief Get service affinity policy.
     * @return Service affinity policy.
     */
    virtual ServiceAffinityPolicy GetAffinityPolicy() const = 0;

    /**
     * @brief Whether host locality is active for this discovery implementation.
     * @return True when the client can meaningfully select same-node workers.
     */
    virtual bool HasHostAffinity() const = 0;

    /**
     * @brief Get the SDK host ID resolved by service discovery.
     * Custom implementations that support host
     * affinity should override this method.
     * @return The resolved SDK host ID, or empty when unavailable.
     */
    virtual std::string GetHostId() const
    {
        return "";
    }
};

struct CoordinatorServiceDiscoveryOptions {
    std::string serviceAddress;
    // Optional cluster namespace. Empty selects the default /datasystem/cluster membership table.
    std::string clusterName = "";
    std::string hostIdEnvName = "";
    ServiceAffinityPolicy affinityPolicy = ServiceAffinityPolicy::PREFERRED_SAME_NODE;
    std::shared_ptr<ICoordinatorDiscovery> coordinatorDiscovery = nullptr;
};

class __attribute((visibility("default"))) CoordinatorServiceDiscovery : public IServiceDiscovery {
public:
    /**
     * @brief Construct CoordinatorServiceDiscovery.
     * @param[in] opts Coordinator-backed service discovery options.
     */
    explicit CoordinatorServiceDiscovery(const CoordinatorServiceDiscoveryOptions &opts);

    ~CoordinatorServiceDiscovery() override = default;

    /**
     * @brief Validate the Coordinator provider and initialize the long-lived Coordinator proxy.
     * Repeated calls after successful initialization are idempotent.
     * @return Status of the call.
     */
    Status Init() override;

    Status SelectWorker(std::string &workerIp, int &workerPort, bool *isSameNode = nullptr,
                        bool *isNoAvailableWorker = nullptr) override;

    Status SelectSameNodeWorker(std::string &workerIp, int &workerPort) override;

    Status GetAllWorkers(std::vector<std::string> &sameHostAddrs, std::vector<std::string> &otherAddrs) override;

    Status GetAllWorkers(std::vector<std::string> &sameHostAddrs, std::vector<std::string> &otherAddrs,
                         int32_t timeoutMs) override;

    ServiceAffinityPolicy GetAffinityPolicy() const override
    {
        return affinityPolicy_;
    }

    bool HasHostAffinity() const override
    {
        return affinityPolicy_ != ServiceAffinityPolicy::RANDOM && !hostId_.empty();
    }

    std::string GetHostId() const override
    {
        return hostId_;
    }

private:
    Status ObtainWorkers(std::vector<std::string> &sameHost, std::vector<std::string> &other, int32_t timeoutMs = 0);

    std::string clusterName_;
    std::string membershipTable_;
    std::string hostIdEnvName_;
    std::string hostId_;
    ServiceAffinityPolicy affinityPolicy_;
    std::shared_ptr<RandomData> randomData_;
    std::shared_ptr<ICoordinatorDiscovery> coordinatorDiscovery_;
    std::shared_ptr<ICoordinatorServiceProxy> coordinatorProxy_;
};
}  // namespace datasystem
#endif  // DATASYSTEM_SERVICE_DISCOVERY_H
