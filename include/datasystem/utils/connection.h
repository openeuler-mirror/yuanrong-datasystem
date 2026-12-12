/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2022. All rights reserved.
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
#ifndef DATASYSTEM_UTILS_CONNECTION_H
#define DATASYSTEM_UTILS_CONNECTION_H

#include <cstdint>
#include <string>
#include <vector>

#include "datasystem/object/object_enum.h"
#include "datasystem/utils/sensitive_value.h"
#include "datasystem/utils/string_view.h"
#include "datasystem/utils/service_discovery.h"

namespace datasystem {
enum class DataPlacementPolicy : uint8_t {
    PREFERRED_SAME_NODE = 0,
    REQUIRED_SAME_NODE,
    PREFERRED_META_OWNER,
};

enum class ClientTransportProtocol : uint8_t { TCP, URMA };

struct ConnectOptions {
    void SetAkSkAuth(const std::string &accessKey, const SensitiveValue &secretKey, const std::string &tenantId)
    {
        this->accessKey = accessKey;
        this->secretKey = secretKey;
        this->tenantId = tenantId;
    }

    std::string host;
    int32_t port;
    int32_t connectTimeoutMs = 9 * 1000;  // 9s
    int32_t requestTimeoutMs = 0;
    SensitiveValue token = "";
    std::string clientPublicKey = "";
    SensitiveValue clientPrivateKey = "";
    std::string serverPublicKey = "";
    std::string accessKey = "";
    SensitiveValue secretKey = "";
    std::string tenantId = "";
    // true: prefer the same-node worker and route on failure; false: route requests directly.
    bool enableLocalCache = true;
    // Controls routed write/read placement.
    DataPlacementPolicy dataPlacementPolicy = DataPlacementPolicy::PREFERRED_SAME_NODE;
    bool enableClientDirectPipelineH2D = false;
    int32_t clientDirectPipelineH2DThreadNum = 64;
    std::shared_ptr<IServiceDiscovery> serviceDiscovery = nullptr;
    uint64_t fastTransportMemSize = 256 * 1024 * 1024;  // 256M
    std::string deviceId = "";
    // Empty selects [URMA, TCP] in URMA-enabled SDKs and [TCP] otherwise. Same-host SHM has priority.
    std::vector<ClientTransportProtocol> transportProtocols{};
};
}  // namespace datasystem

#endif  // DATASYSTEM_UTILS_CONNECTION_H
