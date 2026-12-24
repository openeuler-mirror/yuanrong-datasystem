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
 * Description: The AscendCL device context plugin.
 */

#ifndef DATASYSTEM_COMMON_DEVICE_P2PHCCL_TYPES_H
#define DATASYSTEM_COMMON_DEVICE_P2PHCCL_TYPES_H

#include <stdint.h>
#include <unordered_map>
#include "datasystem/common/device/device_manager_base.h"
#include "datasystem/common/device/ascend/cann_types.h"

namespace datasystem {
#ifdef __cplusplus
extern "C" {
#endif

const uint32_t P2P_ROOT_INFO_BYTES = 4108;  // 4108: root info length

/**
 * @brief handle to HCCL communicator
 */
typedef void *P2PComm;

typedef enum P2pKind {
    P2P_RECEIVER,
    P2P_SENDER,
    P2P_BIDIRECTIONAL  // Currently unsuported
} P2pKind;

typedef enum P2pLink {
    P2P_LINK_HCCS,
    P2P_LINK_ROCE,
    P2P_LINK_AUTO,  // Uses the host IP (environment variable / detected) to determine whether 2 NPUs are on the same
                    // machine
} P2pLink;

/**
 * @brief P2P Comm Init Options
 */
typedef struct P2PCommInitOptions {
    bool enableTwoSidedBuffer;  // Whether to enable two-sided buffer allocation
    std::function<int()> *heartbeatCallback;  // Function callback for sending/receiving heartbeats in TCP Client/Server

    P2PCommInitOptions(bool enableTwoSidedBuffer = true, std::function<int()> *heartbeatCallback = nullptr)
        : enableTwoSidedBuffer(enableTwoSidedBuffer), heartbeatCallback(heartbeatCallback) {}
} P2PCommInitOptions;

#ifdef __cplusplus
};
#endif
}  // namespace datasystem

// ==================== Type Conversion Utilities ====================

namespace datasystem {

/**
 * @brief Convert P2pKindBase to P2pKind using static map
 * @param[in] kind Source P2pKindBase value
 * @param[out] result Reference to store the converted P2pKind
 * @return Status::OK() if conversion succeeded, K_NOT_SUPPORTED if kind not in map
 */
inline Status ToP2pKind(P2pKindBase kind, P2pKind &result)
{
    static const std::unordered_map<int, P2pKind> mapping = {
        {static_cast<int>(P2pKindBase::RECEIVER), P2P_RECEIVER},
        {static_cast<int>(P2pKindBase::SENDER), P2P_SENDER},
        {static_cast<int>(P2pKindBase::BIDIRECTIONAL), P2P_BIDIRECTIONAL},
    };
    
    auto it = mapping.find(static_cast<int>(kind));
    if (it == mapping.end()) {
        return Status(StatusCode::K_NOT_SUPPORTED,
            "P2pKindBase not supported for P2pKind conversion");
    }
    result = it->second;
    return Status::OK();
}

/**
 * @brief Convert P2pLinkBase to P2pLink using static map
 * @param[in] link Source P2pLinkBase value
 * @param[out] result Reference to store the converted P2pLink
 * @return Status::OK() if conversion succeeded, K_NOT_SUPPORTED if link not in map
 */
inline Status ToP2pLink(P2pLinkBase link, P2pLink &result)
{
    static const std::unordered_map<int, P2pLink> mapping = {
        {static_cast<int>(P2pLinkBase::HCCS), P2P_LINK_HCCS},
        {static_cast<int>(P2pLinkBase::ROCE), P2P_LINK_ROCE},
        {static_cast<int>(P2pLinkBase::AUTO), P2P_LINK_AUTO},
    };
    
    auto it = mapping.find(static_cast<int>(link));
    if (it == mapping.end()) {
        return Status(StatusCode::K_NOT_SUPPORTED,
            "P2pLinkBase not supported for P2pLink conversion");
    }
    result = it->second;
    return Status::OK();
}

}  // namespace datasystem

#endif