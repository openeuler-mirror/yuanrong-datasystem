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

#ifndef DATASYSTEM_TESTS_ST_APPEND_RPC_H
#define DATASYSTEM_TESTS_ST_APPEND_RPC_H

#include "datasystem/client/object_cache/transport/data_plane/shm_connection.h"
#include "datasystem/common/rpc/mem_view.h"
#include "datasystem/common/util/memory.h"
#include "datasystem/common/util/uuid_generator.h"
#include "datasystem/kv_client.h"

namespace datasystem::st {
struct AppendReservation {
    CreateRspPb block;
    std::string referenceId;
};

inline Status ReserveSuffix(client::WorkerRpcClient &rpc, const client::TransportRequestContext &context,
                            const std::string &key, uint64_t size, const AppendParam &param,
                            int64_t timeoutMs, AppendReservation &reservation)
{
    CreateReqPb req;
    req.set_object_key(key);
    req.set_data_size(size);
    req.set_client_id(context.clientId);
    req.set_is_routed(true);
    req.set_is_append(true);
    req.set_initial_capacity_bytes(param.initialCapacityBytes);
    req.set_max_append_total_bytes(param.maxTotalSizeBytes);
    req.set_request_timeout(timeoutMs);
    reservation.referenceId = GetStringUuid();
    req.set_allocation_id(reservation.referenceId);
    uint32_t version = 0;
    return rpc.InvokeCreate(0, req, reservation.block, version);
}

inline Status UploadSuffix(client::ShmSession &session, const client::TransportRequestContext &context,
                           const std::string &suffix, const AppendReservation &reservation)
{
    auto mapping = reservation.block;
    mapping.set_shm_id(reservation.referenceId);
    auto info = ObjectBufferInfo();
    const auto offset = reservation.block.append_offset();
    RETURN_IF_NOT_OK(session.MmapWriteRegion(mapping, context, offset + suffix.size(), info));
    return HugeMemoryCopy(info.pointer + info.metadataSize + offset, suffix.size(),
                          reinterpret_cast<const uint8_t *>(suffix.data()), suffix.size());
}

inline Status PublishSuffix(client::WorkerRpcClient &rpc, const client::TransportRequestContext &context,
                            const std::string &key, const std::string &suffix, const AppendParam &param,
                            const AppendReservation *reservation = nullptr)
{
    PublishReqPb req;
    req.set_client_id(context.clientId);
    req.set_object_key(key);
    req.set_is_append(true);
    req.set_is_routed(true);
    req.set_data_size(suffix.size());
    req.set_consistency_type(static_cast<uint32_t>(ConsistencyType::CAUSAL));
    req.set_write_mode(static_cast<uint32_t>(param.writeMode));
    req.set_is_update_ttl(param.isUpdateTtl);
    req.set_ttl_second(param.ttlSecond);
    std::vector<MemView> payloads;
    if (reservation != nullptr) {
        req.set_shm_id(reservation->block.shm_id());
        req.set_append_offset(reservation->block.append_offset());
    } else {
        req.set_initial_capacity_bytes(param.initialCapacityBytes);
        req.set_max_append_total_bytes(param.maxTotalSizeBytes);
        payloads.emplace_back(reinterpret_cast<const uint8_t *>(suffix.data()), suffix.size());
    }
    PublishRspPb rsp;
    uint32_t version = 0;
    return rpc.InvokeSet(0, req, payloads, rsp, version);
}
}  // namespace datasystem::st
#endif  // DATASYSTEM_TESTS_ST_APPEND_RPC_H
