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

/** Description: Defines the UB object data transporter. */
#ifndef DATASYSTEM_CLIENT_TRANSPORT_UB_TRANSPORTER_H
#define DATASYSTEM_CLIENT_TRANSPORT_UB_TRANSPORTER_H

#include <atomic>
#include <cstdint>
#include <memory>
#include <set>
#include <shared_mutex>
#include <string>
#include <vector>

#include "datasystem/client/object_cache/transport/data_plane/i_data_transporter.h"
#include "datasystem/client/object_cache/transport/data_plane/ub_connection.h"
#include "datasystem/client/object_cache/transport/rpc/worker_rpc_client.h"
#include "datasystem/common/object_cache/object_base.h"
#include "datasystem/common/object_cache/urma_fallback_tcp_limiter.h"
#include "datasystem/common/rdma/fast_transport_base.h"

namespace datasystem {
namespace client {

/** @brief Owner-backed UB receive buffer and its transport identity. */
struct UbReceiveBuffer {
    uint8_t *data = nullptr;
    uint64_t size = 0;
    UrmaRemoteAddrPb remoteAddr;
    std::shared_ptr<IReceiveBufferOwner> owner;
    std::string transportInstanceId;
};

class IUbReceiveBufferProvider {
public:
    virtual ~IUbReceiveBufferProvider() = default;

    /** @return Maximum size supported by one UB Get receive buffer. */
    virtual uint64_t MaxGetSize() const = 0;

    /**
     * @brief Allocate and describe a UB receive buffer.
     * @param[in] requiredSize Required payload capacity.
     * @param[out] buffer Prepared receive buffer and transport identity.
     * @return K_OK on success; the error code otherwise.
     */
    virtual Status Allocate(uint64_t requiredSize, UbReceiveBuffer &buffer) = 0;

    virtual bool DelayReleaseIfNeeded(const UbReceiveBuffer &buffer, const Status &reason,
                                      const std::string &request, const std::string &reasonSource) = 0;
};

/**
 * @brief Create the default process-wide UB receive-buffer provider.
 * @return Default UB receive-buffer provider implementation.
 */
std::shared_ptr<IUbReceiveBufferProvider> CreateDefaultUbReceiveBufferProvider();

class UbTransporter : public IDataTransporter {
public:
    explicit UbTransporter(std::shared_ptr<WorkerRpcClient> rpcClient, std::shared_ptr<UbConnection> conn,
                           std::shared_ptr<IUbReceiveBufferProvider> bufferProvider = nullptr,
                           std::weak_ptr<ThreadPool> releasePool = {});
    ~UbTransporter() override = default;

    AccessTransportKind Kind() const override
    {
        return AccessTransportKind::UB;
    }

    bool IsAlive() const override;

    Status Get(const DataGetRequest &input, DataGetResult &output) override;

    Status BatchGet(const DataGetBatchRequest &inputs, DataGetBatchResult &outputs) override;

    Status Create(const HostPort &workerAddr, const std::string &key, uint64_t size,
                  const TransportCreateParam &param, std::shared_ptr<ObjectBuffer> &buffer) override;

    /** @copydoc IDataTransporter::Append */
    Status Append(DataAppendRequest &request, DataAppendResult &result) override;

    Status Set(ObjectBuffer &buffer, const TransportSetParam &param, TransportSetResult *result = nullptr) override;
    Status MCreate(const HostPort &workerAddr, const std::vector<std::string> &keys,
                   const std::vector<uint64_t> &sizes, const TransportCreateParam &param,
                   std::vector<std::shared_ptr<ObjectBuffer>> &buffers) override;
    Status MSet(const std::vector<std::shared_ptr<ObjectBuffer>> &buffers,
                const TransportSetParam &param, TransportMSetResult &result) override;
    Status Release(const ShmKey &shmId, const TransportRequestContext &context) override;

    void CloseDataPlane() override;

protected:
    virtual Status PrepareCreateBuffer(const CreateRspPb &response, uint64_t size, ObjectBufferInfo &info);

    /** @brief Write one ObjectBuffer payload through UB. Overridable for deterministic transport tests. */
    virtual Status WritePayload(ObjectBufferInfo &info);
    /** @brief Submit one non-blocking payload write. Overridable for deterministic transport tests. */
    virtual Status SubmitPayload(ObjectBufferInfo &info, bool blocking, std::vector<uint64_t> &eventKeys,
                                 UrmaWriteFailure *failure = nullptr);
    /** @brief Wait for one payload's submitted events. Overridable for deterministic transport tests. */
    virtual Status WaitPayloadEvents(std::vector<uint64_t> &eventKeys, UrmaWriteFailure *failure = nullptr);
    /** @brief Submit a batch of UB writes before waiting for their completions. */
    virtual Status WritePayloads(const std::vector<ObjectBufferInfo *> &infos, std::vector<Status> &statuses);
    /** @brief Return a bounded batch depth that does not exceed the configured process-level send-lane pool. */
    static size_t GetMSetPipelineDepth();
    /** @brief Build one UB-backed buffer from MultiCreate output. */
    virtual Status BuildMCreateBuffer(const HostPort &workerAddr, const std::string &key, uint64_t size,
                                      const TransportCreateParam &param, const CreateRspPb &response,
                                      uint32_t workerVersion, std::shared_ptr<ObjectBuffer> &buffer);

private:
    /** @brief Upload a prepared registered buffer, reporting whether its owner must delay release. */
    Status UploadReservedRegion(ObjectBufferInfo &info, bool &delayRelease);

    /** @brief Submit a write and report outstanding completions to the caller managing the source lifetime. */
    Status WritePayload(ObjectBufferInfo &info, std::vector<uint64_t> &eventKeys);
    Status PrepareMSetPayloads(const std::vector<std::shared_ptr<ObjectBuffer>> &buffers,
                               std::vector<std::shared_ptr<ObjectBuffer>> &publishBuffers,
                               std::vector<bool> &tcpPayload,
                               std::vector<UrmaFallbackTcpLimiter::Ticket> &fallbackTickets,
                               uint64_t &fallbackBytes, TransportMSetResult &result);
    // Publishes one Set: URMA path sends no TCP payload, TCP fallback sends the data as RPC payload.
    // Extracted from Set to keep Set within the codecheck function-size limit.
    Status PublishSetPayload(const ObjectBufferInfo &info, PublishReqPb &pubReq,
                             const TransportSetParam &param, const std::shared_ptr<WorkerRpcClient> &rpcClient,
                             PublishRspPb &rsp, uint32_t &workerVersion, TransportSetResult *result,
                             const Status &writeRc);
    void ClassifyMSetPayload(const std::shared_ptr<ObjectBuffer> &buffer, const Status &writeRc,
                             std::vector<std::shared_ptr<ObjectBuffer>> &publishBuffers,
                             std::vector<bool> &tcpPayload,
                             std::vector<UrmaFallbackTcpLimiter::Ticket> &fallbackTickets,
                             uint64_t &fallbackBytes, TransportMSetResult &result);
    Status PublishMSet(const std::shared_ptr<WorkerRpcClient> &rpcClient,
                       const std::vector<std::shared_ptr<ObjectBuffer>> &publishBuffers,
                       const std::vector<bool> &tcpPayload, const TransportSetParam &param,
                       uint64_t fallbackBytes, TransportMSetResult &result);
    Status PrepareReceiveBuffer(const std::string &objectKey, uint64_t expectedSize, UbReceiveBuffer &buffer);
    Status GetLocked(const DataGetRequest &input, DataGetResult &output);
    // Retry items that reported a different receive size.
    void RetryBatchGetWithReportedSizes(const DataGetBatchRequest &inputs, DataGetBatchResult &outputs);
    Status GetOnce(const DataGetRequest &input, uint64_t dataSize, bool includeReadSize, DataGetResult &output,
                    uint64_t &actualSize);
    // Retain the UB receive buffer or consume the complete TCP fallback value.
    Status FinishUbGetResponse(uint64_t actualSize, UbReceiveBuffer &buffer, DataGetResult &output);
    Status BuildMCreateBuffers(const HostPort &workerAddr, const std::vector<std::string> &keys,
                               const std::vector<uint64_t> &sizes, const TransportCreateParam &param,
                               const MultiCreateRspPb &response, uint32_t workerVersion,
                               std::vector<std::shared_ptr<ObjectBuffer>> &buffers);
    void ReleaseMCreateAllocations(const MultiCreateRspPb &response, const TransportRequestContext &context,
                                    const std::set<std::string> &skipShmIds = {});
    Status BatchGetAggregateAdaptive(const DataGetBatchRequest &inputs, const std::vector<uint64_t> &alignedSizes,
                                     size_t begin, size_t end, uint64_t rangeSize, DataGetBatchResult &outputs,
                                     std::vector<size_t> &tcpFallbackIndexes, bool &allocationPressureObserved,
                                     uint64_t &allocationCeiling);
    Status BatchGetAggregateOnce(const DataGetBatchRequest &inputs, const std::vector<uint64_t> &alignedSizes,
                                 size_t begin, size_t end, uint64_t aggregateSize, DataGetBatchResult &outputs,
                                 bool &allocationFailed);

    std::shared_ptr<WorkerRpcClient> rpcClient_;
    std::shared_ptr<UbConnection> conn_;
    std::shared_ptr<IUbReceiveBufferProvider> bufferProvider_;
    std::weak_ptr<ThreadPool> releasePool_;
    mutable std::shared_mutex lifecycleMutex_;
    std::atomic<uint64_t> urmaFallbackTcpPendingBytes_{0};
};
}  // namespace client
}  // namespace datasystem

#endif  // DATASYSTEM_CLIENT_TRANSPORT_UB_TRANSPORTER_H
