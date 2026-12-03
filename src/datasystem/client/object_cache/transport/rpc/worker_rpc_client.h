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

/** Description: Defines a reusable RPC client for one worker address. */
#ifndef DATASYSTEM_CLIENT_TRANSPORT_WORKER_RPC_CLIENT_H
#define DATASYSTEM_CLIENT_TRANSPORT_WORKER_RPC_CLIENT_H

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include <bthread/mutex.h>

#include "datasystem/client/object_cache/transport/rpc/set_request_builder.h"
#include "datasystem/common/ak_sk/signature.h"
#include "datasystem/common/object_cache/object_base.h"
#include "datasystem/common/object_cache/ub_health_summary_codec.h"
#include "datasystem/common/rpc/brpc_factory.h"
#include "datasystem/common/rpc/mem_view.h"
#include "datasystem/common/rpc/rpc_message.h"
#include "datasystem/common/rpc/rpc_options.h"
#include "datasystem/common/util/net_util.h"
#include "datasystem/protos/meta_transport.pb.h"
#include "datasystem/protos/object_posix.brpc.stub.pb.h"
#include "datasystem/protos/share_memory.brpc.stub.pb.h"
#include "datasystem/protos/worker_object.brpc.stub.pb.h"
#include "datasystem/utils/status.h"

namespace datasystem {
namespace client {

class WorkerRpcClient {
public:
    using ObjectRpcCall = std::function<Status(WorkerOCService_BrpcGenericStub &, const RpcOptions &)>;

    WorkerRpcClient(HostPort workerAddress, std::shared_ptr<Signature> signature,
                    BrpcChannelConfig channelConfig = {});
    virtual ~WorkerRpcClient();

    /** @brief Create the brpc channel and transport service stubs for this endpoint. */
    virtual Status Init();

    /** @brief Sign and invoke a direct object read on this worker. */
    virtual Status InvokeGetObject(GetObjectRemoteReqPb &request, GetObjectRemoteRspPb &response,
                                   std::vector<RpcMessage> &payloads);

    /** @brief Invoke client-to-worker Get through WorkerOCService with a registered endpoint client ID. */
    virtual Status InvokeClientGet(GetReqPb &request, GetRspPb &response, std::vector<RpcMessage> &payloads);

    /** @brief Sign and invoke an ordered direct object batch read on this worker. */
    virtual Status InvokeBatchGetObject(BatchGetObjectRemoteReqPb &request, BatchGetObjectRemoteRspPb &response,
                                        std::vector<RpcMessage> &payloads);

    /** @brief Sign and query ordered object locations and optional inline data from this Worker. */
    virtual Status InvokeQueryAndGet(QueryAndGetReqPb &request, QueryAndGetRspPb &response,
                                     std::vector<RpcMessage> &payloads, bool *rpcDispatched = nullptr);

    /** @brief Invoke one WorkerOCService call through this endpoint. */
    virtual Status InvokeObjectRpc(int64_t subTimeoutMs, const std::string &operationName,
                                   const google::protobuf::Message &request,
                                   google::protobuf::Message &response, const ObjectRpcCall &call);

    /** @brief Sign and invoke Create through the cached control connection. */
    virtual Status InvokeCreate(int64_t subTimeoutMs, CreateReqPb &request, CreateRspPb &response,
                                uint32_t &workerVersion);

    /** @brief Sign and invoke Set (Publish) with optional TCP payload through the cached control connection. */
    virtual Status InvokeSet(int64_t subTimeoutMs, PublishReqPb &request,
                             const std::vector<MemView> &payloads, PublishRspPb &response,
                             uint32_t &workerVersion);

    /** @brief Sign and invoke MultiCreate through the cached control connection. */
    virtual Status InvokeMultiCreate(int64_t subTimeoutMs, MultiCreateReqPb &request,
                                     MultiCreateRspPb &response, uint32_t &workerVersion);

    /** @brief Sign and invoke MultiPublish with positional TCP payloads. */
    virtual Status InvokeMultiSet(int64_t subTimeoutMs, MultiPublishReqPb &request,
                                  const std::vector<MemView> &payloads, MultiPublishRspPb &response,
                                  uint32_t &workerVersion);

    /** @brief Release a worker-side allocation created for a routed Set transaction. */
    virtual Status InvokeDecreaseReference(const TransportRequestContext &context, const ShmKey &shmId,
                                           bool delayRelease = false);

    /** @brief Release multiple worker-side allocations in one control RPC. */
    virtual Status InvokeDecreaseReferences(const TransportRequestContext &context,
                                            const std::vector<ShmKey> &shmIds, bool delayRelease = false);

    /** @brief Release D2RH targets immediately or with the Worker DMA grace period. */
    Status ReleaseHixlWrites(const TransportRequestContext &context, const std::vector<ShmKey> &shmIds,
                             bool delayRelease);

    /** @brief Exchange URMA connection data over this worker's cached brpc channel. */
    virtual Status ExchangeUrmaConnectInfo(UrmaHandshakeRspPb &response);

    /** @brief Pull Provider UB health and request a Worker-to-Client dedicated recovery probe. */
    virtual Status ProbeProviderUbRecovery(const std::string &expectedWorkerIncarnation,
                                           int32_t timeoutMs, ProviderUbRecoveryProbeRspPb &response);

    /** @brief Query the Worker's cached UB port-health summary without touching the data plane. */
    virtual Status QueryUbPortHealth(const std::string &expectedWorkerIncarnation,
                                     int32_t timeoutMs, QueryUbPortHealthRspPb &response);

    void SetUbHealthSummaryCallback(UbHealthSummaryApplyHook callback);

    /** @brief Fetch the versioned routing hash ring through the cached worker channel. */
    virtual Status InvokeGetHashRing(uint64_t currentVersion, GetHashRingRspPb &response);

    virtual Status InvokeGetSocketPath(GetSocketPathReqPb &request, GetSocketPathRspPb &response);

    virtual Status InvokeRegisterShmClient(RegisterClientReqPb &request, RegisterClientRspPb &response);

    virtual Status InvokeGetClientFd(GetClientFdReqPb &request, GetClientFdRspPb &response);

    virtual Status InvokeShmHeartbeat(HeartbeatReqPb &request, HeartbeatRspPb &response);

    virtual Status InvokeDisconnectShmClient(DisconnectClientReqPb &request, DisconnectClientRspPb &response);

    /** @return Whether this client still owns an initialized channel and all required stubs. */
    virtual bool IsAlive() const;

    /** @return Logical worker address supplied by routing. */
    const HostPort &WorkerAddress() const
    {
        return workerAddress_;
    }

protected:
    virtual Status DoInvokeQueryUbPortHealth(const RpcOptions &options, const QueryUbPortHealthReqPb &request,
                                             QueryUbPortHealthRspPb &response);

    virtual Status DoInvokeGetObject(const RpcOptions &options, const GetObjectRemoteReqPb &request,
                                     GetObjectRemoteRspPb &response, std::vector<RpcMessage> &payloads);

    virtual Status DoInvokeClientGet(const RpcOptions &options, const GetReqPb &request, GetRspPb &response,
                                     std::vector<RpcMessage> &payloads);

    virtual Status DoInvokeBatchGetObject(const RpcOptions &options, const BatchGetObjectRemoteReqPb &request,
                                          BatchGetObjectRemoteRspPb &response, std::vector<RpcMessage> &payloads);

    virtual Status DoInvokeQueryAndGet(const RpcOptions &options, const QueryAndGetReqPb &request,
                                       QueryAndGetRspPb &response, std::vector<RpcMessage> &payloads);

    virtual Status DoInvokeCreate(const RpcOptions &options, const CreateReqPb &request,
                                  CreateRspPb &response);

    virtual Status DoInvokeSet(const RpcOptions &options, const PublishReqPb &request,
                               PublishRspPb &response, const std::vector<MemView> &payloads);

    virtual Status DoInvokeMultiCreate(const RpcOptions &options, const MultiCreateReqPb &request,
                                       MultiCreateRspPb &response);

    virtual Status DoInvokeMultiSet(const RpcOptions &options, const MultiPublishReqPb &request,
                                    MultiPublishRspPb &response, const std::vector<MemView> &payloads);

    virtual Status DoInvokeDecreaseReference(const RpcOptions &options, const DecreaseReferenceRequest &request,
                                              DecreaseReferenceResponse &response);

    virtual Status DoInvokeGetHashRing(const RpcOptions &options, const GetHashRingReqPb &request,
                                       GetHashRingRspPb &response);

    virtual Status DoInvokeGetSocketPath(const RpcOptions &options, const GetSocketPathReqPb &request,
                                         GetSocketPathRspPb &response);

    virtual Status DoInvokeRegisterShmClient(const RpcOptions &options, const RegisterClientReqPb &request,
                                             RegisterClientRspPb &response);

    virtual Status DoInvokeGetClientFd(const RpcOptions &options, const GetClientFdReqPb &request,
                                       GetClientFdRspPb &response);

    virtual Status DoInvokeShmHeartbeat(const RpcOptions &options, const HeartbeatReqPb &request,
                                        HeartbeatRspPb &response);

    virtual Status DoInvokeDisconnectShmClient(const RpcOptions &options, const DisconnectClientReqPb &request,
                                               DisconnectClientRspPb &response);

    /** @brief Release the channel and stubs during object destruction. */
    virtual void Close();

    void ObserveUbHealthSummary(const UbHealthSummaryPb &encoded);

private:
    Status DecreaseReferences(const TransportRequestContext &context, const std::vector<ShmKey> &shmIds,
                              DecreaseReferenceRequest &request);

    HostPort workerAddress_;
    std::shared_ptr<Signature> signature_;
    BrpcChannelConfig channelConfig_;
    std::shared_ptr<brpc::Channel> channel_;
    std::shared_ptr<WorkerService_BrpcGenericStub> workerStub_;
    std::shared_ptr<WorkerOCService_BrpcGenericStub> controlStub_;
    std::shared_ptr<WorkerWorkerTransportService_BrpcGenericStub> transportStub_;
    std::shared_ptr<WorkerWorkerOCService_BrpcGenericStub> dataStub_;
    bthread::Mutex ubHealthSummaryMutex_;
    std::shared_ptr<const UbHealthSummary> lastUbHealthSummary_;
    UbHealthSummaryApplyHook ubHealthSummaryCallback_;
    std::atomic<bool> alive_{ false };
    std::atomic<uint32_t> connectionGeneration_{ 0 };
    static std::atomic<uint32_t> nextConnectionGeneration_;
};

}  // namespace client
}  // namespace datasystem

#endif  // DATASYSTEM_CLIENT_TRANSPORT_WORKER_RPC_CLIENT_H
