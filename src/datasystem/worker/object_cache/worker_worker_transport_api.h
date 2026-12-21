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
 * Description: Defines the worker class to communicate with the worker service.
 */
#ifndef DATASYSTEM_OBJECT_CACHE_WORKER_WORKER_TRANSPORT_API_H
#define DATASYSTEM_OBJECT_CACHE_WORKER_WORKER_TRANSPORT_API_H

#include <atomic>
#include <functional>
#include <memory>
#include <string>

#include "datasystem/common/rdma/fast_transport_base.h"
#include "datasystem/common/rpc/mem_view.h"
#include "datasystem/common/rpc/rpc_constants.h"
#include "datasystem/common/rpc/rpc_unary_client_impl.h"
#include "datasystem/common/util/net_util.h"
#include "datasystem/protos/meta_transport.pb.h"
#include "datasystem/protos/worker_object.stub.rpc.pb.h"
#include "datasystem/protos/worker_object.brpc.stub.pb.h"

namespace datasystem {
namespace object_cache {
class WorkerWorkerTransportApi {
public:
    explicit WorkerWorkerTransportApi(std::shared_ptr<EndpointTransportState> clientState = nullptr);
    virtual ~WorkerWorkerTransportApi();

    /**
     * @brief Initialize the transport API implementation.
     * @return Status of the call.
     */
    virtual Status Init() = 0;

    /**
     * @brief Exchange urma connect info and fill response.
     * @param[out] rsp Urma handshake response.
     * @return Status of the call.
     */
    virtual Status ExchangeUrmaConnectInfo(UrmaHandshakeRspPb &rsp) = 0;

    /**
     * @brief Execute only once during concurrent execution of exchange.
     * @param[out] rsp Urma handshake response.
     * @return Status of the call.
     */
    Status ExecOnceParrallelExchange(UrmaHandshakeRspPb &rsp, bool onlyIfUnknown = false);

    TransportMode GetTransportMode() const
    {
        return peerTransportState_.Mode();
    }

    void ObserveTransportMode(TransportMode mode)
    {
        peerTransportState_.Publish(peerTransportState_.BeginExchange(), mode);
    }

protected:
    const std::shared_ptr<EndpointTransportState> clientState_;
#ifdef WITH_TESTS
    virtual void OnExchangeWaitForTest()
    {
    }
#endif

private:
    EndpointTransportState peerTransportState_;
    struct ExchangeState;
    std::unique_ptr<ExchangeState> exchangeState_;
};

class WorkerRemoteWorkerTransApi : public WorkerWorkerTransportApi {
public:
    WorkerRemoteWorkerTransApi(HostPort hostPort, const std::string &firstClientEntityId = "",
                               std::string incarnation = {},
                               std::shared_ptr<EndpointTransportState> clientState = nullptr,
                               std::function<Status(uint64_t, const UrmaHandshakeRspPb &)> finalize = {});

    const std::string &Incarnation() const
    {
        return incarnation_;
    }

    ~WorkerRemoteWorkerTransApi() override = default;

    Status Init() override;

    Status ExchangeUrmaConnectInfo(UrmaHandshakeRspPb &rsp) override;

private:
    std::shared_ptr<WorkerWorkerTransportService_BrpcGenericStub> brpcSession_{ nullptr };
    HostPort hostPort_;
    std::string firstClientEntityId_;
    std::string incarnation_;
    std::function<Status(uint64_t, const UrmaHandshakeRspPb &)> finalize_;
};
}  // namespace object_cache
}  // namespace datasystem

#endif  // DATASYSTEM_OBJECT_CACHE_WORKER_WORKER_TRANSPORT_API_H
