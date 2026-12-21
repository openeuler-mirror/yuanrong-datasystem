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
#include "datasystem/worker/object_cache/worker_worker_transport_api.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <limits>
#include <utility>

#include <bthread/condition_variable.h>
#include <bthread/mutex.h>

#include "datasystem/common/flags/common_flags.h"
#include "datasystem/common/rdma/fast_transport_manager_wrapper.h"
#include "datasystem/common/rpc/rpc_stub_base.h"
#include "datasystem/common/rpc/rpc_stub_cache_mgr.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/request_context.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/timer.h"
#include "datasystem/protos/meta_transport.pb.h"

namespace datasystem {
namespace object_cache {

namespace {
long ToBthreadWaitUs(int64_t remainingUs)
{
    return remainingUs > std::numeric_limits<long>::max() ? std::numeric_limits<long>::max()
                                                          : static_cast<long>(remainingUs);
}
}  // namespace

struct WorkerWorkerTransportApi::ExchangeState {
    Status WaitForStateChange(std::unique_lock<bthread::Mutex> &lock)
    {
        int rc = EINTR;
        while (rc == EINTR) {
            int64_t remainingUs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs();
            CHECK_FAIL_RETURN_STATUS(remainingUs > 0, K_RPC_DEADLINE_EXCEEDED,
                                     FormatString("URMA reconnect wait timeout (%ld us).", remainingUs));
            rc = cv.wait_for(lock, ToBthreadWaitUs(remainingUs));
        }
        RETURN_OK_IF_TRUE(rc == 0);
        CHECK_FAIL_RETURN_STATUS(rc != ETIMEDOUT, K_RPC_DEADLINE_EXCEEDED,
                                 "URMA reconnect single-flight wait timeout.");
        RETURN_STATUS(K_RUNTIME_ERROR, FormatString("URMA reconnect wait failed, errno=%d.", rc));
    }

    bthread::Mutex mtx;
    bthread::ConditionVariable cv;
    bool isExecuting = false;
    size_t waiters = 0;
    uint64_t successCount = 0;
    UrmaHandshakeRspPb lastSuccessRsp;
    Status lastFailure;
    std::chrono::steady_clock::time_point retryAfter{};
};

WorkerWorkerTransportApi::WorkerWorkerTransportApi(std::shared_ptr<EndpointTransportState> clientState)
    : clientState_(std::move(clientState)), exchangeState_(new ExchangeState())
{
}

WorkerWorkerTransportApi::~WorkerWorkerTransportApi() = default;

Status WorkerWorkerTransportApi::ExecOnceParrallelExchange(UrmaHandshakeRspPb &rsp, bool onlyIfUnknown)
{
    auto &state = *exchangeState_;
    std::unique_lock<bthread::Mutex> lock(state.mtx);

    if (onlyIfUnknown) {
        const auto mode = GetTransportMode();
        // A newer routed UB exchange does not import resources for this Client session.
        const bool needsImport = mode == TransportMode::TCP && clientState_ != nullptr
                                 && clientState_->Mode() == TransportMode::UB;
        RETURN_OK_IF_TRUE(mode != TransportMode::UNKNOWN && !needsImport);
    }
    if (state.isExecuting) {
        const auto successSeq = state.successCount;
        ++state.waiters;
        Raii releaseWaiter([&state] {
            if (--state.waiters == 0) {
                state.lastSuccessRsp.Clear();
            }
        });
        do {
#ifdef WITH_TESTS
            OnExchangeWaitForTest();
#endif
            RETURN_IF_NOT_OK(state.WaitForStateChange(lock));
        } while (state.isExecuting && state.successCount == successSeq);
        if (state.successCount != successSeq) {
            rsp.CopyFrom(state.lastSuccessRsp);
            return Status::OK();
        }
    }

    if (onlyIfUnknown && std::chrono::steady_clock::now() < state.retryAfter) {
        return state.lastFailure;
    }
    state.isExecuting = true;
    const auto exchange = peerTransportState_.BeginExchange();
    lock.unlock();

    Status result(K_RUNTIME_ERROR, "URMA reconnect exchange did not finish.");
    {
        Timer timer;
        Raii finishExchange([this, &state, &lock, &timer, &result, &rsp, exchange] {
            lock.lock();
            state.isExecuting = false;

            if (result.IsOk()) {
                state.retryAfter = {};
                if (state.waiters != 0) {
                    state.lastSuccessRsp.CopyFrom(rsp);
                }
                ++state.successCount;
                peerTransportState_.Publish(exchange,
                                            rsp.has_hand_shake() ? TransportMode::UB : TransportMode::TCP);
                LOG(INFO) << "[URMA_NEED_CONNECT] Worker-worker transport connection exchange success, elapsed ms: "
                          << timer.ElapsedMilliSecond();
            } else {
                state.lastFailure = result;
                state.retryAfter = std::chrono::steady_clock::now() + std::chrono::seconds(1);
                LOG(WARNING) << "[URMA_NEED_CONNECT] Worker-worker transport connection exchange failed, elapsed ms: "
                             << timer.ElapsedMilliSecond() << ", status: " << result.ToString();
            }
            state.cv.notify_all();
        });
        result = ExchangeUrmaConnectInfo(rsp);
    }

    return result;
}

WorkerRemoteWorkerTransApi::WorkerRemoteWorkerTransApi(HostPort hostPort, const std::string &firstClientEntityId,
                                                       std::string incarnation,
                                                       std::shared_ptr<EndpointTransportState> clientState,
                                                       std::function<Status(uint64_t, const UrmaHandshakeRspPb &)> finalize)
    : WorkerWorkerTransportApi(std::move(clientState)),
      hostPort_(std::move(hostPort)),
      firstClientEntityId_(firstClientEntityId),
      incarnation_(std::move(incarnation)),
      finalize_(std::move(finalize))
{
}

Status WorkerRemoteWorkerTransApi::Init()
{
    std::shared_ptr<RpcStubBase> rpcStub;
    RETURN_IF_NOT_OK(RpcStubCacheMgr::Instance().GetStub(hostPort_, StubType::WORKER_WORKER_TRANS_SVC, rpcStub));
    brpcSession_ = std::dynamic_pointer_cast<WorkerWorkerTransportService_BrpcGenericStub>(rpcStub);
    RETURN_RUNTIME_ERROR_IF_NULL(brpcSession_);
    return Status::OK();
}

Status WorkerRemoteWorkerTransApi::ExchangeUrmaConnectInfo(UrmaHandshakeRspPb &rsp)
{
    RpcOptions opts;
    int64_t remainingTime = GetRequestContext()->reqTimeoutDuration.CalcRemainingTime();
    CHECK_FAIL_RETURN_STATUS(remainingTime > 0, K_RPC_DEADLINE_EXCEEDED,
                             FormatString("Request timeout (%ld ms).", -remainingTime));
    int64_t maxTimeoutMs = 60000;
    remainingTime = std::min(remainingTime, maxTimeoutMs);
    opts.SetTimeout(remainingTime);
    CHECK_FAIL_RETURN_STATUS(brpcSession_ != nullptr, K_RUNTIME_ERROR, "Rpc session is null");

    const uint64_t exchange = clientState_ != nullptr ? clientState_->BeginExchange() : 0;
    UrmaHandshakeReqPb req;
    std::string senderAddStr = hostPort_.ToString();
    RETURN_IF_NOT_OK(ConstructHandshakePb(senderAddStr, req, firstClientEntityId_));
    RETURN_IF_NOT_OK(brpcSession_->WorkerWorkerExchangeUrmaConnectInfo(opts, req, rsp));
    if (!rsp.has_hand_shake()) {
        const HostPort sender(req.address().host(), req.address().port());
        CHECK_FAIL_RETURN_STATUS(sender != hostPort_ || !req.client_id().empty(), K_INVALID,
                                 "Cannot use the local URMA handshake as a remote exchange");
    }
    if (finalize_) {
        return finalize_(exchange, rsp);
    }
    return rsp.has_hand_shake() ? FinalizeOutboundConnection(rsp) : Status::OK();
}
}  // namespace object_cache
}  // namespace datasystem
