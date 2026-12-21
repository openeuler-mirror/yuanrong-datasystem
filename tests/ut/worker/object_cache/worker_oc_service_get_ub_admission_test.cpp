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

#include <gtest/gtest.h>

#include <list>
#include <optional>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "datasystem/common/object_cache/peer_ub_admission.h"
#include "datasystem/common/object_cache/provider_ub_failure_detail.h"
#include "datasystem/common/object_cache/ub_health_summary_codec.h"
#include "datasystem/common/object_cache/urma_fallback_tcp_limiter.h"
#include "datasystem/common/rpc/brpc_status_util.h"
#include "datasystem/common/flags/flags.h"
#include "datasystem/common/util/raii.h"

DS_DECLARE_bool(enable_urma);
DS_DECLARE_bool(enable_transport_fallback);
#define private public
#include "datasystem/worker/object_cache/service/worker_oc_service_get_impl.h"
#include "datasystem/worker/object_cache/worker_worker_oc_service_impl.h"
#undef private

DS_DECLARE_bool(enable_transport_fallback);

namespace datasystem {
namespace object_cache {
namespace {
const HostPort LOCAL_WORKER("192.0.2.20", 18480);
const HostPort DATA_WORKER("192.0.2.21", 18481);
const HostPort CLIENT_WRITEBACK_ENDPOINT("192.0.2.22", 18481);
const HostPort REMOTE_GET_ENDPOINT("192.0.2.23", 18481);

WorkerOcServiceCrudParam BuildGetParam(WorkerRequestManager &requestManager, std::shared_ptr<ObjectTable> objectTable)
{
    return WorkerOcServiceCrudParam{
        .workerMasterApiManager = nullptr,
        .workerRequestManager = requestManager,
        .memoryRefTable = nullptr,
        .objectTable = std::move(objectTable),
        .evictionManager = nullptr,
        .workerDevOcManager = nullptr,
        .asyncPersistenceDelManager = nullptr,
        .asyncSendManager = nullptr,
        .kvEventPublisher = {},
        .metadataSize = 0,
        .persistenceApi = nullptr,
        .metadataRouteResolver = nullptr,
        .endpointPolicy = nullptr,
        .exitRequested = nullptr,
        .metadataRpcObserver = {},
        .allowDirectoryLag = false,
        .metadataRpcFailureReported = {} };
}

Status CheckRemoteReadAdmission(WorkerOcServiceGetImpl &impl, const HostPort &worker,
                                WorkerOcServiceGetImpl::ReadTransportFallback fallback, bool &useFastTransport)
{
    return impl.CheckRemoteReadAdmission(worker.ToString(), fallback, useFastTransport);
}
}  // namespace

TEST(WorkerOcServiceGetUbAdmissionTest, MissingTopologyCannotMatchExpiredPeerSnapshot)
{
    cluster::TopologySnapshotState snapshots;
    cluster::MembershipEndpointView membership(snapshots);
    worker::MetadataRouteResolver resolver(nullptr);
    ObjectEndpointPolicy policy(resolver, membership);
    WorkerRequestManager requestManager;
    auto param = BuildGetParam(requestManager, std::make_shared<ObjectTable>());
    param.endpointPolicy = &policy;
    WorkerOcServiceGetImpl impl(param, nullptr, nullptr, nullptr, LOCAL_WORKER, nullptr, nullptr);
    {
        WorkerOcServiceGetImpl::TbbTransportStubTable::accessor entry;
        ASSERT_TRUE(impl.transportApiTable_.insert(entry, DATA_WORKER.ToString()));
        entry->second.api = std::make_shared<WorkerRemoteWorkerTransApi>(DATA_WORKER);
    }
    std::shared_ptr<WorkerRemoteWorkerTransApi> api;
    EXPECT_EQ(impl.GetPeerTransportApi(DATA_WORKER, api).GetCode(), K_NOT_READY);
    EXPECT_EQ(api, nullptr);
}

TEST(WorkerOcServiceGetUbAdmissionTest, RequesterAllDownHonorsTcpFallbackPolicyUntilPartialRecovery)
{
    const bool previousUrma = FLAGS_enable_urma;
    const bool previousFallback = FLAGS_enable_transport_fallback;
    Raii restore([previousUrma, previousFallback] {
        FLAGS_enable_urma = previousUrma;
        FLAGS_enable_transport_fallback = previousFallback;
    });
    FLAGS_enable_urma = true;
    auto admission = std::make_shared<PeerUbAdmission>(UbPortHealthVerificationMode::VERIFIED_PORT_HEALTH);
    admission->SetSelfWorker(LOCAL_WORKER);
    WorkerRequestManager requestManager;
    auto param = BuildGetParam(requestManager, std::make_shared<ObjectTable>());
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, LOCAL_WORKER, nullptr, admission);
    ASSERT_TRUE(admission->ApplyPortHealth(
        LOCAL_WORKER, UbPortHealthSummary{ true, 4, 4, 1, false }, UbPortHealthEvidenceSource::PASSIVE_SUMMARY));
    FLAGS_enable_transport_fallback = true;
    bool useFastTransport = true;
    EXPECT_TRUE(CheckRemoteReadAdmission(getImpl, DATA_WORKER, WorkerOcServiceGetImpl::ReadTransportFallback::ALLOWED,
                                         useFastTransport)
                    .IsOk());
    EXPECT_TRUE(useFastTransport);
    FLAGS_enable_transport_fallback = false;
    const auto isolatedCode = IsUrmaEnabled() ? K_URMA_WORKER_UNAVAILABLE : K_OK;
    constexpr size_t blockedRequests = 32;
    for (size_t i = 0; i < blockedRequests; ++i) {
        useFastTransport = true;
        EXPECT_EQ(CheckRemoteReadAdmission(getImpl, DATA_WORKER,
                                           WorkerOcServiceGetImpl::ReadTransportFallback::FORBIDDEN, useFastTransport)
                      .GetCode(),
                  isolatedCode);
    }
    ASSERT_TRUE(admission->ApplyPortHealth(
        LOCAL_WORKER, UbPortHealthSummary{ true, 4, 3, 2, false }, UbPortHealthEvidenceSource::PASSIVE_SUMMARY));
    useFastTransport = true;
    EXPECT_TRUE(CheckRemoteReadAdmission(getImpl, DATA_WORKER, WorkerOcServiceGetImpl::ReadTransportFallback::FORBIDDEN,
                                         useFastTransport)
                    .IsOk());
    EXPECT_TRUE(useFastTransport);
}

TEST(WorkerOcServiceGetUbAdmissionTest, ProviderCqe9RequestsRequesterSelfVerification)
{
    auto admission = std::make_shared<PeerUbAdmission>(UbPortHealthVerificationMode::VERIFIED_PORT_HEALTH);
    admission->SetSelfWorker(LOCAL_WORKER);
    uint32_t selfQueries = 0;
    admission->SetSelfPortHealthRefreshTrigger([&selfQueries] { ++selfQueries; });
    WorkerRequestManager requestManager;
    auto param = BuildGetParam(requestManager, std::make_shared<ObjectTable>());
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, LOCAL_WORKER, nullptr, admission);
    GetObjectRemoteRspPb response;
    FillProviderUbFailureDetail(Status(K_URMA_ERROR, "requester ACK timeout"), LOCAL_WORKER.ToString(),
                                DATA_WORKER.ToString(), std::nullopt, URMA_REMOTE_ACK_TIMEOUT_STATUS,
                                *response.mutable_provider_ub_failure_detail());

    getImpl.ReportRemoteReadOutcome(DATA_WORKER.ToString(), response, "worker_get");

    EXPECT_EQ(selfQueries, 1u);
    ASSERT_TRUE(admission->GetState(LOCAL_WORKER).has_value());
    EXPECT_EQ(admission->GetState(LOCAL_WORKER)->state, UbAdmissionState::SUSPECT);
    EXPECT_FALSE(admission->GetState(DATA_WORKER).has_value());
}

TEST(WorkerOcServiceGetUbAdmissionTest, UnavailableDataWorkerReadSourcePreservesBoundedFallbackContext)
{
    const bool oldTransportFallback = FLAGS_enable_transport_fallback;
    Raii restoreFlag([oldTransportFallback]() { FLAGS_enable_transport_fallback = oldTransportFallback; });
    auto admission = std::make_shared<PeerUbAdmission>();
    UbOpOutcome outcome{ DATA_WORKER, UbOperationKind::WORKER_REMOTE_GET_WRITEBACK,
                         Status(K_URMA_ERROR, "remote get writeback failed") };
    outcome.providerStatus = 4;
    admission->ReportOutcome(outcome);

    WorkerRequestManager requestManager;
    auto objectTable = std::make_shared<ObjectTable>();
    auto param = BuildGetParam(requestManager, objectTable);
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, LOCAL_WORKER, nullptr, admission);

    FLAGS_enable_transport_fallback = false;
    bool useFastTransport = true;
    auto rc = CheckRemoteReadAdmission(getImpl, DATA_WORKER, WorkerOcServiceGetImpl::ReadTransportFallback::FORBIDDEN,
                                       useFastTransport);

    ASSERT_TRUE(rc.IsError());
    EXPECT_EQ(rc.GetCode(), StatusCode::K_URMA_DATA_WORKER_UNAVAILABLE);
    FLAGS_enable_transport_fallback = true;
    useFastTransport = true;
    rc = CheckRemoteReadAdmission(getImpl, DATA_WORKER, WorkerOcServiceGetImpl::ReadTransportFallback::FORBIDDEN,
                                  useFastTransport);
    EXPECT_EQ(rc.GetCode(), StatusCode::K_URMA_DATA_WORKER_UNAVAILABLE);
    EXPECT_TRUE(useFastTransport);
    EXPECT_TRUE(CheckRemoteReadAdmission(getImpl, DATA_WORKER, WorkerOcServiceGetImpl::ReadTransportFallback::ALLOWED,
                                         useFastTransport)
                    .IsOk());
    EXPECT_TRUE(useFastTransport);
}

TEST(WorkerOcServiceGetUbAdmissionTest, HealthyOrdinaryTcpReadRemainsOrdinaryTcp)
{
    auto admission = std::make_shared<PeerUbAdmission>();
    WorkerRequestManager requestManager;
    auto param = BuildGetParam(requestManager, std::make_shared<ObjectTable>());
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, LOCAL_WORKER, nullptr, admission);

    bool useFastTransport = false;
    EXPECT_TRUE(CheckRemoteReadAdmission(getImpl, DATA_WORKER, WorkerOcServiceGetImpl::ReadTransportFallback::ALLOWED,
                                         useFastTransport)
                    .IsOk());
    EXPECT_FALSE(useFastTransport);
}

TEST(WorkerOcServiceGetUbAdmissionTest, RemoteGetWritebackRejectsUnavailableTargetBeforeSend)
{
    PeerUbAdmission admission;
    EXPECT_TRUE(WorkerWorkerOCServiceImpl::CheckRemoteGetWriteTarget(
        &admission, DATA_WORKER, REMOTE_GET_ENDPOINT).IsOk());

    UbHealthSummary summary;
    summary.worker = REMOTE_GET_ENDPOINT;
    summary.incarnation = "requester-incarnation";
    summary.epoch = 1;
    summary.writable = false;
    summary.state = UbAdmissionState::UNAVAILABLE;
    summary.reason = UbFailureClass::PORT_UNAVAILABLE_ERROR4;
    summary.lastStatusCode = StatusCode::K_URMA_ERROR;
    admission.ReplaceGlobalSummaries({ summary });

    auto rc = WorkerWorkerOCServiceImpl::CheckRemoteGetWriteTarget(
        &admission, DATA_WORKER, REMOTE_GET_ENDPOINT);

    ASSERT_TRUE(rc.IsError());
    EXPECT_EQ(rc.GetCode(), StatusCode::K_URMA_WORKER_UNAVAILABLE);
    EXPECT_TRUE(WorkerWorkerOCServiceImpl::CheckRemoteGetWriteTarget(
        nullptr, DATA_WORKER, REMOTE_GET_ENDPOINT).IsOk());
}

TEST(WorkerOcServiceGetUbAdmissionTest, EmptyBatchResponsePreservesRequestError)
{
    WorkerRequestManager requestManager;
    auto param = BuildGetParam(requestManager, std::make_shared<ObjectTable>());
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, LOCAL_WORKER, nullptr, nullptr);
    Status checkConnectStatus;
    std::list<WorkerOcServiceGetImpl::GetObjectInfo> infos;
    BatchGetObjectRemoteRspPb rsp;
    std::vector<RpcMessage> payloads;
    std::vector<std::string> successIds;
    std::vector<ReadKey> needRetryIds;
    std::unordered_set<std::string> failedIds;
    std::list<WorkerOcServiceGetImpl::GetObjectInfo> failedInfos;
    bool dataSizeChange = false;
    Status requestError(K_RPC_UNAVAILABLE, "batch request failed before per-object handling");

    auto rc = getImpl.ProcessBatchResponse(DATA_WORKER.ToString(), checkConnectStatus, infos, nullptr, requestError,
                                           rsp, payloads, successIds, needRetryIds, failedIds, failedInfos,
                                           dataSizeChange);

    EXPECT_EQ(rc, requestError);
}

TEST(WorkerOcServiceGetUbAdmissionTest, LegacyRemoteReadFailureDoesNotHardQuarantineDataWorker)
{
    auto admission = std::make_shared<PeerUbAdmission>();

    WorkerRequestManager requestManager;
    auto objectTable = std::make_shared<ObjectTable>();
    auto param = BuildGetParam(requestManager, objectTable);
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, LOCAL_WORKER, nullptr, admission);

    getImpl.ReportRemoteReadOutcome(DATA_WORKER.ToString(), Status(K_URMA_ERROR, "remote get failed"), "unit_test");

    bool useFastTransport = true;
    auto rc = CheckRemoteReadAdmission(getImpl, DATA_WORKER, WorkerOcServiceGetImpl::ReadTransportFallback::FORBIDDEN,
                                       useFastTransport);
    ASSERT_TRUE(rc.IsOk()) << rc.ToString();
    EXPECT_FALSE(admission->GetState(DATA_WORKER).has_value());
}

TEST(WorkerOcServiceGetUbAdmissionTest, RemoteReadRpcTimeoutDoesNotHardQuarantineDataWorker)
{
    auto admission = std::make_shared<PeerUbAdmission>();

    WorkerRequestManager requestManager;
    auto objectTable = std::make_shared<ObjectTable>();
    auto param = BuildGetParam(requestManager, objectTable);
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, LOCAL_WORKER, nullptr, admission);

    getImpl.ReportRemoteReadOutcome(DATA_WORKER.ToString(), Status(K_RPC_DEADLINE_EXCEEDED, "remote get rpc timeout"),
                                    "rpc_timeout");

    bool useFastTransport = true;
    auto rc = CheckRemoteReadAdmission(getImpl, DATA_WORKER, WorkerOcServiceGetImpl::ReadTransportFallback::FORBIDDEN,
                                       useFastTransport);
    ASSERT_TRUE(rc.IsOk()) << rc.ToString();
    auto state = admission->GetState(DATA_WORKER);
    ASSERT_TRUE(state.has_value());
    EXPECT_EQ(state->state, UbAdmissionState::SUSPECT);
}

TEST(WorkerOcServiceGetUbAdmissionTest, RequesterConnectFailureDoesNotHardBlockWithoutProviderDetail)
{
    auto admission = std::make_shared<PeerUbAdmission>();
    WorkerRequestManager requestManager;
    auto param = BuildGetParam(requestManager, std::make_shared<ObjectTable>());
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, LOCAL_WORKER, nullptr, admission);

    getImpl.ReportRemoteReadOutcome(DATA_WORKER.ToString(), Status(K_URMA_CONNECT_FAILED, "requester connect failed"),
                                    "requester_connect");

    bool useFastTransport = true;
    EXPECT_TRUE(CheckRemoteReadAdmission(getImpl, DATA_WORKER, WorkerOcServiceGetImpl::ReadTransportFallback::FORBIDDEN,
                                         useFastTransport)
                    .IsOk());
    EXPECT_FALSE(admission->GetState(DATA_WORKER).has_value());
}

TEST(WorkerOcServiceGetUbAdmissionTest, ClientGetResponseCarriesStructuredProviderUbFailure)
{
    GetRspPb rsp;
    auto *detail = rsp.mutable_provider_ub_failure_detail();
    detail->set_status_code(K_URMA_ERROR);
    detail->set_provider_status(4);
    detail->set_cqe_status(4);
    detail->set_has_provider_status(true);
    detail->set_has_cqe_status(true);
    detail->set_failed_endpoint(CLIENT_WRITEBACK_ENDPOINT.ToString());
    detail->set_failure_side("provider_local_ub_write");
    detail->set_operator_worker(DATA_WORKER.ToString());

    EXPECT_EQ(rsp.provider_ub_failure_detail().status_code(), K_URMA_ERROR);
    EXPECT_EQ(rsp.provider_ub_failure_detail().provider_status(), 4);
    EXPECT_EQ(rsp.provider_ub_failure_detail().cqe_status(), 4);
    EXPECT_TRUE(rsp.provider_ub_failure_detail().has_provider_status());
    EXPECT_TRUE(rsp.provider_ub_failure_detail().has_cqe_status());
    EXPECT_EQ(rsp.provider_ub_failure_detail().failed_endpoint(), CLIENT_WRITEBACK_ENDPOINT.ToString());
    EXPECT_EQ(rsp.provider_ub_failure_detail().failure_side(), "provider_local_ub_write");
    EXPECT_EQ(rsp.provider_ub_failure_detail().operator_worker(), DATA_WORKER.ToString());
}

TEST(WorkerOcServiceGetUbAdmissionTest, RemoteGetResponseCarriesStructuredProviderUbFailure)
{
    GetObjectRemoteRspPb rsp;
    auto *detail = rsp.mutable_provider_ub_failure_detail();
    detail->set_status_code(K_URMA_ERROR);
    detail->set_provider_status(4);
    detail->set_cqe_status(4);
    detail->set_has_provider_status(true);
    detail->set_has_cqe_status(true);
    detail->set_failed_endpoint(REMOTE_GET_ENDPOINT.ToString());
    detail->set_failure_side("provider_local_ub_write");
    detail->set_operator_worker(DATA_WORKER.ToString());

    EXPECT_EQ(rsp.provider_ub_failure_detail().status_code(), K_URMA_ERROR);
    EXPECT_EQ(rsp.provider_ub_failure_detail().provider_status(), 4);
    EXPECT_EQ(rsp.provider_ub_failure_detail().cqe_status(), 4);
    EXPECT_TRUE(rsp.provider_ub_failure_detail().has_provider_status());
    EXPECT_TRUE(rsp.provider_ub_failure_detail().has_cqe_status());
    EXPECT_EQ(rsp.provider_ub_failure_detail().failed_endpoint(), REMOTE_GET_ENDPOINT.ToString());
    EXPECT_EQ(rsp.provider_ub_failure_detail().failure_side(), "provider_local_ub_write");
    EXPECT_EQ(rsp.provider_ub_failure_detail().operator_worker(), DATA_WORKER.ToString());
}

TEST(WorkerOcServiceGetUbAdmissionTest, ProviderFailureHelperEncodesAvailableRawStatus)
{
    ProviderUbFailureDetailPb detail;

    FillProviderUbFailureDetail(Status(K_URMA_ERROR, "provider write failed"), REMOTE_GET_ENDPOINT.ToString(),
                                DATA_WORKER.ToString(), 4, 4, detail);

    EXPECT_EQ(detail.status_code(), K_URMA_ERROR);
    EXPECT_EQ(detail.message(), "provider write failed");
    EXPECT_TRUE(detail.has_provider_status());
    EXPECT_TRUE(detail.has_cqe_status());
    EXPECT_EQ(detail.provider_status(), 4);
    EXPECT_EQ(detail.cqe_status(), 4);
    EXPECT_EQ(detail.failed_endpoint(), REMOTE_GET_ENDPOINT.ToString());
    EXPECT_EQ(detail.failure_side(), PROVIDER_LOCAL_UB_WRITE_FAILURE_SIDE);
    EXPECT_EQ(detail.operator_worker(), DATA_WORKER.ToString());
}

TEST(WorkerOcServiceGetUbAdmissionTest, ProviderFailureDetailTracksFallbackLimiterWrappedStatus)
{
    const Status providerFailure(K_URMA_ERROR, "provider write failed");
    ProviderUbFailureDetailPb detail;
    FillProviderUbFailureDetail(providerFailure, REMOTE_GET_ENDPOINT.ToString(), DATA_WORKER.ToString(), 4, 4, detail);
    std::atomic<uint64_t> pendingBytes{ 0 };
    UrmaFallbackTcpLimiter::Ticket ticket;
    auto wrappedStatus =
        UrmaFallbackTcpLimiter::TryAcquire(pendingBytes, UrmaFallbackTcpLimiter::kMaxSinglePayloadBytes,
                                           providerFailure, "worker->client", ticket);

    ASSERT_TRUE(wrappedStatus.IsError());
    UpdateProviderUbFailureDetailForWrappedStatus(providerFailure, wrappedStatus, detail);

    EXPECT_EQ(detail.status_code(), wrappedStatus.GetCode());
    EXPECT_EQ(detail.message(), wrappedStatus.GetMsg());
    EXPECT_EQ(detail.failed_endpoint(), REMOTE_GET_ENDPOINT.ToString());
    EXPECT_EQ(detail.operator_worker(), DATA_WORKER.ToString());
    EXPECT_TRUE(detail.has_provider_status());
    EXPECT_TRUE(detail.has_cqe_status());
    EXPECT_EQ(detail.provider_status(), 4);
    EXPECT_EQ(detail.cqe_status(), 4);
}

TEST(WorkerOcServiceGetUbAdmissionTest, WrappedStatusDoesNotRewriteMismatchedProviderFailureDetail)
{
    const Status providerFailure(K_URMA_ERROR, "provider write failed");
    ProviderUbFailureDetailPb detail;
    FillProviderUbFailureDetail(Status(K_URMA_ERROR, "another provider failure"), REMOTE_GET_ENDPOINT.ToString(),
                                DATA_WORKER.ToString(), 4, 4, detail);
    const Status wrappedStatus(K_URMA_ERROR, "provider write failed, fallback rejected");

    UpdateProviderUbFailureDetailForWrappedStatus(providerFailure, wrappedStatus, detail);

    EXPECT_EQ(detail.message(), "another provider failure");
}

TEST(WorkerOcServiceGetUbAdmissionTest, DecoderRejectsLegacyOrUntrustedFailureDetail)
{
    ProviderUbFailureDetailPb empty;
    EXPECT_FALSE(DecodeProviderUbFailureDetail(empty, DATA_WORKER, UbOperationKind::WORKER_REMOTE_GET_WRITEBACK,
                                               "legacy_response")
                     .has_value());

    ProviderUbFailureDetailPb untrusted;
    FillProviderUbFailureDetail(Status(K_URMA_ERROR, "provider write failed"), REMOTE_GET_ENDPOINT.ToString(),
                                DATA_WORKER.ToString(), 4, 4, untrusted);
    untrusted.set_failure_side("requester_local_failure");
    EXPECT_FALSE(DecodeProviderUbFailureDetail(untrusted, DATA_WORKER, UbOperationKind::WORKER_REMOTE_GET_WRITEBACK,
                                               "untrusted_response")
                     .has_value());

    FillProviderUbFailureDetail(Status(K_URMA_ERROR, "provider write failed"), REMOTE_GET_ENDPOINT.ToString(),
                                LOCAL_WORKER.ToString(), 4, 4, untrusted);
    EXPECT_FALSE(DecodeProviderUbFailureDetail(untrusted, DATA_WORKER, UbOperationKind::WORKER_REMOTE_GET_WRITEBACK,
                                               "mismatched_operator")
                     .has_value());
}

TEST(WorkerOcServiceGetUbAdmissionTest, ExplicitRemoteGetDetailMarksProviderUnavailable)
{
    auto admission = std::make_shared<PeerUbAdmission>();
    WorkerRequestManager requestManager;
    auto param = BuildGetParam(requestManager, std::make_shared<ObjectTable>());
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, LOCAL_WORKER, nullptr, admission);
    GetObjectRemoteRspPb rsp;
    FillProviderUbFailureDetail(Status(K_URMA_ERROR, "provider write failed"), LOCAL_WORKER.ToString(),
                                DATA_WORKER.ToString(), 4, 4, *rsp.mutable_provider_ub_failure_detail());

    getImpl.ReportRemoteReadOutcome(DATA_WORKER.ToString(), rsp, "remote_get_response");

    bool useFastTransport = true;
    EXPECT_EQ(CheckRemoteReadAdmission(getImpl, DATA_WORKER, WorkerOcServiceGetImpl::ReadTransportFallback::FORBIDDEN,
                                       useFastTransport)
                  .GetCode(),
              K_URMA_DATA_WORKER_UNAVAILABLE);
}

TEST(WorkerOcServiceGetUbAdmissionTest, HealthyRemoteGetSidecarsNotifyWithoutFailureDetail)
{
    auto admission = std::make_shared<PeerUbAdmission>();
    WorkerRequestManager requestManager;
    auto param = BuildGetParam(requestManager, std::make_shared<ObjectTable>());
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, LOCAL_WORKER, nullptr, admission);
    std::vector<UbHealthSummary> observed;
    getImpl.SetRemoteUbHealthSummaryObserver(
        [&observed](const UbHealthSummary &summary) { observed.emplace_back(summary); });
    UbHealthSummary summary;
    summary.worker = DATA_WORKER;
    summary.incarnation = "data-worker-incarnation";
    summary.portHealth = UbPortHealthSummary{ true, 4, 0, 1, false };
    GetObjectRemoteRspPb single;
    EncodeUbHealthSummary(summary, *single.mutable_ub_health_summary());
    BatchGetObjectRemoteRspPb batch;
    EncodeUbHealthSummary(summary, *batch.mutable_ub_health_summary());

    getImpl.ReportRemoteReadOutcome(DATA_WORKER.ToString(), single, "remote_get_response");
    getImpl.ReportRemoteReadOutcome(DATA_WORKER.ToString(), batch, "batch_remote_get_response");

    ASSERT_EQ(observed.size(), 2u);
    EXPECT_EQ(observed.front().worker, DATA_WORKER);
    EXPECT_FALSE(admission->GetState(DATA_WORKER).has_value());
}

TEST(WorkerOcServiceGetUbAdmissionTest, SingleRemoteGetErrorResponseFormsObservationBeforeReturningFailure)
{
    auto admission = std::make_shared<PeerUbAdmission>();
    WorkerRequestManager requestManager;
    auto param = BuildGetParam(requestManager, std::make_shared<ObjectTable>());
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, LOCAL_WORKER, nullptr, admission);
    GetObjectRemoteRspPb rsp;
    const Status providerRc(K_URMA_ERROR, "provider write failed");
    FillProviderUbFailureDetail(providerRc, LOCAL_WORKER.ToString(), DATA_WORKER.ToString(), 5, 4,
                                *rsp.mutable_provider_ub_failure_detail());

    ASSERT_TRUE(WorkerWorkerOCServiceImpl::TryEncodeProviderUbFailureResponse(providerRc, rsp));
    auto rc = getImpl.ProcessRemoteReadResponse(DATA_WORKER.ToString(), rsp, "remote_get_response");

    EXPECT_EQ(rc.GetCode(), K_URMA_ERROR);
    EXPECT_EQ(rsp.error().error_code(), K_URMA_ERROR);
    EXPECT_EQ(rsp.error().error_msg(), providerRc.GetMsg());
    bool useFastTransport = true;
    EXPECT_EQ(CheckRemoteReadAdmission(getImpl, DATA_WORKER, WorkerOcServiceGetImpl::ReadTransportFallback::FORBIDDEN,
                                       useFastTransport)
                  .GetCode(),
              K_URMA_DATA_WORKER_UNAVAILABLE);
}

TEST(WorkerOcServiceGetUbAdmissionTest, BatchRemoteGetUsesPerResponseFailureDetail)
{
    auto admission = std::make_shared<PeerUbAdmission>();
    WorkerRequestManager requestManager;
    auto param = BuildGetParam(requestManager, std::make_shared<ObjectTable>());
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, LOCAL_WORKER, nullptr, admission);
    BatchGetObjectRemoteRspPb rsp;
    rsp.add_responses();
    auto *failed = rsp.add_responses();
    FillProviderUbFailureDetail(Status(K_URMA_ERROR, "provider write failed"), LOCAL_WORKER.ToString(),
                                DATA_WORKER.ToString(), 4, 4, *failed->mutable_provider_ub_failure_detail());

    getImpl.ReportRemoteReadOutcome(DATA_WORKER.ToString(), rsp, "batch_remote_get_response");

    bool useFastTransport = true;
    EXPECT_EQ(CheckRemoteReadAdmission(getImpl, DATA_WORKER, WorkerOcServiceGetImpl::ReadTransportFallback::FORBIDDEN,
                                       useFastTransport)
                  .GetCode(),
              K_URMA_DATA_WORKER_UNAVAILABLE);
}

TEST(WorkerOcServiceGetUbAdmissionTest, BatchTransportFailureMarksEveryCoveredResponse)
{
    BatchGetObjectRemoteRspPb rsp;
    rsp.add_responses();
    rsp.add_responses();
    rsp.add_responses();
    const Status failure(K_URMA_ERROR, "shared batch write failed");

    WorkerWorkerOCServiceImpl::SetBatchResponseError(rsp, 1, 2, failure);

    EXPECT_EQ(rsp.responses(0).error().error_code(), K_OK);
    EXPECT_EQ(rsp.responses(1).error().error_code(), K_URMA_ERROR);
    EXPECT_EQ(rsp.responses(1).error().error_msg(), failure.GetMsg());
    EXPECT_EQ(rsp.responses(2).error().error_code(), K_URMA_ERROR);
    EXPECT_EQ(rsp.responses(2).error().error_msg(), failure.GetMsg());
}

TEST(WorkerOcServiceGetUbAdmissionTest, ClientWritebackDetailDecodesAsClientGetOutcome)
{
    GetRspPb rsp;
    FillProviderUbFailureDetail(Status(K_URMA_ERROR, "provider write failed"), CLIENT_WRITEBACK_ENDPOINT.ToString(),
                                DATA_WORKER.ToString(), 4, 4, *rsp.mutable_provider_ub_failure_detail());

    auto outcome = DecodeProviderUbFailureDetail(rsp.provider_ub_failure_detail(), DATA_WORKER,
                                                 UbOperationKind::CLIENT_GET_WRITEBACK, "client_get_response");

    ASSERT_TRUE(outcome.has_value());
    EXPECT_EQ(outcome->peer, DATA_WORKER);
    EXPECT_EQ(outcome->op, UbOperationKind::CLIENT_GET_WRITEBACK);
    EXPECT_EQ(outcome->status.GetCode(), K_URMA_ERROR);
    ASSERT_TRUE(outcome->providerStatus.has_value());
    ASSERT_TRUE(outcome->cqeStatus.has_value());
    EXPECT_EQ(*outcome->providerStatus, 4);
    EXPECT_EQ(*outcome->cqeStatus, 4);
}

TEST(WorkerOcServiceGetUbAdmissionTest, GetRequestRecordsWorkerToClientProviderFailure)
{
    GetRequest request(AccessRecorderKey::DS_POSIX_GET, DATA_WORKER);
    request.ubUrmaInfo_.mutable_request_address()->set_host(CLIENT_WRITEBACK_ENDPOINT.Host());
    request.ubUrmaInfo_.mutable_request_address()->set_port(CLIENT_WRITEBACK_ENDPOINT.Port());
    GetRspPb rsp;
    UrmaWriteFailure failure{ .providerStatus = 4, .cqeStatus = 9 };

    request.RecordProviderUbWriteFailure(Status(K_URMA_ERROR, "client writeback failed"), rsp, &failure);

    ASSERT_TRUE(rsp.has_provider_ub_failure_detail());
    EXPECT_EQ(rsp.provider_ub_failure_detail().failed_endpoint(), CLIENT_WRITEBACK_ENDPOINT.ToString());
    EXPECT_EQ(rsp.provider_ub_failure_detail().operator_worker(), DATA_WORKER.ToString());
    EXPECT_TRUE(rsp.provider_ub_failure_detail().has_provider_status());
    EXPECT_TRUE(rsp.provider_ub_failure_detail().has_cqe_status());
    EXPECT_EQ(rsp.provider_ub_failure_detail().provider_status(), 4);
    EXPECT_EQ(rsp.provider_ub_failure_detail().cqe_status(), 9);
}

TEST(WorkerOcServiceGetUbAdmissionTest, ClientWritebackDetailUsesClientIdentityWhenUrmaAddressIsEmpty)
{
    GetRequest request(AccessRecorderKey::DS_POSIX_GET, DATA_WORKER);
    request.clientId_ = ClientKey::Intern("client-without-urma-host-port");
    GetRspPb rsp;
    UrmaWriteFailure failure{ .providerStatus = 4, .cqeStatus = 4 };

    request.RecordProviderUbWriteFailure(Status(K_URMA_ERROR, "client writeback failed"), rsp, &failure);

    ASSERT_TRUE(rsp.has_provider_ub_failure_detail());
    EXPECT_EQ(rsp.provider_ub_failure_detail().failed_endpoint(), "client_id=client-without-urma-host-port");
    auto outcome = DecodeProviderUbFailureDetail(rsp.provider_ub_failure_detail(), DATA_WORKER,
                                                 UbOperationKind::CLIENT_GET_WRITEBACK, "client_get_response");
    ASSERT_TRUE(outcome.has_value());
    ASSERT_TRUE(outcome->cqeStatus.has_value());
    EXPECT_EQ(*outcome->cqeStatus, 4);
}

TEST(WorkerOcServiceGetUbAdmissionTest, GetRequestAttachesOnlyMatchingObjectProviderFailure)
{
    GetRequest request(AccessRecorderKey::DS_POSIX_GET, DATA_WORKER);
    request.rawObjectKeys_ = { "first", "second" };
    request.objects_.emplace("first", GetObjInfo{});
    request.objects_.emplace("second", GetObjInfo{});
    ProviderUbFailureDetailPb first;
    FillProviderUbFailureDetail(Status(K_URMA_ERROR, "first provider failure"), CLIENT_WRITEBACK_ENDPOINT.ToString(),
                                DATA_WORKER.ToString(), std::nullopt, 4, first);
    ProviderUbFailureDetailPb second;
    FillProviderUbFailureDetail(Status(K_URMA_CONNECT_FAILED, "second provider failure"),
                                REMOTE_GET_ENDPOINT.ToString(), DATA_WORKER.ToString(), 5, 5, second);

    request.RecordRemoteProviderUbFailure("first", Status(K_URMA_ERROR, "first provider failure"), first);
    request.RecordRemoteProviderUbFailure("second", Status(K_URMA_CONNECT_FAILED, "second provider failure"), second);

    GetRspPb rsp;
    request.AttachRemoteProviderUbFailure(Status(K_URMA_CONNECT_FAILED, "second provider failure"), rsp);

    ASSERT_TRUE(rsp.has_provider_ub_failure_detail());
    EXPECT_EQ(rsp.provider_ub_failure_detail().failed_endpoint(), REMOTE_GET_ENDPOINT.ToString());
    GetRspPb unrelatedRsp;
    request.AttachRemoteProviderUbFailure(Status(K_NOT_FOUND, "unrelated failure"), unrelatedRsp);
    EXPECT_FALSE(unrelatedRsp.has_provider_ub_failure_detail());
}

TEST(WorkerOcServiceGetUbAdmissionTest, ClientWritebackFailureQuarantinesProviderSelfAdmission)
{
    auto admission = std::make_shared<PeerUbAdmission>();
    GetRequest request(AccessRecorderKey::DS_POSIX_GET, DATA_WORKER, admission);
    request.ubUrmaInfo_.mutable_request_address()->set_host(CLIENT_WRITEBACK_ENDPOINT.Host());
    request.ubUrmaInfo_.mutable_request_address()->set_port(CLIENT_WRITEBACK_ENDPOINT.Port());
    GetRspPb rsp;
    UrmaWriteFailure failure{ .providerStatus = 4, .cqeStatus = 4 };

    request.RecordProviderUbWriteFailure(Status(K_URMA_ERROR, "client writeback failed"), rsp, &failure);

    auto self = admission->GetState(DATA_WORKER);
    ASSERT_TRUE(self.has_value());
    EXPECT_EQ(self->state, UbAdmissionState::UNAVAILABLE);
    EXPECT_EQ(self->lastFailureClass, UbFailureClass::PORT_UNAVAILABLE_ERROR4);
}

TEST(WorkerOcServiceGetUbAdmissionTest, Uc4WorkerE4WaitsForVerifiedSelfPortHealth)
{
    auto admission = std::make_shared<PeerUbAdmission>(UbPortHealthVerificationMode::VERIFIED_PORT_HEALTH);
    admission->SetSelfWorker(DATA_WORKER);
    GetRequest request(AccessRecorderKey::DS_POSIX_GET, DATA_WORKER, admission);
    request.ubUrmaInfo_.mutable_request_address()->set_host(CLIENT_WRITEBACK_ENDPOINT.Host());
    request.ubUrmaInfo_.mutable_request_address()->set_port(CLIENT_WRITEBACK_ENDPOINT.Port());
    UrmaWriteFailure failure{ .providerStatus = URMA_PORT_UNAVAILABLE_STATUS,
                              .cqeStatus = URMA_PORT_UNAVAILABLE_STATUS };
    GetRspPb firstRsp;

    request.RecordProviderUbWriteFailure(Status(K_URMA_ERROR, "client writeback failed"), firstRsp, &failure);

    ASSERT_TRUE(firstRsp.has_provider_ub_failure_detail());
    EXPECT_EQ(firstRsp.provider_ub_failure_detail().cqe_status(), URMA_PORT_UNAVAILABLE_STATUS);
    ASSERT_TRUE(admission->GetState(DATA_WORKER).has_value());
    EXPECT_EQ(admission->GetState(DATA_WORKER)->state, UbAdmissionState::SUSPECT);
    EXPECT_TRUE(admission->CheckWriteTarget(DATA_WORKER, UbOperationKind::CLIENT_GET_WRITEBACK).IsOk());

    ASSERT_TRUE(admission->ApplyPortHealth(
        DATA_WORKER, UbPortHealthSummary{ true, 4, 3, 1, false }, UbPortHealthEvidenceSource::PASSIVE_SUMMARY));
    EXPECT_EQ(admission->GetState(DATA_WORKER)->state, UbAdmissionState::AVAILABLE);
    request.RecordProviderUbWriteFailure(Status(K_URMA_ERROR, "client writeback failed again"), firstRsp, &failure);
    EXPECT_EQ(admission->GetState(DATA_WORKER)->state, UbAdmissionState::SUSPECT);

    ASSERT_TRUE(admission->ApplyPortHealth(
        DATA_WORKER, UbPortHealthSummary{ true, 4, 4, 2, false }, UbPortHealthEvidenceSource::PASSIVE_SUMMARY));
    EXPECT_EQ(admission->GetState(DATA_WORKER)->state, UbAdmissionState::UNAVAILABLE);
    EXPECT_EQ(admission->CheckWriteTarget(DATA_WORKER, UbOperationKind::CLIENT_GET_WRITEBACK).GetCode(),
              K_URMA_WORKER_UNAVAILABLE);

    request.ubBufferSize_ = 1;
    GetObjInfo objectInfo;
    uint64_t ubWriteOffset = 0;
    GetRspPb blockedRsp;
    const auto blocked = request.UbWriteHelper("key", 0, 1, 0, nullptr, objectInfo, 0, ubWriteOffset, blockedRsp);
    EXPECT_EQ(blocked.GetCode(), K_URMA_WORKER_UNAVAILABLE);
    EXPECT_EQ(ubWriteOffset, 0u);
}

TEST(WorkerOcServiceGetUbAdmissionTest, ClientAckTimeoutDoesNotQuarantineProvider)
{
    auto admission = std::make_shared<PeerUbAdmission>();
    GetRequest request(AccessRecorderKey::DS_POSIX_GET, DATA_WORKER, admission);
    request.ubUrmaInfo_.mutable_request_address()->set_host(CLIENT_WRITEBACK_ENDPOINT.Host());
    request.ubUrmaInfo_.mutable_request_address()->set_port(CLIENT_WRITEBACK_ENDPOINT.Port());
    GetRspPb rsp;
    UrmaWriteFailure failure{ .cqeStatus = URMA_REMOTE_ACK_TIMEOUT_STATUS };

    request.RecordProviderUbWriteFailure(Status(K_URMA_ERROR, "client ACK timed out"), rsp, &failure);

    EXPECT_FALSE(admission->GetState(DATA_WORKER).has_value());
    EXPECT_FALSE(admission->GetState(CLIENT_WRITEBACK_ENDPOINT).has_value());
    ASSERT_TRUE(rsp.has_provider_ub_failure_detail());
    EXPECT_EQ(rsp.provider_ub_failure_detail().failure_side(), REMOTE_UB_ACK_TIMEOUT_FAILURE_SIDE);
}

TEST(WorkerOcServiceGetUbAdmissionTest, RemoteGetProviderRecordsWorkerToWorkerFailure)
{
    GetObjectRemoteReqPb req;
    req.mutable_urma_info()->mutable_request_address()->set_host(REMOTE_GET_ENDPOINT.Host());
    req.mutable_urma_info()->mutable_request_address()->set_port(REMOTE_GET_ENDPOINT.Port());
    GetObjectRemoteRspPb rsp;
    UrmaWriteFailure failure{ .providerStatus = 4, .cqeStatus = 9 };

    WorkerWorkerOCServiceImpl::RecordProviderUbWriteFailure(req, Status(K_URMA_ERROR, "remote get writeback failed"),
                                                            DATA_WORKER, rsp, &failure);

    ASSERT_TRUE(rsp.has_provider_ub_failure_detail());
    EXPECT_EQ(rsp.provider_ub_failure_detail().failed_endpoint(), REMOTE_GET_ENDPOINT.ToString());
    EXPECT_EQ(rsp.provider_ub_failure_detail().operator_worker(), DATA_WORKER.ToString());
    EXPECT_TRUE(rsp.provider_ub_failure_detail().has_provider_status());
    EXPECT_TRUE(rsp.provider_ub_failure_detail().has_cqe_status());
    EXPECT_EQ(rsp.provider_ub_failure_detail().provider_status(), 4);
    EXPECT_EQ(rsp.provider_ub_failure_detail().cqe_status(), 9);
}

TEST(WorkerOcServiceGetUbAdmissionTest, RemoteGetProviderUsesClientIdWhenRequesterAddressIsEmpty)
{
    constexpr char CLIENT_ID[] = "test-client-id";
    GetObjectRemoteReqPb req;
    req.mutable_urma_info()->set_client_id(CLIENT_ID);
    GetObjectRemoteRspPb rsp;
    UrmaWriteFailure failure{ .cqeStatus = 4 };

    WorkerWorkerOCServiceImpl::RecordProviderUbWriteFailure(req, Status(K_URMA_ERROR, "client writeback failed"),
                                                            DATA_WORKER, rsp, &failure);

    ASSERT_TRUE(rsp.has_provider_ub_failure_detail());
    EXPECT_EQ(rsp.provider_ub_failure_detail().failed_endpoint(), std::string("client_id=") + CLIENT_ID);
    EXPECT_EQ(rsp.provider_ub_failure_detail().operator_worker(), DATA_WORKER.ToString());
    EXPECT_TRUE(rsp.provider_ub_failure_detail().has_cqe_status());
    EXPECT_EQ(rsp.provider_ub_failure_detail().cqe_status(), 4);
}

TEST(WorkerOcServiceGetUbAdmissionTest, RemoteGetWritebackFailureQuarantinesProviderSelfAdmission)
{
    auto admission = std::make_shared<PeerUbAdmission>();
    GetObjectRemoteReqPb req;
    req.mutable_urma_info()->mutable_request_address()->set_host(REMOTE_GET_ENDPOINT.Host());
    req.mutable_urma_info()->mutable_request_address()->set_port(REMOTE_GET_ENDPOINT.Port());
    GetObjectRemoteRspPb rsp;
    UrmaWriteFailure failure{ .providerStatus = 4, .cqeStatus = 4 };

    WorkerWorkerOCServiceImpl::RecordProviderUbWriteFailure(req, Status(K_URMA_ERROR, "writeback failed"), DATA_WORKER,
                                                            rsp, &failure, admission.get());

    auto self = admission->GetState(DATA_WORKER);
    ASSERT_TRUE(self.has_value());
    EXPECT_EQ(self->state, UbAdmissionState::UNAVAILABLE);
    EXPECT_EQ(self->lastFailureClass, UbFailureClass::PORT_UNAVAILABLE_ERROR4);
}

TEST(WorkerOcServiceGetUbAdmissionTest, RemoteGetAckTimeoutQuarantinesRequesterNotProvider)
{
    auto admission = std::make_shared<PeerUbAdmission>();
    GetObjectRemoteReqPb req;
    req.mutable_urma_info()->mutable_request_address()->set_host(REMOTE_GET_ENDPOINT.Host());
    req.mutable_urma_info()->mutable_request_address()->set_port(REMOTE_GET_ENDPOINT.Port());
    GetObjectRemoteRspPb rsp;
    UrmaWriteFailure failure{ .cqeStatus = URMA_REMOTE_ACK_TIMEOUT_STATUS };

    WorkerWorkerOCServiceImpl::RecordProviderUbWriteFailure(
        req, Status(K_URMA_ERROR, "remote ACK timed out"), DATA_WORKER, rsp, &failure, admission.get());

    EXPECT_FALSE(admission->GetState(DATA_WORKER).has_value());
    const auto remote = admission->GetState(REMOTE_GET_ENDPOINT);
    ASSERT_TRUE(remote.has_value());
    EXPECT_EQ(remote->state, UbAdmissionState::UNAVAILABLE);
    EXPECT_EQ(remote->lastFailureClass, UbFailureClass::REMOTE_UNAVAILABLE_ERROR9);
    ASSERT_TRUE(rsp.has_provider_ub_failure_detail());
    EXPECT_EQ(rsp.provider_ub_failure_detail().failure_side(), REMOTE_UB_ACK_TIMEOUT_FAILURE_SIDE);
}

TEST(WorkerOcServiceGetUbAdmissionTest, RemoteAckTimeoutResponseAttributesRequesterNotProvider)
{
    auto admission = std::make_shared<PeerUbAdmission>();
    WorkerRequestManager requestManager;
    auto param = BuildGetParam(requestManager, std::make_shared<ObjectTable>());
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, LOCAL_WORKER, nullptr, admission);
    GetObjectRemoteRspPb rsp;
    FillProviderUbFailureDetail(Status(K_URMA_ERROR, "remote ACK timed out"), LOCAL_WORKER.ToString(),
                                DATA_WORKER.ToString(), std::nullopt, URMA_REMOTE_ACK_TIMEOUT_STATUS,
                                *rsp.mutable_provider_ub_failure_detail());

    getImpl.ReportRemoteReadOutcome(DATA_WORKER.ToString(), rsp, "remote_get_response");

    EXPECT_FALSE(admission->GetState(DATA_WORKER).has_value());
    const auto requester = admission->GetState(LOCAL_WORKER);
    ASSERT_TRUE(requester.has_value());
    EXPECT_EQ(requester->lastFailureClass, UbFailureClass::REMOTE_UNAVAILABLE_ERROR9);
}

TEST(WorkerOcServiceGetUbAdmissionTest, NotifyRemoteGetPropagatesNewSourceProviderError4)
{
    auto admission = std::make_shared<PeerUbAdmission>();
    WorkerRequestManager requestManager;
    auto param = BuildGetParam(requestManager, std::make_shared<ObjectTable>());
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, LOCAL_WORKER, nullptr, admission);
    std::unordered_map<std::string, uint64_t> epochsBefore{ { DATA_WORKER.ToString(), 0 } };
    UbOpOutcome failure(DATA_WORKER, UbOperationKind::WORKER_REMOTE_GET_WRITEBACK,
                        Status(K_URMA_ERROR, "source provider CQE status 4"));
    failure.providerStatus = 4;
    failure.cqeStatus = 4;
    admission->ReportOutcome(failure);
    NotifyRemoteGetRspPb rsp;

    getImpl.AttachNotifyRemoteGetUbFailure(epochsBefore, rsp);

    ASSERT_TRUE(rsp.has_provider_ub_failure_detail());
    EXPECT_EQ(rsp.provider_ub_failure_detail().failed_endpoint(), LOCAL_WORKER.ToString());
    EXPECT_EQ(rsp.provider_ub_failure_detail().operator_worker(), DATA_WORKER.ToString());
    EXPECT_EQ(rsp.provider_ub_failure_detail().provider_status(), 4);
    EXPECT_EQ(rsp.provider_ub_failure_detail().cqe_status(), 4);
}

TEST(WorkerOcServiceGetUbAdmissionTest, NotifyRemoteGetPreservesDirectProviderError4)
{
    auto admission = std::make_shared<PeerUbAdmission>();
    WorkerRequestManager requestManager;
    auto param = BuildGetParam(requestManager, std::make_shared<ObjectTable>());
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, LOCAL_WORKER, nullptr, admission);
    UbOpOutcome failure(DATA_WORKER, UbOperationKind::WORKER_REMOTE_GET_WRITEBACK,
                        Status(K_URMA_ERROR, "inferred provider failure"));
    failure.cqeStatus = 4;
    admission->ReportOutcome(failure);

    ProviderUbFailureDetailPb directDetail;
    FillProviderUbFailureDetail(Status(K_URMA_ERROR, "direct provider failure"), LOCAL_WORKER.ToString(),
                                DATA_WORKER.ToString(), std::nullopt, 4, directDetail);
    std::vector<std::optional<ProviderUbFailureDetailPb>> failureDetails{ std::nullopt, directDetail };
    NotifyRemoteGetRspPb rsp;
    getImpl.CopyFirstNotifyRemoteGetUbFailure(failureDetails, rsp);
    getImpl.AttachNotifyRemoteGetUbFailure({ { DATA_WORKER.ToString(), 0 } }, rsp);

    ASSERT_TRUE(rsp.has_provider_ub_failure_detail());
    EXPECT_EQ(rsp.provider_ub_failure_detail().message(), "direct provider failure");
    EXPECT_EQ(rsp.provider_ub_failure_detail().operator_worker(), DATA_WORKER.ToString());
    EXPECT_EQ(rsp.provider_ub_failure_detail().cqe_status(), 4);
}

TEST(WorkerOcServiceGetUbAdmissionTest, LaterSuccessDoesNotClearBatchError)
{
    Status lastError;
    WorkerOcServiceGetImpl::UpdateLastBatchError(Status(K_URMA_ERROR, "first object failed"), lastError);
    WorkerOcServiceGetImpl::UpdateLastBatchError(Status::OK(), lastError);

    EXPECT_EQ(lastError.GetCode(), K_URMA_ERROR);
    EXPECT_EQ(lastError.GetMsg(), "first object failed");
}

TEST(WorkerOcServiceGetUbAdmissionTest, DelayReleaseOnlyForAmbiguousRemoteWrites)
{
    auto notSent = TryExtractStatusFromControllerError("[E111]Connection refused", ECONNREFUSED);
    EXPECT_FALSE(WorkerOcServiceGetImpl::NeedDelayReleaseRemoteGetShm(Status::OK()));
    EXPECT_FALSE(WorkerOcServiceGetImpl::NeedDelayReleaseRemoteGetShm(Status(K_NOT_FOUND, "not found")));
    EXPECT_TRUE(IsBrpcRequestDefinitelyNotSent(notSent));
    EXPECT_FALSE(WorkerOcServiceGetImpl::NeedDelayReleaseRemoteGetShm(notSent));
    EXPECT_TRUE(WorkerOcServiceGetImpl::NeedDelayReleaseRemoteGetShm(
        Status(K_RPC_DEADLINE_EXCEEDED, "response timeout")));
    EXPECT_TRUE(WorkerOcServiceGetImpl::NeedDelayReleaseRemoteGetShm(Status(K_URMA_ERROR, "write failed")));
}

TEST(WorkerOcServiceGetUbAdmissionTest, RemoteGetRetryCodesDependOnTransport)
{
    const auto &fastTransportRetryCodes = WorkerOcServiceGetImpl::GetRemoteGetRetryCodes(true);
    EXPECT_EQ(fastTransportRetryCodes.count(K_TRY_AGAIN), 1);
    EXPECT_EQ(fastTransportRetryCodes.count(K_URMA_CONNECT_FAILED), 1);
    EXPECT_EQ(fastTransportRetryCodes.count(K_RPC_DEADLINE_EXCEEDED), 0);

    const auto &rpcPayloadRetryCodes = WorkerOcServiceGetImpl::GetRemoteGetRetryCodes(false);
    EXPECT_EQ(rpcPayloadRetryCodes.count(K_TRY_AGAIN), 1);
    EXPECT_EQ(rpcPayloadRetryCodes.count(K_URMA_CONNECT_FAILED), 1);
    EXPECT_EQ(rpcPayloadRetryCodes.count(K_RPC_DEADLINE_EXCEEDED), 1);
    EXPECT_EQ(rpcPayloadRetryCodes.count(K_RPC_UNAVAILABLE), 1);
}
}  // namespace object_cache
}  // namespace datasystem
