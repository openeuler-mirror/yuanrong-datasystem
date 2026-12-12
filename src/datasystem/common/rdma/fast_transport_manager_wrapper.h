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
 * Description: Wrappers for Fast Transport Manager (UrmaManager & UcpManager) logic.
 */

#ifndef DATASYSTEM_COMMON_FAST_TRANSPORT_MANAGER_WRAPPER_H
#define DATASYSTEM_COMMON_FAST_TRANSPORT_MANAGER_WRAPPER_H

#include "datasystem/common/rdma/rdma_util.h"
#include "datasystem/common/object_cache/ub_port_health.h"
#include "datasystem/common/rdma/urma_send_lane.h"
#ifdef USE_URMA
#include "datasystem/common/rdma/urma_manager.h"
#endif
#ifdef USE_RDMA
#include "datasystem/common/rdma/ucp_manager.h"
#endif
#include "datasystem/common/rdma/fast_transport_base.h"
#include "datasystem/common/shared_memory/shm_unit.h"
#include "datasystem/common/util/net_util.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/strings_util.h"
#include "datasystem/protos/meta_transport.pb.h"

namespace datasystem {

bool NeedDelayReleaseShmUnit(const Status &status);

/**
 * @brief Get an unique identifier for connection between device and the remote host.
 * @param[out] commId The uuid in string.
 * @return Status of the call.
 */
Status GetClientCommUuid(std::string &commId);

Status InitClientRoce(int32_t device);

/**
 * @brief Initialize the configured RoCE worker devices.
 */
Status InitializeRemoteH2DManager();

/**
 * @brief Set the fast transport mode for the client.
 * @param[in] fastTransportMode The fast transport mode, e.g. UB.
 * @param[in] transportSize The size of the client transport.
 */
void SetClientFastTransportMode(FastTransportMode fastTransportMode, uint64_t transportSize,
                                bool enablePipelineH2D = false);

/**
 * @brief Set the client process UB NUMA-affinity, source-chip candidate, and inflight feedback policy.
 */
void SetClientUbNumaConfig(bool affinityEnabled, uint32_t rrType, uint32_t srcChipPolicy,
                           uint32_t inflightWrDiffThreshold,
                           const std::string &configSource);

/**
 * @brief Resolve the client process's own address for fast transport identity.
 * @return HostPort built from POD_IP (injected by K8s deploy scripts) with port 0, or an empty
 *         HostPort when POD_IP is absent.
 */
HostPort GetClientFastTransportLocalAddr();

/**
 * @brief Initialize Fast Transport Manager.
 * @param[in] hostport Local address for device lookup and identity. When empty (default),
 *            only local URMA resources are initialized without binding to a specific address.
 *            The empty form is used on the client side for early warmup.
 * @return Status of the call.
 */
Status InitializeFastTransportManager(const HostPort &hostport = HostPort());
Status InitializeClientUrmaRuntime();
Status InitializeUcpRuntime();

/** @brief Reject client Host data APIs only when every local UB port is confirmed BAD. */
Status CheckClientLocalUbPortHealth();

/** @brief Request an asynchronous local port query after a client-side CQE 4. */
void TriggerClientLocalUbPortHealthQuery();

/**
 * @brief Obtain the single monitor owned by the initialized process-local URMA context.
 * @param[out] monitor Shared context monitor; reset when unavailable. Callers must not stop it.
 * @return K_OK, K_NOT_SUPPORTED in a non-URMA build, or K_NOT_READY before runtime initialization.
 */
Status GetLocalUbPortHealthMonitor(std::shared_ptr<UbPortHealthMonitor> &monitor);

/**
 * @brief Verify one established worker UB path with a dedicated one-byte URMA WRITE.
 * @param[in] response Worker handshake response containing the reserved probe address.
 * @param[out] failure Optional raw provider/CQE failure details.
 * @return K_OK only after the probe CQE completes successfully.
 */
Status ProbeUbDataPlane(const UrmaHandshakeRspPb &response, UrmaWriteFailure *failure = nullptr);

/**
 * @brief Remove remote fast transport node in urma and ucp.
 * @param[in] remoteAddress Remote Worker Address.
 * @return Status of the call.
 */
Status RemoveRemoteFastTransportNode(const HostPort &remoteAddress);

/**
 * @brief Remove remote fast transport client in urma.
 * @param[in] clientId The client id.
 * @return Status of the call.
 */
Status RemoveRemoteFastTransportClient(const ClientKey &clientId);

/**
 * @brief Calculate the segment info (address and size) from shared memory unit.
 * @param[in] shmUnit The shared memory unit.
 * @param[in] memoryAddress The actual address of the memory.
 * @param[out] segAddress The segment address.
 * @param[out] segSize The segment size.
 * @return Status of the call.
 */
void GetSegmentInfoFromShmUnit(std::shared_ptr<ShmUnit> shmUnit, uint64_t memoryAddress, uint64_t &segAddress,
                               uint64_t &segSize);

/**
 * @brief Trigger UrmaManager logic to import segment and write payload.
 * @param[in] UrmaRemoteAddrPb  Protobuf contians remote host address, remote urma segment address and data offset
 * @param[in] localSegAddress Starting address of the segment (e.g. Arena start address).
 * @param[in] localSegSize Total size of the segment (e.g. Arena size).
 * @param[in] localObjectAddress Object address.
 * @param[in] readOffset Offset in the object to read.
 * @param[in] readSize Size of the object.
 * @param[in] metaDataSize Size of metadata (SHM metadata stored as part of object).
 * @param[in] blocking Whether to blocking wait for the urma_write to finish.
 * @param[out] eventKeys The new request id to wait for if not blocking.
 * @param[in] waiter The optional event waiter.
 * @return Status of the call.
 */
Status UrmaWritePayload(const UrmaRemoteAddrPb &urmaInfo, const uint64_t &localSegAddress, const uint64_t &localSegSize,
                        const uint64_t &localObjectAddress, const uint64_t &readOffset, const uint64_t &readSize,
                        const uint64_t &metaDataSize, uint8_t srcChipId, uint8_t dstChipId, bool blocking,
                        std::vector<uint64_t> &eventKeys, std::shared_ptr<EventWaiter> waiter = nullptr,
                        UrmaWriteFailure *failure = nullptr,
                        std::optional<UrmaLateCompletionContext> lateCompletionContext = std::nullopt);

/**
 * @brief Acquire the send lane owned by one worker-to-worker Batch Get RPC.
 */
Status AcquireUrmaSendLane(const UrmaRemoteAddrPb &urmaInfo, std::shared_ptr<UrmaSendLaneLease> &laneLease);

/**
 * @brief Seal a send lane acquired for one worker-to-worker Batch Get RPC.
 */
Status SealUrmaSendLaneLease(const std::shared_ptr<UrmaSendLaneLease> &laneLease);

/**
 * @brief Write payload using an already acquired Batch Get RPC send lane.
 */
Status UrmaWritePayloadWithLane(const UrmaRemoteAddrPb &urmaInfo, const uint64_t &localSegAddress,
                                const uint64_t &localSegSize, const uint64_t &localObjectAddress,
                                const uint64_t &readOffset, const uint64_t &readSize, const uint64_t &metaDataSize,
                                uint8_t srcChipId, uint8_t dstChipId, bool blocking,
                                std::vector<uint64_t> &eventKeys,
                                const std::shared_ptr<UrmaSendLaneLease> &laneLease,
                                std::shared_ptr<EventWaiter> waiter = nullptr, UrmaWriteFailure *failure = nullptr,
                                std::optional<UrmaLateCompletionContext> lateCompletionContext = std::nullopt);

/**
 * @brief Trigger UrmaManager logic to import segment and read payload.
 * @param[in] UrmaRemoteAddrPb  Protobuf contians remote host address, remote urma segment address and data offset
 * @param[in] localSegAddress Starting address of the segment (e.g. Arena start address).
 * @param[in] localSegSize Total size of the segment (e.g. Arena size).
 * @param[in] localObjectAddress Object address.
 * @param[in] dataSize Size of the object.
 * @param[in] metaSize Size of metadata (SHM metadata stored as part of object).
 * @param[out] keys The new request id to wait for.
 * @return Status of the call.
 */
Status UrmaRead(const UrmaRemoteAddrPb &urmaInfo, const uint64_t &localSegAddress, const uint64_t &localSegSize,
                const uint64_t &localObjectAddress, const uint64_t &dataSize, const uint64_t &metaSize,
                std::vector<uint64_t> &keys);

/**
 * @brief Trigger UrmaManager logic to import segment and write payload, without memcopy.
 * @param[in] RemoteSegInfo  The remote destination address info of data.
 * @param[in] LocalSgeInfo   The local source address info of data.
 * @param[in] readOffset Offset in the object to read.
 * @param[in] blocking Whether to blocking wait for the urma_write to finish.
 * @param[out] eventKeys The new request id to wait for if not blocking.
 * @param[in] urmaInfo Original destination info for resolving a client connection if supplied.
 * @return Status of the call.
 */
Status UrmaGatherWrite(const RemoteSegInfo &remoteInfo, const std::vector<LocalSgeInfo> &objInfos, bool blocking,
                       std::vector<uint64_t> &eventKeys,
                       std::optional<UrmaLateCompletionContext> lateCompletionContext = std::nullopt,
                       const UrmaRemoteAddrPb *urmaInfo = nullptr);

/**
 * @brief Gather write using an already acquired Batch Get RPC send lane.
 */
Status UrmaGatherWriteWithLane(const RemoteSegInfo &remoteInfo, const std::vector<LocalSgeInfo> &objInfos,
                               bool blocking, std::vector<uint64_t> &eventKeys,
                               const std::shared_ptr<UrmaSendLaneLease> &laneLease,
                               std::optional<UrmaLateCompletionContext> lateCompletionContext = std::nullopt);

/**
 * @brief Fill in ucp_info pb for UCP RDMA.
 * @param[in] segAddress The virtual address of the segment.
 * @param[in] dataOffset The data offset of the segment.
 * @param[in] srcIpAddr The ip address of data owner.
 * @param[out] ucpInfo Protobuf contians remote worker UCP info.
 * @return Status of the call.
 */
Status FillUcpInfo(uint64_t segAddress, uint64_t dataOffset, const std::string &srcIpAddr, UcpRemoteInfoPb &ucpInfo);

/**
 * @brief Trigger UcpManager logic to import segment and write payload.
 * @param[in] ucpInfo Protobuf contians remote worker UCP info.
 * @param[in] localObjectAddress Object address.
 * @param[in] readOffset Offset in the object to read.
 * @param[in] readSize Size of the object.
 * @param[in] metaDataSize Size of metadata (SHM metadata stored as part of object).
 * @param[in] blocking Whether to blocking wait for the ucp_put_nbx to finish.
 * @param[out] eventKeys The new request id to wait for if not blocking.
 * @return Status of the call.
 */
Status UcpPutPayload(const UcpRemoteInfoPb &ucpInfo, const uint64_t &localObjectAddress, const uint64_t &readOffset,
                     const uint64_t &readSize, const uint64_t &metaDataSize, bool blocking,
                     std::vector<uint64_t> &eventKeys);

/**
 * @brief Trigger UcpManager logic to import segment and write payload, without memcopy.
 * @param[in] ucpInfo Protobuf contains remote worker UCP info.
 * @param[in] metaDataSize Size of metadata (SHM metadata stored as part of object).
 * @param[in] objInfos The local source address info of data.
 * @param[in] blocking Whether to blocking wait for the ucp_put_nbx to finish.
 * @param[out] eventKeys The new request id to wait for if not blocking.
 * @return Status of the call.
 */
Status UcpGatherPut(const UcpRemoteInfoPb &ucpInfo, uint64_t metaDataSize, const std::vector<LocalSgeInfo> &objInfos,
                    bool blocking, std::vector<uint64_t> &eventKeys);

/**
 * @brief Trigger UcpManager logic to import segment and write payload.
 * @param[in] req Urma handshake request.
 * @param[out] rsp Urma handshake response.
 * @return Status of the call.
 */
Status ExchangeJfr(const UrmaHandshakeReqPb &req, UrmaHandshakeRspPb &rsp);

/**
 * @brief Import a minimal recovery-probe handshake without producing a reverse segment table.
 * @param[in] req Minimal recovery-probe handshake request.
 * @return Status of the call.
 */
Status ImportRecoveryProbeHandshake(const UrmaHandshakeReqPb &req);

/**
 * @brief Check if the connection is stable.
 * @param[in] hostAddress The dst port address.
 * @param[in] instanceId The unqiue instance uuid from dst port.
 * @param[in] fallbackAddress Optional peer address used only when hostAddress has no connection at all
 *                            (URMA only; see UrmaManager::CheckUrmaConnectionStable).
 * @return Status of the connection.
 */
Status CheckTransportConnectionStable(const std::string &hostAddress, const std::string &instanceId,
                                      const std::string &fallbackAddress = "");

/**
 * @brief Get local transport unique instance id.
 * @param[out] instanceId The local instance uuid.
 * @return Status of the call.
 */
Status GetLocalTransportInstanceId(std::string &instanceId);

/**
 * @brief Construct local transport request info.
 * @param[in] sendAddr The sender address.
 * @param[out] req The handshake request.
 * @param[in] clientEntityId The client entity id.
 * @return Status of the call.
 */
Status ConstructHandshakePb(const std::string &senderAddr, UrmaHandshakeReqPb &req,
                            const std::string &clientEntityId = "");

/**
 * @brief Construct a recovery handshake containing only the dedicated destination segment.
 * @param[in] senderAddr Remote endpoint used to key the local receive Jetty.
 * @param[out] req Minimal handshake request.
 * @param[out] recoveryProbeAddr Address of the dedicated recovery destination segment.
 * @return Status of the call.
 */
Status ConstructRecoveryProbeHandshakePb(const std::string &senderAddr, UrmaHandshakeReqPb &req,
                                         UrmaRemoteAddrPb &recoveryProbeAddr);

/**
 * @brief Finalize the initiator-side connection after receiving a handshake response.
 * @param[in] rsp The handshake response from the remote side.
 * @return Status of the call.
 */
Status FinalizeOutboundConnection(const UrmaHandshakeRspPb &rsp);

uint64_t GenerateReqId();
}  // namespace datasystem
#endif  // DATASYSTEM_COMMON_FAST_TRANSPORT_MANAGER_WRAPPER_H
