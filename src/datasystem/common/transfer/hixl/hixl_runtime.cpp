/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0.
 */
#include "datasystem/common/transfer/hixl/hixl_runtime.h"

#include <algorithm>
#include <cstdlib>
#include <string_view>

#include "datasystem/common/flags/common_flags.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/strings_util.h"
#include "datasystem/common/inject/inject_point.h"
#ifdef USE_NPU
#include "datasystem/common/device/ascend/acl_device_manager.h"
#endif
#if defined(ASCEND_HIXL_AVAILABLE) && defined(USE_NPU)
#include "datasystem/common/rdma/npu/hixl_plugin_loader.h"
#endif

namespace datasystem {
namespace transfer {
namespace {
std::shared_ptr<HixlSession> worker;
std::shared_ptr<HixlSession> client;
std::mutex initMutex;
constexpr int32_t DEFAULT_THREADS = 16;
constexpr int32_t MAX_THREADS = 64;
constexpr int32_t DEFAULT_PORT = 26666;

std::string_view Env(const char *key)
{
    const char *p = std::getenv(key);
    return p ? p : "";
}

std::optional<HixlMode> MemoryMode(AscendTransferType type)
{
    switch (type) {
        case AscendTransferType::ROCE: return HixlMode::RoceDirect;
        case AscendTransferType::HCCS_FABRIC_MEM: return HixlMode::FabricMem;
        case AscendTransferType::HCCS_BUFFER_POOL: return HixlMode::BufferPool;
        default: return std::nullopt;
    }
}

Status Create(HixlOptions options, std::shared_ptr<HixlSession> &session)
{
    LOG(INFO) << "HIXL session init: role=" << (options.client ? "client" : "worker")
              << " memoryMode=" << HixlModeName(options.mode) << " localIp=" << options.localIp
              << " devices=[" << VectorToString(options.devices) << "] csEnable=" << options.csEnable;
#if defined(ASCEND_HIXL_AVAILABLE) && defined(USE_NPU)
#ifndef ASCEND_HIXL_CS_AVAILABLE
    CHECK_FAIL_RETURN_STATUS(options.mode != HixlMode::RoceDirect || !options.csEnable, K_NOT_SUPPORTED,
                             "HiXL CS RoCE requires a build with CANN/HIXL 9.1.0+");
#endif
    CHECK_FAIL_RETURN_STATUS(options.mode != HixlMode::RoceDirect || options.csEnable
                                 || Env("HCCL_INTRA_ROCE_ENABLE") == "1",
                             K_NOT_SUPPORTED, "HiXL RoCE without CS requires HCCL_INTRA_ROCE_ENABLE=1");
    const DsHixlApi *api;
    RETURN_IF_NOT_OK(HixlPluginLoader::Instance().GetApi(api));
    if (!options.client) {
        uint32_t count = 0;
        auto *manager = acl::AclDeviceManager::Instance();
        RETURN_IF_NOT_OK(manager->EnsureAclInitialized());
        RETURN_IF_NOT_OK(manager->aclrtGetDeviceCount(&count));
        for (int32_t id : options.devices) {
            CHECK_FAIL_RETURN_STATUS(static_cast<uint32_t>(id) < count, K_INVALID, "HIXL worker device is not visible");
        }
    }
    auto bind = [](int32_t id) { return acl::AclDeviceManager::Instance()->SetDeviceIdx(id); };
    auto candidate = std::make_shared<HixlSession>(std::move(options), *api, bind);
    if (candidate->options.client) {
        RETURN_IF_NOT_OK(ClientPhysicalDevice(candidate->options.devices.front(), candidate->physicalDevice));
    }
    RETURN_IF_NOT_OK(candidate->transport.Init());
    session = std::move(candidate);
    return Status::OK();
#else
    (void)options;
    (void)session;
    return Status(K_NOT_SUPPORTED, "This build does not include the HIXL plugin");
#endif
}
}  // namespace

Status ClientPhysicalDevice(int32_t logicalDevice, int32_t &physicalDevice)
{
    INJECT_POINT("HixlRuntime.ClientPhysicalDevice", [&physicalDevice](int32_t id) {
        physicalDevice = id;
        return Status::OK();
    });
#ifdef USE_NPU
    auto *manager = acl::AclDeviceManager::Instance();
    RETURN_IF_NOT_OK(manager->EnsureAclInitialized());
    RETURN_IF_NOT_OK(manager->GetPhysicalDeviceId(logicalDevice, physicalDevice));
    CHECK_FAIL_RETURN_STATUS(physicalDevice >= 0, K_INVALID, "Invalid physical device returned by ACL");
    return Status::OK();
#else
    (void)logicalDevice;
    (void)physicalDevice;
    RETURN_STATUS(K_NOT_SUPPORTED, "Physical device selection requires an Ascend NPU build");
#endif
}

Status ResolveDeviceTransfer(AscendTransferType workerType, bool usesNpu, int32_t device, AscendTransferType &active)
{
    active = AscendTransferType::NONE;
    CHECK_FAIL_RETURN_STATUS(UsesHixl(workerType), K_NOT_SUPPORTED, "Bound worker does not advertise a usable HiXL mode");
    CHECK_FAIL_RETURN_STATUS(usesNpu, K_NOT_SUPPORTED, "Configured Ascend transfer requires an available NPU backend");
    CHECK_FAIL_RETURN_STATUS(device >= 0, K_INVALID, "Ascend device operation requires a valid logical NPU ID");
    active = workerType;
    return Status::OK();
}

bool MatchesWorkerHixlMode(const std::optional<HixlOptions> &options, AscendTransferType workerType)
{
    return options && MemoryMode(workerType) == options->mode;
}

Status BuildClientHixlOptions(const AscendTransferConfig &config, std::optional<HixlOptions> &options)
{
    options.reset();
    CHECK_FAIL_RETURN_STATUS(config.type != AscendTransferType::INVALID, K_NOT_SUPPORTED,
                             "Worker advertised an unknown Ascend transfer type");
    if (!UsesHixl(config.type)) {
        return Status::OK();
    }
    HixlOptions value{ *MemoryMode(config.type), true, {}, std::string(Env("DS_HIXL_D2RH_LOCAL_IP")), {} };
    if (value.mode == HixlMode::BufferPool) {
        CHECK_FAIL_RETURN_STATUS(!config.bufferPool.empty(), K_NOT_SUPPORTED,
                                 "Worker did not advertise ascend_hccs_buffer_pool; upgrade the worker");
        RETURN_IF_NOT_OK(ValidateAscendBufferPool(config.bufferPool));
        value.bufferPool = config.bufferPool;
    } else if (value.mode == HixlMode::FabricMem) {
        CHECK_FAIL_RETURN_STATUS(config.aicpuUnfold.has_value(), K_NOT_SUPPORTED,
                                 "Worker did not advertise hixl_fabric_mem_enable_aicpu_unfold; upgrade the worker");
        value.aicpuUnfold = *config.aicpuUnfold;
    }
    CHECK_FAIL_RETURN_STATUS(config.csEnable.has_value(), K_NOT_SUPPORTED,
                             "Worker did not advertise hixl_cs_enable; upgrade the worker");
    value.csEnable = *config.csEnable;
    value.threads = std::clamp(GetInt32FromEnv("DS_HIXL_TRANSFER_THREAD_NUM", DEFAULT_THREADS), 1, MAX_THREADS);
    options = std::move(value);
    return Status::OK();
}

Status AcquireClientHixl(HixlOptions options, int32_t device, std::shared_ptr<HixlSession> &session)
{
    std::lock_guard<std::mutex> lock(initMutex);
    if (client) {
        CHECK_FAIL_RETURN_STATUS(!client->transport.IsQuarantined(), K_NOT_READY, "HIXL SDK requires process restart");
        CHECK_FAIL_RETURN_STATUS(client->CanReuseForClient(options, device), K_INVALID,
                                 "HIXL clients in one process must share mode, pool, AICPU, CS, IP and device");
        session = client;
        return Status::OK();
    }
    options.devices = { device };
    RETURN_IF_NOT_OK(Create(std::move(options), session));
    client = session;
    return Status::OK();
}

void ReleaseClientHixl(std::shared_ptr<HixlSession> session)
{
    std::lock_guard<std::mutex> lock(initMutex);
    session.reset();
    if (client && client.unique() && !client->transport.IsQuarantined()) {
        auto rc = client->transport.Shutdown();
        if (rc.IsOk()) {
            client.reset();
        } else {
            LOG(ERROR) << "HIXL client shutdown failed: " << rc;
        }
    }
}

Status ReadWorkerHixlConfig(AscendTransferType type, const std::string &ip, uint64_t capacityMiB, HixlOptions &out)
{
    const auto mode = MemoryMode(type);
    CHECK_FAIL_RETURN_STATUS(mode.has_value(), K_INVALID, "Expected a HIXL Ascend transfer type");
    HixlOptions options{ *mode, false, {}, ip, {} };
    RETURN_IF_NOT_OK(ParseAscendDevices(FLAGS_ascend_device_ids, options.devices));
    if (options.mode == HixlMode::FabricMem) {
        options.registerOwnerOnly = FLAGS_ascend_fabric_mem_register_owner_only;
        options.aicpuUnfold = FLAGS_hixl_fabric_mem_enable_aicpu_unfold;
        const auto count = options.devices.size();
        const auto alignment = count * FABRIC_ARENA_ALIGNMENT_MIB;
        CHECK_FAIL_RETURN_STATUS(capacityMiB != 0 && capacityMiB % alignment == 0, K_INVALID,
                                 FormatString("HccsFabricMem: shared_memory_size_mb=%llu MiB for %zu devices must be "
                                              "a positive multiple of %llu MiB", capacityMiB, count, alignment));
    } else if (options.mode == HixlMode::BufferPool) {
        options.bufferPool = FLAGS_ascend_hccs_buffer_pool;
        RETURN_IF_NOT_OK(ValidateAscendBufferPool(options.bufferPool));
    }
    options.csEnable = FLAGS_hixl_cs_enable;
    int32_t port = GetInt32FromEnv("DS_HIXL_COMM_LISTEN_PORT", DEFAULT_PORT);
    options.commPort = port > 0 && port <= UINT16_MAX ? port : DEFAULT_PORT;
    out = std::move(options);
    return Status::OK();
}

Status StartWorkerHixl(AscendTransferType type, const std::string &ip, uint64_t capacityMiB,
                       std::shared_ptr<HixlSession> &owner)
{
    std::lock_guard<std::mutex> lock(initMutex);
    CHECK_FAIL_RETURN_STATUS(!WorkerHixl(), K_NOT_READY, "HIXL worker already running");
    HixlOptions options{};
    RETURN_IF_NOT_OK(ReadWorkerHixlConfig(type, ip, capacityMiB, options));
    std::shared_ptr<HixlSession> session;
    INJECT_POINT("HixlRuntime.BeforeStartWorkerEngine");
    RETURN_IF_NOT_OK(Create(std::move(options), session));
    std::atomic_store(&worker, session);
    owner = std::move(session);
    return Status::OK();
}

std::shared_ptr<HixlSession> WorkerHixl()
{
    return std::atomic_load(&worker);
}

Status StopWorkerHixl(std::shared_ptr<HixlSession> &owner)
{
    std::lock_guard<std::mutex> lock(initMutex);
    if (owner) {
        RETURN_IF_NOT_OK(owner->transport.Shutdown());
        std::atomic_store(&worker, std::shared_ptr<HixlSession>());
        owner.reset();
    }
    return Status::OK();
}
}  // namespace transfer
}  // namespace datasystem
