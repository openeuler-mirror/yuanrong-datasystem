/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0.
 */
#include <gtest/gtest.h>
#include <cstring>
#include <cstdlib>
#include <new>
#include <sstream>
#include "datasystem/client/object_cache/hixl_device_batch.h"
#include "datasystem/common/device/ascend/acl_device_manager.h"
#include "datasystem/common/flags/common_flags.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/log/trace.h"
#include "datasystem/common/transfer/hixl/hixl_runtime.h"
#include "datasystem/common/transfer/hixl/hixl_transport.h"
#include "datasystem/common/util/raii.h"

namespace datasystem {
namespace transfer {
namespace {
class ScopedVariable {
public:
    explicit ScopedVariable(const char *name) : name_(name)
    {
        if (const char *value = std::getenv(name)) {
            saved_ = value;
        }
    }
    ~ScopedVariable() { Set(saved_ ? saved_->c_str() : nullptr); }
    void Set(const char *value) { ASSERT_EQ(value ? setenv(name_, value, 1) : unsetenv(name_), 0); }
private:
    const char *name_;
    std::optional<std::string> saved_;
};

TEST(HixlConfigurationTest, ClientUsesWorkerModeAndPoolInsteadOfEnvironment)
{
    ScopedVariable selection("DS_ASCEND_TRANSFER_TYPE"), pool("DS_ASCEND_HCCS_BUFFER_POOL"), ip("DS_HIXL_D2RH_LOCAL_IP");
    AscendTransferConfig config;
    std::optional<HixlOptions> options;
    selection.Set("invalid");
    pool.Set("invalid");
    EXPECT_TRUE(BuildClientHixlOptions(config, options).IsOk());
    EXPECT_FALSE(options);
    config.type = AscendTransferType::ROCE;
    EXPECT_EQ(BuildClientHixlOptions(config, options).GetCode(), K_NOT_SUPPORTED);
    config.csEnable = false;
    ASSERT_TRUE(BuildClientHixlOptions(config, options).IsOk());
    ASSERT_TRUE(options);
    EXPECT_EQ(options->mode, HixlMode::RoceDirect);
    config.csEnable.reset();
    ip.Set("192.0.2.7");
    config.type = AscendTransferType::HCCS_BUFFER_POOL;
    EXPECT_EQ(BuildClientHixlOptions(config, options).GetCode(), K_NOT_SUPPORTED);
    for (const char *invalid : { "0:0", "0:8", "4:0", "-1:8", "4:8:1", " 4:8", "4:18446744073709551616" }) {
        config.bufferPool = invalid;
        EXPECT_EQ(BuildClientHixlOptions(config, options).GetCode(), K_INVALID);
    }
    config.bufferPool = "4:8";
    EXPECT_EQ(BuildClientHixlOptions(config, options).GetCode(), K_NOT_SUPPORTED);
    config.csEnable = false;
    ASSERT_TRUE(BuildClientHixlOptions(config, options).IsOk());
    ASSERT_TRUE(options);
    EXPECT_EQ(options->mode, HixlMode::BufferPool);
    EXPECT_EQ(options->bufferPool, "4:8");
    EXPECT_EQ(options->localIp, "192.0.2.7");
    config.type = AscendTransferType::INVALID;
    EXPECT_EQ(BuildClientHixlOptions(config, options).GetCode(), K_NOT_SUPPORTED);
    EXPECT_FALSE(options);
}

TEST(HixlConfigurationTest, FabricMemRequiresWorkerUnfoldButNotWorkerRegistrationPolicy)
{
    ScopedVariable unfold("DS_HIXL_FABRIC_MEM_ENABLE_AICPU_UNFOLD");
    AscendTransferConfig config;
    config.type = AscendTransferType::HCCS_FABRIC_MEM;
    config.csEnable = false;
    std::optional<HixlOptions> client;
    EXPECT_EQ(BuildClientHixlOptions(config, client).GetCode(), K_NOT_SUPPORTED);
    const auto devices = FLAGS_ascend_device_ids;
    const bool ownerOnly = FLAGS_ascend_fabric_mem_register_owner_only;
    const bool workerUnfold = FLAGS_hixl_fabric_mem_enable_aicpu_unfold;
    Raii restore([&] {
        FLAGS_ascend_device_ids = devices;
        FLAGS_ascend_fabric_mem_register_owner_only = ownerOnly;
        FLAGS_hixl_fabric_mem_enable_aicpu_unfold = workerUnfold;
    });
    FLAGS_ascend_device_ids = "0";
    for (bool enabled : { true, false }) {
        unfold.Set(enabled ? "false" : "true");
        FLAGS_hixl_fabric_mem_enable_aicpu_unfold = enabled;
        FLAGS_ascend_fabric_mem_register_owner_only = enabled;
        HixlOptions worker{};
        ASSERT_TRUE(ReadWorkerHixlConfig(config.type, "127.0.0.1", FABRIC_ARENA_ALIGNMENT_MIB, worker).IsOk());
        EXPECT_EQ(worker.registerOwnerOnly, enabled);
        config.aicpuUnfold = worker.aicpuUnfold;
        ASSERT_TRUE(BuildClientHixlOptions(config, client).IsOk());
        ASSERT_TRUE(client);
        EXPECT_EQ(client->mode, HixlMode::FabricMem);
        EXPECT_EQ(client->aicpuUnfold, enabled);
        EXPECT_FALSE(client->registerOwnerOnly);
        EXPECT_TRUE(client->bufferPool.empty());
    }
}

TEST(HixlConfigurationTest, AllHixlModesUseWorkerCsInsteadOfEnvironment)
{
    ScopedVariable cs("DS_HIXL_CS_ENABLE");
    for (auto type : { AscendTransferType::HCCS_BUFFER_POOL, AscendTransferType::HCCS_FABRIC_MEM, AscendTransferType::ROCE }) {
        AscendTransferConfig config;
        config.type = type;
        config.bufferPool = "4:8";
        config.aicpuUnfold = true;
        std::optional<HixlOptions> options;
        EXPECT_EQ(BuildClientHixlOptions(config, options).GetCode(), K_NOT_SUPPORTED);
        for (bool enabled : { true, false }) {
            cs.Set(enabled ? "0" : "1");
            config.csEnable = enabled;
            ASSERT_TRUE(BuildClientHixlOptions(config, options).IsOk());
            ASSERT_TRUE(options);
            EXPECT_EQ(options->csEnable, enabled);
        }
    }
}

TEST(HixlConfigurationTest, WorkerValidatesRawCapacityBeforeStartingEngines)
{
    const auto savedType = FLAGS_ascend_transfer_type;
    const auto savedPool = FLAGS_ascend_hccs_buffer_pool;
    const auto devices = FLAGS_ascend_device_ids;
    const std::string hook = "HixlRuntime.BeforeStartWorkerEngine";
    Raii restore([&] {
        FLAGS_ascend_transfer_type = savedType;
        FLAGS_ascend_hccs_buffer_pool = savedPool;
        FLAGS_ascend_device_ids = devices;
        (void)inject::Clear(hook);
    });
    ScopedVariable env("DS_ASCEND_TRANSFER_TYPE");
    env.Set("ROCE");
    ASSERT_TRUE(inject::Set(hook, "return(K_OK)").IsOk());
    FLAGS_ascend_transfer_type = "HccsFabricMem";
    FLAGS_ascend_hccs_buffer_pool = "ignored";
    for (const char *empty : { "", "  " }) {
        FLAGS_ascend_device_ids = empty;
        HixlOptions options{};
        const auto rc = ReadWorkerHixlConfig(AscendTransferType::HCCS_FABRIC_MEM, "127.0.0.1", 0, options);
        EXPECT_EQ(rc.GetCode(), K_INVALID);
        EXPECT_NE(rc.GetMsg().find("non-empty device list"), std::string::npos);
    }
    FLAGS_ascend_device_ids = "0,1";
    std::shared_ptr<HixlSession> owner;
    auto start = [&](uint64_t mib) { return StartWorkerHixl(WorkerAscendType(), "127.0.0.1", mib, owner); };
    auto rc = start(3072);
    EXPECT_EQ(rc.GetCode(), K_INVALID);
    for (const char *detail : { "3072", "2 devices", "2048 MiB" }) {
        EXPECT_NE(rc.GetMsg().find(detail), std::string::npos);
    }
    EXPECT_EQ(start(0).GetCode(), K_INVALID);
    EXPECT_EQ(inject::GetExecuteCount(hook), 0u);
    EXPECT_TRUE(start(2048).IsOk());
    EXPECT_EQ(inject::GetExecuteCount(hook), 1u);
    FLAGS_ascend_transfer_type = "HccsBufferPool";
    EXPECT_EQ(start(3072).GetCode(), K_INVALID);
    FLAGS_ascend_hccs_buffer_pool = "";
    const auto missingPool = start(3072);
    EXPECT_EQ(missingPool.GetCode(), K_INVALID);
    FLAGS_ascend_hccs_buffer_pool = "0:0";
    EXPECT_EQ(start(3072).GetMsg(), missingPool.GetMsg());
    FLAGS_ascend_hccs_buffer_pool = "4:8";
    EXPECT_TRUE(start(3072).IsOk());
    for (const char *bad : { "1,", ",1", "1,,2", "1,1", "-1", "0,x" }) {
        FLAGS_ascend_device_ids = bad;
        const auto rc = StartWorkerHixl(AscendTransferType::HCCS_BUFFER_POOL, "127.0.0.1", 64, owner);
        EXPECT_EQ(rc.GetCode(), K_INVALID);
        EXPECT_NE(rc.GetMsg().find("distinct nonnegative"), std::string::npos);
    }
    FLAGS_ascend_device_ids.clear();
    EXPECT_EQ(WorkerAscendType(), AscendTransferType::NONE);
}

TEST(HixlConfigurationTest, DeviceOperationsUseWorkerModeAndLocalBackend)
{
    using T = AscendTransferType;
    for (auto type : { T::ROCE, T::HCCS_FABRIC_MEM, T::HCCS_BUFFER_POOL }) {
        EXPECT_TRUE(ValidateDeviceTransfer(type, true, 0).IsOk());
        EXPECT_EQ(ValidateDeviceTransfer(type, true, -1).GetCode(), K_INVALID);
    }
    EXPECT_EQ(ValidateDeviceTransfer(T::NONE, true, 0).GetCode(), K_NOT_SUPPORTED);
    EXPECT_EQ(ValidateDeviceTransfer(T::ROCE, false, 0).GetCode(), K_NOT_SUPPORTED);
    EXPECT_EQ(ValidateDeviceTransfer(T::HCCS_FABRIC_MEM, false, 0).GetCode(), K_NOT_SUPPORTED);
    EXPECT_EQ(ValidateDeviceTransfer(T::HCCS_BUFFER_POOL, false, 0).GetCode(), K_NOT_SUPPORTED);
    EXPECT_EQ(ValidateDeviceTransfer(T::INVALID, true, 0).GetCode(), K_NOT_SUPPORTED);
}

#ifndef USE_NPU
TEST(HixlConfigurationTest, ConfiguredClientCannotStartEngineWithoutHixlSupport)
{
    HixlOptions options{ HixlMode::BufferPool, true, {}, "127.0.0.1", "4:8" };
    std::shared_ptr<HixlSession> session;
    EXPECT_EQ(AcquireClientHixl(std::move(options), 0, session).GetCode(), K_NOT_SUPPORTED);
    EXPECT_FALSE(session);
}
#endif

struct Engine {
    std::mutex mutex;
    std::string endpoint;
    std::map<std::string, std::string> options;
    std::map<std::string, int> connects;
    std::map<std::string, std::vector<std::vector<uintptr_t>>> calls;
};

TEST(HixlConfigurationTest, MissingOrUnmappedSourceRejectsRead)
{
    GetRspPb reply;
    auto *item = reply.add_objects();
    reply.add_hixl_sources()->set_hixl_endpoint("192.0.2.1:30100");
    HixlEndpointBatches batches;
    EXPECT_EQ(object_cache::AppendHixlRead(reply, *item, {}, batches).GetCode(), K_INVALID);
    item->set_hixl_source_index(1);
    EXPECT_EQ(object_cache::AppendHixlRead(reply, *item, {}, batches).GetCode(), K_INVALID);
    EXPECT_TRUE(batches.empty());
}

TEST(HixlConfigurationTest, MultiCreateRequiresPairedWriteTargetsAndAnExplicitIndex)
{
    using namespace object_cache;
    MultiCreateRspPb rsp;
    auto *item = rsp.add_results();
    item->mutable_hixl_region()->set_address(1);
    item->mutable_hixl_region()->set_size(1);
    DeviceBlobList payload;
    payload.blobs = { { reinterpret_cast<void *>(1), 1 } };
    HixlEndpointBatches groups;
    item->set_hixl_endpoint_index(0);
    EXPECT_EQ(AppendHixlWrite(rsp, *item, payload, groups).GetCode(), K_INVALID);
    rsp.add_hixl_endpoints("192.0.2.1:31000");
    EXPECT_EQ(CheckHixlWriteTargets(HixlMode::FabricMem, rsp).GetCode(), K_INVALID);
    rsp.add_hixl_registration_epoch(5);
    rsp.add_hixl_registration_epoch(7);
    EXPECT_EQ(CheckHixlWriteTargets(HixlMode::FabricMem, rsp).GetCode(), K_INVALID);
    EXPECT_EQ(AppendHixlWrite(rsp, *item, payload, groups).GetCode(), K_INVALID);
    rsp.add_hixl_endpoints("192.0.2.1:31001");
    ASSERT_TRUE(CheckHixlWriteTargets(HixlMode::FabricMem, rsp).IsOk());
    ASSERT_TRUE(CheckHixlWriteTargets(HixlMode::RoceDirect, rsp).IsOk());
    EXPECT_EQ(CheckHixlWriteTargets(HixlMode::BufferPool, rsp).GetCode(), K_NOT_SUPPORTED);
    item->clear_hixl_endpoint_index();
    EXPECT_EQ(AppendHixlWrite(rsp, *item, payload, groups).GetCode(), K_INVALID);
    item->set_hixl_endpoint_index(2);
    EXPECT_EQ(AppendHixlWrite(rsp, *item, payload, groups).GetCode(), K_INVALID);
    EXPECT_TRUE(groups.empty());

    item->set_hixl_endpoint_index(1);
    ASSERT_TRUE(AppendHixlWrite(rsp, *item, payload, groups).IsOk());
    EXPECT_EQ(groups.at(rsp.hixl_endpoints(1)).registrationEpoch, 7u);
    EXPECT_EQ(groups.count(rsp.hixl_endpoints(0)), 0u);
    rsp.set_hixl_registration_epoch(0, 0);
    rsp.set_hixl_registration_epoch(1, 0);
    EXPECT_TRUE(CheckHixlWriteTargets(HixlMode::BufferPool, rsp).IsOk());
    EXPECT_EQ(CheckHixlWriteTargets(HixlMode::RoceDirect, rsp).GetCode(), K_NOT_SUPPORTED);
    EXPECT_EQ(CheckHixlWriteTargets(HixlMode::FabricMem, rsp).GetCode(), K_NOT_SUPPORTED);
}

TEST(HixlConfigurationTest, FailedReadSlotDoesNotSubmitPartialSegmentsFromAnotherOwnerReply)
{
    GetRspPb reply;
    auto *source = reply.add_hixl_sources();
    source->set_hixl_endpoint("192.0.2.1:31000");
    source->set_hixl_registration_epoch(1);
    auto *item = reply.add_objects();
    item->set_hixl_source_index(0);
    item->mutable_hixl_region()->set_address(100);
    item->mutable_hixl_region()->set_size(2);
    DeviceBlobList blobs;
    blobs.blobs = { { reinterpret_cast<void *>(1), 2 } };
    HixlEndpointBatches batches;
    ASSERT_TRUE(object_cache::AppendHixlRead(reply, *item, blobs, batches).IsOk());
    source->set_hixl_registration_epoch(2);
    blobs.blobs = { { reinterpret_cast<void *>(1), 1 }, { nullptr, 1 } };
    EXPECT_EQ(object_cache::AppendHixlRead(reply, *item, blobs, batches).GetCode(), K_INVALID);
    ASSERT_EQ(batches.at(source->hixl_endpoint()).segments.size(), 1u);
    EXPECT_EQ(batches.at(source->hixl_endpoint()).registrationEpoch, 1u);
    source->set_hixl_endpoint("192.0.2.2:31000");
    EXPECT_EQ(object_cache::AppendHixlRead(reply, *item, blobs, batches).GetCode(), K_INVALID);
    EXPECT_EQ(batches.size(), 1u);
}

class HixlEndpointBatchTest : public testing::Test {
protected:
    void SetUp() override
    {
        engine = {};
        hostRanges.clear();
        registrations = releases = failAt = 0;
        finalized = destroyed = 0;
        api.structSize = sizeof(api);
        api.create_engine = [](DsHixlEngineHandle *out) {
            *out = reinterpret_cast<DsHixlEngineHandle>(new Engine);
            engine = reinterpret_cast<Engine *>(*out);
            return DS_HIXL_OK;
        };
        api.initialize_engine = [](DsHixlEngineHandle handle, DsHixlStringView endpoint, const DsHixlOption *options,
                                   uint32_t count, uint32_t *) {
            reinterpret_cast<Engine *>(handle)->endpoint.assign(endpoint.data, endpoint.size);
            auto &received = reinterpret_cast<Engine *>(handle)->options;
            for (uint32_t i = 0; i < count; ++i) {
                const auto &opt = options[i];
                received.emplace(std::string(opt.key.data, opt.key.size), std::string(opt.value.data, opt.value.size));
            }
            return DS_HIXL_OK;
        };
        api.finalize_engine = [](DsHixlEngineHandle) { ++finalized; return DS_HIXL_OK; };
        api.destroy_engine = [](DsHixlEngineHandle h) {
            ++destroyed;
            delete reinterpret_cast<Engine *>(h);
            return DS_HIXL_OK;
        };
        api.register_memory = [](DsHixlEngineHandle h, const DsHixlRegisterMemoryRequest *req,
                                 DsHixlMemHandle *out, uint32_t *) {
            *out = nullptr;
            if (++registrations == failAt) {
                return DS_HIXL_RUNTIME_ERROR;
            }
            if (req->memoryType == DS_HIXL_MEMORY_HOST) {
                hostRanges[reinterpret_cast<Engine *>(h)->endpoint].emplace(req->address, req->length);
            }
            *out = reinterpret_cast<DsHixlMemHandle>(static_cast<uintptr_t>(registrations));
            return DS_HIXL_OK;
        };
        api.deregister_memory = [](DsHixlEngineHandle, DsHixlMemHandle, uint32_t *) { ++releases; return DS_HIXL_OK; };
        api.malloc_memory = [](uint32_t, uint64_t bytes, void **ptr, uint32_t *) {
            *ptr = malloc(bytes);
            return *ptr ? DS_HIXL_OK : DS_HIXL_RUNTIME_ERROR;
        };
        api.free_memory = [](void *ptr, uint32_t *) { free(ptr); return DS_HIXL_OK; };
        api.connect_engine = [](DsHixlEngineHandle h, DsHixlStringView ep, int32_t, uint32_t *) {
            auto &e = *reinterpret_cast<Engine *>(h);
            std::lock_guard<std::mutex> lock(e.mutex);
            ++e.connects[std::string(ep.data, ep.size)];
            return DS_HIXL_OK;
        };
        api.disconnect_engine = [](DsHixlEngineHandle, DsHixlStringView, int32_t, uint32_t *) { return DS_HIXL_OK; };
        api.transfer_sync = [](DsHixlEngineHandle h, const DsHixlTransferRequest *req, uint32_t *) {
            auto &e = *reinterpret_cast<Engine *>(h);
            std::lock_guard<std::mutex> lock(e.mutex);
            auto &call = e.calls[std::string(req->remoteEndpoint.data, req->remoteEndpoint.size)].emplace_back();
            for (uint32_t i = 0; i < req->descriptorCount; ++i) {
                call.push_back(req->descriptors[i].remoteAddr);
            }
            return DS_HIXL_OK;
        };
    }
    std::unique_ptr<HixlTransport> Make(HixlMode mode, bool client, bool ownerOnly = false)
    {
        HixlOptions options{ mode, client, { 3 }, "127.0.0.1", "4:8" };
        options.registerOwnerOnly = ownerOnly;
        if (!client) {
            options.devices.push_back(0);
        }
        return std::make_unique<HixlTransport>(std::move(options), api, [](int32_t) { return Status::OK(); });
    }
    static inline Engine *engine;
    static inline std::map<std::string, std::map<uintptr_t, uint64_t>> hostRanges;
    static inline int registrations, releases, failAt;
    static inline int finalized, destroyed;
    DsHixlApi api{};
};

TEST_F(HixlEndpointBatchTest, FailedSecondEngineRollsBackBothDevicesAndAllowsRetry)
{
    static int attempts;
    attempts = 0;
    api.initialize_engine = [](DsHixlEngineHandle, DsHixlStringView, const DsHixlOption *, uint32_t, uint32_t *) {
        return ++attempts == 2 ? DS_HIXL_RUNTIME_ERROR : DS_HIXL_OK;
    };
    auto worker = Make(HixlMode::BufferPool, false);
    EXPECT_EQ(worker->Init().GetCode(), K_RUNTIME_ERROR);
    EXPECT_EQ(finalized, 2);
    EXPECT_EQ(destroyed, 2);
    ASSERT_TRUE(worker->Init().IsOk());
    ASSERT_TRUE(worker->Shutdown().IsOk());
    EXPECT_TRUE(worker->Shutdown().IsOk());
    EXPECT_EQ(finalized, 4);
    EXPECT_EQ(destroyed, 4);
}

TEST_F(HixlEndpointBatchTest, DuplicateDeviceRollsBackOnlyTheFirstEngine)
{
    HixlOptions options{ HixlMode::BufferPool, false, { 0, 0 }, "127.0.0.1", "4:8" };
    HixlTransport worker(std::move(options), api, [](int32_t) { return Status::OK(); });
    EXPECT_EQ(worker.Init().GetCode(), K_INVALID);
    EXPECT_EQ(finalized, 1);
    EXPECT_EQ(destroyed, 1);
}

TEST_F(HixlEndpointBatchTest, ClientSessionRequiresMatchingWorkerOptions)
{
    for (auto mode : { HixlMode::FabricMem, HixlMode::BufferPool }) {
        HixlOptions options{ mode, true, { 0 }, "127.0.0.1", mode == HixlMode::BufferPool ? "4:8" : "" };
        HixlSession session(options, api, {});
        options.devices.clear();
        EXPECT_TRUE(session.CanReuseForClient(options, 0));
        EXPECT_FALSE(session.CanReuseForClient(options, 1));
        options.csEnable = true;
        EXPECT_FALSE(session.CanReuseForClient(options, 0));
        options.csEnable = false;
        if (mode == HixlMode::FabricMem) {
            options.aicpuUnfold = false;
        } else {
            options.bufferPool = "8:16";
        }
        EXPECT_FALSE(session.CanReuseForClient(options, 0));
    }
}

TEST_F(HixlEndpointBatchTest, FailedAclDeviceBindIsNotCalledAgainForErrorReporting)
{
    int calls = 0;
    auto setDevice = [&](int32_t) { return ++calls; };
    HixlOptions options{ HixlMode::FabricMem, true, { 0 }, "127.0.0.1", {} };
    HixlTransport transport(std::move(options), api, [&](int32_t device) { RETURN_ACL_RESULT(setDevice(device)); });
    auto rc = transport.Init();
    EXPECT_EQ(rc.GetCode(), K_ACL_ERROR);
    EXPECT_NE(rc.GetMsg().find("ACL api failed with error code 1,"), std::string::npos);
    EXPECT_EQ(calls, 1);
}

TEST_F(HixlEndpointBatchTest, UnregisterBindFailureQuarantinesSharedSession)
{
    bool failBind = false;
    HixlOptions options{ HixlMode::RoceDirect, true, { 0 }, "127.0.0.1", {} };
    HixlTransport transport(std::move(options), api, [&](int32_t) {
        return std::exchange(failBind, false) ? Status(K_ACL_ERROR, "bind failed") : Status::OK();
    });
    ASSERT_TRUE(transport.Init().IsOk());
    auto *ptr = reinterpret_cast<void *>(16);
    ASSERT_TRUE(transport.RegisterMemory(ptr, 8).IsOk());
    failBind = true;
    std::vector<void *> outstanding{ ptr };
    const auto session = "session_id=" + std::to_string(transport.SessionId());
    const auto rc = transport.UnregisterMemories(outstanding);
    EXPECT_EQ(rc.GetCode(), K_ACL_ERROR);
    EXPECT_NE(rc.GetMsg().find(session), std::string::npos);
    for (const auto *field : { "bind failed", "device_id=0", "region_id=1", "bytes=8" }) {
        EXPECT_NE(rc.GetMsg().find(field), std::string::npos) << rc;
    }
    EXPECT_NE(transport.UnregisterMemories(outstanding).GetMsg().find(session), std::string::npos);
    EXPECT_EQ(outstanding, (std::vector<void *>{ ptr }));
    EXPECT_TRUE(transport.IsQuarantined());
    EXPECT_EQ(transport.RegisterMemory(ptr, 8).GetCode(), K_NOT_READY);
    EXPECT_NE(transport.Shutdown().GetMsg().find(session), std::string::npos);
    EXPECT_EQ(registrations, 1);
    EXPECT_EQ(releases, 0);
    delete engine;  // The quarantined fake engine has no outstanding DMA.
}

TEST_F(HixlEndpointBatchTest, BufferPoolDisconnectsBothPeersAndReconnectsWithRetainedMemory)
{
    static std::map<std::string, int> disconnects;
    disconnects.clear();
    api.disconnect_engine = [](DsHixlEngineHandle, DsHixlStringView endpoint, int32_t, uint32_t *) {
        ++disconnects[std::string(endpoint.data, endpoint.size)];
        return DS_HIXL_OK;
    };
    api.deregister_memory = [](DsHixlEngineHandle, DsHixlMemHandle, uint32_t *) {
        EXPECT_EQ(disconnects, engine->connects);
        ++releases;
        return DS_HIXL_OK;
    };
    auto client = Make(HixlMode::BufferPool, true);
    ASSERT_TRUE(client->Init().IsOk());
    auto *buffer = reinterpret_cast<void *>(16);
    auto *retained = reinterpret_cast<void *>(64);
    std::vector<void *> first, second, remaining;
    ASSERT_TRUE(client->RegisterDeviceMemories({ buffer }, { 8 }, first).IsOk());
    ASSERT_TRUE(client->RegisterDeviceMemories({ buffer }, { 8 }, second).IsOk());
    ASSERT_TRUE(client->RegisterDeviceMemories({ retained }, { 8 }, remaining).IsOk());
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    HixlTransferTask write{ HixlOp::Write, "127.0.0.1:30001", {{16, 100, 8}}, deadline, 1 };
    HixlTransferTask read{ HixlOp::Read, "127.0.0.1:30002", {{64, 200, 8}}, deadline, 1 };
    ASSERT_TRUE(client->Submit(write).get().status.IsOk());
    ASSERT_TRUE(client->Submit(read).get().status.IsOk());
    ASSERT_TRUE(client->UnregisterMemories(first).IsOk());
    EXPECT_TRUE(disconnects.empty());
    EXPECT_EQ(releases, 0);
    ASSERT_TRUE(client->UnregisterMemories(second).IsOk());
    EXPECT_EQ(disconnects.size(), 2u);
    EXPECT_EQ(releases, 1);
    EXPECT_FALSE(client->IsQuarantined());
    ASSERT_TRUE(client->Submit(read).get().status.IsOk());
    EXPECT_EQ(engine->connects[read.endpoint], 2);
    EXPECT_EQ(engine->connects[write.endpoint], 1);
    EXPECT_EQ(registrations, 2);
    EXPECT_TRUE(client->RegisterMemory(buffer, 8).IsOk());
}

TEST_F(HixlEndpointBatchTest, RegistrationRollbackPreservesEarlierBatchAndOriginalError)
{
    for (auto mode : { HixlMode::BufferPool, HixlMode::RoceDirect }) {
        SCOPED_TRACE(HixlModeName(mode));
        auto client = Make(mode, true);
        ASSERT_TRUE(client->Init().IsOk());
        auto *keep = reinterpret_cast<void *>(16);
        auto *added = reinterpret_cast<void *>(64);
        auto *overlap = reinterpret_cast<void *>(68);
        std::vector<void *> outstanding;
        ASSERT_TRUE(client->RegisterDeviceMemories({ keep }, { 8 }, outstanding).IsOk());
        const int before = releases;
        auto rc = client->RegisterDeviceMemories({ keep, added, overlap }, { 8, 8, 8 }, outstanding);
        EXPECT_EQ(rc.GetCode(), K_INVALID);
        EXPECT_NE(rc.GetMsg().find("Overlapping HIXL registrations"), std::string::npos);
        EXPECT_EQ(outstanding, (std::vector<void *>{ keep }));
        EXPECT_EQ(releases, before + 1);
        EXPECT_FALSE(client->IsQuarantined());
        ASSERT_TRUE(client->RegisterDeviceMemories({ added }, { 8 }, outstanding).IsOk());
        ASSERT_TRUE(client->UnregisterMemories(outstanding).IsOk());
        EXPECT_EQ(releases, before + 3);
    }
}

TEST_F(HixlEndpointBatchTest, RegistrationAllocationFailureRollsBackBatchAndRetriesThroughPlugin)
{
    HixlOptions options{ HixlMode::BufferPool, true, { 3 }, "127.0.0.1", "4:8" };
    bool failOnce = true;
    HixlTransport client(std::move(options), api, [&](int32_t) {
        if (registrations == 2 && failOnce) {
            failOnce = false;
            throw std::bad_alloc();
        }
        return Status::OK();
    });
    ASSERT_TRUE(client.Init().IsOk());
    auto *keep = reinterpret_cast<void *>(16);
    auto *first = reinterpret_cast<void *>(64);
    auto *second = reinterpret_cast<void *>(128);
    std::vector<void *> outstanding;
    ASSERT_TRUE(client.RegisterDeviceMemories({ keep }, { 8 }, outstanding).IsOk());
    auto rc = client.RegisterDeviceMemories({ first, second }, { 8, 8 }, outstanding);
    EXPECT_EQ(rc.GetCode(), K_OUT_OF_MEMORY);
    EXPECT_EQ(outstanding, (std::vector<void *>{ keep }));
    EXPECT_EQ(releases, 1);
    EXPECT_EQ(registrations, 2);
    EXPECT_FALSE(client.IsQuarantined());
    ASSERT_TRUE(client.RegisterDeviceMemories({ keep }, { 8 }, outstanding).IsOk());
    EXPECT_EQ(registrations, 2);
    ASSERT_TRUE(client.RegisterDeviceMemories({ first, second }, { 8, 8 }, outstanding).IsOk());
    EXPECT_EQ(registrations, 4);
    ASSERT_TRUE(client.UnregisterMemories(outstanding).IsOk());
    EXPECT_EQ(releases, 4);
}

TEST_F(HixlEndpointBatchTest, BufferPoolRollbackReportsSecondDisconnectFailureAndRetainsRegistrations)
{
    static int disconnects;
    disconnects = 0;
    api.disconnect_engine = [](DsHixlEngineHandle, DsHixlStringView, int32_t, uint32_t *vendor) {
        if (++disconnects == 2) {
            *vendor = 103901;
            return DS_HIXL_RUNTIME_ERROR;
        }
        return DS_HIXL_OK;
    };
    auto client = Make(HixlMode::BufferPool, true);
    ASSERT_TRUE(client->Init().IsOk());
    auto *keep = reinterpret_cast<void *>(16);
    auto *added = reinterpret_cast<void *>(64);
    std::vector<void *> outstanding;
    ASSERT_TRUE(client->RegisterDeviceMemories({ keep }, { 8 }, outstanding).IsOk());
    for (auto endpoint : { "127.0.0.1:30001", "127.0.0.1:30002" }) {
        HixlTransferTask task{ HixlOp::Read, endpoint, {{16, 100, 8}},
                               std::chrono::steady_clock::now() + std::chrono::seconds(2), 1 };
        ASSERT_TRUE(client->Submit(task).get().status.IsOk());
    }
    auto rc = client->RegisterDeviceMemories({ added, reinterpret_cast<void *>(68) }, { 8, 8 }, outstanding);
    EXPECT_EQ(rc.GetCode(), K_NOT_READY);
    EXPECT_NE(rc.GetMsg().find("Overlapping HIXL registrations"), std::string::npos);
    EXPECT_NE(rc.GetMsg().find("disconnect_engine"), std::string::npos);
    EXPECT_NE(rc.GetMsg().find("vendor=103901"), std::string::npos);
    EXPECT_NE(rc.GetMsg().find("session_id=" + std::to_string(client->SessionId())), std::string::npos);
    EXPECT_NE(rc.GetMsg().find("region_id=2"), std::string::npos);
    EXPECT_NE(rc.GetMsg().find("requires process restart"), std::string::npos);
    EXPECT_EQ(outstanding, (std::vector<void *>{ keep, added }));
    EXPECT_EQ(releases, 0);
    ASSERT_TRUE(client->IsQuarantined());
    delete engine;
}

TEST_F(HixlEndpointBatchTest, PartialRollbackRemovesOnlySuccessfullyDeregisteredAddresses)
{
    api.deregister_memory = [](DsHixlEngineHandle, DsHixlMemHandle, uint32_t *) {
        return ++releases == 2 ? DS_HIXL_RUNTIME_ERROR : DS_HIXL_OK;
    };
    auto client = Make(HixlMode::BufferPool, true);
    ASSERT_TRUE(client->Init().IsOk());
    auto *first = reinterpret_cast<void *>(16);
    auto *second = reinterpret_cast<void *>(64);
    auto *third = reinterpret_cast<void *>(128);
    std::vector<void *> outstanding;
    failAt = 4;
    auto rc = client->RegisterDeviceMemories({ first, second, third, reinterpret_cast<void *>(256) },
                                             { 8, 8, 8, 8 }, outstanding);
    EXPECT_EQ(rc.GetCode(), K_NOT_READY);
    EXPECT_NE(rc.GetMsg().find("HIXL register_memory failed"), std::string::npos);
    EXPECT_NE(rc.GetMsg().find("HIXL deregister_memory failed"), std::string::npos);
    EXPECT_EQ(outstanding, (std::vector<void *>{ first, second }));
    EXPECT_EQ(releases, 2);
    ASSERT_TRUE(client->IsQuarantined());
    delete engine;
}

TEST_F(HixlEndpointBatchTest, BufferPoolDisconnectFailureRetainsMemoryAndQuarantinesSession)
{
    api.disconnect_engine = [](DsHixlEngineHandle, DsHixlStringView, int32_t, uint32_t *) {
        return DS_HIXL_RUNTIME_ERROR;
    };
    auto client = Make(HixlMode::BufferPool, true);
    ASSERT_TRUE(client->Init().IsOk());
    auto *buffer = reinterpret_cast<void *>(16);
    ASSERT_TRUE(client->RegisterMemory(buffer, 8).IsOk());
    HixlTransferTask task{ HixlOp::Read, "127.0.0.1:30001", {{16, 100, 8}},
                           std::chrono::steady_clock::now() + std::chrono::seconds(2), 1 };
    ASSERT_TRUE(client->Submit(task).get().status.IsOk());
    std::vector<void *> outstanding{ buffer };
    EXPECT_TRUE(client->UnregisterMemories(outstanding).IsError());
    EXPECT_EQ(outstanding, (std::vector<void *>{ buffer }));
    EXPECT_EQ(releases, 0);
    ASSERT_TRUE(client->IsQuarantined());
    EXPECT_EQ(client->RegisterMemory(buffer, 8).GetCode(), K_NOT_READY);
    delete engine;  // The quarantined fake engine has no outstanding DMA.
}

TEST_F(HixlEndpointBatchTest, PendingUnregisterDrainsAcceptedWorkWithoutAdmittingRefills)
{
    using namespace std::chrono;
    static std::mutex mutex;
    static std::condition_variable cv;
    static bool active, finish;
    static int disconnects;
    active = finish = false;
    disconnects = 0;
    api.transfer_sync = [](DsHixlEngineHandle, const DsHixlTransferRequest *req, uint32_t *) {
        if (req->operation == DS_HIXL_TRANSFER_WRITE) {
            std::unique_lock<std::mutex> lock(mutex);
            active = true;
            cv.notify_all();
            if (!cv.wait_for(lock, seconds(8), [] { return finish; })) {
                return DS_HIXL_RUNTIME_ERROR;
            }
        }
        return DS_HIXL_OK;
    };
    api.disconnect_engine = [](DsHixlEngineHandle, DsHixlStringView, int32_t, uint32_t *) {
        ++disconnects;
        return DS_HIXL_OK;
    };
    HixlOptions options{ HixlMode::RoceDirect, true, { 0 }, "127.0.0.1", {} };
    options.threads = 2;
    HixlTransport transport(options, api, [](int32_t) { return Status::OK(); });
    ASSERT_TRUE(transport.Init().IsOk());
    auto *keep = reinterpret_cast<void *>(16);
    std::vector<void *> leaving{ reinterpret_cast<void *>(64), reinterpret_cast<void *>(96) };
    ASSERT_TRUE(transport.RegisterMemory(keep, 8).IsOk());
    for (auto *address : leaving) {
        ASSERT_TRUE(transport.RegisterMemory(address, 8).IsOk());
    }
    HixlTransferTask task{ HixlOp::Write, "127.0.0.1:30001", {{16, 100, 8}},
                           steady_clock::now() + seconds(10), 1 };
    auto write = transport.Submit(task);
    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, seconds(3), [] { return active; }));
    }
    auto drain = std::async(std::launch::async, [&] { return transport.UnregisterMemories(leaving); });
    task.op = HixlOp::Read;
    const auto until = steady_clock::now() + seconds(3);
    Status rc;
    do {
        task.deadline = steady_clock::now() + milliseconds(100);
        rc = transport.Submit(task).get().status;
    } while (rc.IsOk() && steady_clock::now() < until);
    EXPECT_EQ(rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_NE(rc.GetMsg().find("admission"), std::string::npos);
    {
        std::lock_guard<std::mutex> lock(mutex);
        finish = true;
        cv.notify_all();
    }
    EXPECT_TRUE(write.get().status.IsOk());
    EXPECT_TRUE(drain.get().IsOk());
    EXPECT_TRUE(leaving.empty());
    EXPECT_EQ(disconnects, 1);
    EXPECT_EQ(releases, 2);
    task.deadline = steady_clock::now() + seconds(2);
    EXPECT_TRUE(transport.Submit(task).get().status.IsOk());
}

TEST_F(HixlEndpointBatchTest, ReadAndWriteCanExecuteTogetherOnOneConnectedEndpoint)
{
    static std::mutex gate;
    static std::condition_variable entered;
    static unsigned operations;
    operations = 0;
    auto transport = Make(HixlMode::FabricMem, true);
    ASSERT_TRUE(transport->Init().IsOk());
    const std::string endpoint = "192.0.2.1:30001";
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    HixlTransferTask task{ HixlOp::Read, endpoint, {{ 1, 2, 1 }}, deadline, 1 };
    ASSERT_TRUE(transport->Submit(task).get().status.IsOk());
    api.transfer_sync = [](DsHixlEngineHandle, const DsHixlTransferRequest *req, uint32_t *) {
        std::unique_lock<std::mutex> lock(gate);
        operations |= req->operation == DS_HIXL_TRANSFER_READ ? 1U : 2U;
        entered.notify_all();
        return entered.wait_for(lock, std::chrono::seconds(2), [] { return operations == 3; })
                   ? DS_HIXL_OK : DS_HIXL_RUNTIME_ERROR;
    };
    auto read = transport->Submit(task);
    task.op = HixlOp::Write;
    auto write = transport->Submit(task);
    EXPECT_TRUE(read.get().status.IsOk());
    EXPECT_TRUE(write.get().status.IsOk());
    EXPECT_EQ(engine->connects[endpoint], 1);
}

TEST_F(HixlEndpointBatchTest, OneSyncPerTargetEngineNotPerWorkerOrBlob)
{
    auto transport = Make(HixlMode::FabricMem, true);
    ASSERT_TRUE(transport->Init().IsOk());
    const std::string first = "192.0.2.1:30001", second = "192.0.2.1:30002";
    HixlEndpointBatches groups;
    GetRspPb response;
    for (auto &endpoint : { first, second }) {
        auto *source = response.add_hixl_sources();
        source->set_hixl_endpoint(endpoint);
        source->set_hixl_registration_epoch(1);
    }
    for (uintptr_t i = 0; i < 8; ++i) {
        auto *object = response.add_objects();
        object->set_hixl_source_index(i < 5 ? 0 : 1);
        auto *region = object->mutable_hixl_region();
        region->set_address(i + 1);
        region->set_size(1);
        DeviceBlobList list;
        list.blobs.emplace_back(Blob{ reinterpret_cast<void *>(1), 1 });
        ASSERT_TRUE(object_cache::AppendHixlRead(response, *object, list, groups).IsOk());
    }
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    ASSERT_TRUE(transport->Transfer(HixlOp::Read, groups, deadline).status.IsOk());
    ASSERT_TRUE(transport->Transfer(HixlOp::Write, groups, deadline).status.IsOk());
    EXPECT_EQ(engine->connects[first], 1);
    EXPECT_EQ(engine->connects[second], 1);
    ASSERT_EQ(engine->calls[first].size(), 2u);
    ASSERT_EQ(engine->calls[second].size(), 2u);
    EXPECT_EQ(engine->calls[first][0], (std::vector<uintptr_t>{ 1, 2, 3, 4, 5 }));
    EXPECT_EQ(engine->calls[second][1], (std::vector<uintptr_t>{ 6, 7, 8 }));
    EXPECT_EQ(registrations, 0);
    groups.at(first).registrationEpoch = 2;
    ASSERT_TRUE(transport->Transfer(HixlOp::Read, groups, deadline).status.IsOk());
    EXPECT_EQ(engine->connects[first], 2);
    EXPECT_EQ(engine->connects[second], 1);
    groups.at(first).segments.clear();
    EXPECT_EQ(transport->ConsumeBatches(HixlOp::Read, groups, deadline).status.GetCode(), K_INVALID);
    EXPECT_EQ(std::make_pair(groups.at(first).completed, groups.at(second).completed), std::make_pair(false, true));
}

TEST_F(HixlEndpointBatchTest, EachCallSuppliesItsOwnSlicesOfTheSamePayload)
{
    GetRspPb::ObjectInfoPb object;
    auto *region = object.mutable_hixl_region();
    region->set_address(100);
    region->set_size(8);
    DeviceBlobList list;
    list.blobs = { { reinterpret_cast<void *>(1), 4 }, { reinterpret_cast<void *>(5), 4 } };
    HixlEndpointBatch batch;
    ASSERT_TRUE(object_cache::AppendHixlObject(*region, list, batch).IsOk());
    ASSERT_EQ(batch.segments.size(), 2u);
    EXPECT_EQ(batch.segments[1].remoteAddr, 104u);
    batch.segments.clear();
    list.blobs[0].size = 3;
    list.blobs[1].size = 5;
    ASSERT_TRUE(object_cache::AppendHixlObject(*region, list, batch).IsOk());
    ASSERT_EQ(batch.segments.size(), 2u);
    EXPECT_EQ(batch.segments[1].remoteAddr, 103u);
    for (uint64_t badSize : { 7u, 9u }) {
        region->set_size(badSize);
        EXPECT_EQ(object_cache::AppendHixlObject(*region, list, batch).GetCode(), K_INVALID);
    }
}

TEST_F(HixlEndpointBatchTest, BoundWorkerAAndReplicaBServeTheirOwnRangesInOneRead)
{
    const HostPort a("192.0.2.1", 10), b("192.0.2.2", 10);
    char key1[] = "abcdefgh", key2[] = "12345678", output[2][8]{};
    std::vector<DeviceBlobList> destinations(2);
    for (size_t i = 0; i < destinations.size(); ++i) {
        destinations[i].blobs = { { output[i], 3 }, { output[i] + 3, 5 } };
    }
    GetRspPb fromA;
    auto setRange = [&](const HostPort &worker, const std::string &endpoint, char *bytes) {
        auto *item = fromA.add_objects();
        item->set_object_index(fromA.objects_size() - 1);
        item->set_hixl_source_index(fromA.hixl_sources_size());
        auto *source = fromA.add_hixl_sources();
        source->set_worker_address(worker.ToString());
        source->set_hixl_endpoint(endpoint);
        auto *range = item->mutable_hixl_region();
        range->set_address(reinterpret_cast<uintptr_t>(bytes));
        range->set_size(8);
    };
    setRange(a, "192.0.2.1:30001", key1);
    setRange(b, "192.0.2.2:30002", key2);
    HixlEndpointBatches groups;
    for (const auto &item : fromA.objects()) {
        ASSERT_TRUE(object_cache::AppendHixlRead(fromA, item, destinations[item.object_index()], groups).IsOk());
    }
    ASSERT_EQ(groups.size(), 2u);
    EXPECT_EQ(groups.at(fromA.hixl_sources(0).hixl_endpoint()).segments.front().remoteAddr, reinterpret_cast<uintptr_t>(key1));
    EXPECT_EQ(groups.at(fromA.hixl_sources(1).hixl_endpoint()).segments.front().remoteAddr, reinterpret_cast<uintptr_t>(key2));
    api.transfer_sync = [](DsHixlEngineHandle, const DsHixlTransferRequest *req, uint32_t *) {
        for (uint32_t i = 0; i < req->descriptorCount; ++i) {
            const auto &d = req->descriptors[i];
            std::memcpy(reinterpret_cast<void *>(d.localAddr), reinterpret_cast<const void *>(d.remoteAddr), d.length);
        }
        return DS_HIXL_OK;
    };
    auto client = Make(HixlMode::FabricMem, true);
    ASSERT_TRUE(client->Init().IsOk());
    ASSERT_TRUE(client->Transfer(HixlOp::Read, groups, std::chrono::steady_clock::now() + std::chrono::seconds(5)).status.IsOk());
    EXPECT_EQ(std::string(output[0], 8), "abcdefgh");
    EXPECT_EQ(std::string(output[1], 8), "12345678");
}

TEST_F(HixlEndpointBatchTest, SharedRegistrationRollsBackEverySuccessfulEngine)
{
    auto transport = Make(HixlMode::FabricMem, false);
    ASSERT_TRUE(transport->Init().IsOk());
    void *arena = nullptr;
    failAt = 2;
    EXPECT_TRUE(transport->AllocateHostArena(3, 128, arena).IsError());
    EXPECT_EQ(arena, nullptr);
    EXPECT_EQ(transport->FabricMemoryBytes(), 0u);
    EXPECT_EQ(releases, 1);
    ASSERT_TRUE(transport->AllocateHostArena(3, 128, arena).IsOk());
    EXPECT_NE(arena, nullptr);
    EXPECT_EQ(registrations, 4);
    EXPECT_EQ(transport->FabricMemoryBytes(), 128u);
    ASSERT_TRUE(transport->UnregisterMemory(arena).IsOk());
    EXPECT_EQ(releases, 3);
    EXPECT_EQ(transport->FabricMemoryBytes(), 0u);
}

TEST_F(HixlEndpointBatchTest, OwnerOnlyRegisterFailureDoesNotPublishAnArena)
{
    auto worker = Make(HixlMode::FabricMem, false, true);
    ASSERT_TRUE(worker->Init().IsOk());
    void *arena = nullptr;
    failAt = 1;
    EXPECT_EQ(worker->AllocateHostArena(0, 128, arena).GetCode(), K_RUNTIME_ERROR);
    EXPECT_EQ(arena, nullptr);
    EXPECT_EQ(worker->RegistrationEpoch(), 0u);
    EXPECT_EQ(worker->FabricMemoryBytes(), 0u);
    ASSERT_TRUE(worker->AllocateHostArena(0, 128, arena).IsOk());
    ASSERT_TRUE(worker->UnregisterMemory(arena).IsOk());
    EXPECT_EQ(releases, 1);
}

TEST_F(HixlEndpointBatchTest, ReadWriteRoundTripAcrossTwoSharedArenas)
{
    api.transfer_sync = [](DsHixlEngineHandle, const DsHixlTransferRequest *req, uint32_t *) {
        for (uint32_t i = 0; i < req->descriptorCount; ++i) {
            const auto &desc = req->descriptors[i];
            auto *local = reinterpret_cast<void *>(desc.localAddr);
            auto *remote = reinterpret_cast<void *>(desc.remoteAddr);
            if (req->operation == DS_HIXL_TRANSFER_WRITE) {
                std::memcpy(remote, local, desc.length);
            } else if (req->operation == DS_HIXL_TRANSFER_READ) {
                std::memcpy(local, remote, desc.length);
            } else {
                return DS_HIXL_INVALID_ARGUMENT;
            }
        }
        return DS_HIXL_OK;
    };
    auto worker = Make(HixlMode::FabricMem, false);
    auto client = Make(HixlMode::FabricMem, true);
    ASSERT_TRUE(worker->Init().IsOk());
    ASSERT_TRUE(client->Init().IsOk());
    std::string endpoint;
    ASSERT_TRUE(worker->GetLocalEndpoint(0, -1, endpoint).IsOk());
    HixlEndpointBatches write, read;
    uint64_t input[] = { 11, 22, 33, 44 }, output[4] = {};
    void *arenas[2] = {};
    for (size_t i = 0; i < 2; ++i) {
        ASSERT_TRUE(worker->AllocateHostArena(i == 0 ? 3 : 0, sizeof(input), arenas[i]).IsOk());
        for (size_t j = 0; j < 2; ++j) {
            auto remote = reinterpret_cast<uintptr_t>(arenas[i]) + j * sizeof(uint64_t);
            write[endpoint].segments.push_back({ reinterpret_cast<uintptr_t>(&input[i * 2 + j]), remote, sizeof(uint64_t) });
            read[endpoint].segments.push_back({ reinterpret_cast<uintptr_t>(&output[i * 2 + j]), remote, sizeof(uint64_t) });
        }
    }
    EXPECT_EQ(registrations, 4);
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    ASSERT_TRUE(client->Transfer(HixlOp::Write, std::move(write), deadline).status.IsOk());
    ASSERT_TRUE(client->Transfer(HixlOp::Read, std::move(read), deadline).status.IsOk());
    EXPECT_TRUE(std::equal(std::begin(input), std::end(input), std::begin(output)));
    ASSERT_TRUE(client->Shutdown().IsOk());
    ASSERT_TRUE(worker->Shutdown().IsOk());
    for (auto *arena : arenas) {
        EXPECT_TRUE(worker->UnregisterMemory(arena).IsOk());
    }
    EXPECT_EQ(worker->FabricMemoryBytes(), 0u);
}

TEST_F(HixlEndpointBatchTest, OwnerOnlyFabricWritesAndReadsOnlyThroughEachArenasEngine)
{
    const int32_t devices[] = { 3, 0 };
    auto worker = Make(HixlMode::FabricMem, false, true);
    ASSERT_TRUE(worker->Init().IsOk());
    void *arenas[2] = {};
    uint64_t input[] = { 11, 22, 33, 44 }, output[4] = {};
    MultiCreateRspPb create;
    GetRspPb get;
    const int32_t clientPhysicalId = 9;
    EXPECT_EQ(worker->AllocateHostArena(1, sizeof(input), arenas[0]).GetCode(), K_INVALID);
    std::string invalid;
    EXPECT_EQ(worker->GetLocalEndpoint(clientPhysicalId, -1, invalid).GetCode(), K_INVALID);
    EXPECT_EQ(worker->GetLocalEndpoint(clientPhysicalId, 1, invalid).GetCode(), K_INVALID);
    for (size_t i = 0; i < std::size(devices); ++i) {
        ASSERT_TRUE(worker->AllocateHostArena(devices[i], sizeof(input), arenas[i]).IsOk());
        auto &endpoint = *create.add_hixl_endpoints();
        ASSERT_TRUE(worker->GetLocalEndpoint(clientPhysicalId, devices[i], endpoint).IsOk());
        create.add_hixl_registration_epoch(worker->RegistrationEpoch());
        auto *source = get.add_hixl_sources();
        source->set_hixl_endpoint(endpoint);
        source->set_hixl_registration_epoch(create.hixl_registration_epoch(i));
        EXPECT_EQ(hostRanges.at(endpoint).size(), 1u);
        EXPECT_EQ(hostRanges.at(endpoint).count(reinterpret_cast<uintptr_t>(arenas[i])), 1u);
    }
    ASSERT_EQ(registrations, 2);
    ASSERT_NE(create.hixl_endpoints(0), create.hixl_endpoints(1));
    ASSERT_TRUE(object_cache::CheckHixlWriteTargets(HixlMode::FabricMem, create).IsOk());
    HixlEndpointBatches write, read;
    for (size_t i = 0; i < std::size(input); ++i) {
        const auto owner = i % std::size(arenas);
        auto *item = create.add_results();
        item->set_hixl_endpoint_index(owner);
        item->mutable_hixl_region()->set_address(reinterpret_cast<uintptr_t>(arenas[owner]) + i * sizeof(input[i]));
        item->mutable_hixl_region()->set_size(sizeof(input[i]));
        auto *object = get.add_objects();
        object->set_hixl_source_index(owner);
        *object->mutable_hixl_region() = item->hixl_region();
        DeviceBlobList src, dst;
        src.blobs = { { &input[i], sizeof(input[i]) } };
        dst.blobs = { { &output[i], sizeof(output[i]) } };
        ASSERT_TRUE(object_cache::AppendHixlWrite(create, *item, src, write).IsOk());
        ASSERT_TRUE(object_cache::AppendHixlRead(get, *object, dst, read).IsOk());
    }
    ASSERT_EQ(write.size(), 2u);
    ASSERT_EQ(read.size(), 2u);
    api.transfer_sync = [](DsHixlEngineHandle, const DsHixlTransferRequest *req, uint32_t *) {
        const std::string endpoint(req->remoteEndpoint.data, req->remoteEndpoint.size);
        const auto &engines = std::as_const(hostRanges);
        auto owner = engines.find(endpoint);
        if (owner == engines.end() || owner->second.size() != 1) {
            return DS_HIXL_INVALID_ARGUMENT;
        }
        const auto [base, size] = *owner->second.begin();
        for (uint32_t i = 0; i < req->descriptorCount; ++i) {
            const auto &seg = req->descriptors[i];
            if (seg.remoteAddr < base || seg.length > size || seg.remoteAddr - base > size - seg.length) {
                return DS_HIXL_INVALID_ARGUMENT;
            }
            void *local = reinterpret_cast<void *>(seg.localAddr), *remote = reinterpret_cast<void *>(seg.remoteAddr);
            if (req->operation == DS_HIXL_TRANSFER_WRITE) {
                std::memcpy(remote, local, seg.length);
            } else {
                std::memcpy(local, remote, seg.length);
            }
        }
        return DS_HIXL_OK;
    };
    auto client = Make(HixlMode::FabricMem, true);
    ASSERT_TRUE(client->Init().IsOk());
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    ASSERT_TRUE(client->Transfer(HixlOp::Write, std::move(write), deadline).status.IsOk());
    ASSERT_TRUE(client->Transfer(HixlOp::Read, std::move(read), deadline).status.IsOk());
    EXPECT_TRUE(std::equal(std::begin(input), std::end(input), std::begin(output)));
    for (auto *arena : arenas) {
        EXPECT_TRUE(worker->UnregisterMemory(arena).IsOk());
    }
    EXPECT_EQ(releases, 2);
    EXPECT_EQ(worker->FabricMemoryBytes(), 0u);
}

TEST_F(HixlEndpointBatchTest, UncertainDeviceCompletionStopsAllFurtherSubmissions)
{
    Engine *native = nullptr;
    // The fake owns no DMA. Unlike a real failed transfer it can be explicitly torn down by the test.
    api.transfer_sync = [](DsHixlEngineHandle, const DsHixlTransferRequest *, uint32_t *) {
        return DS_HIXL_RUNTIME_ERROR;
    };
    {
        auto transport = Make(HixlMode::FabricMem, true);
        ASSERT_TRUE(transport->Init().IsOk());
        native = engine;
        HixlEndpointBatches group;
        group["192.0.2.1:30001"].segments = { { 1, 2, 1 } };
        auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        auto write = transport->Transfer(HixlOp::Write, group, deadline);
        EXPECT_EQ(write.status.GetCode(), K_RUNTIME_ERROR);
        EXPECT_FALSE(write.safeToRelease);
        EXPECT_TRUE(transport->IsQuarantined());
        auto read = transport->Transfer(HixlOp::Read, group, deadline);
        EXPECT_EQ(read.status.GetCode(), K_NOT_READY);
        EXPECT_TRUE(read.safeToRelease);
    }
    delete native;
}

TEST_F(HixlEndpointBatchTest, EndpointAffinityUsesConfiguredOrderAndPhysicalDevice)
{
    for (auto mode : { HixlMode::FabricMem, HixlMode::BufferPool }) {
        auto transport = Make(mode, false);
        ASSERT_TRUE(transport->Init().IsOk());
        std::string first, second, repeat;
        EXPECT_TRUE(transport->GetLocalEndpoint(0, 3, first).IsOk());
        EXPECT_TRUE(transport->GetLocalEndpoint(1, 3, second).IsOk());
        EXPECT_TRUE(transport->GetLocalEndpoint(2, 0, repeat).IsOk());
        EXPECT_NE(first, second);
        EXPECT_EQ(first, repeat);
        EXPECT_EQ(transport->GetLocalEndpoint(-1, 3, repeat).GetCode(), K_INVALID);
    }
    api.structSize = offsetof(DsHixlApi, malloc_memory);
    EXPECT_EQ(Make(HixlMode::FabricMem, true)->Init().GetCode(), K_NOT_SUPPORTED);
    EXPECT_TRUE(Make(HixlMode::BufferPool, true)->Init().IsOk());
}

TEST_F(HixlEndpointBatchTest, DoesNotAdvertiseWildcardAsLocalEndpoint)
{
    HixlOptions options{ HixlMode::BufferPool, true, { 0 }, "0.0.0.0", "4:8" };
    HixlTransport transport(std::move(options), api, [](int32_t) { return Status::OK(); });
    EXPECT_EQ(transport.Init().GetCode(), K_INVALID);
    EXPECT_EQ(engine, nullptr);
}

TEST_F(HixlEndpointBatchTest, EmptyListenerDeviceListCannotServeOrAllocate)
{
    HixlOptions options{ HixlMode::FabricMem, false, {}, "127.0.0.1", {} };
    HixlTransport transport(std::move(options), api, [](int32_t) { return Status::OK(); });
    EXPECT_EQ(transport.Init().GetCode(), K_INVALID);
    std::string endpoint;
    EXPECT_EQ(transport.GetLocalEndpoint(0, -1, endpoint).GetCode(), K_NOT_READY);
    EXPECT_TRUE(endpoint.empty());
    void *arena = nullptr;
    EXPECT_EQ(transport.AllocateHostArena(0, 4096, arena).GetCode(), K_NOT_READY);
    EXPECT_EQ(arena, nullptr);
}

TEST_F(HixlEndpointBatchTest, RelayPoolIsAnEngineOptionForBothPeers)
{
    for (bool client : { false, true }) {
        auto transport = Make(HixlMode::BufferPool, client);
        ASSERT_TRUE(transport->Init().IsOk());
        EXPECT_EQ(engine->options.at("BufferPool"), "4:8");
        EXPECT_EQ(engine->options.count("EnableUseFabricMem"), 0u);
        EXPECT_EQ(registrations, 0);
    }
}

TEST_F(HixlEndpointBatchTest, ReadsAndWritesLeaveDeviceRegistrationValidationToPlugin)
{
    static int attempts;
    static DsHixlResult result;
    api.transfer_sync = [](DsHixlEngineHandle, const DsHixlTransferRequest *, uint32_t *vendor) {
        ++attempts;
        *vendor = result == DS_HIXL_INVALID_ARGUMENT ? 1 : 0;
        return result;
    };
    for (auto mode : { HixlMode::RoceDirect, HixlMode::BufferPool }) {
        auto transport = Make(mode, true);
        ASSERT_TRUE(transport->Init().IsOk());
        HixlEndpointBatches group;
        group["192.0.2.1:30001"].segments = { { 16, 100, 8 } };
        auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        const auto before = registrations;
        attempts = 0;
        result = DS_HIXL_INVALID_ARGUMENT;
        for (auto op : { HixlOp::Read, HixlOp::Write }) {
            EXPECT_EQ(transport->Transfer(op, group, deadline).status.GetCode(), K_INVALID);
        }
        EXPECT_EQ(attempts, 2);
        EXPECT_EQ(registrations, before);
        ASSERT_TRUE(transport->RegisterMemory(reinterpret_cast<void *>(16), 8).IsOk());
        result = DS_HIXL_OK;
        for (auto op : { HixlOp::Read, HixlOp::Write }) {
            EXPECT_TRUE(transport->Transfer(op, group, deadline).status.IsOk());
        }
        EXPECT_EQ(registrations, before + 1);
        EXPECT_EQ(attempts, 4);
    }
}

TEST_F(HixlEndpointBatchTest, DirectRoceUsesCsOptionsOnlyWhenEnabledOnEachPeer)
{
    for (bool client : { false, true }) {
        for (bool cs : { false, true }) {
            HixlOptions options{ HixlMode::RoceDirect, client, { 0 }, "127.0.0.1", {} };
            options.csEnable = cs;
            HixlTransport transport(std::move(options), api, [](int32_t) { return Status::OK(); });
            ASSERT_TRUE(transport.Init().IsOk());
            EXPECT_EQ(engine->options.at("BufferPool"), "0:0");
            EXPECT_EQ(engine->options.count("LocalCommRes"), static_cast<size_t>(cs));
            if (cs) {
                EXPECT_NE(engine->options.at("GlobalResourceConfig").find(R"("roce:device")"), std::string::npos);
            } else {
                EXPECT_EQ(engine->options.count("GlobalResourceConfig"), 0u);
            }
        }
    }
}

TEST_F(HixlEndpointBatchTest, DirectRoceRegistersMappedHostOnAllEnginesAndTransfersFlatPayload)
{
    auto worker = Make(HixlMode::RoceDirect, false);
    ASSERT_TRUE(worker->Init().IsOk());
    EXPECT_EQ(engine->options.at("BufferPool"), "0:0");
    uint8_t host[8]{};
    const auto base = reinterpret_cast<uintptr_t>(host);
    failAt = 2;
    EXPECT_TRUE(worker->RegisterMemory(host, sizeof(host)).IsError());
    EXPECT_EQ(releases, 1);
    EXPECT_EQ(worker->RegistrationEpoch(), 0u);
    ASSERT_TRUE(worker->RegisterMemory(host, sizeof(host)).IsOk());
    EXPECT_EQ(registrations, 4);
    std::string endpoint;
    ASSERT_TRUE(worker->GetLocalEndpoint(1, -1, endpoint).IsOk());
    auto client = Make(HixlMode::RoceDirect, true);
    ASSERT_TRUE(client->Init().IsOk());
    static int activeLinks;
    activeLinks = 0;
    api.connect_engine = [](DsHixlEngineHandle, DsHixlStringView, int32_t, uint32_t *) {
        ++activeLinks;
        return DS_HIXL_OK;
    };
    api.disconnect_engine = [](DsHixlEngineHandle, DsHixlStringView, int32_t, uint32_t *) {
        --activeLinks;
        return DS_HIXL_OK;
    };
    api.deregister_memory = [](DsHixlEngineHandle, DsHixlMemHandle, uint32_t *) {
        EXPECT_EQ(activeLinks, 0);
        ++releases;
        return DS_HIXL_OK;
    };
    api.transfer_sync = [](DsHixlEngineHandle, const DsHixlTransferRequest *req, uint32_t *) {
        for (size_t i = 0; i < req->descriptorCount; ++i) {
            const auto &seg = req->descriptors[i];
            auto *local = reinterpret_cast<void *>(seg.localAddr);
            auto *remote = reinterpret_cast<void *>(seg.remoteAddr);
            if (req->operation == DS_HIXL_TRANSFER_WRITE) {
                std::memcpy(remote, local, seg.length);
            } else {
                std::memcpy(local, remote, seg.length);
            }
        }
        return DS_HIXL_OK;
    };
    uint8_t in[] = { 1, 3, 2, 4, 7, 5, 6, 8 }, out[8]{};
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    auto write = HixlTransferTask{ HixlOp::Write, endpoint,
        {{ reinterpret_cast<uintptr_t>(in), base, 3 }, { reinterpret_cast<uintptr_t>(in + 3), base + 3, 5 }},
        deadline, worker->RegistrationEpoch() };
    ASSERT_TRUE(client->RegisterMemory(in, sizeof(in)).IsOk());
    ASSERT_TRUE(client->RegisterMemory(out, sizeof(out)).IsOk());
    ASSERT_TRUE(client->Submit(write).get().status.IsOk());
    EXPECT_TRUE(std::equal(std::begin(in), std::end(in), host));
    EXPECT_EQ(releases, 1);
    const int afterRegister = registrations;
    auto read = HixlTransferTask{ HixlOp::Read, endpoint,
        {{ reinterpret_cast<uintptr_t>(out), base, 4 }, { reinterpret_cast<uintptr_t>(out + 4), base + 4, 4 }},
        deadline, worker->RegistrationEpoch() };
    ASSERT_TRUE(client->Submit(read).get().status.IsOk());
    EXPECT_TRUE(std::equal(std::begin(in), std::end(in), out));
    EXPECT_EQ(registrations, afterRegister);
    ASSERT_TRUE(client->UnregisterMemory(out).IsOk());
    ASSERT_TRUE(worker->UnregisterMemory(host).IsOk());
}

TEST_F(HixlEndpointBatchTest, DirectRoceSubmitsRemoteReadBeforeLocalCopyAndJoinsBeforeReturn)
{
    static std::mutex mutex;
    static std::condition_variable cv;
    static bool reading, copied;
    reading = copied = false;
    api.transfer_sync = [](DsHixlEngineHandle, const DsHixlTransferRequest *req, uint32_t *) {
        EXPECT_EQ(req->operation, DS_HIXL_TRANSFER_READ);
        std::unique_lock<std::mutex> lock(mutex);
        reading = true;
        cv.notify_all();
        return cv.wait_for(lock, std::chrono::seconds(3), [] { return copied; }) ? DS_HIXL_OK : DS_HIXL_RUNTIME_ERROR;
    };
    HixlOptions options{ HixlMode::RoceDirect, true, { 3 }, "127.0.0.1", {} };
    options.threads = 1;
    auto client = std::make_unique<HixlTransport>(options, api, [](int32_t) { return Status::OK(); });
    ASSERT_TRUE(client->Init().IsOk());
    ASSERT_TRUE(client->RegisterMemory(reinterpret_cast<void *>(16), 8).IsOk());
    HixlEndpointBatches batches;
    auto &remote = batches["127.0.0.1:30001"];
    remote.registrationEpoch = 1;
    remote.segments.push_back({ 16, 100, 8 });
    batches["127.0.0.1:30002"] = remote;
    const auto rc = client->ConsumeBatches(HixlOp::Read, batches,
        std::chrono::steady_clock::now() + std::chrono::seconds(5), [] {
            std::unique_lock<std::mutex> lock(mutex);
            EXPECT_TRUE(cv.wait_for(lock, std::chrono::seconds(3), [] { return reading; }));
            EXPECT_FALSE(copied);
            copied = true;
            cv.notify_all();
        });
    EXPECT_TRUE(rc.status.IsOk());
    EXPECT_TRUE(rc.safeToRelease);
    EXPECT_TRUE(remote.completed);
    EXPECT_TRUE(batches.at("127.0.0.1:30002").completed);
}

TEST_F(HixlEndpointBatchTest, DirectRoceReusesPreRegisteredHbmAcrossConcurrentEndpoints)
{
    static std::mutex mutex;
    static std::condition_variable cv;
    static size_t arrived;
    arrived = 0;
    api.transfer_sync = [](DsHixlEngineHandle, const DsHixlTransferRequest *, uint32_t *) {
        std::unique_lock<std::mutex> lock(mutex);
        ++arrived;
        cv.notify_all();
        return cv.wait_for(lock, std::chrono::seconds(2), [] { return arrived == 2; })
                   ? DS_HIXL_OK : DS_HIXL_RUNTIME_ERROR;
    };
    auto client = Make(HixlMode::RoceDirect, true);
    ASSERT_TRUE(client->Init().IsOk());
    ASSERT_TRUE(client->RegisterMemory(reinterpret_cast<void *>(16), 8).IsOk());
    HixlTransferTask t{ HixlOp::Write, "127.0.0.1:30001", {{16, 100, 8}},
                        std::chrono::steady_clock::now() + std::chrono::seconds(4), 1 };
    auto a = client->Submit(t);
    t.endpoint = "127.0.0.1:30002";
    auto b = client->Submit(t);
    EXPECT_TRUE(a.get().status.IsOk());
    EXPECT_TRUE(b.get().status.IsOk());
    EXPECT_EQ(registrations, 1);
    EXPECT_EQ(releases, 0);
}

TEST_F(HixlEndpointBatchTest, RegisteredDeviceMemoryModesFenceUncertainDmaBeforeReturning)
{
    static bool finalized;
    api.finalize_engine = [](DsHixlEngineHandle) { finalized = true; return DS_HIXL_OK; };
    api.transfer_sync = [](DsHixlEngineHandle, const DsHixlTransferRequest *, uint32_t *) { return DS_HIXL_RUNTIME_ERROR; };
    for (auto mode : { HixlMode::RoceDirect, HixlMode::BufferPool }) {
        SCOPED_TRACE(HixlModeName(mode));
        finalized = false;
        auto client = Make(mode, true);
        ASSERT_TRUE(client->Init().IsOk());
        ASSERT_TRUE(client->RegisterMemory(reinterpret_cast<void *>(16), 8).IsOk());
        HixlTransferTask t{ HixlOp::Read, "127.0.0.1:30001", {{16, 100, 8}},
                            std::chrono::steady_clock::now() + std::chrono::seconds(2), 1 };
        auto read = client->Submit(t).get();
        EXPECT_TRUE(read.status.IsError());
        EXPECT_FALSE(read.safeToRelease);
        EXPECT_TRUE(finalized);
        EXPECT_TRUE(client->IsQuarantined());
        EXPECT_EQ(client->Submit(t).get().status.GetCode(), K_NOT_READY);
    }
}

TEST_F(HixlEndpointBatchTest, MissingLinkFailsOnlyCurrentCallAndReconnectsOnNextTransfer)
{
    static DsHixlResult outcome;
    api.transfer_sync = [](DsHixlEngineHandle, const DsHixlTransferRequest *, uint32_t *) { return outcome; };
    for (auto mode : { HixlMode::FabricMem, HixlMode::RoceDirect, HixlMode::BufferPool }) {
        auto client = Make(mode, true);
        ASSERT_TRUE(client->Init().IsOk());
        ASSERT_TRUE(client->RegisterMemory(reinterpret_cast<void *>(16), 8).IsOk());
        HixlTransferTask t{ HixlOp::Write, "127.0.0.1:30001", {{16, 100, 8}},
                            std::chrono::steady_clock::now() + std::chrono::seconds(5), 1 };
        outcome = DS_HIXL_NOT_CONNECTED;
        auto failed = client->Submit(t).get();
        EXPECT_TRUE(failed.status.IsError());
        EXPECT_TRUE(failed.safeToRelease);
        EXPECT_FALSE(client->IsQuarantined());
        EXPECT_EQ(engine->connects[t.endpoint], 1);
        auto peer = t;
        peer.endpoint = "127.0.0.1:30002";
        outcome = DS_HIXL_OK;
        EXPECT_TRUE(client->Submit(peer).get().status.IsOk());
        EXPECT_TRUE(client->Submit(t).get().status.IsOk());
        EXPECT_EQ(engine->connects[t.endpoint], 2);
        EXPECT_EQ(engine->connects[peer.endpoint], 1);
    }
}

TEST_F(HixlEndpointBatchTest, DeregistrationFailureIdentifiesRegionAndRetainedSession)
{
    auto client = Make(HixlMode::BufferPool, true);
    ASSERT_TRUE(client->Init().IsOk());
    uint8_t buffer[8]{};
    ASSERT_TRUE(client->RegisterMemory(buffer, sizeof(buffer)).IsOk());
    ASSERT_TRUE(client->UnregisterMemory(buffer).IsOk());
    ASSERT_TRUE(client->RegisterMemory(buffer, sizeof(buffer)).IsOk());
    ASSERT_TRUE(client->RegisterMemory(buffer, sizeof(buffer)).IsOk());
    ASSERT_TRUE(client->UnregisterMemory(buffer).IsOk());
    api.deregister_memory = [](DsHixlEngineHandle, DsHixlMemHandle, uint32_t *vendor) {
        *vendor = 103900;
        return DS_HIXL_INVALID_ARGUMENT;
    };
    const auto session = "session_id=" + std::to_string(client->SessionId());
    auto rc = client->UnregisterMemory(buffer);
    EXPECT_EQ(rc.GetCode(), K_INVALID);
    EXPECT_NE(rc.GetMsg().find(session), std::string::npos);
    for (const auto *field : { "device_id=3", "region_id=2", "bytes=8", "result=1", "vendor=103900" }) {
        EXPECT_NE(rc.GetMsg().find(field), std::string::npos) << rc;
    }
    EXPECT_NE(client->UnregisterMemory(buffer).GetMsg().find(session), std::string::npos);
    EXPECT_NE(client->Shutdown().GetMsg().find(session), std::string::npos);
    delete engine;
}

TEST_F(HixlEndpointBatchTest, DisconnectFailureIdentifiesPeerAndSession)
{
    api.disconnect_engine = [](DsHixlEngineHandle, DsHixlStringView, int32_t, uint32_t *vendor) {
        *vendor = 42;
        return DS_HIXL_RUNTIME_ERROR;
    };
    auto client = Make(HixlMode::RoceDirect, true);
    ASSERT_TRUE(client->Init().IsOk());
    uint8_t buffer{};
    ASSERT_TRUE(client->RegisterMemory(&buffer, sizeof(buffer)).IsOk());
    HixlTransferTask read{ HixlOp::Read, "127.0.0.1:30001", {{reinterpret_cast<uintptr_t>(&buffer), 100, 1}},
                           std::chrono::steady_clock::now() + std::chrono::seconds(2), 1 };
    ASSERT_TRUE(client->Submit(read).get().status.IsOk());
    auto rc = client->UnregisterMemory(&buffer);
    EXPECT_EQ(rc.GetCode(), K_RUNTIME_ERROR);
    EXPECT_NE(rc.GetMsg().find("session_id=" + std::to_string(client->SessionId())), std::string::npos);
    EXPECT_NE(rc.GetMsg().find("endpoint=" + read.endpoint), std::string::npos);
    EXPECT_NE(rc.GetMsg().find("vendor=42"), std::string::npos);
    EXPECT_EQ(releases, 0);
    delete engine;
}

void CheckTransferFailureLog(std::istream &logs, const std::string &session, const std::string &endpoint, HixlOp op)
{
    int failures = 0;
    for (std::string line; std::getline(logs, line);) {
        if (line.find("HIXL transfer failed:") == std::string::npos) {
            continue;
        }
        ++failures;
        EXPECT_NE(line.find("hixl-test-request"), std::string::npos) << line;
        EXPECT_NE(line.find(session), std::string::npos) << line;
        EXPECT_NE(line.find("endpoint=" + endpoint), std::string::npos) << line;
        EXPECT_NE(line.find(op == HixlOp::Read ? "finalize rejected transfer" : "finalize after uncertain DMA"),
                  std::string::npos) << line;
        const auto first = op == HixlOp::Read ? DS_HIXL_INVALID_ARGUMENT : DS_HIXL_RUNTIME_ERROR;
        EXPECT_NE(line.find("transfer_sync failed: result=" + std::to_string(first) + " vendor=103900"),
                  std::string::npos) << line;
    }
    EXPECT_EQ(failures, 1);
}

TEST_F(HixlEndpointBatchTest, RequestLogRetainsTransferErrorWhenRecoveryAlsoFails)
{
    api.transfer_sync = [](DsHixlEngineHandle, const DsHixlTransferRequest *req, uint32_t *vendor) {
        if (req->descriptors[0].remoteAddr == 100) {
            return DS_HIXL_OK;
        }
        *vendor = 103900;
        return req->operation == DS_HIXL_TRANSFER_READ ? DS_HIXL_INVALID_ARGUMENT : DS_HIXL_RUNTIME_ERROR;
    };
    api.finalize_engine = [](DsHixlEngineHandle) { return DS_HIXL_RUNTIME_ERROR; };
    for (auto op : { HixlOp::Read, HixlOp::Write }) {
        SCOPED_TRACE(static_cast<int>(op));
        HixlOptions options{ HixlMode::BufferPool, true, { 3 }, "127.0.0.1", "4:8" };
        options.threads = 1;  // Finish the first endpoint before the second quarantines the session.
        HixlTransport client(std::move(options), api, [](int32_t) { return Status::OK(); });
        ASSERT_TRUE(client.Init().IsOk());
        uint8_t buffer[2]{};
        ASSERT_TRUE(client.RegisterMemory(buffer, sizeof(buffer)).IsOk());
        const std::string good = "127.0.0.1:30001", bad = "127.0.0.1:30002";
        HixlEndpointBatches batches;
        batches[good].segments.push_back({ reinterpret_cast<uintptr_t>(buffer), 100, 1 });
        batches[bad].segments.push_back({ reinterpret_cast<uintptr_t>(buffer + 1), 200, 1 });
        const auto session = "session_id=" + std::to_string(client.SessionId());
        testing::internal::CaptureStderr();
        auto result = [&] {
            auto trace = Trace::Instance().SetTraceNewID("hixl-test-request");
            return client.ConsumeBatches(op, batches, std::chrono::steady_clock::now() + std::chrono::seconds(2));
        }();
        std::istringstream logs(testing::internal::GetCapturedStderr());
        EXPECT_EQ(result.status.GetCode(), K_RUNTIME_ERROR);
        EXPECT_FALSE(result.safeToRelease);
        EXPECT_TRUE(batches.at(good).completed);
        EXPECT_FALSE(batches.at(bad).completed);
        CheckTransferFailureLog(logs, session, bad, op);
        ASSERT_TRUE(client.IsQuarantined());
        EXPECT_NE(client.UnregisterMemory(buffer).GetMsg().find(session), std::string::npos);
        EXPECT_NE(client.Shutdown().GetMsg().find(session), std::string::npos);
        delete engine;
    }
}

TEST_F(HixlEndpointBatchTest, ConnectFailureRetainsVendorStatusAndDoesNotSubmitDma)
{
    api.connect_engine = [](DsHixlEngineHandle, DsHixlStringView, int32_t, uint32_t *vendor) {
        *vendor = 503900;
        return DS_HIXL_RUNTIME_ERROR;
    };
    auto client = Make(HixlMode::RoceDirect, true);
    ASSERT_TRUE(client->Init().IsOk());
    uint8_t dest{};
    ASSERT_TRUE(client->RegisterMemory(&dest, sizeof(dest)).IsOk());
    HixlTransferTask read{ HixlOp::Read, "127.0.0.1:30001", {{reinterpret_cast<uintptr_t>(&dest), 100, 1}},
                           std::chrono::steady_clock::now() + std::chrono::seconds(2), 1 };
    auto result = client->Submit(read).get();
    EXPECT_EQ(result.status.GetCode(), K_RUNTIME_ERROR);
    EXPECT_NE(result.status.GetMsg().find("vendor=503900"), std::string::npos);
    EXPECT_TRUE(result.safeToRelease);
    EXPECT_TRUE(engine->calls.empty());
}

TEST_F(HixlEndpointBatchTest, ParameterRejectionRestoresLiveRegistrationsButNeverReplaysTheTransfer)
{
    auto client = Make(HixlMode::RoceDirect, true);
    ASSERT_TRUE(client->Init().IsOk());
    uint8_t buffer[8]{};
    ASSERT_TRUE(client->RegisterMemory(buffer, sizeof(buffer)).IsOk());
    auto validTransfer = api.transfer_sync;
    api.transfer_sync = [](DsHixlEngineHandle, const DsHixlTransferRequest *, uint32_t *vendor) {
        *vendor = 1;
        return DS_HIXL_INVALID_ARGUMENT;
    };
    HixlTransferTask read{ HixlOp::Read, "127.0.0.1:30001", {{reinterpret_cast<uintptr_t>(buffer + 1), 100, 8}},
                           std::chrono::steady_clock::now() + std::chrono::seconds(2), 1 };
    auto rejected = client->Submit(read).get();
    EXPECT_EQ(rejected.status.GetCode(), K_INVALID);
    EXPECT_TRUE(rejected.safeToRelease);
    EXPECT_FALSE(client->IsQuarantined());
    EXPECT_EQ(registrations, 2);  // Initial registration and replay on the replacement engine.
    api.transfer_sync = validTransfer;
    read.segments[0].length = 7;
    EXPECT_TRUE(client->Submit(read).get().status.IsOk());
    ASSERT_TRUE(client->UnregisterMemory(buffer).IsOk());
    EXPECT_EQ(releases, 1);
}

TEST_F(HixlEndpointBatchTest, DirectRoceReusedEndpointCannotReuseThePreviousListenersConnection)
{
    auto client = Make(HixlMode::RoceDirect, true);
    ASSERT_TRUE(client->Init().IsOk());
    uint8_t bytes[8]{};
    ASSERT_TRUE(client->RegisterMemory(bytes, sizeof(bytes)).IsOk());
    HixlTransferTask read{ HixlOp::Read, "127.0.0.1:30001", {{reinterpret_cast<uintptr_t>(bytes), 100, 8}},
                           std::chrono::steady_clock::now() + std::chrono::seconds(2), UINT64_MAX - 1 };
    ASSERT_TRUE(client->Submit(read).get().status.IsOk());
    ASSERT_TRUE(client->Submit(read).get().status.IsOk());
    EXPECT_EQ(engine->connects[read.endpoint], 1);
    read.registrationEpoch = 1;
    ASSERT_TRUE(client->Submit(read).get().status.IsOk());
    EXPECT_EQ(engine->connects[read.endpoint], 2);
}
}  // namespace
}  // namespace transfer
}  // namespace datasystem
