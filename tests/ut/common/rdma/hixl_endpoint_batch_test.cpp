/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0.
 */
#include <gtest/gtest.h>
#include <cstring>
#include <cstdlib>
#include "datasystem/client/object_cache/hixl_device_batch.h"
#include "datasystem/common/device/ascend/acl_device_manager.h"
#include "datasystem/common/flags/common_flags.h"
#include "datasystem/common/inject/inject_point.h"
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
    EXPECT_TRUE(BuildClientHixlOptions(config, options).IsOk());
    EXPECT_FALSE(options);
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

TEST(HixlConfigurationTest, BothHixlModesUseWorkerCsInsteadOfEnvironment)
{
    ScopedVariable cs("DS_HIXL_CS_ENABLE");
    for (auto type : { AscendTransferType::HCCS_BUFFER_POOL, AscendTransferType::HCCS_FABRIC_MEM }) {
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
    T active;
    for (auto type : { T::ROCE, T::HCCS_FABRIC_MEM, T::HCCS_BUFFER_POOL }) {
        EXPECT_TRUE(ResolveDeviceTransfer(type, true, 0, active).IsOk());
        EXPECT_EQ(active, type);
        EXPECT_EQ(ResolveDeviceTransfer(type, true, -1, active).GetCode(), K_INVALID);
    }
    EXPECT_TRUE(ResolveDeviceTransfer(T::NONE, true, 0, active).IsOk());
    EXPECT_EQ(active, T::NONE);
    EXPECT_TRUE(ResolveDeviceTransfer(T::ROCE, false, 0, active).IsOk());
    EXPECT_EQ(active, T::NONE);
    EXPECT_EQ(ResolveDeviceTransfer(T::HCCS_FABRIC_MEM, false, 0, active).GetCode(), K_NOT_SUPPORTED);
    EXPECT_EQ(ResolveDeviceTransfer(T::HCCS_BUFFER_POOL, false, 0, active).GetCode(), K_NOT_SUPPORTED);
    EXPECT_EQ(ResolveDeviceTransfer(T::INVALID, true, 0, active).GetCode(), K_NOT_SUPPORTED);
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
        api.finalize_engine = [](DsHixlEngineHandle) { return DS_HIXL_OK; };
        api.destroy_engine = [](DsHixlEngineHandle h) { delete reinterpret_cast<Engine *>(h); return DS_HIXL_OK; };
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
    DsHixlApi api{};
};

TEST_F(HixlEndpointBatchTest, ClientSessionRequiresMatchingWorkerOptions)
{
    for (auto mode : { HixlMode::FabricMem, HixlMode::BufferPool }) {
        HixlOptions options{ mode, true, { 0 }, "127.0.0.1", mode == HixlMode::BufferPool ? "4:8" : "" };
        HixlSession session{ options, HixlTransport(options, api, {}) };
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

TEST_F(HixlEndpointBatchTest, BufferPoolReadsTemporarilyRegisterAndWritesRequireCoverage)
{
    auto transport = Make(HixlMode::BufferPool, true);
    ASSERT_TRUE(transport->Init().IsOk());
    HixlEndpointBatches group;
    group["192.0.2.1:30001"].segments = { { 16, 100, 8 } };
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    EXPECT_EQ(transport->Transfer(HixlOp::Write, group, deadline).status.GetCode(), K_INVALID);
    EXPECT_TRUE(transport->Transfer(HixlOp::Read, group, deadline).status.IsOk());
    EXPECT_EQ(registrations, 1);
    EXPECT_EQ(releases, 1);
    ASSERT_TRUE(transport->RegisterMemory(reinterpret_cast<void *>(16), 16).IsOk());
    EXPECT_TRUE(transport->Transfer(HixlOp::Write, group, deadline).status.IsOk());
    EXPECT_EQ(registrations, 2);
    EXPECT_EQ(transport->Transfer(HixlOp::Read, group, HixlDeadline{}).status.GetCode(), K_RPC_DEADLINE_EXCEEDED);
}
}  // namespace
}  // namespace transfer
}  // namespace datasystem
