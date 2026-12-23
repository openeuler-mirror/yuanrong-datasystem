/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0.
 */
#include "datasystem/common/transfer/hixl/hixl_transfer_executor.h"

#include <algorithm>
#include <arpa/inet.h>
#include <cerrno>
#include <limits>
#include <new>
#include <sys/socket.h>
#include <unistd.h>

#include "datasystem/common/metrics/kv_metrics.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/strings_util.h"
#include "datasystem/common/util/uuid_generator.h"

namespace datasystem {
namespace transfer {
namespace {
constexpr size_t MAX_DEVICE_REGISTRATIONS = 253;
constexpr uint64_t HIXL_EPOCH_COUNTER_MASK = (uint64_t{1} << HIXL_EPOCH_COUNTER_BITS) - 1;
constexpr int32_t DISCONNECT_TIMEOUT_MS = 1000;
constexpr size_t MAX_THREADS = 64;
std::atomic<uint64_t> nextSessionId{ 1 };

bool UsesRegisteredDeviceMemory(HixlMode mode)
{
    return mode == HixlMode::RoceDirect || mode == HixlMode::BufferPool;
}

Status Result(DsHixlResult result, uint32_t vendor, const char *operation)
{
    if (result == DS_HIXL_OK) {
        return Status::OK();
    }
    auto code = result == DS_HIXL_INVALID_ARGUMENT ? K_INVALID
                : result == DS_HIXL_NOT_SUPPORTED  ? K_NOT_SUPPORTED
                                                   : K_RUNTIME_ERROR;
    return Status(code, FormatString("HIXL %s failed: result=%d vendor=%u", operation, result, vendor));
}

DsHixlStringView View(const std::string &value)
{
    return { value.data(), value.size() };
}

int32_t RemainingMs(HixlDeadline deadline)
{
    auto ms = std::chrono::ceil<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now()).count();
    return static_cast<int32_t>(std::clamp<int64_t>(ms, 0, INT32_MAX));
}

Status EndpointError(const char *operation, const std::string &ip, int error)
{
    return Status(K_RUNTIME_ERROR, FormatString("HIXL endpoint %s failed on %s, errno=%d (%s)", operation, ip,
                                                error, StrErr(error)));
}

Status LocalPort(const std::string &ip, uint16_t &port)
{
    sockaddr_in address{};
    address.sin_family = AF_INET;
    CHECK_FAIL_RETURN_STATUS(inet_pton(AF_INET, ip.c_str(), &address.sin_addr) == 1
                                 && address.sin_addr.s_addr != htonl(INADDR_ANY),
                             K_INVALID, "HIXL endpoint requires a concrete local IPv4 address");
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        return EndpointError("socket", ip, errno);
    }
    Raii closeFd([fd, &ip] {
        if (close(fd) != 0) {
            const int error = errno;
            LOG(WARNING) << EndpointError("close", ip, error);
        }
    });
    socklen_t size = sizeof(address);
    auto *socketAddr = static_cast<sockaddr *>(static_cast<void *>(&address));
    if (bind(fd, socketAddr, size) != 0) {
        return EndpointError("bind", ip, errno);
    }
    if (getsockname(fd, socketAddr, &size) != 0) {
        return EndpointError("getsockname", ip, errno);
    }
    port = ntohs(address.sin_port);
    return Status::OK();
}

bool ValidRange(uintptr_t address, size_t bytes)
{
    return address != 0 && bytes != 0 && bytes <= std::numeric_limits<uintptr_t>::max() - address;
}
}  // namespace

HixlTransferExecutor::HixlTransferExecutor(HixlOptions options, const DsHixlApi &api, HixlDeviceBinder bind)
    : options_(std::move(options)), api_(api), bind_(std::move(bind)),
      sessionId_(nextSessionId.fetch_add(1, std::memory_order_relaxed))
{
}

HixlTransferExecutor::~HixlTransferExecutor()
{
    LOG_IF_ERROR(Shutdown(), "HIXL executor cleanup failed");
}

Status HixlTransferExecutor::InitEngine(int32_t device)
{
    RETURN_IF_NOT_OK(bind_(device));
    uint16_t port = 0;
    RETURN_IF_NOT_OK(LocalPort(options_.localIp, port));
    auto endpoint = options_.localIp + ":" + std::to_string(port);
    std::vector<std::pair<std::string, std::string>> values;
    std::string config = R"({"comm_resource_config.listen_port":")"
                         + std::to_string(options_.client ? port : options_.commPort) + "\"";
    if (options_.mode == HixlMode::FabricMem) {
        values.emplace_back("EnableUseFabricMem", "1");
        config += R"(,"fabric_memory.max_capacity":32)";
        config += options_.aicpuUnfold
                      ? R"(,"fabric_memory.enable_aicpu_unfold":true,"fabric_memory.task_stream_num":1)"
                      : R"(,"fabric_memory.enable_aicpu_unfold":false,"fabric_memory.task_stream_num":8)";
    } else if (options_.mode == HixlMode::RoceDirect) {
        values.emplace_back("BufferPool", "0:0");
        if (options_.csEnable) {
            config += R"(,"comm_resource_config.protocol_desc":"roce:device")";
        }
    } else {
        values.emplace_back("BufferPool", options_.bufferPool);
    }
    // Non-CS direct RoCE uses the engine endpoint and HCCL route selector. Older HiXL rejects listen_port.
    if (options_.mode != HixlMode::RoceDirect || options_.csEnable) {
        values.emplace_back("GlobalResourceConfig", config + "}");
    }
    if (options_.csEnable) {
        values.emplace_back("LocalCommRes", R"({"version":"1.3"})");
    }
    std::vector<DsHixlOption> options;
    for (const auto &value : values) {
        options.push_back({ View(value.first), View(value.second) });
    }
    LOG(INFO) << "HIXL engine init: device=" << device << " endpoint=" << endpoint
              << " memoryMode=" << HixlModeName(options_.mode) << " options=[" << VectorToString(values) << "]";
    auto inserted = engines_.emplace(device, nullptr);
    CHECK_FAIL_RETURN_STATUS(inserted.second, K_INVALID, "Duplicate HIXL device");
    auto &engine = inserted.first->second;
    RETURN_IF_NOT_OK(Result(api_.create_engine(&engine), 0, "create_engine"));
    uint32_t vendor = 0;
    auto rc = api_.initialize_engine(engine, View(endpoint), options.data(), options.size(), &vendor);
    RETURN_IF_NOT_OK(Result(rc, vendor, "initialize_engine"));
    endpoints_.emplace(device, endpoint);
    LOG(INFO) << "HIXL engine ready: device=" << device << " endpoint=" << endpoint
              << " memoryMode=" << HixlModeName(options_.mode);
    return Status::OK();
}

Status HixlTransferExecutor::Init()
{
    std::unique_lock<std::shared_timed_mutex> lock(lifecycle_);
    if (ready_) {
        return Status::OK();
    }
    const bool validClient = options_.devices.size() == 1 && options_.threads > 0 && options_.threads <= MAX_THREADS;
    CHECK_FAIL_RETURN_STATUS(engines_.empty() && !options_.devices.empty() && (!options_.client || validClient),
                             K_INVALID, "Invalid HIXL engines or pool configuration");
    CHECK_FAIL_RETURN_STATUS(!options_.registerOwnerOnly || (!options_.client && options_.mode == HixlMode::FabricMem),
                             K_INVALID, "Owner-only registration requires a FabricMem worker");
    if (options_.mode == HixlMode::FabricMem) {
        CHECK_FAIL_RETURN_STATUS(api_.structSize >= offsetof(DsHixlApi, free_memory) + sizeof(api_.free_memory)
                                     && api_.malloc_memory && api_.free_memory,
                                 K_NOT_SUPPORTED, "HIXL plugin does not support FabricMem allocation");
    }
    for (int32_t device : options_.devices) {
        auto status = InitEngine(device);
        if (status.IsError()) {
            LOG(ERROR) << "HIXL engine init failed: device=" << device << " localIp=" << options_.localIp
                       << " status=" << status;
            lock.unlock();
            LOG_IF_ERROR(Shutdown(), "Failed to roll back HIXL engine initialization");
            return status;
        }
    }
    ready_ = true;
    return Status::OK();
}

Status HixlTransferExecutor::GetLocalEndpoint(int32_t physicalDevice, int32_t arenaDevice, std::string &endpoint) const
{
    std::shared_lock<std::shared_timed_mutex> lock(lifecycle_);
    const size_t count = options_.devices.size();
    if (count == 0) {
        RETURN_STATUS(K_NOT_READY, "No HIXL listener devices configured");
    }
    CHECK_FAIL_RETURN_STATUS(ready_ && !quarantined_ && !options_.client, K_NOT_READY, "HIXL listener unavailable");
    CHECK_FAIL_RETURN_STATUS(physicalDevice >= 0, K_INVALID, "Invalid client physical device ID");
    if (options_.registerOwnerOnly) {
        auto owner = endpoints_.find(arenaDevice);
        CHECK_FAIL_RETURN_STATUS(owner != endpoints_.end(), K_INVALID,
                                 FormatString("No HIXL engine for arena device %d", arenaDevice));
        endpoint = owner->second;
        return Status::OK();
    }
    size_t index = static_cast<size_t>(physicalDevice) % count;
    if (options_.mode == HixlMode::FabricMem) {
        index = count - 1 - index;
    }
    endpoint = endpoints_.at(options_.devices[index]);
    return Status::OK();
}

Status HixlTransferExecutor::ReleaseRegion(uintptr_t address, Region &region)
{
    while (!region.handles.empty()) {
        auto [device, handle] = region.handles.back();
        auto rc = bind_(device);
        if (rc.IsOk()) {
            uint32_t vendor = 0;
            auto result = api_.deregister_memory(engines_.at(device), handle, &vendor);
            rc = Result(result, vendor, "deregister_memory");
        }
        if (rc.IsError()) {
            rc.AppendMsg(FormatString("session_id=%llu device_id=%d region_id=%llu bytes=%zu",
                                      sessionId_, device, region.id, region.bytes));
            return rc;
        }
        region.handles.pop_back();
    }
    if (region.ownsBacking) {
        RETURN_IF_NOT_OK(bind_(region.allocationDevice));
        uint32_t vendor = 0;
        auto rc = api_.free_memory(reinterpret_cast<void *>(address), &vendor);
        RETURN_IF_NOT_OK(Result(rc, vendor, "free_memory"));
        fabricBytes_.fetch_sub(region.bytes, std::memory_order_relaxed);
    }
    return Status::OK();
}

Status HixlTransferExecutor::RegisterRegion(uintptr_t address, size_t size, int32_t allocationDevice,
                                            bool *backingAdopted)
{
    const bool owned = backingAdopted != nullptr;
    CHECK_FAIL_RETURN_STATUS(ValidRange(address, size), K_INVALID, "Invalid HIXL memory range");
    auto next = regions_.lower_bound(address);
    if (next != regions_.end() && next->first == address && next->second.bytes == size && !owned) {
        ++next->second.references;
        return Status::OK();
    }
    uint64_t epoch = RegistrationEpoch();
    if (!options_.client && options_.mode == HixlMode::RoceDirect) {
        CHECK_FAIL_RETURN_STATUS((epoch & HIXL_EPOCH_COUNTER_MASK) != HIXL_EPOCH_COUNTER_MASK, K_NOT_READY,
                                 "RoCE listener registration counter exhausted; restart required");
        if (epoch == 0) {
            uint64_t instance = 0;
            for (unsigned char byte : GetBytesUuid()) {
                instance = (instance << 8) | byte;
            }
            epoch = instance << HIXL_EPOCH_COUNTER_BITS;
        }
    }
    CHECK_FAIL_RETURN_STATUS((next == regions_.end() || size <= next->first - address)
                                 && (next == regions_.begin()
                                     || std::prev(next)->second.bytes <= address - std::prev(next)->first),
                             K_INVALID, "Overlapping HIXL registrations");
    CHECK_FAIL_RETURN_STATUS(!options_.client || regions_.size() < MAX_DEVICE_REGISTRATIONS,
                             K_OUT_OF_MEMORY, "HIXL device registration budget exhausted");
    auto it = regions_.end();
    bool complete = false;
    // Constructing Raii can allocate. Install it before publishing a region that has no handles yet.
    Raii rollback([&] {
        if (!complete && it != regions_.end()) {
            auto rc = ReleaseRegion(address, it->second);
            if (rc.IsOk()) {
                regions_.erase(it);
            } else {
                quarantined_ = true;
                LOG(ERROR) << "HIXL registration rollback failed; retaining backing: " << rc;
            }
        }
    });
    it = regions_.emplace_hint(next, address, Region{ size, 1, owned, allocationDevice, {}, ++nextRegionId_ });
    if (owned) {
        *backingAdopted = true;
    }
    it->second.handles.reserve(options_.registerOwnerOnly ? 1 : engines_.size());
    const auto [first, last] = options_.registerOwnerOnly ? engines_.equal_range(allocationDevice)
                                                          : std::make_pair(engines_.begin(), engines_.end());
    CHECK_FAIL_RETURN_STATUS(first != last, K_INVALID, "No engine available for HIXL registration");
    for (auto serving = first; serving != last; ++serving) {
        const auto &[device, engine] = *serving;
        RETURN_IF_NOT_OK(bind_(device));
        DsHixlMemHandle handle = nullptr;
        DsHixlRegisterMemoryRequest req{ address, size, options_.client ? DS_HIXL_MEMORY_DEVICE : DS_HIXL_MEMORY_HOST };
        uint32_t vendor = 0;
        auto rc = api_.register_memory(engine, &req, &handle, &vendor);
        RETURN_IF_NOT_OK(Result(rc, vendor, "register_memory"));
        it->second.handles.emplace_back(device, handle);
    }
    complete = true;
    if (!options_.client || options_.mode == HixlMode::RoceDirect) {
        registrationEpoch_.store(epoch + 1, std::memory_order_release);
    }
    return Status::OK();
}

Status HixlTransferExecutor::AllocateHostArena(int32_t arenaDevice, size_t bytes, void *&address)
{
    address = nullptr;
    CHECK_FAIL_RETURN_STATUS(bytes > 0, K_INVALID, "Empty FabricMem allocation");
    std::unique_lock<std::shared_timed_mutex> lock(lifecycle_);
    if (!ready_ || quarantined_ || options_.client || options_.mode != HixlMode::FabricMem) {
        RETURN_STATUS(K_NOT_READY, "FabricMem allocator unavailable");
    }
    CHECK_FAIL_RETURN_STATUS(engines_.count(arenaDevice) != 0, K_INVALID,
                             FormatString("Cannot allocate FabricMem arena on unconfigured device %d", arenaDevice));
    RETURN_IF_NOT_OK(bind_(arenaDevice));
    void *ptr = nullptr;
    uint32_t vendor = 0;
    auto rc = api_.malloc_memory(DS_HIXL_MEMORY_HOST, bytes, &ptr, &vendor);
    RETURN_IF_NOT_OK(Result(rc, vendor, "malloc_memory"));
    CHECK_FAIL_RETURN_STATUS(ptr != nullptr, K_RUNTIME_ERROR, "HIXL allocation returned null");
    fabricBytes_.fetch_add(bytes, std::memory_order_relaxed);
    bool adopted = false;
    Raii rollback([&] {
        if (!adopted) {
            auto result = api_.free_memory(ptr, &vendor);
            if (result == DS_HIXL_OK) {
                fabricBytes_.fetch_sub(bytes, std::memory_order_relaxed);
            }
            LOG_IF_ERROR(Result(result, vendor, "free_memory"), "Cannot roll back HIXL allocation");
        }
    });
    RETURN_IF_NOT_OK(RegisterRegion(reinterpret_cast<uintptr_t>(ptr), bytes, arenaDevice, &adopted));
    address = ptr;
    LOG(INFO) << "Registered FabricMem arena: bytes=" << bytes << ", allocation device=" << arenaDevice
              << ", serving engines=" << (options_.registerOwnerOnly ? 1 : engines_.size());
    return Status::OK();
}

Status HixlTransferExecutor::RegisterMemory(void *address, size_t bytes)
{
    std::unique_lock<std::shared_timed_mutex> lock(lifecycle_);
    CHECK_FAIL_RETURN_STATUS(ready_ && !quarantined_ && !rebuildPending_, K_NOT_READY, "HIXL registration unavailable");
    if ((options_.client && !UsesRegisteredDeviceMemory(options_.mode))
        || (!options_.client && options_.mode == HixlMode::BufferPool)) {
        return Status::OK();
    }
    CHECK_FAIL_RETURN_STATUS(!options_.registerOwnerOnly, K_INVALID, "Owner-only registrations require a host arena");
    const auto base = reinterpret_cast<uintptr_t>(address);
    RETURN_IF_NOT_OK(RegisterRegion(base, bytes, options_.devices.front(), nullptr));
    if (options_.client) {
        const auto regionId = regions_.at(base).id;
        lock.unlock();
        try {
            LOG(INFO) << "HIXL device memory registered: session_id=" << sessionId_
                      << " device_id=" << options_.devices.front() << " region_id=" << regionId << " bytes=" << bytes;
        } catch (const std::bad_alloc &) {
            // Registration has committed. The caller must still record the address for cleanup.
        }
    }
    return Status::OK();
}

Status HixlTransferExecutor::UnregisterMemories(std::vector<void *> &addresses, size_t first)
{
    std::unique_lock<std::shared_timed_mutex> lock(lifecycle_);
    CHECK_FAIL_RETURN_STATUS(!quarantined_ && !rebuildPending_, K_NOT_READY,
                             FormatString("session_id=%llu ", sessionId_) +
                             "HIXL memory retained after uncertain transfer");
    bool disconnect = options_.client && UsesRegisteredDeviceMemory(options_.mode);
    while (addresses.size() > first) {
        RETURN_IF_NOT_OK(UnregisterRegion(addresses.back(), disconnect));
        addresses.pop_back();
    }
    return Status::OK();
}

Status HixlTransferExecutor::UnregisterRegion(void *address, bool &disconnect)
{
    auto it = regions_.find(reinterpret_cast<uintptr_t>(address));
    if (it == regions_.end()) {
        return Status::OK();
    }
    if (it->second.references > 1) {
        --it->second.references;
        return Status::OK();
    }
    if (disconnect) {
        auto rc = DisconnectClientLinks();
        if (rc.IsError()) {
            quarantined_ = true;
            rc.AppendMsg(FormatString("region_id=%llu bytes=%zu", it->second.id, it->second.bytes));
            return rc;
        }
        disconnect = false;
    }
    auto rc = ReleaseRegion(it->first, it->second);
    if (rc.IsError()) {
        quarantined_ = true;
        return rc;
    }
    regions_.erase(it);
    return Status::OK();
}

HixlTransferExecutor::Connection &HixlTransferExecutor::GetConnection(const std::string &endpoint)
{
    std::lock_guard<std::mutex> lock(connectionsMutex_);
    auto &slot = connections_[endpoint];
    if (!slot) {
        slot = std::make_unique<Connection>();
    }
    return *slot;
}

Status HixlTransferExecutor::CheckAndConnect(const HixlTransferTask &task, Connection &connection,
                                            std::shared_lock<std::shared_timed_mutex> &lease)
{
    lease = std::shared_lock<std::shared_timed_mutex>(connection.mutex, std::defer_lock);
    // Hold the shared lease through DMA. Reconnecting must wait for transfers on the old channel.
    while (lease.try_lock_until(task.deadline)) {
        if (connection.connected && !connection.needsReconnect
            && SameHixlListener(connection.registrationEpoch, task.registrationEpoch)
            && connection.registrationEpoch >= task.registrationEpoch && connection.localEpoch == RegistrationEpoch()) {
            return Status::OK();
        }
        lease.unlock();
        RETURN_IF_NOT_OK(RefreshConnection(task, connection));
    }
    RETURN_STATUS(K_RPC_DEADLINE_EXCEEDED, "HIXL connection wait expired");
}

Status HixlTransferExecutor::RefreshConnection(const HixlTransferTask &task, Connection &connection)
{
    std::unique_lock<std::shared_timed_mutex> refresh(connection.mutex, std::defer_lock);
    CHECK_FAIL_RETURN_STATUS(refresh.try_lock_until(task.deadline), K_RPC_DEADLINE_EXCEEDED,
                             "HIXL refresh wait expired");
    CHECK_FAIL_RETURN_STATUS(!quarantined_, K_NOT_READY, "HIXL transport quarantined");
    const auto localEpoch = RegistrationEpoch();
    if (connection.connected && (connection.needsReconnect
                                 || !SameHixlListener(connection.registrationEpoch, task.registrationEpoch)
                                 || task.registrationEpoch > connection.registrationEpoch
                                 || connection.localEpoch != localEpoch)) {
        // Fabric handles are exchanged on Connect. A lazily allocated tenant arena is invisible on an older channel.
        auto ms = RemainingMs(task.deadline);
        CHECK_FAIL_RETURN_STATUS(ms > 0, K_RPC_DEADLINE_EXCEEDED, "HIXL connection refresh deadline expired");
        uint32_t vendor = 0;
        auto rc = api_.disconnect_engine(engines_.begin()->second, View(task.endpoint), ms, &vendor);
        if (rc != DS_HIXL_OK) {
            connection.needsReconnect = true;
            return Result(rc, vendor, "disconnect_engine");
        }
        connection.connected = false;
    }
    if (!connection.connected) {
        auto ms = RemainingMs(task.deadline);
        CHECK_FAIL_RETURN_STATUS(ms > 0, K_RPC_DEADLINE_EXCEEDED, "HIXL connect deadline expired");
        const int32_t device = options_.devices.front();
        const auto context = FormatString("session_id=%llu op=%s device=%d local=%s remote=%s timeoutMs=%d", sessionId_,
                                          task.op == HixlOp::Read ? "read" : "write", device, endpoints_.at(device),
                                          task.endpoint, ms);
        LOG(INFO) << "HIXL connect begin: " << context;
        uint32_t vendor = 0;
        const auto start = std::chrono::steady_clock::now();
        auto rc = api_.connect_engine(engines_.begin()->second, View(task.endpoint), ms, &vendor);
        const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - start).count();
        const auto outcome = FormatString("HIXL connect end: %s elapsedMs=%lld result=%d vendor=%u",
                                          context, static_cast<long long>(elapsedMs), rc, vendor);
        if (rc != DS_HIXL_OK) {
            LOG(ERROR) << outcome;
            return Result(rc, vendor, "connect_engine");
        }
        LOG(INFO) << outcome;
        connection.connected = true;
        connection.needsReconnect = false;
        connection.registrationEpoch = task.registrationEpoch;
        connection.localEpoch = localEpoch;
    }
    return Status::OK();
}

Status HixlTransferExecutor::DisconnectClientLinks()
{
    // Caller holds lifecycle_ exclusively; no transfer can use a link being disconnected.
    const auto device = options_.devices.front();
    auto binding = bind_(device);
    if (binding.IsError()) {
        binding.AppendMsg(FormatString("HIXL bind before disconnect: session_id=%llu device_id=%d",
                                       sessionId_, device));
        return binding;
    }
    for (auto &[endpoint, conn] : connections_) {
        if (conn->connected) {
            uint32_t vendor = 0;
            auto rc = api_.disconnect_engine(engines_.begin()->second, View(endpoint), DISCONNECT_TIMEOUT_MS, &vendor);
            if (rc != DS_HIXL_OK) {
                quarantined_ = true;
                auto status = Result(rc, vendor, "disconnect_engine");
                status.AppendMsg(FormatString("session_id=%llu device_id=%d endpoint=%s",
                                              sessionId_, device, endpoint));
                return status;
            }
            conn->connected = false;
        }
    }
    return Status::OK();
}

HixlTransferResult HixlTransferExecutor::TransferSync(const HixlTransferTask &task)
{
    std::shared_lock<std::shared_timed_mutex> connectionLease;
    auto &connection = GetConnection(task.endpoint);
    RETURN_IF_NOT_OK(CheckAndConnect(task, connection, connectionLease));
    auto remaining = RemainingMs(task.deadline);
    CHECK_FAIL_RETURN_STATUS(remaining > 0, K_RPC_DEADLINE_EXCEEDED, "HIXL transfer deadline expired");
    CHECK_FAIL_RETURN_STATUS(!quarantined_, K_NOT_READY, "HIXL transport quarantined");
    DsHixlTransferRequest request{ View(task.endpoint), task.op == HixlOp::Read ? DS_HIXL_TRANSFER_READ
                                                                                : DS_HIXL_TRANSFER_WRITE,
                                   task.segments.data(), static_cast<uint32_t>(task.segments.size()), remaining };
    uint32_t vendor = 0;
    using metrics::KvMetricId;
    const bool read = task.op == HixlOp::Read;
    METRIC_INC(read ? KvMetricId::HIXL_RH2D_READ_REQUEST_TOTAL : KvMetricId::HIXL_D2RH_WRITE_REQUEST_TOTAL);
    DsHixlResult rc;
    {
        METRIC_TIMER(read ? KvMetricId::HIXL_RH2D_READ_LATENCY : KvMetricId::HIXL_D2RH_WRITE_LATENCY);
        rc = api_.transfer_sync(engines_.begin()->second, &request, &vendor);
    }
    if (rc != DS_HIXL_OK) {
        METRIC_INC(read ? KvMetricId::HIXL_RH2D_READ_ERROR_TOTAL : KvMetricId::HIXL_D2RH_WRITE_ERROR_TOTAL);
        if (rc == DS_HIXL_NOT_CONNECTED) {
            connection.needsReconnect = true;
            return Result(rc, vendor, "transfer_sync: peer link unavailable");
        }
        // The plugin rejects malformed requests before calling the vendor (vendor status remains SUCCESS).
        if (rc == DS_HIXL_INVALID_ARGUMENT && vendor == 0) {
            return Result(rc, vendor, "transfer_sync");
        }
        if (rc == DS_HIXL_INVALID_ARGUMENT && UsesRegisteredDeviceMemory(options_.mode)) {
            rebuildPending_ = true;
            return { Result(rc, vendor, "transfer_sync"), false };
        }
        quarantined_ = true;
    } else {
        uint64_t bytes = 0;
        for (const auto &seg : task.segments) {
            bytes += seg.length;
        }
        METRIC_ADD(read ? KvMetricId::HIXL_RH2D_READ_SUCCESS_BYTES : KvMetricId::HIXL_D2RH_WRITE_SUCCESS_BYTES, bytes);
    }
    return { Result(rc, vendor, "transfer_sync"), rc == DS_HIXL_OK };
}

// Caller holds lifecycle_ exclusively. A vendor parameter error is not proof that no DMA was issued.
// Fence the engine before reusing the session; replay only caller-owned, still-live registrations.
Status HixlTransferExecutor::RebuildClientEngine()
{
    const auto device = options_.devices.front();
    RETURN_IF_NOT_OK(bind_(device));
    LOG_IF_ERROR(DisconnectClientLinks(), "Disconnect failed; fencing rejected transfer by finalizing the engine");
    auto engine = engines_.at(device);
    RETURN_IF_NOT_OK(Result(api_.finalize_engine(engine), 0, "finalize rejected transfer"));
    RETURN_IF_NOT_OK(Result(api_.destroy_engine(engine), 0, "destroy rejected transfer engine"));
    engines_.clear();
    endpoints_.clear();
    connections_.clear();
    RETURN_IF_NOT_OK(InitEngine(device));
    for (auto &[base, region] : regions_) {
        DsHixlRegisterMemoryRequest req{ base, region.bytes, DS_HIXL_MEMORY_DEVICE };
        DsHixlMemHandle handle = nullptr;
        uint32_t vendor = 0;
        auto rc = api_.register_memory(engines_.at(device), &req, &handle, &vendor);
        RETURN_IF_NOT_OK(Result(rc, vendor, "restore device registration"));
        region.handles.front().second = handle;
    }
    quarantined_ = false;
    return Status::OK();
}

HixlTransferResult HixlTransferExecutor::Execute(const HixlTransferTask &task)
{
    std::shared_lock<std::shared_timed_mutex> lock(lifecycle_, std::defer_lock);
    CHECK_FAIL_RETURN_STATUS(lock.try_lock_until(task.deadline) && RemainingMs(task.deadline) > 0,
                             K_RPC_DEADLINE_EXCEEDED, "HIXL task deadline expired");
    CHECK_FAIL_RETURN_STATUS(ready_ && options_.client && !quarantined_ && !rebuildPending_, K_NOT_READY,
                             "HIXL engine unavailable");
    CHECK_FAIL_RETURN_STATUS(!task.endpoint.empty() && !task.segments.empty() && task.segments.size() <= UINT32_MAX,
                             K_INVALID, "Invalid HIXL endpoint batch");
    for (auto &seg : task.segments) {
        CHECK_FAIL_RETURN_STATUS(ValidRange(seg.localAddr, seg.length) && ValidRange(seg.remoteAddr, seg.length),
                                 K_INVALID, "Invalid HIXL descriptor");
    }
    RETURN_IF_NOT_OK(bind_(options_.devices.front()));
    auto result = TransferSync(task);
    const bool rejected = result.status.GetCode() == K_INVALID && !result.safeToRelease;
    if ((!rejected && !quarantined_) || !UsesRegisteredDeviceMemory(options_.mode)) {
        return result;
    }
    lock.unlock();
    std::unique_lock<std::shared_timed_mutex> drain(lifecycle_);
    if (rejected && rebuildPending_ && !quarantined_) {
        ready_ = false;
        auto rc = RebuildClientEngine();
        if (rc.IsError()) {
            quarantined_ = true;
            LOG(ERROR) << result.status << "; cannot recover HiXL after rejected transfer: " << rc;
            rc.AppendMsg(result.status.GetMsg());
            result.status = std::move(rc);
        } else {
            ready_ = true;
        }
        rebuildPending_ = false;
    }
    if (!quarantined_) {
        result.safeToRelease = true;
        return result;
    }
    // All vendor calls have left the shared lease. Close the client engine before releasing caller-owned HBM.
    if (ready_) {
        LOG_IF_ERROR(DisconnectClientLinks(), "Failed to disconnect quarantined HiXL links before finalization");
        auto &engine = engines_.at(options_.devices.front());
        auto fenced = Result(api_.finalize_engine(engine), 0, "finalize after uncertain DMA");
        if (fenced.IsError()) {
            LOG(ERROR) << result.status << "; cannot confirm HBM quiescence: " << fenced;
            if (result.status.IsError()) {
                fenced.AppendMsg(result.status.GetMsg());
            }
            result.status = std::move(fenced);
        } else {
            ready_ = false;
            LOG_IF_ERROR(Result(api_.destroy_engine(engine), 0, "destroy fenced engine"),
                         "Failed to release finalized HiXL engine");
            engine = nullptr;
        }
    }
    return result;
}

Status HixlTransferExecutor::Shutdown()
{
    std::unique_lock<std::shared_timed_mutex> lock(lifecycle_);
    ready_ = false;
    CHECK_FAIL_RETURN_STATUS(!quarantined_, K_NOT_READY,
                             FormatString("session_id=%llu ", sessionId_) +
                             "HIXL cleanup unsafe after uncertain transfer; restart required");
    if (!connections_.empty()) {
        RETURN_IF_NOT_OK(DisconnectClientLinks());
        connections_.clear();
    }
    for (auto it = regions_.begin(); it != regions_.end();) {
        // The allocator returns its arena explicitly after shutting down object services.
        if (it->second.ownsBacking || (!options_.client && options_.mode == HixlMode::RoceDirect)) {
            ++it;
        } else {
            RETURN_IF_NOT_OK(ReleaseRegion(it->first, it->second));
            it = regions_.erase(it);
        }
    }
    // A listening engine also owns inbound channels that never appear in the Client connection table.
    // Finalize closes those channels and their native registrations before the allocator may return the backing.
    for (auto it = engines_.begin(); it != engines_.end();) {
        if (it->second) {
            auto rc = bind_(it->first);
            if (rc.IsOk()) {
                rc = Result(api_.finalize_engine(it->second), 0, "finalize_engine");
            }
            if (rc.IsError()) {
                quarantined_ = true;
                return rc;
            }
            for (auto &[address, region] : regions_) {
                (void)address;
                region.handles.erase(std::remove_if(region.handles.begin(), region.handles.end(),
                                                    [&](const auto &h) { return h.first == it->first; }),
                                     region.handles.end());
            }
            RETURN_IF_NOT_OK(Result(api_.destroy_engine(it->second), 0, "destroy_engine"));
        }
        it = engines_.erase(it);
    }
    endpoints_.clear();
    return Status::OK();
}
}  // namespace transfer
}  // namespace datasystem
