/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2024. All rights reserved.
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

#ifndef DATASYSTEM_COMMON_RPC_STUB_CACHE_MGR_H
#define DATASYSTEM_COMMON_RPC_STUB_CACHE_MGR_H

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_map>

#include <brpc/channel.h>
#include <bthread/mutex.h>

#include "datasystem/common/rpc/brpc_auth.h"
#include "datasystem/common/log/log.h"
#include "datasystem/common/util/locks.h"
#include "datasystem/common/ak_sk/ak_sk_manager.h"
#include "datasystem/common/lru/lru_cache.h"
#include "datasystem/common/rpc/rpc_auth_key_manager.h"
#include "datasystem/common/rpc/rpc_stub_base.h"
#include "datasystem/common/util/format.h"
#include "datasystem/common/util/net_util.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/protos/object_posix.pb.h"
#include "datasystem/utils/status.h"

namespace datasystem {
// brpc listens on the port specified by --worker_address.
constexpr int kBrpcPortOffset = 0;
constexpr int kBrpcConnMaxRetries = 30;
constexpr int kBrpcConnRetryIntervalUs = 100000;

// Wait for brpc health check to establish TCP connection to the given brpc address.
// Returns true if the socket becomes available within maxRetries * intervalUs.
bool WaitForBrpcSocketAvailable(const HostPort& brpcAddr, int maxRetries = kBrpcConnMaxRetries,
                                int intervalUs = kBrpcConnRetryIntervalUs);

// Default TCP probe timeout: 3000ms, matching the brpc WaitForBrpcSocketAvailable
// budget (kBrpcConnMaxRetries * kBrpcConnRetryIntervalUs = 30 * 100000us = 3000ms).
constexpr int kTcpProbeDefaultTimeoutMs = 3000;

enum class TcpPortProbeResult : uint8_t {
    AVAILABLE,
    PEER_DEAD,
    UNKNOWN,
};

// Return a TCP probe timeout capped by the caller's connect budget so a
// host-unreachable probe never exceeds the Init budget. Falls back to the
// default when budgetMs is non-positive (caller did not provide a budget).
inline int ComputeTcpProbeTimeoutMs(int budgetMs)
{
    return (budgetMs > 0 && budgetMs < kTcpProbeDefaultTimeoutMs) ? budgetMs : kTcpProbeDefaultTimeoutMs;
}

// Probe whether the TCP port of addr is listening with a non-blocking connect.
// PEER_DEAD is returned only when the kernel explicitly reports that the endpoint
// is not listening. A probe timeout or local probe error is UNKNOWN, because it is
// insufficient evidence to permanently classify the peer as dead.
TcpPortProbeResult ProbeTcpPort(const HostPort &addr, int timeoutMs = kTcpProbeDefaultTimeoutMs);

// Return true only when ProbeTcpPort confirms that the endpoint is listening.
// Used to confirm a worker is reachable before relying on its RPC channel, since a
// dead worker would otherwise surface only at RPC timeout.
bool WaitForTcpPortAvailable(const HostPort& addr, int timeoutMs = kTcpProbeDefaultTimeoutMs);

enum class StubPriority : int {
    HIGH = 0,
    LOW = 1,
    INVALID = 100
};

// NOTE: This enum only covers stubs managed through RpcStubCacheMgr with per-service-type
// channel pooling. Common worker RPCs (Heartbeat, RegisterClient, DisconnectClient,
// GetClientFd, GetSocketPath) use WorkerService_BrpcGenericStub directly in
// ClientWorkerRemoteCommonApi -- they are NOT routed through StubType/RpcStubCacheMgr.
enum class StubType : int {
    WORKER_WORKER_OC_SVC = 0,
    WORKER_MASTER_OC_SVC = 1,
    MASTER_WORKER_OC_SVC = 2,
    WORKER_WORKER_SC_SVC = 3,
    WORKER_MASTER_SC_SVC = 4,
    MASTER_WORKER_SC_SVC = 5,
    MASTER_MASTER_OC_SVC = 6,
    WORKER_WORKER_TRANS_SVC = 7,
    TO_COORDINATOR_SVC = 8,
    COORDINATOR_WORKER_SVC = 9,
    CLIENT_WORKER_SC_SVC = 10,
#ifdef WITH_TESTS
    TEST_TYPE_1 = 1000,
    TEST_TYPE_2 = 1001,
    TEST_TYPE_3 = 1002,
#endif
};

namespace stub_priority {
StubPriority GetStubPriority(StubType type);
}  // namespace stub_priority

class RpcStubCacheMgrObj : public LruCountPolicyObjBase<RpcStubCacheMgrObj> {
public:
    RpcStubCacheMgrObj(HostPort hostPort, StubType type)
        : LruCountPolicyObjBase<RpcStubCacheMgrObj>(static_cast<int>(stub_priority::GetStubPriority(type))),
          hostPort_(std::move(hostPort)),
          type_(type){};

    ~RpcStubCacheMgrObj() = default;

    Status EvictImpl(EvictionCtrl evictFlags)
    {
        RaiiPlus raiiP;
        if (!lockedExternally_) {
            mutex_.lock();
            raiiP.AddTask([this]() { mutex_.unlock(); });
        }
        auto useCount = data_.use_count();
        // EVICT_REMOVE is an explicit eviction triggered when the cached socket is
        // already detected dead (MaybeEvictStaleBrpcStub -> Remove). Holding a live
        // fd here is impossible: the socket is dead, so other holders are running
        // a failing RPC and will drop their reference. Skip the use_count guard so
        // the dead stub is actually removed and the next access rebuilds a fresh
        // one instead of repeatedly reusing the dead entry. Capacity eviction
        // (EVICT_SOFT / EVICT_SOFT_POS) still honors the guard to avoid killing
        // actively-shared fds.
        const bool explicitRemove =
            static_cast<uint8_t>(evictFlags & EvictionCtrl::EVICT_REMOVE) != 0;
        if (!explicitRemove && useCount > 1) {
            RETURN_STATUS(K_TRY_AGAIN, FormatString("Current use count: %ld, can not evict.", useCount));
        }
        return Status::OK();
    }

    std::string ToStringImpl() const
    {
        std::string dataMsg = data_ == nullptr ? "nullptr" : "useful data";
        return hostPort_.ToString() + "-" + std::to_string(static_cast<int>(type_)) + "-" + dataMsg;
    };

    void SetDataWithoutLck(const std::shared_ptr<RpcStubBase> &rpcStub)
    {
        data_ = rpcStub;
    }

    std::shared_ptr<RpcStubBase> GetData()
    {
        std::shared_lock<SharedMutex> lck(mutex_);
        return data_;
    }

    void GetWriteLck()
    {
        mutex_.lock();
        lockedExternally_ = true;
    }

    void ReleaseWriteLck()
    {
        mutex_.unlock();
        lockedExternally_ = false;
    }

private:
    std::atomic<bool> lockedExternally_{ false };
    SharedMutex mutex_;
    std::shared_ptr<RpcStubBase> data_;
    HostPort hostPort_;
    StubType type_;
};

class HashKeyForRpcStubCacheMgr : public HashKey<HashKeyForRpcStubCacheMgr> {
public:
    HashKeyForRpcStubCacheMgr() = default;
    HashKeyForRpcStubCacheMgr(const HostPort &hostPort, StubType stubType)
        : hostPort_(hostPort), stubType_(stubType){};

    ~HashKeyForRpcStubCacheMgr() = default;

    bool EqualImpl(const HashKeyForRpcStubCacheMgr *cmp) const
    {
        return (this->hostPort_ == cmp->hostPort_ && this->stubType_ == cmp->stubType_);
    }

    std::string ToStringImpl() const
    {
        return hostPort_.ToString() + "-" + std::to_string(static_cast<int>(stubType_));
    };

    static std::size_t HashImpl(const HashKeyForRpcStubCacheMgr *k)
    {
        size_t h1 = std::hash<std::string>()(k->hostPort_.ToString());
        size_t h2 = std::hash<StubType>()(k->stubType_);
        return h1 ^ (h2 << 1);
    }

    HostPort hostPort_;
    StubType stubType_;
};

class RpcStubCacheMgr {
public:
    RpcStubCacheMgr() = default;

    /**
     * @brief Singleton mode, obtaining instance.
     * @return Instance of RpcStubCacheMgr.
     */
    static RpcStubCacheMgr &Instance()
    {
        static RpcStubCacheMgr instance;
        return instance;
    }

    /**
     * @brief Init RpcStubCacheMgr.
     * @param[in] maxStubCount Maximum number of stubs to cache.
     * @param[in] localAddress ip address of this process (necessary for urma case, but optional otherwise).
     * @param[in] rpcCredentials First Init selects ordinary or signing creators; default calls retain that choice.
     * @return Status of the call.
     */
    Status Init(uint64_t maxStubCount, const HostPort &localAddress = HostPort(),
                std::shared_ptr<Signature> rpcCredentials = nullptr);

    /**
     * @brief Get stub.
     * @param[in] hostPort The host and port of the stub.
     * @param[in] type The type of the stub.
     * @param[out] rpcStub Obtained stub.
     * @return Status of the call.
     */
    Status GetStub(const HostPort &hostPort, StubType type, std::shared_ptr<RpcStubBase> &rpcStub);

    /**
     * @brief Get a stub without retrying cache pressure past an absolute deadline.
     * @param[in] hostPort The host and port of the stub.
     * @param[in] type The type of the stub.
     * @param[out] rpcStub Obtained stub.
     * @param[in] deadline Absolute deadline for cache retry waits.
     * @return Status of the call.
     */
    Status GetStub(const HostPort &hostPort, StubType type, std::shared_ptr<RpcStubBase> &rpcStub,
                   std::chrono::steady_clock::time_point deadline);

    /**
     * @brief Verify the cached brpc stub's underlying socket is still alive; evict if stale.
     *
     * Resets rpcStub to nullptr when the cached channel's socket is dead so the caller
     * falls through to stub recreation.
     *
     * @param[in] hostPort The worker address.
     * @param[in] type The stub type.
     * @param[in,out] rpcStub The cached stub; reset to nullptr if evicted.
     */
    void MaybeEvictStaleBrpcStub(const HostPort &hostPort, StubType type, std::shared_ptr<RpcStubBase> &rpcStub);

    /**
     * @brief Remove stub.
     * @param[in] hostPort The host and port of the stub.
     * @param[in] type The type of the stub.
     * @return Status of the call.
     */
    Status Remove(const HostPort &hostPort, StubType type);

    uint32_t Size()
    {
        return lruCache_->Size();
    }

protected:
    using LruForRpcStubCacheMgr =
        LruCache<HashKeyForRpcStubCacheMgr, std::shared_ptr<RpcStubCacheMgrObj>, LruCountPolicy>;
    using RpcStubCacheCreateFunc = std::function<Status(const HostPort &hostPort, std::shared_ptr<RpcStubBase> &)>;

    using RpcStubCreators = std::unordered_map<StubType, RpcStubCacheCreateFunc>;

    /**
     * @brief Init stub creators.
     */
    static Status InitCreators(const std::shared_ptr<Signature> &rpcCredentials, RpcStubCreators &creators);

    /**
     * @brief Enable worker worker direct tcp port or not.
     * @return True if worker worker direct port is enable.
     */
    static bool EnableScWorkerWorkerDirectPort();

    static Status CreateBrpcStub(StubType type, const std::shared_ptr<brpc::Channel> &brpcChannel,
                                 std::shared_ptr<RpcStubBase> &stub);

    /**
     * @brief Brpc version of CreatorTemplate that creates a brpc::Channel and _BrpcGenericStub.
     * Uses a holder struct to keep the brpc::Channel alive for the lifetime of the stub.
     */
    template <typename CreateBrpcChannelFunc>
    static Status BrpcCreatorTemplate(CreateBrpcChannelFunc &&createBrpcChannelFunc, StubType stubType,
                                      std::shared_ptr<RpcStubBase> &rpcStub)
    {
        // Holder keeps both the channel and stub alive; aliased shared_ptr exposes only the RpcStubBase.
        struct BrpcChannelStubHolder {
            std::shared_ptr<brpc::Channel> channel;
            std::shared_ptr<RpcStubBase> stub;
        };
        auto holder = std::make_shared<BrpcChannelStubHolder>();
        RETURN_IF_NOT_OK(createBrpcChannelFunc(holder->channel));
        RETURN_IF_NOT_OK(CreateBrpcStub(stubType, holder->channel, holder->stub));
        // Aliased shared_ptr: control block is holder's, stored pointer is the stub.
        rpcStub = std::shared_ptr<RpcStubBase>(holder, holder->stub.get());
        return Status::OK();
    }

    std::mutex initMutex_;  // Avoid repeated initialization.
    bool init_ = false;
    std::unique_ptr<LruForRpcStubCacheMgr> lruCache_ = nullptr;
    RpcStubCreators creators_;
    const static int stubPriorityNum_ = 2;
    HostPort localAddress_;
    std::shared_ptr<Signature> rpcCredentials_;

private:
    struct MasterUpdate {
        bthread::Mutex mutex;
        size_t users = 0;
    };

    template <typename Operation>
    Status WithMasterUpdate(const HostPort &peer, std::chrono::steady_clock::time_point deadline,
                            Operation &&operation);
    Status GetOrCreateMasterStub(const HostPort &peer, std::shared_ptr<RpcStubBase> &stub,
                                 std::chrono::steady_clock::time_point deadline);
    Status RemoveCachedStub(const HostPort &peer, StubType type);

    std::mutex masterUpdatesMutex_;
    std::unordered_map<HostPort, MasterUpdate> masterUpdates_;

    static Status CreateMeshMethodMap(std::shared_ptr<const RpcMethodMap> &methods);
    static void InitStreamCreators(const RpcSigningBinding &binding, RpcStubCreators &creators);
    static RpcStubCacheCreateFunc MakeBrpcCreator(StubType stubType, const RpcSigningBinding &binding);
    static Status CreateStreamBrpcStub(StubType type, const std::shared_ptr<brpc::Channel> &brpcChannel,
                                       int32_t timeoutMs, std::shared_ptr<RpcStubBase> &stub);
};
};  // namespace datasystem
#endif  // DATASYSTEM_COMMON_RPC_STUB_CACHE_MGR_H
