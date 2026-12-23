/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0.
 */
#include "datasystem/common/transfer/hixl/hixl_transport.h"

#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/status_helper.h"

namespace datasystem {
namespace transfer {
namespace {
std::future<HixlTransferResult> Completed(Status status)
{
    std::promise<HixlTransferResult> promise;
    promise.set_value(std::move(status));
    return promise.get_future();
}
}  // namespace

HixlTransport::HixlTransport(HixlOptions options, const DsHixlApi &api, HixlDeviceBinder bind)
    : transferExecutor_(std::make_unique<HixlTransferExecutor>(std::move(options), api, std::move(bind)))
{
}

HixlTransport::~HixlTransport()
{
    LOG_IF_ERROR(Shutdown(), "Failed to shut down HIXL transport");
}

Status HixlTransport::Init()
{
    std::lock_guard<std::mutex> lock(mutex_);
    CHECK_FAIL_RETURN_STATUS(!stopping_, K_NOT_READY, "HIXL transport is stopping");
    RETURN_IF_NOT_OK(transferExecutor_->Init());
    if (transferExecutor_->Options().client && !pool_) {
        limit_ = transferExecutor_->Options().threads;
        pool_ = std::make_unique<ThreadPool>(1, limit_, "hixl_transfer");
    }
    return Status::OK();
}

Status HixlTransport::AllocateHostArena(int32_t arenaDevice, size_t bytes, void *&address)
{
    return transferExecutor_->AllocateHostArena(arenaDevice, bytes, address);
}

Status HixlTransport::RegisterMemory(void *address, size_t bytes)
{
    return transferExecutor_->RegisterMemory(address, bytes);
}

Status HixlTransport::UnregisterMemory(void *address)
{
    std::vector<void *> addresses{ address };
    return UnregisterMemories(addresses);
}

Status HixlTransport::UnregisterMemories(std::vector<void *> &addresses)
{
    RETURN_OK_IF_TRUE(addresses.empty());
    std::unique_lock<std::mutex> lock(mutex_);
    Raii resume([&] {
        if (!lock.owns_lock()) {
            lock.lock();
        }
        --pendingDrains_;
        available_.notify_all();
    });
    ++pendingDrains_;
    available_.wait(lock, [this] { return inFlight_ == 0; });
    lock.unlock();
    return transferExecutor_->UnregisterMemories(addresses);
}

Status HixlTransport::GetLocalEndpoint(int32_t physicalDevice, int32_t arenaDevice, std::string &endpoint) const
{
    return transferExecutor_->GetLocalEndpoint(physicalDevice, arenaDevice, endpoint);
}

std::future<HixlTransferResult> HixlTransport::Submit(HixlTransferTask task)
{
    std::function<void()> noWork;
    return Submit(std::move(task), noWork);
}

std::future<HixlTransferResult> HixlTransport::Submit(HixlTransferTask task, std::function<void()> &beforeWait)
{
    std::unique_lock<std::mutex> lock(mutex_);
    if (!pool_ || stopping_) {
        return Completed(Status(K_NOT_READY, "HIXL transfer pool unavailable"));
    }
    const auto hasCapacity = [this] { return pendingDrains_ == 0 && inFlight_ < limit_; };
    if (!hasCapacity() && beforeWait) {
        lock.unlock();
        std::exchange(beforeWait, {})();
        lock.lock();
    }
    if (!available_.wait_until(lock, task.deadline, [&] { return stopping_ || hasCapacity(); })) {
        return Completed(Status(K_RPC_DEADLINE_EXCEEDED, "HIXL admission deadline expired"));
    }
    if (stopping_) {
        return Completed(Status(K_NOT_READY, "HIXL transport is stopping"));
    }
    ++inFlight_;
    try {
        return pool_->Submit([this, task = std::move(task)] {
            Raii done([this] {
                std::lock_guard<std::mutex> guard(mutex_);
                --inFlight_;
                available_.notify_all();
            });
            return transferExecutor_->Execute(task);
        });
    } catch (const std::exception &e) {
        --inFlight_;
        available_.notify_all();
        return Completed(Status(K_RUNTIME_ERROR, e.what()));
    }
}

HixlTransferResult HixlTransport::ConsumeBatches(HixlOp op, HixlEndpointBatches &batches, HixlDeadline deadline,
                                                  const std::function<void()> &whileInFlight)
{
    std::vector<std::future<HixlTransferResult>> pending;
    pending.reserve(batches.size());
    // A packaged_task future does not join on destruction. Keep every caller-owned buffer live on early exit.
    Raii join([&pending] {
        for (auto &future : pending) {
            if (future.valid()) {
                future.wait();
            }
        }
    });
    auto localWork = whileInFlight;
    for (auto &batch : batches) {
        batch.second.completed = false;
        pending.emplace_back(Submit({ op, batch.first, std::move(batch.second.segments), deadline,
                                      batch.second.registrationEpoch }, localWork));
    }
    if (localWork) {
        localWork();
    }
    HixlTransferResult batch{ Status::OK() };
    auto endpoint = batches.begin();
    for (auto &future : pending) {
        try {
            auto result = future.get();
            endpoint->second.completed = result.status.IsOk();
            LOG_IF(ERROR, !endpoint->second.completed)
                << "HIXL transfer failed: session_id=" << SessionId()
                << " op=" << (op == HixlOp::Read ? "read" : "write")
                << " endpoint=" << endpoint->first << " status=" << result.status;
            batch.safeToRelease &= result.safeToRelease;
            if (batch.status.IsOk()) {
                batch.status = std::move(result.status);
            }
        } catch (const std::exception &e) {
            LOG(ERROR) << "HIXL transfer failed: session_id=" << SessionId() << " op="
                       << (op == HixlOp::Read ? "read" : "write") << " endpoint=" << endpoint->first
                       << " exception=" << e.what();
            batch.safeToRelease = false;
            if (batch.status.IsOk()) {
                batch.status = Status(K_RUNTIME_ERROR, e.what());
            }
        }
        ++endpoint;
    }
    return batch;
}

bool HixlTransport::IsQuarantined() const
{
    return transferExecutor_->IsQuarantined();
}

size_t HixlTransport::FabricMemoryBytes() const
{
    return transferExecutor_->FabricMemoryBytes();
}

uint64_t HixlTransport::RegistrationEpoch() const
{
    return transferExecutor_->RegistrationEpoch();
}

Status HixlTransport::Shutdown()
{
    std::lock_guard<std::mutex> shutdown(shutdownMutex_);
    std::unique_ptr<ThreadPool> pool;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stopping_ = true;
        pool.swap(pool_);
        available_.notify_all();
    }
    pool.reset();
    return transferExecutor_->Shutdown();
}
}  // namespace transfer
}  // namespace datasystem
