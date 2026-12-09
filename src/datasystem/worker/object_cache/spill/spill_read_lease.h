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

#ifndef DATASYSTEM_WORKER_OBJECT_CACHE_SPILL_READ_LEASE_H
#define DATASYSTEM_WORKER_OBJECT_CACHE_SPILL_READ_LEASE_H

#include <atomic>
#include <cstdint>
#include <memory>
#include <utility>

namespace datasystem {
namespace object_cache {

struct SpillRecordState {
    std::atomic<uint64_t> readers{ 0 };
    std::atomic<bool> diskBytesAccounted{ false };
    std::atomic<bool> reclaimed{ false };
};

class SpillReadLease {
public:
    explicit SpillReadLease(std::shared_ptr<SpillRecordState> record) : record_(std::move(record))
    {
        if (record_ != nullptr) {
            record_->readers.fetch_add(1, std::memory_order_acq_rel);
        }
    }

    ~SpillReadLease()
    {
        if (record_ != nullptr) {
            record_->readers.fetch_sub(1, std::memory_order_release);
        }
    }

    SpillReadLease(const SpillReadLease &) = delete;
    SpillReadLease &operator=(const SpillReadLease &) = delete;

private:
    std::shared_ptr<SpillRecordState> record_;
};

}  // namespace object_cache
}  // namespace datasystem

#endif  // DATASYSTEM_WORKER_OBJECT_CACHE_SPILL_READ_LEASE_H
