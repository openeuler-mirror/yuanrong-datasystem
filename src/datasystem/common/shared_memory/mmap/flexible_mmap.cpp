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
 * Description: Disk mmap instance.
 */
#include "datasystem/common/shared_memory/mmap/flexible_mmap.h"

#include <sys/syscall.h>
#include <unistd.h>
#include <utility>

#include <linux/memfd.h>

#ifdef WITH_TESTS
#include "datasystem/common/inject/inject_point.h"
#endif
#include "datasystem/common/util/status_helper.h"
#include "datasystem/utils/status.h"

namespace datasystem {
namespace memory {

FlexibleMmap::FlexibleMmap(AllocatorFuncRegister funcRegister, bool needsFdIdentity)
    : needsFdIdentity_(needsFdIdentity), createFunc_(std::move(funcRegister.createFunc)),
      destroyFunc_(std::move(funcRegister.destroyFunc))
{}

Status FlexibleMmap::Initialize(uint64_t size, bool populate, bool hugepage)
{
    (void)populate;
    (void)hugepage;
    if (needsFdIdentity_) {
        // Tenant accounting needs a distinct fd even when the backing has no shareable POSIX mapping.
        fd_ = syscall(SYS_memfd_create, "host_arena", MFD_CLOEXEC);
        CHECK_FAIL_RETURN_STATUS(fd_ >= 0, K_RUNTIME_ERROR, "Cannot create external host arena identity");
    }
    mmapSize_ = size;
    RETURN_IF_NOT_OK(createFunc_(&pointer_, size));
    RETURN_RUNTIME_ERROR_IF_NULL(pointer_);
    curr_ = reinterpret_cast<uintptr_t>(pointer_);
    tail_ = curr_ + static_cast<uintptr_t>(mmapSize_);
    return Status::OK();
}

void FlexibleMmap::Destroy()
{
    if (pointer_ != nullptr) {
        // Only the provider may release this address; BaseMmap must not subsequently munmap it.
        LOG_IF_ERROR(destroyFunc_(std::exchange(pointer_, nullptr), mmapSize_), "Failed to release external arena");
    }
}

FlexibleMmap::~FlexibleMmap()
{
    Destroy();
}

}  // namespace memory
}  // namespace datasystem