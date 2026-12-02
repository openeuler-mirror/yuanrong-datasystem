/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef DATASYSTEM_COMMON_UTIL_CGROUP_MEMORY_H
#define DATASYSTEM_COMMON_UTIL_CGROUP_MEMORY_H

#include <cstdint>
#include <optional>

#include "datasystem/utils/status.h"

namespace datasystem {
struct CgroupMemoryInfo {
    std::optional<uint64_t> limitBytes;
    bool hugeTlbAccounted = true;
};

/**
 * @brief Read the process's cgroup memory limit and HugeTLB accounting mode.
 * @param[out] info Limit in bytes (empty when unlimited) and whether HugeTLB is charged to memory.
 * On failure, the limit is empty and HugeTLB accounting defaults to enabled. Zero is a finite limit.
 * @return OK for a finite or unlimited value; an error includes the available diagnostic paths.
 */
Status ReadCgroupMemoryInfo(CgroupMemoryInfo &info);
}  // namespace datasystem
#endif  // DATASYSTEM_COMMON_UTIL_CGROUP_MEMORY_H
