/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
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

/**
 * Description: Util function for kv client tests.
 */
#ifndef DATASYSTEM_TEST_ST_CLIENT_KV_CACHE_KV_CLIENT_COMMON_H
#define DATASYSTEM_TEST_ST_CLIENT_KV_CACHE_KV_CLIENT_COMMON_H

#include "client/object_cache/oc_client_common.h"

namespace datasystem {
namespace st {
class KVClientCommon : virtual public OCClientCommon {
};
}  // namespace st
}  // namespace datasystem
#endif  // DATASYSTEM_TEST_ST_CLIENT_KV_CACHE_KV_CLIENT_COMMON_H
