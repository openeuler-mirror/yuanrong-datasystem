/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2023. All rights reserved.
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
 * Description: Hash algorithm test.
 */
#include "ut/common.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/util/hash_algorithm.h"

namespace datasystem {
namespace ut {
class HashAlgorithmTest : public CommonTest {};

TEST_F(HashAlgorithmTest, IncrementalHashMatchesKnownVectors)
{
    alignas(uint32_t) const char storage[] = "_ab\0cd0123456789";
    const auto *data = reinterpret_cast<const uint8_t *>(storage) + 1;
    constexpr size_t length = sizeof(storage) - 2;
    constexpr uint32_t seed = 42;
    constexpr uint32_t prefixes[] = { 0x087fcd5c, 0xb2e5a263, 0xd72d0e47, 0xaaa4c82b, 0xd1a82708 };
    MurmurHash3Stream32 prefix(seed);
    for (size_t i = 0; i < sizeof(prefixes) / sizeof(prefixes[0]); ++i) {
        EXPECT_EQ(prefix.Finish(), prefixes[i]);
        EXPECT_EQ(MurmurHash3_32(data, i, seed), prefixes[i]);
        prefix.Update(data + i, 1);
    }
    EXPECT_EQ(MurmurHash3_32(nullptr, 0, seed), 0u);
    EXPECT_EQ(MurmurHash3_32(data, length), 0x8e70e3c3u);
    EXPECT_EQ(MurmurHash3_32(data, length, seed), 0x21c5ab13u);
    for (size_t first = 0; first <= length; ++first) {
        for (size_t second = first; second <= length; ++second) {
            MurmurHash3Stream32 stream(seed);
            stream.Update(data, first);
            stream.Update(nullptr, 0);
            stream.Update(data + first, second - first);
            stream.Update(data + second, length - second);
            EXPECT_EQ(stream.Finish(), 0x21c5ab13u) << first << ", " << second;
        }
    }
}

TEST_F(HashAlgorithmTest, ExampleHash)
{
    std::string data = "string-of-any-length";
    EXPECT_EQ(MurmurHash3_32(data), 3643825436u);
    EXPECT_EQ(MurmurHash3_32(reinterpret_cast<const uint8_t *>(data.data()), data.size(), 1234), 209224272u);

    data = "string-of-any-length0";
    EXPECT_EQ(MurmurHash3_32(data), 202734715u);
    EXPECT_EQ(MurmurHash3_32(reinterpret_cast<const uint8_t *>(data.data()), data.size(), 1234), 3628035857u);
}

TEST_F(HashAlgorithmTest, RedirectInject)
{
    const uint32_t node0_redirect = 116852666;
    const uint32_t node1_redirect = 457913941;
    const uint32_t node2_redirect = 715827882;
    DS_EXPECT_OK(datasystem::inject::Set("add.node.redirect", "3*return()"));
    LOG(INFO) << "Injection point set, current count: " << datasystem::inject::GetExecuteCount("add.node.redirect");

    std::string data = "redirect_test_0";
    EXPECT_EQ(MurmurHash3_32(data), node0_redirect);
    data = "redirect_test_1";
    EXPECT_EQ(MurmurHash3_32(data), node1_redirect);
    data = "redirect_test_2";
    EXPECT_EQ(MurmurHash3_32(data), node2_redirect);
}

}  // namespace ut
}  // namespace datasystem
