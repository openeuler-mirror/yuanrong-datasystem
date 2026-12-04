/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0 (the "License");
 */

#include <climits>
#include <fstream>
#include <optional>
#include <string>
#include <unistd.h>
#include <utility>
#include <vector>

#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/util/cgroup_memory.h"
#include "datasystem/common/util/file_util.h"
#include "ut/common.h"

namespace datasystem::ut {
class CgroupMemoryTest : public CommonTest {
public:
    void SetUp() override
    {
        root_ = GetTestCaseDataDir();
        DS_ASSERT_OK(CreateDir(root_ + "/memory/child", true));
        DS_ASSERT_OK(inject::Set("ReadCgroupMemoryInfo.procSelfPath", "call(" + root_ + ")"));
    }

    void TearDown() override
    {
        DS_ASSERT_OK(inject::Clear("ReadCgroupMemoryInfo.procSelfPath"));
    }

    void Write(const std::string &path, const std::string &content)
    {
        std::ofstream file(path);
        ASSERT_TRUE(file.is_open());
        file << content;
        ASSERT_TRUE(file.good());
    }

    void SetMount(const std::string &type, const std::string &mountRoot = "/",
                  const std::string &controllers = "rw,memory")
    {
        Write(root_ + "/mountinfo", "42 31 0:27 " + mountRoot + " " + root_
                                       + "/memory ro,nosuid,nodev master:10 - " + type
                                       + " cgroup " + controllers + "\n");
    }

    std::string root_;
};

TEST_F(CgroupMemoryTest, V1PrivateNamespaceUsesContainerMount)
{
    Write(root_ + "/cgroup", "7:cpu,cpuacct:/\n6:memory:/\n");
    SetMount("cgroup", "/kubepods/burstable/pod-test/container-test");
    Write(root_ + "/memory/memory.limit_in_bytes", "17179869184\n");
    CgroupMemoryInfo info;
    DS_ASSERT_OK(ReadCgroupMemoryInfo(info));
    ASSERT_TRUE(info.limitBytes.has_value());
    EXPECT_EQ(info.limitBytes.value(), 16ULL * 1024 * 1024 * 1024);
    EXPECT_FALSE(info.hugeTlbAccounted);
}

TEST_F(CgroupMemoryTest, V1ResolvesHostAndBindMountPaths)
{
    CgroupMemoryInfo info;
    Write(root_ + "/memory/memory.limit_in_bytes", "8192\n");
    Write(root_ + "/memory/child/memory.limit_in_bytes", "4096\n");
    for (const std::string &mountRoot : std::vector<std::string>{ "/", "/pod" }) {
        Write(root_ + "/cgroup", "6:cpu,memory:" + (mountRoot == "/" ? std::string{} : mountRoot) + "/child\n");
        SetMount("cgroup", mountRoot, "rw,cpu,memory");
        DS_ASSERT_OK(ReadCgroupMemoryInfo(info));
        EXPECT_EQ(info.limitBytes.value(), 4096U);
    }
    Write(root_ + "/cgroup", "6:memory:/pod/child\n");
    SetMount("cgroup", "/pod/child");
    DS_ASSERT_OK(ReadCgroupMemoryInfo(info));
    EXPECT_EQ(info.limitBytes.value(), 8192U);
}

TEST_F(CgroupMemoryTest, MatchingMountTakesPriorityOverUnrelatedMountInEitherOrder)
{
    DS_ASSERT_OK(CreateDir(root_ + "/unrelated/pod-a/child", true));
    for (const bool v2 : { false, true }) {
        SCOPED_TRACE(v2 ? "v2" : "v1");
        const std::string filesystem = v2 ? "cgroup2" : "cgroup";
        const std::string filename = v2 ? "/memory.max" : "/memory.limit_in_bytes";
        Write(root_ + "/cgroup", (v2 ? "0::" : "6:memory:") + std::string("/pod-a/child\n"));
        const std::string matchingMount =
            "42 31 0:27 /pod-a " + root_ + "/memory rw - " + filesystem + " cgroup rw,memory"
            + (v2 ? ",memory_hugetlb_accounting\n" : "\n");
        const std::string unrelatedMount =
            "43 31 0:27 /pod " + root_ + "/unrelated rw - " + filesystem + " cgroup rw,memory\n";
        Write(root_ + "/memory/child" + filename, "1073741824\n");
        const std::string unrelatedLimit = root_ + "/unrelated/pod-a/child" + filename;
        (void)unlink(unrelatedLimit.c_str());
        for (const bool unrelatedFileExists : { false, true }) {
            SCOPED_TRACE(unrelatedFileExists);
            if (unrelatedFileExists) {
                Write(unrelatedLimit, "2147483648\n");
            }
            for (const bool unrelatedFirst : { false, true }) {
                SCOPED_TRACE(unrelatedFirst);
                Write(root_ + "/mountinfo", unrelatedFirst ? unrelatedMount + matchingMount
                                                           : matchingMount + unrelatedMount);
                CgroupMemoryInfo info;
                DS_ASSERT_OK(ReadCgroupMemoryInfo(info));
                EXPECT_EQ(info.limitBytes, std::optional<uint64_t>{ 1024ULL * 1024 * 1024 });
                EXPECT_EQ(info.hugeTlbAccounted, v2);
            }
        }
    }
}

TEST_F(CgroupMemoryTest, PrivateNamespaceFallbackResolvesRootAndChildPaths)
{
    for (const bool v2 : { false, true }) {
        SCOPED_TRACE(v2 ? "v2" : "v1");
        SetMount(v2 ? "cgroup2" : "cgroup", "/host/container", "rw,memory,memory_hugetlb_accounting");
        const std::string filename = v2 ? "/memory.max" : "/memory.limit_in_bytes";
        Write(root_ + "/memory" + filename, "8192\n");
        Write(root_ + "/memory/child" + filename, "4096\n");
        for (const std::string &path : std::vector<std::string>{ "/", "/child" }) {
            SCOPED_TRACE(path);
            Write(root_ + "/cgroup", (v2 ? "0::" : "6:memory:") + path + "\n");
            CgroupMemoryInfo info;
            DS_ASSERT_OK(ReadCgroupMemoryInfo(info));
            EXPECT_EQ(info.limitBytes, std::optional<uint64_t>{ path == "/" ? 8192U : 4096U });
            EXPECT_EQ(info.hugeTlbAccounted, v2);
        }
    }
}

TEST_F(CgroupMemoryTest, V1UnlimitedUsesRuntimePageSize)
{
    Write(root_ + "/cgroup", "6:memory:/\n");
    SetMount("cgroup");
    const long pageSize = sysconf(_SC_PAGESIZE);
    ASSERT_GT(pageSize, 0);
    const uint64_t unlimited = static_cast<uint64_t>(LONG_MAX / pageSize) * pageSize;
    Write(root_ + "/memory/memory.limit_in_bytes", std::to_string(unlimited));
    CgroupMemoryInfo info;
    DS_ASSERT_OK(ReadCgroupMemoryInfo(info));
    EXPECT_FALSE(info.limitBytes.has_value());
}

TEST_F(CgroupMemoryTest, HybridUsesV1MemoryController)
{
    Write(root_ + "/cgroup", "0::/\n6:memory:/\n");
    SetMount("cgroup");
    Write(root_ + "/memory/memory.limit_in_bytes", "4096");
    Write(root_ + "/memory/memory.max", "8192");
    CgroupMemoryInfo info;
    DS_ASSERT_OK(ReadCgroupMemoryInfo(info));
    EXPECT_EQ(info.limitBytes.value(), 4096U);
    EXPECT_FALSE(info.hugeTlbAccounted);
}

TEST_F(CgroupMemoryTest, V2FiniteUnlimitedAndZero)
{
    Write(root_ + "/cgroup", "0::/child\n");
    SetMount("cgroup2");
    Write(root_ + "/memory/memory.max", "8192");
    CgroupMemoryInfo info;
    Write(root_ + "/memory/child/memory.max", "17179869184\n");
    DS_ASSERT_OK(ReadCgroupMemoryInfo(info));
    EXPECT_EQ(info.limitBytes.value(), 16ULL * 1024 * 1024 * 1024);
    Write(root_ + "/memory/child/memory.max", "max\n");
    DS_ASSERT_OK(ReadCgroupMemoryInfo(info));
    EXPECT_FALSE(info.limitBytes.has_value());
    Write(root_ + "/memory/child/memory.max", "0\n");
    DS_ASSERT_OK(ReadCgroupMemoryInfo(info));
    ASSERT_TRUE(info.limitBytes.has_value());
    EXPECT_EQ(info.limitBytes.value(), 0U);
}

TEST_F(CgroupMemoryTest, DecodesMountInfoEscapes)
{
    DS_ASSERT_OK(CreateDir(root_ + "/with space", true));
    Write(root_ + "/cgroup", "0::/\n");
    Write(root_ + "/mountinfo", "42 31 0:27 / " + root_ + "/with\\040space rw - cgroup2 cgroup rw\n");
    Write(root_ + "/with space/memory.max", "4096");
    CgroupMemoryInfo info;
    DS_ASSERT_OK(ReadCgroupMemoryInfo(info));
    EXPECT_EQ(info.limitBytes.value(), 4096U);
}

TEST_F(CgroupMemoryTest, V2HugeTlbAccountingMatchesWholeMountOption)
{
    Write(root_ + "/cgroup", "0::/\n");
    Write(root_ + "/memory/memory.max", "4096\n");
    CgroupMemoryInfo info;
    const std::vector<std::pair<std::string, bool>> options = {
        { "rw,memory_hugetlb_accounting", true },
        { "rw", false },
        { "rw,memory_hugetlb_accounting_disabled", false },
        { "rw,nomemory_hugetlb_accounting", false },
        { "rw,memory_hugetlb_accounting,nsdelegate", true }
    };
    for (const auto &option : options) {
        SCOPED_TRACE(option.first);
        SetMount("cgroup2", "/", option.first);
        DS_ASSERT_OK(ReadCgroupMemoryInfo(info));
        EXPECT_EQ(info.limitBytes, std::optional<uint64_t>{ 4096 });
        EXPECT_EQ(info.hugeTlbAccounted, option.second);
    }
    Write(root_ + "/memory/memory.max", "max\n");
    DS_ASSERT_OK(ReadCgroupMemoryInfo(info));
    EXPECT_FALSE(info.limitBytes.has_value());
    EXPECT_TRUE(info.hugeTlbAccounted);
    SetMount("cgroup2");
    DS_ASSERT_OK(ReadCgroupMemoryInfo(info));
    EXPECT_FALSE(info.hugeTlbAccounted);
    Write(root_ + "/memory/memory.max", "invalid\n");
    EXPECT_EQ(ReadCgroupMemoryInfo(info).GetCode(), K_INVALID);
    EXPECT_FALSE(info.limitBytes.has_value());
    EXPECT_TRUE(info.hugeTlbAccounted);
    ASSERT_EQ(unlink((root_ + "/mountinfo").c_str()), 0);
    EXPECT_EQ(ReadCgroupMemoryInfo(info).GetCode(), K_IO_ERROR);
    EXPECT_FALSE(info.limitBytes.has_value());
    EXPECT_TRUE(info.hugeTlbAccounted);
}

TEST_F(CgroupMemoryTest, InvalidLimitReturnsErrorWithResolvedPaths)
{
    Write(root_ + "/cgroup", "0::/\n");
    SetMount("cgroup2");
    const std::vector<std::string> invalidValues = { "", "garbage", "-1", "+1", "4096x", "1 2",
                                                   "18446744073709551616" };
    for (const std::string &value : invalidValues) {
        Write(root_ + "/memory/memory.max", value);
        CgroupMemoryInfo info;
        const Status status = ReadCgroupMemoryInfo(info);
        EXPECT_EQ(status.GetCode(), K_INVALID) << value;
        EXPECT_FALSE(info.limitBytes.has_value());
        EXPECT_TRUE(info.hugeTlbAccounted);
        EXPECT_NE(status.GetMsg().find("cgroup=v2"), std::string::npos);
        EXPECT_NE(status.GetMsg().find("cgroup_path=/"), std::string::npos);
        EXPECT_NE(status.GetMsg().find(root_ + "/memory/memory.max"), std::string::npos);
    }
}

TEST_F(CgroupMemoryTest, MissingControllerMountAndFileReturnErrors)
{
    CgroupMemoryInfo info;
    Status status = ReadCgroupMemoryInfo(info);
    EXPECT_EQ(status.GetCode(), K_IO_ERROR);
    EXPECT_NE(status.GetMsg().find(root_ + "/cgroup"), std::string::npos);
    Write(root_ + "/cgroup", "6:cpu:/\nmalformed\n");
    EXPECT_EQ(ReadCgroupMemoryInfo(info).GetCode(), K_NOT_FOUND);
    Write(root_ + "/cgroup", "6:memory:/\n");
    status = ReadCgroupMemoryInfo(info);
    EXPECT_EQ(status.GetCode(), K_IO_ERROR);
    EXPECT_NE(status.GetMsg().find(root_ + "/mountinfo"), std::string::npos);
    EXPECT_NE(status.GetMsg().find("cgroup=v1"), std::string::npos);
    EXPECT_NE(status.GetMsg().find("cgroup_path=/"), std::string::npos);
    SetMount("cgroup", "/", "rw,cpu");
    EXPECT_EQ(ReadCgroupMemoryInfo(info).GetCode(), K_NOT_FOUND);
    SetMount("cgroup");
    status = ReadCgroupMemoryInfo(info);
    EXPECT_EQ(status.GetCode(), K_IO_ERROR);
    EXPECT_NE(status.GetMsg().find(root_ + "/memory/memory.limit_in_bytes"), std::string::npos);
}

TEST_F(CgroupMemoryTest, RepeatedReadsClearPreviousLimitOnUnlimitedAndFailure)
{
    Write(root_ + "/cgroup", "0::/\n");
    SetMount("cgroup2");
    CgroupMemoryInfo info;
    Write(root_ + "/memory/memory.max", "4096");
    DS_ASSERT_OK(ReadCgroupMemoryInfo(info));
    EXPECT_EQ(info.limitBytes, std::optional<uint64_t>{ 4096 });
    Write(root_ + "/memory/memory.max", "max");
    DS_ASSERT_OK(ReadCgroupMemoryInfo(info));
    EXPECT_FALSE(info.limitBytes.has_value());
    Write(root_ + "/memory/memory.max", "8192");
    DS_ASSERT_OK(ReadCgroupMemoryInfo(info));
    EXPECT_EQ(info.limitBytes, std::optional<uint64_t>{ 8192 });
    Write(root_ + "/memory/memory.max", "invalid");
    EXPECT_EQ(ReadCgroupMemoryInfo(info).GetCode(), K_INVALID);
    EXPECT_FALSE(info.limitBytes.has_value());
    Write(root_ + "/memory/memory.max", "4096");
    DS_ASSERT_OK(ReadCgroupMemoryInfo(info));
    ASSERT_EQ(unlink((root_ + "/cgroup").c_str()), 0);
    EXPECT_EQ(ReadCgroupMemoryInfo(info).GetCode(), K_IO_ERROR);
    EXPECT_FALSE(info.limitBytes.has_value());
}

}  // namespace datasystem::ut
