// Unit tests for common/cgroup_cpu.h — cgroup CPU quota detection for
// container-aware capacity resolution. Every helper under test is a pure
// parser, and CgroupCpuQuotaCores takes its cgroup root and
// /proc/self/cgroup paths as parameters precisely so these tests can point
// at a fake tree under a temp dir instead of the real /sys/fs/cgroup.
#include "common/cgroup_cpu.h"

#include "test_harness.h"

#include <chrono>
#include <cmath>
#include <filesystem>
#include <fstream>
#include <string>

// cgroup_cpu.h keeps everything in namespace kvtest; the tests below call
// the helpers unqualified for brevity.
using kvtest::CgroupCpuQuotaCores;
using kvtest::ExtractCgroupPaths;
using kvtest::JoinCgroupPath;
using kvtest::ParseCfsQuotaContent;
using kvtest::ParseCpuMaxContent;

namespace {

// Temp directory holding a fake cgroup tree; removed recursively on scope
// exit. The name is unique per instance (steady-clock ticks) so repeated
// runs never collide.
class TempTree {
public:
    TempTree()
        : root_(std::filesystem::temp_directory_path()
                / ("kvtest_cgroup_" + std::to_string(
                       std::chrono::steady_clock::now().time_since_epoch().count())))
    {
        std::filesystem::create_directories(root_);
    }
    ~TempTree()
    {
        std::error_code ec;
        std::filesystem::remove_all(root_, ec);
    }
    TempTree(const TempTree &) = delete;
    TempTree &operator=(const TempTree &) = delete;

    std::string Root() const { return root_.string(); }

    // Writes `content` to root/<rel>, creating parent directories as needed.
    void Write(const std::string &rel, const std::string &content)
    {
        auto p = root_ / rel;
        std::filesystem::create_directories(p.parent_path());
        std::ofstream f(p);
        f << content;
    }

private:
    std::filesystem::path root_;
};

}  // namespace

// --- JoinCgroupPath: root[/sub]/file with slash normalization ---

TEST(CgroupJoinPath) {
    ASSERT_EQ(JoinCgroupPath("/sys/fs/cgroup", "/kubepods/pod1", "cpu.max"),
              "/sys/fs/cgroup/kubepods/pod1/cpu.max");
    // Trailing root slash and empty sub both collapse to root/file.
    ASSERT_EQ(JoinCgroupPath("/sys/fs/cgroup/", "", "cpu.max"), "/sys/fs/cgroup/cpu.max");
    // A lone "/" sub is the cgroup-ns private root: also root/file.
    ASSERT_EQ(JoinCgroupPath("/sys/fs/cgroup", "/", "cpu.max"), "/sys/fs/cgroup/cpu.max");
    // Inner/trailing slashes in sub are normalized.
    ASSERT_EQ(JoinCgroupPath("r", "/a///", "f"), "r/a/f");
    ASSERT_EQ(JoinCgroupPath("r", "a", "f"), "r/a/f");
    ASSERT_EQ(JoinCgroupPath("/sys/fs/cgroup/", "slice", "cpu.cfs_quota_us"),
              "/sys/fs/cgroup/slice/cpu.cfs_quota_us");
}

// --- ParseCpuMaxContent: cgroup v2 "<quota> <period>" / "max <period>" ---

TEST(CgroupParseCpuMax) {
    ASSERT_NEAR(ParseCpuMaxContent("200000 100000"), 2.0, 1e-9);
    ASSERT_NEAR(ParseCpuMaxContent("150000 100000"), 1.5, 1e-9);
    // Surrounding whitespace/newlines are tolerated (istringstream split).
    ASSERT_NEAR(ParseCpuMaxContent(" 50000 100000\n"), 0.5, 1e-9);
    // "max" = unlimited -> <= 0 (caller falls back to the affinity mask).
    ASSERT_TRUE(ParseCpuMaxContent("max 100000") <= 0.0);
    // Malformed / incomplete / non-positive.
    ASSERT_TRUE(ParseCpuMaxContent("200000") <= 0.0);        // no period
    ASSERT_TRUE(ParseCpuMaxContent("abc 100000") <= 0.0);    // non-numeric
    ASSERT_TRUE(ParseCpuMaxContent("0 100000") <= 0.0);      // zero quota
    ASSERT_TRUE(ParseCpuMaxContent("-50000 100000") <= 0.0); // negative quota
    ASSERT_TRUE(ParseCpuMaxContent("100000 0") <= 0.0);      // zero period
    ASSERT_TRUE(ParseCpuMaxContent("") <= 0.0);
}

// --- ParseCfsQuotaContent: cgroup v1 quota/period file contents ---

TEST(CgroupParseCfsQuota) {
    ASSERT_NEAR(ParseCfsQuotaContent("200000", "100000"), 2.0, 1e-9);
    ASSERT_NEAR(ParseCfsQuotaContent("50000", "100000"), 0.5, 1e-9);
    // Trailing newlines/whitespace from the real files are trimmed.
    ASSERT_NEAR(ParseCfsQuotaContent(" 100000\n", " 100000\n"), 1.0, 1e-9);
    // -1 (and 0) mean unlimited in cgroup v1.
    ASSERT_TRUE(ParseCfsQuotaContent("-1", "100000") <= 0.0);
    ASSERT_TRUE(ParseCfsQuotaContent("0", "100000") <= 0.0);
    ASSERT_TRUE(ParseCfsQuotaContent("abc", "100000") <= 0.0);
    ASSERT_TRUE(ParseCfsQuotaContent("100000", "0") <= 0.0);
    ASSERT_TRUE(ParseCfsQuotaContent("", "100000") <= 0.0);
}

// --- ExtractCgroupPaths: /proc/self/cgroup content parsing ---

TEST(CgroupExtractPaths) {
    std::string v2;
    std::string v1;
    // v2 unified line: "0::/path".
    ExtractCgroupPaths("0::/kubepods/pod1\n", v2, v1);
    ASSERT_EQ(v2, "/kubepods/pod1");
    ASSERT_EQ(v1, "");
    // v1 line: the controller list must contain the exact "cpu" token.
    v2.clear();
    v1.clear();
    ExtractCgroupPaths("5:cpu,cpuacct:/kubepods.slice/pod1\n", v2, v1);
    ASSERT_EQ(v2, "");
    ASSERT_EQ(v1, "/kubepods.slice/pod1");
    // "cpuacct" alone must NOT match the cpu controller.
    v2.clear();
    v1.clear();
    ExtractCgroupPaths("5:cpuacct:/x\n2:memory:/y\n", v2, v1);
    ASSERT_EQ(v1, "");
    // First cpu line wins when several are present.
    v2.clear();
    v1.clear();
    ExtractCgroupPaths("6:cpu:/b\n5:cpu:/a\n", v2, v1);
    ASSERT_EQ(v1, "/b");
    // v2 and v1 lines coexist.
    v2.clear();
    v1.clear();
    ExtractCgroupPaths("0::/unified\n5:cpu,cpuacct:/v1path\n", v2, v1);
    ASSERT_EQ(v2, "/unified");
    ASSERT_EQ(v1, "/v1path");
    // Empty content leaves the outputs untouched; lines without both
    // colons are skipped.
    v2 = "stale";
    v1 = "stale";
    ExtractCgroupPaths("", v2, v1);
    ASSERT_EQ(v2, "stale");
    ASSERT_EQ(v1, "stale");
    // v1 assignment is first-match-wins, so start from empty again for the
    // skip-check below.
    v2.clear();
    v1.clear();
    ExtractCgroupPaths("garbage-no-colons\n5:cpu,cpuacct:/real\n", v2, v1);
    ASSERT_EQ(v1, "/real");
}

// --- CgroupCpuQuotaCores over fake cgroup trees ---

TEST(CgroupQuotaCoresV2) {
    TempTree t;
    t.Write("kubepods/pod1/cpu.max", "250000 100000\n");
    t.Write("proc", "0::/kubepods/pod1\n");
    ASSERT_NEAR(CgroupCpuQuotaCores(t.Root(), t.Root() + "/proc"), 2.5, 1e-9);
}

TEST(CgroupQuotaCoresV2RerootFallback) {
    // containerd-with-cgroupns=host shape: /proc/self/cgroup reports a
    // host-absolute path that does not exist under the re-rooted mount, but
    // the quota file sits at the mount root.
    TempTree t;
    t.Write("cpu.max", "150000 100000\n");
    t.Write("proc", "0::/host/absent/path\n");
    ASSERT_NEAR(CgroupCpuQuotaCores(t.Root(), t.Root() + "/proc"), 1.5, 1e-9);
}

TEST(CgroupQuotaCoresV2UnlimitedAndMissing) {
    // Quota present but "max" (unlimited).
    TempTree t;
    t.Write("proc", "0::/\n");
    t.Write("cpu.max", "max 100000\n");
    ASSERT_TRUE(CgroupCpuQuotaCores(t.Root(), t.Root() + "/proc") <= 0.0);
    // No quota files at all.
    TempTree t2;
    t2.Write("proc", "0::/nowhere\n");
    ASSERT_TRUE(CgroupCpuQuotaCores(t2.Root(), t2.Root() + "/proc") <= 0.0);
    // Proc file itself missing: v2Path stays empty and the root-level
    // cpu.max (if any) is still consulted.
    TempTree t3;
    t3.Write("cpu.max", "400000 100000\n");
    ASSERT_NEAR(CgroupCpuQuotaCores(t3.Root(), t3.Root() + "/proc"), 4.0, 1e-9);
}

TEST(CgroupQuotaCoresV1) {
    TempTree t;
    t.Write("cpu/kubepods.slice/pod1/cpu.cfs_quota_us", "100000\n");
    t.Write("cpu/kubepods.slice/pod1/cpu.cfs_period_us", "100000\n");
    t.Write("proc", "5:cpu,cpuacct:/kubepods.slice/pod1\n");
    ASSERT_NEAR(CgroupCpuQuotaCores(t.Root(), t.Root() + "/proc"), 1.0, 1e-9);
}

TEST(CgroupQuotaCoresV1RerootFallback) {
    // v1 equivalent of the re-root fallback: the /proc path is absent under
    // the mount, quota files sit at the controller root.
    TempTree t;
    t.Write("cpu/cpu.cfs_quota_us", "300000\n");
    t.Write("cpu/cpu.cfs_period_us", "100000\n");
    t.Write("proc", "5:cpu:/host/absent/path\n");
    ASSERT_NEAR(CgroupCpuQuotaCores(t.Root(), t.Root() + "/proc"), 3.0, 1e-9);
}

TEST(CgroupQuotaCoresV1Unlimited) {
    TempTree t;
    t.Write("cpu/kubepods.slice/pod1/cpu.cfs_quota_us", "-1\n");
    t.Write("cpu/kubepods.slice/pod1/cpu.cfs_period_us", "100000\n");
    t.Write("proc", "5:cpu,cpuacct:/kubepods.slice/pod1\n");
    ASSERT_TRUE(CgroupCpuQuotaCores(t.Root(), t.Root() + "/proc") <= 0.0);
}
