#pragma once

#include <charconv>
#include <fstream>
#include <sstream>
#include <string>
#include <system_error>

// cgroup CPU quota detection for container-aware capacity resolution.
//
// Kubernetes CPU limits (resources.limits.cpu) are enforced as CFS bandwidth
// quota, not cpuset pinning: sched_getaffinity keeps reporting every host
// core while the container is throttled to its quota. Callers take
// min(affinity mask, quota) as the effective capacity. Every helper here
// returns <= 0 when no quota is set or the cgroup files are unavailable,
// meaning "fall back to the affinity mask".
namespace kvtest {

static bool ReadCgroupFileContent(const std::string &path, std::string &content) {
    std::ifstream in(path);
    if (!in) {
        return false;
    }
    std::ostringstream ss;
    ss << in.rdbuf();
    content = ss.str();
    return true;
}

static std::string TrimCgroupToken(const std::string &s) {
    size_t begin = s.find_first_not_of(" \t\r\n");
    if (begin == std::string::npos) {
        return std::string();
    }
    size_t end = s.find_last_not_of(" \t\r\n");
    return s.substr(begin, end - begin + 1);
}

static bool ParseCgroupInteger(const std::string &token, long long &out) {
    std::string t = TrimCgroupToken(token);
    if (t.empty()) {
        return false;
    }
    auto result = std::from_chars(t.data(), t.data() + t.size(), out);
    return result.ec == std::errc{} && result.ptr == t.data() + t.size();
}

// Joins root[/sub]/file, normalizing slashes. An empty or "/" sub yields
// root/file: cgroup-namespace-private containers report membership at their
// own root, so no subpath applies.
static std::string JoinCgroupPath(const std::string &root, const std::string &sub, const std::string &file) {
    std::string r = root;
    while (!r.empty() && r.back() == '/') {
        r.pop_back();
    }
    std::string s = sub;
    size_t begin = s.find_first_not_of('/');
    size_t end = s.find_last_not_of('/');
    s = (begin == std::string::npos) ? std::string() : s.substr(begin, end - begin + 1);
    if (s.empty()) {
        return r + "/" + file;
    }
    return r + "/" + s + "/" + file;
}

// cgroup v2 cpu.max content: "<quota> <period>" or "max <period>".
// Returns quota cores (> 0), or <= 0 when unlimited, malformed, or
// non-positive.
static double ParseCpuMaxContent(const std::string &content) {
    std::istringstream fields(content);
    std::string quotaToken;
    std::string periodToken;
    if (!(fields >> quotaToken) || !(fields >> periodToken)) {
        return -1.0;
    }
    if (quotaToken == "max") {
        return -1.0;
    }
    long long quota = 0;
    long long period = 0;
    if (!ParseCgroupInteger(quotaToken, quota) || !ParseCgroupInteger(periodToken, period)) {
        return -1.0;
    }
    if (quota <= 0 || period <= 0) {
        return -1.0;
    }
    return static_cast<double>(quota) / static_cast<double>(period);
}

// cgroup v1 cpu.cfs_quota_us / cpu.cfs_period_us file contents. A quota of
// -1 (or 0) means unlimited. Returns quota cores (> 0), or <= 0.
static double ParseCfsQuotaContent(const std::string &quotaContent, const std::string &periodContent) {
    long long quota = 0;
    long long period = 0;
    if (!ParseCgroupInteger(quotaContent, quota) || !ParseCgroupInteger(periodContent, period)) {
        return -1.0;
    }
    if (quota <= 0 || period <= 0) {
        return -1.0;
    }
    return static_cast<double>(quota) / static_cast<double>(period);
}

// Extracts the calling process's cgroup paths from /proc/self/cgroup
// content: v2Path is the path on the unified "0::" line; v1CpuPath is the
// path on the first line whose controller list contains the exact token
// "cpu" ("cpuacct" alone must not match). Absent lines leave their output
// empty.
static void ExtractCgroupPaths(const std::string &content, std::string &v2Path, std::string &v1CpuPath) {
    std::istringstream lines(content);
    std::string line;
    while (std::getline(lines, line)) {
        size_t first = line.find(':');
        if (first == std::string::npos) {
            continue;
        }
        size_t second = line.find(':', first + 1);
        if (second == std::string::npos) {
            continue;
        }
        std::string hierarchy = line.substr(0, first);
        std::string controllers = line.substr(first + 1, second - first - 1);
        std::string path = line.substr(second + 1);
        if (hierarchy == "0" && controllers.empty()) {
            v2Path = path;
        } else if (!controllers.empty() && v1CpuPath.empty()) {
            std::istringstream tokens(controllers);
            std::string controller;
            while (std::getline(tokens, controller, ',')) {
                if (controller == "cpu") {
                    v1CpuPath = path;
                    break;
                }
            }
        }
    }
}

// Effective cgroup CPU quota in cores for this process. Tries cgroup v2
// (<root>/cpu.max at the process's cgroup path) first, then v1
// (<root>/cpu/cpu.cfs_quota_us). Standard mount points are assumed:
// /sys/fs/cgroup for v2 and /sys/fs/cgroup/cpu for the v1 cpu controller
// (a symlink to cpu,cpuacct on systemd hosts). Each lookup retries at the
// bare mount root when the /proc/self/cgroup subpath is missing: runtimes
// that re-root the visible cgroup mounts at the container's own cgroup
// (e.g. containerd v1 with cgroupns=host) leave host-absolute paths in
// /proc/self/cgroup that do not exist under the re-rooted mount, while the
// quota file sits directly at the root. Returns <= 0 when unlimited,
// unmounted, or unreadable; the path parameters exist so tests can point at
// fake cgroup trees.
static double CgroupCpuQuotaCores(const std::string &cgroupRoot = "/sys/fs/cgroup",
                                  const std::string &procSelfCgroupPath = "/proc/self/cgroup") {
    std::string procContent;
    ReadCgroupFileContent(procSelfCgroupPath, procContent);
    std::string v2Path;
    std::string v1CpuPath;
    ExtractCgroupPaths(procContent, v2Path, v1CpuPath);

    std::string content;
    if (ReadCgroupFileContent(JoinCgroupPath(cgroupRoot, v2Path, "cpu.max"), content)) {
        return ParseCpuMaxContent(content);
    }
    if (v2Path != "/" &&
        ReadCgroupFileContent(JoinCgroupPath(cgroupRoot, "", "cpu.max"), content)) {
        return ParseCpuMaxContent(content);
    }
    const std::string v1Base = JoinCgroupPath(cgroupRoot, "", "cpu");
    std::string quota;
    std::string period;
    if (ReadCgroupFileContent(JoinCgroupPath(v1Base, v1CpuPath, "cpu.cfs_quota_us"), quota) &&
        ReadCgroupFileContent(JoinCgroupPath(v1Base, v1CpuPath, "cpu.cfs_period_us"), period)) {
        return ParseCfsQuotaContent(quota, period);
    }
    if (!v1CpuPath.empty() &&
        ReadCgroupFileContent(JoinCgroupPath(v1Base, "", "cpu.cfs_quota_us"), quota) &&
        ReadCgroupFileContent(JoinCgroupPath(v1Base, "", "cpu.cfs_period_us"), period)) {
        return ParseCfsQuotaContent(quota, period);
    }
    return -1.0;
}

}  // namespace kvtest
