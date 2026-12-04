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

#include "datasystem/common/util/cgroup_memory.h"

#include <charconv>
#include <climits>
#include <sstream>
#include <string>
#include <system_error>
#include <utility>
#include <unistd.h>
#include <vector>

#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/log/log.h"
#include "datasystem/common/util/file_util.h"
#include "datasystem/common/util/format.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/strings_util.h"

namespace datasystem {
namespace {
const std::string MOUNTINFO_SEPARATOR = " - ";
constexpr size_t ROOT_FIELD = 3;
constexpr size_t MOUNT_POINT_FIELD = 4;
constexpr size_t MOUNT_FIELD_COUNT = 6;
constexpr size_t FILESYSTEM_TYPE_FIELD = 0;
constexpr size_t SUPER_OPTIONS_FIELD = 2;
constexpr size_t FILESYSTEM_FIELD_COUNT = 3;

struct CgroupMemoryLocation {
    std::string version;
    std::string cgroupPath;
    std::string limitPath;
    bool hugeTlbAccounted = true;
};

bool HasMountOption(const std::string &options, const std::string &option)
{
    return ("," + options + ",").find("," + option + ",") != std::string::npos;
}

Status LocateMemoryController(const std::string &content, CgroupMemoryLocation &location)
{
    std::istringstream lines(content);
    std::string line;
    while (std::getline(lines, line)) {
        std::istringstream fields(line);
        std::string hierarchy;
        std::string controllers;
        std::string path;
        if (!std::getline(fields, hierarchy, ':') || !std::getline(fields, controllers, ':') ||
            !std::getline(fields, path) || path.empty() || path.front() != '/') {
            continue;
        }
        if (HasMountOption(controllers, "memory")) {
            location.version = "v1";
            location.cgroupPath = path;
            return Status::OK();
        }
        if (hierarchy == "0" && controllers.empty()) {
            location.version = "v2";
            location.cgroupPath = path;
        }
    }
    CHECK_FAIL_RETURN_STATUS(!location.version.empty(), K_NOT_FOUND, "No memory controller in process cgroup file");
    return Status::OK();
}

std::string DecodeMountPath(std::string path)
{
    const std::pair<std::string, std::string> escapes[] = {
        { "\\040", " " }, { "\\011", "\t" }, { "\\012", "\n" }, { "\\134", "\\" }
    };
    for (const auto &escape : escapes) {
        size_t pos = 0;
        while ((pos = path.find(escape.first, pos)) != std::string::npos) {
            path.replace(pos, escape.first.size(), escape.second);
            pos += escape.second.size();
        }
    }
    return path;
}

std::vector<std::string> SplitFields(const std::string &text)
{
    std::istringstream stream(text);
    std::vector<std::string> fields;
    std::string field;
    while (stream >> field) {
        fields.push_back(field);
    }
    return fields;
}

Status LocateMemoryLimitFile(const std::string &content, CgroupMemoryLocation &location)
{
    std::istringstream lines(content);
    std::string line;
    while (std::getline(lines, line)) {
        const size_t separator = line.find(MOUNTINFO_SEPARATOR);
        if (separator == std::string::npos) {
            continue;
        }
        const auto filesystemFields = SplitFields(line.substr(separator + MOUNTINFO_SEPARATOR.size()));
        if (filesystemFields.size() < FILESYSTEM_FIELD_COUNT) {
            continue;
        }
        const bool matches = location.version == "v1"
                                 ? filesystemFields[FILESYSTEM_TYPE_FIELD] == "cgroup"
                                       && HasMountOption(filesystemFields[SUPER_OPTIONS_FIELD], "memory")
                                 : filesystemFields[FILESYSTEM_TYPE_FIELD] == "cgroup2";
        if (!matches) {
            continue;
        }
        const auto mountFields = SplitFields(line.substr(0, separator));
        if (mountFields.size() < MOUNT_FIELD_COUNT) {
            continue;
        }
        const std::string root = DecodeMountPath(mountFields[ROOT_FIELD]);
        const std::string mount = DecodeMountPath(mountFields[MOUNT_POINT_FIELD]);
        std::string relative = location.cgroupPath;
        const bool coversProcess =
            root == "/" || relative == root || relative.compare(0, root.size() + 1, root + "/") == 0;
        if (root != "/" && relative == root) {
            relative.clear();
        } else if (root != "/" && relative.compare(0, root.size() + 1, root + "/") == 0) {
            relative.erase(0, root.size());
        }
        // A private cgroup namespace reports membership relative to its own root.
        if (relative == "/") {
            relative.clear();
        }
        // Keep a namespace-relative fallback while looking for a mount that covers the process cgroup path.
        if (coversProcess || location.limitPath.empty()) {
            location.limitPath =
                mount + relative + (location.version == "v1" ? "/memory.limit_in_bytes" : "/memory.max");
            location.hugeTlbAccounted = location.version == "v2"
                                       && HasMountOption(filesystemFields[SUPER_OPTIONS_FIELD],
                                                         "memory_hugetlb_accounting");
        }
        if (coversProcess) {
            return Status::OK();
        }
    }
    CHECK_FAIL_RETURN_STATUS(!location.limitPath.empty(), K_NOT_FOUND,
                             "No matching memory controller mount in process mountinfo");
    return Status::OK();
}

Status ParseMemoryLimit(const std::string &content, const std::string &version, std::optional<uint64_t> &limitBytes)
{
    const std::string value = Trim(content);
    if (version == "v2" && value == "max") {
        return Status::OK();
    }
    uint64_t bytes = 0;
    const auto result = std::from_chars(value.data(), value.data() + value.size(), bytes);
    CHECK_FAIL_RETURN_STATUS(result.ec == std::errc{} && result.ptr == value.data() + value.size(), K_INVALID,
                             "Invalid cgroup memory limit");
    if (version == "v1") {
        const long pageSize = sysconf(_SC_PAGESIZE);
        CHECK_FAIL_RETURN_STATUS(pageSize > 0, K_RUNTIME_ERROR, "Cannot determine page size for cgroup v1 limit");
        const uint64_t unlimited = static_cast<uint64_t>(LONG_MAX / pageSize) * pageSize;
        if (bytes >= unlimited) {
            return Status::OK();
        }
    }
    limitBytes = bytes;
    return Status::OK();
}

Status ReadMemoryLimit(const std::string &procSelfPath, CgroupMemoryLocation &location,
                       std::optional<uint64_t> &limitBytes)
{
    std::string content;
    RETURN_IF_NOT_OK(ReadWholeFile(procSelfPath + "/cgroup", content));
    RETURN_IF_NOT_OK(LocateMemoryController(content, location));
    RETURN_IF_NOT_OK(ReadWholeFile(procSelfPath + "/mountinfo", content));
    RETURN_IF_NOT_OK(LocateMemoryLimitFile(content, location));
    RETURN_IF_NOT_OK(ReadWholeFile(location.limitPath, content));
    return ParseMemoryLimit(content, location.version, limitBytes);
}
}  // namespace

Status ReadCgroupMemoryInfo(CgroupMemoryInfo &info)
{
    info = CgroupMemoryInfo{};
    std::string procSelfPath = "/proc/self";
    INJECT_POINT("ReadCgroupMemoryInfo.procSelfPath", [&procSelfPath](std::string path) {
        procSelfPath = std::move(path);
        return Status::OK();
    });
    CgroupMemoryLocation location;
    Status status = ReadMemoryLimit(procSelfPath, location, info.limitBytes);
    const std::string details = FormatString("proc_self=%s, cgroup=%s, cgroup_path=%s, limit_file=%s", procSelfPath,
                                             location.version, location.cgroupPath, location.limitPath);
    if (status.IsError()) {
        status.AppendMsg(details);
        return status;
    }
    info.hugeTlbAccounted = location.hugeTlbAccounted;
    if (info.limitBytes.has_value()) {
        LOG(INFO) << "Cgroup memory: " << details << ", memory_limit=" << info.limitBytes.value()
                  << " bytes, hugetlb_accounted=" << info.hugeTlbAccounted;
    } else {
        LOG(INFO) << "Cgroup memory: " << details << "; no memory limit configured";
    }
    return Status::OK();
}
}  // namespace datasystem
