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
#include "datasystem/utils/kv_client_config.h"

#include <cstdlib>
#include <limits>
#include <sstream>
#include <vector>

#include "datasystem/common/flags/flags.h"
#include "datasystem/common/util/validator.h"

namespace datasystem {
namespace {
constexpr int MIN_LOG_SEVERITY = 0;
constexpr int MAX_LOG_SEVERITY = 3;
constexpr int MIN_VLOG_LEVEL = 0;
constexpr int MAX_VLOG_LEVEL = 3;
constexpr int MIN_MAX_LOG_SIZE_MB = 1;
constexpr int MAX_MAX_LOG_SIZE_MB = 4095;
constexpr uint32_t MAX_LOG_FILE_NUM = 200000;
constexpr uint32_t MIN_LOG_ASYNC_QUEUE_SIZE = 256;
constexpr uint32_t MAX_LOG_ASYNC_QUEUE_SIZE = 1048576;
constexpr uint32_t MAX_URMA_WR_TOKEN_CAPACITY = 65536;
constexpr uint32_t MAX_URMA_WR_TOKEN_WAIT_US = 60000;
constexpr uint32_t MIN_URMA_WR_TOKEN_RECOVERY_MS = 1;
constexpr uint32_t MAX_URMA_WR_TOKEN_RECOVERY_MS = 60000;

std::string ConfigBoolToString(bool enable)
{
    return enable ? "true" : "false";
}

void AddError(std::vector<std::string> &errors, const std::string &name, const std::string &reason)
{
    errors.emplace_back(name + ": " + reason);
}

std::string JoinErrors(const std::vector<std::string> &errors)
{
    std::stringstream ss;
    for (size_t i = 0; i < errors.size(); ++i) {
        if (i > 0) {
            ss << "; ";
        }
        ss << errors[i];
    }
    return ss.str();
}

bool ValidateOptionalIntInRange(const std::unordered_map<std::string, std::string> &args, const std::string &key,
                                int minValue, int maxValue, std::string &errorReason)
{
    auto it = args.find(key);
    if (it == args.end()) {
        return true;
    }
    int value = 0;
    return Validator::ParseIntInRange(it->second, minValue, maxValue, value, errorReason);
}

bool ValidateOptionalUint32InRange(const std::unordered_map<std::string, std::string> &args, const std::string &key,
                                   uint32_t minValue, uint32_t maxValue, std::string &errorReason)
{
    auto it = args.find(key);
    if (it == args.end()) {
        return true;
    }
    uint32_t value = 0;
    return Validator::ParseUint32InRange(it->second, minValue, maxValue, value, errorReason);
}

bool ValidateStringArg(const std::unordered_map<std::string, std::string> &args, const std::string &key,
                       bool (*validator)(const char *, const std::string &))
{
    auto it = args.find(key);
    return it == args.end() || validator(key.c_str(), it->second);
}

bool ValidateNonEmptyArg(const std::unordered_map<std::string, std::string> &args, const std::string &key)
{
    auto it = args.find(key);
    return it == args.end() || !it->second.empty();
}

void ValidateLogNameArg(const std::unordered_map<std::string, std::string> &args, const std::string &key,
                        const std::string &fieldName, std::vector<std::string> &errors)
{
    auto it = args.find(key);
    if (it == args.end() || it->second.empty()) {
        return;
    }
    if (!Validator::ValidateLogName(it->second)) {
        AddError(errors, fieldName, "must contain only a-z, A-Z, 0-9, and underscore");
    }
}

void ValidatePathArg(const std::unordered_map<std::string, std::string> &args, const std::string &key,
                     const std::string &fieldName, std::vector<std::string> &errors, bool allowEmpty)
{
    if (allowEmpty) {
        auto it = args.find(key);
        if (it == args.end() || it->second.empty()) {
            return;
        }
    } else if (!ValidateNonEmptyArg(args, key)) {
        AddError(errors, fieldName, "must not be empty");
        return;
    }
    if (!ValidateStringArg(args, key, &Validator::ValidatePathString)) {
        AddError(errors, fieldName, "must be a valid path");
    }
}

void ValidateNonEmptyPathArg(const std::unordered_map<std::string, std::string> &args, const std::string &key,
                             const std::string &fieldName, std::vector<std::string> &errors)
{
    ValidatePathArg(args, key, fieldName, errors, false);
}

void ValidateKvClientStringFields(const std::unordered_map<std::string, std::string> &args,
                                  std::vector<std::string> &errors)
{
    ValidateNonEmptyPathArg(args, "log_dir", "LogDir", errors);
    ValidateLogNameArg(args, "log_filename", "LogName", errors);
    ValidateLogNameArg(args, "client_access_log_filename", "AccessLogName", errors);
    ValidatePathArg(args, "monitor_config_file", "MonitorConfigPath", errors, true);
}

void ValidateKvClientNumericFields(const std::unordered_map<std::string, std::string> &args,
                                   std::vector<std::string> &errors)
{
    std::string reason;
    if (!ValidateOptionalIntInRange(args, "minloglevel", MIN_LOG_SEVERITY, MAX_LOG_SEVERITY, reason)) {
        AddError(errors, "MinLogLevel", reason);
    }
    if (!ValidateOptionalIntInRange(args, "v", MIN_VLOG_LEVEL, MAX_VLOG_LEVEL, reason)) {
        AddError(errors, "VLogLevel", reason);
    }
    if (!ValidateOptionalIntInRange(args, "max_log_size", MIN_MAX_LOG_SIZE_MB, MAX_MAX_LOG_SIZE_MB, reason)) {
        AddError(errors, "MaxLogSize", reason);
    }
    if (!ValidateOptionalUint32InRange(args, "max_log_file_num", 0, MAX_LOG_FILE_NUM, reason)) {
        AddError(errors, "MaxLogFileNum", reason);
    }
    if (!ValidateOptionalUint32InRange(args, "log_async_queue_size", MIN_LOG_ASYNC_QUEUE_SIZE,
                                       MAX_LOG_ASYNC_QUEUE_SIZE, reason)) {
        AddError(errors, "LogAsyncQueueSize", reason);
    }
    if (!ValidateOptionalUint32InRange(args, "urma_send_lane_count_per_peer", 1,
                                       std::numeric_limits<uint32_t>::max(), reason)) {
        AddError(errors, "UrmaSendLaneCountPerPeer", reason);
    }
    if (!ValidateOptionalUint32InRange(args, "urma_log_threshold_us", 1,
                                       std::numeric_limits<uint32_t>::max(), reason)) {
        AddError(errors, "UrmaLogThresholdUs", reason);
    }
    if (!ValidateOptionalUint32InRange(args, "urma_wr_token_capacity", 0, MAX_URMA_WR_TOKEN_CAPACITY, reason)) {
        AddError(errors, "UrmaWrTokenCapacity", reason);
    }
    if (!ValidateOptionalUint32InRange(args, "urma_wr_token_wait_us", 0, MAX_URMA_WR_TOKEN_WAIT_US, reason)) {
        AddError(errors, "UrmaWrTokenWaitUs", reason);
    }
    if (!ValidateOptionalUint32InRange(args, "urma_wr_token_recovery_timeout_ms", MIN_URMA_WR_TOKEN_RECOVERY_MS,
                                        MAX_URMA_WR_TOKEN_RECOVERY_MS, reason)) {
        AddError(errors, "UrmaWrTokenRecoveryTimeoutMs", reason);
    }
}

void CollectKvClientBuildErrors(const std::unordered_map<std::string, std::string> &args,
                                std::vector<std::string> &errors)
{
    ValidateKvClientStringFields(args, errors);
    ValidateKvClientNumericFields(args, errors);
}
}  // namespace

Status ApplyUrmaWrTokenEnvFallback(std::unordered_map<std::string, std::string> &gflagArgs)
{
    const struct Entry {
        const char *envName;
        const char *flagName;
        uint32_t minValue;
        uint32_t maxValue;
    } entries[] = {
        { "DATASYSTEM_URMA_WR_TOKEN_CAPACITY", "urma_wr_token_capacity", 0, MAX_URMA_WR_TOKEN_CAPACITY },
        { "DATASYSTEM_URMA_WR_TOKEN_WAIT_US", "urma_wr_token_wait_us", 0, MAX_URMA_WR_TOKEN_WAIT_US },
        { "DATASYSTEM_URMA_WR_TOKEN_RECOVERY_TIMEOUT_MS", "urma_wr_token_recovery_timeout_ms",
          MIN_URMA_WR_TOKEN_RECOVERY_MS, MAX_URMA_WR_TOKEN_RECOVERY_MS },
    };
    for (const auto &entry : entries) {
        const char *value = std::getenv(entry.envName);
        if (value == nullptr) {
            continue;
        }
        if (gflagArgs.find(entry.flagName) != gflagArgs.end()) {
            LOG(INFO) << FormatString("KVClient config [%s] is set explicitly; environment %s is ignored.",
                                      entry.flagName, entry.envName);
            continue;
        }
        CHECK_FAIL_RETURN_STATUS(value[0] != '\0', K_INVALID,
                                 FormatString("Invalid %s: value must not be empty", entry.envName));
        uint32_t parsed = 0;
        std::string reason;
        CHECK_FAIL_RETURN_STATUS(
            Validator::ParseUint32InRange(value, entry.minValue, entry.maxValue, parsed, reason), K_INVALID,
            FormatString("Invalid %s: %s", entry.envName, reason));
        gflagArgs[entry.flagName] = value;
    }
    return Status::OK();
}

Status ApplyUrmaWrTokenEnvToFlags()
{
    std::unordered_map<std::string, std::string> envArgs;
    RETURN_IF_NOT_OK(ApplyUrmaWrTokenEnvFallback(envArgs));
    if (envArgs.empty()) {
        return Status::OK();
    }
    std::string errMsg;
    CHECK_FAIL_RETURN_STATUS(ParseCommandLineFlags(envArgs, errMsg), K_INVALID, errMsg);
    return Status::OK();
}

KVClientConfig::Builder &KVClientConfig::Builder::LogDir(const std::string &path)
{
    args_["log_dir"] = path;
    return *this;
}

KVClientConfig::Builder &KVClientConfig::Builder::LogName(const std::string &name)
{
    args_["log_filename"] = name;
    return *this;
}

KVClientConfig::Builder &KVClientConfig::Builder::LogWithoutPid(bool enable)
{
    args_["client_log_without_pid"] = ConfigBoolToString(enable);
    return *this;
}

KVClientConfig::Builder &KVClientConfig::Builder::AccessLogName(const std::string &name)
{
    args_["client_access_log_filename"] = name;
    return *this;
}

KVClientConfig::Builder &KVClientConfig::Builder::MinLogLevel(int level)
{
    args_["minloglevel"] = std::to_string(level);
    return *this;
}

KVClientConfig::Builder &KVClientConfig::Builder::VLogLevel(int level)
{
    args_["v"] = std::to_string(level);
    return *this;
}

KVClientConfig::Builder &KVClientConfig::Builder::MaxLogSize(int size)
{
    args_["max_log_size"] = std::to_string(size);
    return *this;
}

KVClientConfig::Builder &KVClientConfig::Builder::MaxLogFileNum(uint32_t num)
{
    args_["max_log_file_num"] = std::to_string(num);
    return *this;
}

KVClientConfig::Builder &KVClientConfig::Builder::LogCompress(bool enable)
{
    args_["log_compress"] = ConfigBoolToString(enable);
    return *this;
}

KVClientConfig::Builder &KVClientConfig::Builder::LogRetentionDay(uint32_t days)
{
    args_["log_retention_day"] = std::to_string(days);
    return *this;
}

KVClientConfig::Builder &KVClientConfig::Builder::LogOnlyWriteInfoFile(bool enable)
{
    args_["log_only_write_info_file"] = ConfigBoolToString(enable);
    return *this;
}

KVClientConfig::Builder &KVClientConfig::Builder::LogAsyncQueueSize(uint32_t size)
{
    args_["log_async_queue_size"] = std::to_string(size);
    return *this;
}

KVClientConfig::Builder &KVClientConfig::Builder::LogMonitorEnable(bool enable)
{
    args_["log_monitor"] = ConfigBoolToString(enable);
    return *this;
}

KVClientConfig::Builder &KVClientConfig::Builder::MonitorConfigPath(const std::string &path)
{
    args_["monitor_config_file"] = path;
    return *this;
}

KVClientConfig::Builder &KVClientConfig::Builder::UrmaSendLaneCountPerPeer(uint32_t count)
{
    args_["urma_send_lane_count_per_peer"] = std::to_string(count);
    return *this;
}

KVClientConfig::Builder &KVClientConfig::Builder::UrmaLogThresholdUs(uint32_t thresholdUs)
{
    args_["urma_log_threshold_us"] = std::to_string(thresholdUs);
    return *this;
}

KVClientConfig::Builder &KVClientConfig::Builder::UbFaultIsolationEnable(bool enable)
{
    args_["enable_ub_fault_isolation"] = ConfigBoolToString(enable);
    return *this;
}

KVClientConfig::Builder &KVClientConfig::Builder::UrmaWrTokenCapacity(uint32_t capacity)
{
    args_["urma_wr_token_capacity"] = std::to_string(capacity);
    return *this;
}

KVClientConfig::Builder &KVClientConfig::Builder::UrmaWrTokenWaitUs(uint32_t waitUs)
{
    args_["urma_wr_token_wait_us"] = std::to_string(waitUs);
    return *this;
}

KVClientConfig::Builder &KVClientConfig::Builder::UrmaWrTokenRecoveryTimeoutMs(uint32_t timeoutMs)
{
    args_["urma_wr_token_recovery_timeout_ms"] = std::to_string(timeoutMs);
    return *this;
}

Status KVClientConfig::Builder::Build(KVClientConfig &config) const
{
    std::vector<std::string> errors;
    CollectKvClientBuildErrors(args_, errors);
    if (!errors.empty()) {
        return Status(K_INVALID, JoinErrors(errors));
    }
    config.args_ = args_;
    return Status::OK();
}
}  // namespace datasystem
