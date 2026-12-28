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

#include "datasystem/common/log/trace.h"

#include <algorithm>
#include <chrono>
#include <cstring>

#include <securec.h>

#include "datasystem/common/log/log.h"
#include "datasystem/common/log/log_sampler.h"
#include "datasystem/common/log/latency_phase.h"
#include "datasystem/common/util/format.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/uuid_generator.h"

namespace datasystem {

// Default weak implementation of GetBthreadTrace (forward-declared in trace.h).
// Returns nullptr so that Trace::Instance() falls back to thread_local.
// When request_context is linked, its strong override provides per-bthread
// isolation via the active RequestContext.
__attribute__((weak)) Trace* GetBthreadTrace()
{
    return nullptr;
}

// Out-of-line definition (see header docstring for why this must NOT be inlined):
// forces a single thread_local Trace instance shared across all DSOs that link
// this translation unit (libdatasystem.so, the worker binary, and any SDK .so
// that links libdatasystem.so). When the body was inlined in the header, each
// DSO got its own thread_local instance and cross-DSO traceID propagation
// silently broke (the client SDK's pybind lambdas wrote one instance while the
// RPC-send / log-prefix paths read another, empty one).
Trace &Trace::Instance()
{
    Trace* btTrace = GetBthreadTrace();
    if (btTrace != nullptr) {
        return *btTrace;
    }
    static thread_local Trace instance;
    return instance;
}

}  // namespace datasystem

namespace datasystem {
namespace {
uint64_t FNV1aHash(const std::string &s)
{
    if (s.empty()) {
        return 0;
    }
    uint64_t h = 14695981039346656037ULL;
    for (char c : s) {
        h ^= static_cast<uint8_t>(c);
        h *= 1099511628211ULL;
    }
    return h;
}

}  // namespace

const int Trace::TRACEID_MAX_SIZE;
const int Trace::TRACEID_PREFIX_SIZE;
const int Trace::SHORT_UUID_SIZE;
const int Trace::TRACEID_EXCEED_MAX_SIZE_LOG_INTERVAL;

void TraceGuard::Reset()
{
    switch (type_) {
        case TraceGuardType::CLEAR_TRACE_ID:
            Trace::Instance().Invalidate();
            break;
        case TraceGuardType::CLEAR_SUB_TRACE_ID:
            Trace::Instance().InvalidateSubTraceID();
            break;
        case TraceGuardType::RESTORE_REQUEST_LOG_CONTEXT:
            Trace::Instance().SetRequestLogTrace(requestLogTrace_);
            Trace::Instance().SetRequestSampleDecision(requestSampleDecisionValid_, requestSampleDecisionAdmitted_);
            break;
        case TraceGuardType::INVALID:
            break;
        default:
            LOG(WARNING) << "Unsupport type: " << static_cast<int>(type_);
    }
    type_ = TraceGuardType::INVALID;
}

TraceGuard &TraceGuard::operator=(TraceGuard &&other) noexcept
{
    if (this != &other) {
        Reset();
        type_ = other.type_;
        requestLogTrace_ = other.requestLogTrace_;
        requestSampleDecisionValid_ = other.requestSampleDecisionValid_;
        requestSampleDecisionAdmitted_ = other.requestSampleDecisionAdmitted_;
        other.type_ = TraceGuardType::INVALID;
    }
    return *this;
}

TraceGuard::~TraceGuard()
{
    Reset();
}

std::string Trace::GenerateComponentTraceIdImpl(const char *component, size_t componentSize)
{
    char uuid[UUID_STRING_BUFFER_SIZE];
    auto rc = GetStringUuid(uuid, sizeof(uuid));
    if (rc.IsError()) {
        LOG(ERROR) << "GetStringUuid failed: " << rc.ToString();
        return "";
    }
    std::string traceId;
    traceId.reserve(componentSize + 1 + SHORT_UUID_SIZE);
    traceId.append(component, componentSize);
    traceId.push_back(';');
    traceId.append(uuid + UUID_STRING_SIZE - SHORT_UUID_SIZE, SHORT_UUID_SIZE);
    return traceId;
}

TraceGuard Trace::SetTraceUUID()
{
    if (traceID_[0] != '\0') {
        return TraceGuard(TraceGuardType::INVALID);
    }
    SetRequestLogTrace(false);
    SetRequestSampleDecision(false, false);
    char uuid[UUID_STRING_BUFFER_SIZE];
    Status rc = GetStringUuid(uuid, sizeof(uuid));
    if (rc.IsError()) {
        LOG(ERROR) << "get string uuid failed: " << rc.ToString();
        return TraceGuard(TraceGuardType::INVALID);
    }
    auto prefixLen = std::min<size_t>(strlen(prefix_), TRACEID_PREFIX_SIZE);
    int ret = EOK;
    auto dest = traceID_;
    auto src = uuid;
    if (prefixLen > 0) {
        ret = memcpy_s(traceID_, TRACEID_MAX_SIZE, prefix_, prefixLen);
        if (ret != EOK) {
            LOG(ERROR) << "copy prefix to trace id failed: " << ret;
        }
        traceID_[prefixLen] = ';';
        dest += prefixLen + 1;
        src += UUID_STRING_SIZE - SHORT_UUID_SIZE;
    }
    size_t destMax = prefixLen > 0 ? TRACEID_MAX_SIZE - prefixLen : TRACEID_MAX_SIZE + 1;
    ret = strcpy_s(dest, destMax, src);
    if (ret != EOK) {
        LOG(ERROR) << "copy uuid to trace id failed: " << ret;
    }
    cachedHash_ = FNV1aHash(traceID_);
    return TraceGuard(TraceGuardType::CLEAR_TRACE_ID);
}

TraceGuard Trace::SetRequestTraceUUID()
{
    if (traceID_[0] != '\0') {
        bool oldRequestLogTrace = requestLogTrace_;
        TraceGuard traceGuard(TraceGuardType::RESTORE_REQUEST_LOG_CONTEXT, requestLogTrace_,
                              requestSampleDecisionValid_, requestSampleDecisionAdmitted_);
        SetRequestLogTrace(true);
        if (!oldRequestLogTrace) {
            SetRequestSampleDecision(false, false);
        }
        return traceGuard;
    }
    TraceGuard traceGuard = SetTraceUUID();
    SetRequestLogTrace(true);
    return traceGuard;
}

void Trace::SetPrefix(const std::string &prefix)
{
    auto copySize = std::min<size_t>(TRACEID_PREFIX_SIZE, prefix.length());
    int ret = strncpy_s(prefix_, TRACEID_PREFIX_SIZE + 1, prefix.c_str(), copySize);
    if (ret != EOK) {
        LOG(ERROR) << "strncpy_s failed: " << ret;
    }
}

void Trace::CopyPrefixFrom(const Trace &source)
{
    if (this == &source) {
        return;
    }
    int ret = strcpy_s(prefix_, sizeof(prefix_), source.prefix_);
    if (ret != EOK) {
        LOG(ERROR) << "Copy trace prefix failed: " << ret;
    }
}

TraceGuard Trace::SetTraceNewID(const std::string &traceID, bool keep)
{
    SetRequestLogTrace(false);
    SetRequestSampleDecision(false, false);
    auto copySize = traceID.size();
    if (traceID.size() > TRACEID_MAX_SIZE) {
        LOG_EVERY_T(WARNING, TRACEID_EXCEED_MAX_SIZE_LOG_INTERVAL) << FormatString(
            "The traceID %s length %zu exceeds the maximum length %d.",
            traceID, traceID.size(), TRACEID_MAX_SIZE);
        copySize = TRACEID_MAX_SIZE;
    }
    int ret = strncpy_s(traceID_, TRACEID_MAX_SIZE + 1, traceID.c_str(), copySize);
    if (ret != EOK) {
        LOG(ERROR) << "Error number of strcpy_s: " << ret;
    }
    cachedHash_ = FNV1aHash(traceID_);
    return TraceGuard(keep ? TraceGuardType::INVALID : TraceGuardType::CLEAR_TRACE_ID);
}

TraceGuard Trace::SetTraceContext(const TraceContext &context, bool keep)
{
    bool oldRequestLogTrace = requestLogTrace_;
    bool oldRequestSampleDecisionValid = requestSampleDecisionValid_;
    bool oldRequestSampleDecisionAdmitted = requestSampleDecisionAdmitted_;
    TraceGuard traceGuard = SetTraceNewID(context.traceID, keep);
    SetRequestLogTrace(context.requestLogTrace);
    SetRequestSampleDecision(context.requestSampleDecisionValid, context.requestSampleDecisionAdmitted);
    latencyTickCount_ = context.latencyTickCount;
    latencyTickDroppedCount_ = context.latencyTickDroppedCount;
    for (uint16_t i = 0; i < latencyTickCount_; ++i) {
        latencyTicks_[i] = context.latencyTicks[i];
    }
    downstreamPhases_ = context.downstreamPhases;
    if (keep) {
        return TraceGuard(TraceGuardType::RESTORE_REQUEST_LOG_CONTEXT, oldRequestLogTrace,
                          oldRequestSampleDecisionValid, oldRequestSampleDecisionAdmitted);
    }
    return traceGuard;
}

TraceContext Trace::GetContext() const
{
    TraceContext context;
    context.traceID = traceID_;
    context.requestLogTrace = requestLogTrace_;
    context.requestSampleDecisionValid = requestSampleDecisionValid_;
    context.requestSampleDecisionAdmitted = requestSampleDecisionAdmitted_;
    for (uint16_t i = 0; i < latencyTickCount_; ++i) {
        context.latencyTicks[i] = latencyTicks_[i];
    }
    context.latencyTickCount = latencyTickCount_;
    context.latencyTickDroppedCount = latencyTickDroppedCount_;
    context.downstreamPhases = downstreamPhases_;
    return context;
}

std::string Trace::GetTraceID()
{
    return traceID_;
}

void Trace::Invalidate()
{
    traceID_[0] = '\0';
    cachedHash_ = 0;
    SetRequestLogTrace(false);
    SetRequestSampleDecision(false, false);
    ClearLatencyTicks();
    ClearLatencySummary();
}

void Trace::AddLatencyTick(LatencyTickKey key)
{
    if (latencyTickCount_ < LATENCY_TICK_MAX_NUM) {
        latencyTicks_[latencyTickCount_].key = key;
        latencyTicks_[latencyTickCount_].tick =
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now().time_since_epoch()).count();
        latencyTickCount_++;
    } else {
        latencyTickDroppedCount_++;
    }
}

void Trace::ClearLatencyTicks()
{
    latencyTickCount_ = 0;
    latencyTickDroppedCount_ = 0;
    ClearDownstreamPhases();
}

uint16_t Trace::GetLatencyTickCount() const
{
    return latencyTickCount_;
}

const LatencyTick *Trace::GetLatencyTicks() const
{
    return latencyTicks_;
}

uint16_t Trace::GetLatencyTickDroppedCount() const
{
    return latencyTickDroppedCount_;
}

void Trace::SetLatencySummary(std::string summary)
{
    latencySummarySize_ = std::min(summary.size(), LATENCY_SUMMARY_MAX_SIZE);
    std::copy_n(summary.data(), latencySummarySize_, latencySummary_.data());
    latencySummary_[latencySummarySize_] = '\0';
}

std::string Trace::GetLatencySummary() const
{
    return std::string(latencySummary_.data(), latencySummarySize_);
}

void Trace::ClearLatencySummary()
{
    latencySummary_[0] = '\0';
    latencySummarySize_ = 0;
}

std::string Trace::ConsumeLatencySummary()
{
    std::string summary(latencySummary_.data(), latencySummarySize_);
    ClearLatencySummary();
    return summary;
}

TraceGuard Trace::SetSubTraceID(const std::string &subTraceID)
{
    subPosition_ = strlen(traceID_);
    auto copySize = subTraceID.size();
    if (subTraceID.size() > static_cast<size_t>(TRACEID_MAX_SIZE) - subPosition_) {
        LOG(WARNING) << FormatString("The traceID length %zu exceeds the maximum length %d.",
            subTraceID.size() + subPosition_,
            TRACEID_MAX_SIZE);
        copySize = TRACEID_MAX_SIZE - subPosition_;
    }
    int ret = strncpy_s(traceID_ + subPosition_, TRACEID_MAX_SIZE - subPosition_ + 1, subTraceID.c_str(), copySize);
    if (ret != EOK) {
        LOG(ERROR) << "Error number of strcpy_s: " << ret;
    }
    cachedHash_ = FNV1aHash(traceID_);
    return TraceGuard(TraceGuardType::CLEAR_SUB_TRACE_ID);
}

void Trace::InvalidateSubTraceID()
{
    if (subPosition_ >= 0) {
        traceID_[subPosition_ > TRACEID_MAX_SIZE ? TRACEID_MAX_SIZE : subPosition_] = '\0';
    }
    subPosition_ = -1;
    cachedHash_ = FNV1aHash(traceID_);
}

void Trace::AddDownstreamPhase(LatencySummaryPhase phase, uint64_t durationUs)
{
    // One request may split into many WRs and retry admission. Keep its wait total in one slot.
    if (phase == LatencySummaryPhase::URMA_WR_TOKEN_WAIT) {
        for (uint16_t i = 0; i < downstreamPhases_.count; ++i) {
            if (downstreamPhases_.entries[i].phase == phase) {
                downstreamPhases_.entries[i].durationUs += durationUs;
                return;
            }
        }
    }
    downstreamPhases_.Add(phase, durationUs);
}

void Trace::AddDownstreamTickDroppedCount(uint16_t count)
{
    downstreamPhases_.tickDroppedCount += count;
}

void Trace::AddDownstreamPhaseDroppedCount(uint16_t count)
{
    downstreamPhases_.phaseDroppedCount += count;
}

const DownstreamPhaseResult &Trace::GetDownstreamPhases() const
{
    return downstreamPhases_;
}

void Trace::ClearDownstreamPhases()
{
    downstreamPhases_.Clear();
}
}  // namespace datasystem
