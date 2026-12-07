#include "pipeline.h"
#include "metrics/metrics.h"
#include "data_pattern.h"
#include "common/simple_log.h"
#include <datasystem/context/context.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <iomanip>
#include <optional>
#include <sstream>
#include <unordered_set>
#include <unistd.h>

using namespace datasystem;

namespace {
std::atomic<bool> gKvtestClientInitialized{true};
}

void SetKvtestClientInitialized(bool initialized)
{
    gKvtestClientInitialized.store(initialized, std::memory_order_release);
}

bool IsKvtestClientInitialized()
{
    return gKvtestClientInitialized.load(std::memory_order_acquire);
}

std::string GenerateTraceId(const char *prefix, int instanceId) {
    constexpr int kTraceIdIndexWidth = 8;
    static const auto processId = getpid();
    static std::atomic<uint64_t> index{0};

    const uint64_t current = index.fetch_add(1, std::memory_order_relaxed) + 1;
    std::ostringstream traceId;
    traceId << prefix << '-' << instanceId << '-' << processId << '-'
            << std::setfill('0') << std::setw(kTraceIdIndexWidth) << current;
    return traceId.str();
}

// setStringView: client->Set(key, StringView(data), param)
static Status OpSetStringView(PipelineContext &ctx, double &latencyMs) {
    return Measure([&]() {
        return ctx.client->Set(ctx.key, StringView(ctx.data), ctx.param);
    }, latencyMs);
}

// getBuffer: client->Get(key, Optional<Buffer>&)
// On success, verify data per ctx.verifyCfg (off/size/sample/full).
static Status OpGetBuffer(PipelineContext &ctx, double &latencyMs) {
    Optional<Buffer> optBuf;
    Status rc = Measure([&]() {
        return ctx.client->Get(ctx.key, optBuf);
    }, latencyMs);
    if (!rc.IsOk()) return rc;
    if (!optBuf) return Status(K_RUNTIME_ERROR, "getBuffer: Get returned OK but buffer is empty");
    if (ctx.cudaReadback) {
        ctx.readBuffer = std::move(optBuf);
        return Status::OK();
    }

    VerifyFailReason reason = VerifyFailReason::NONE;
    std::optional<uint64_t> mismatchPos;
    bool vok = VerifyBuffer(optBuf->ImmutableData(),
                            static_cast<uint64_t>(optBuf->GetSize()),
                            ctx.size, ctx.senderId, ctx.verifyCfg,
                            &reason, &mismatchPos);
    if (!vok) {
        if (reason == VerifyFailReason::SIZE) {
            SLOG_WARN("getBuffer size mismatch: key=" << ctx.key
                      << " expected=" << ctx.size
                      << " got=" << optBuf->GetSize()
                      << " traceId=" << ctx.traceId);
        } else if (mismatchPos) {
            SLOG_WARN("getBuffer content mismatch: key=" << ctx.key
                      << " level=" << static_cast<int>(ctx.verifyCfg.level)
                      << " senderId=" << ctx.senderId
                      << " traceId=" << ctx.traceId
                      << " mismatchPos=" << *mismatchPos);
        } else {
            SLOG_WARN("getBuffer content mismatch: key=" << ctx.key
                      << " level=" << static_cast<int>(ctx.verifyCfg.level)
                      << " senderId=" << ctx.senderId
                      << " traceId=" << ctx.traceId
                      << " mismatchPos=unknown");
        }
        if (ctx.verifyFailCount) (*ctx.verifyFailCount)++;
        if (ctx.verifyCfg.failOp) return Status(K_INVALID, "getBuffer: verify failed");
    }
    return Status::OK();
}

// exist: client->Exist({key}, exists)
static Status OpExist(PipelineContext &ctx, double &latencyMs) {
    std::vector<bool> exists;
    Status rc = Measure([&]() {
        return ctx.client->Exist({ctx.key}, exists);
    }, latencyMs);
    if (!rc.IsOk()) return rc;
    // Verify key exists
    if (exists.empty() || !exists[0]) {
        SLOG_WARN("exist: key not found: " << ctx.key);
        if (ctx.verifyFailCount) (*ctx.verifyFailCount)++;
    }
    return Status::OK();
}

// append: client->Append(keyB, StringView(suffix), appendParam)
// Relay op run by readers inside notify_pipeline. The suffix is S bytes of the
// local instance's deterministic pattern with its instance id stamped into the
// first 8 bytes (GenerateSuffixData), so the judge can attribute and
// verify each S-sized segment independently of the echo message's sender field
// (docs/append-flow-design.md §3.3). keyB comes from the notify
// (ctx.appendKey, fallback key + "_apd"); S = ctx.appendSuffixSize (fallback
// ctx.size, which still describes keyA so getBuffer verification is untouched).
static Status OpAppend(PipelineContext &ctx, double &latencyMs) {
    const std::string key = ctx.appendKey.empty() ? ctx.key + "_apd" : ctx.appendKey;
    const uint64_t suffixSize = ctx.appendSuffixSize > 0 ? ctx.appendSuffixSize : ctx.size;
    if (suffixSize == 0) {
        return Status(K_INVALID, "append: suffix size is 0");
    }
    // Stamp with the LOCAL instance id; ctx.senderId on the notify path is the
    // writer's id and must stay untouched for getBuffer verification. A real
    // instance_id=0 is valid, so the "was it set" flag (not a !=0 sentinel)
    // decides between the local id and the sender fallback.
    const int stampId = ctx.appendInstanceIdSet ? ctx.appendInstanceId : ctx.senderId;
    std::string suffix = GenerateSuffixData(suffixSize, stampId);
    return Measure([&]() {
        return ctx.client->Append(key, StringView(suffix), ctx.appendParam);
    }, latencyMs);
}

// getAppendValue: judge-side read + verification of the accumulated keyB.
// Driven exclusively by the barrier state machine (NotifyDispatcher), never
// part of a user pipeline list. Semantics follow getBuffer (warn +
// verifyFailCount + fail_op), but per S-sized segment with the identity read
// from the segment head: the stamp must be a known reader instance, appear at
// most once per round (one segment per reader), and the segment body must
// match the stamped instance's pattern. The segment count must land in the
// barrier snapshot window [appendSuccess, appendParticipants]
// (docs/append-flow-design.md §3.5).
static Status OpGetAppendValue(PipelineContext &ctx, double &latencyMs) {
    Optional<Buffer> optBuf;
    Status rc = Measure([&]() {
        return ctx.client->Get(ctx.key, optBuf);
    }, latencyMs);
    // K_NOT_FOUND is a legitimate outcome (nobody appended successfully this
    // round, e.g. a timeout-only trigger); the status propagates so callers
    // can count it in the result distribution.
    if (!rc.IsOk()) return rc;
    if (!optBuf) return Status(K_RUNTIME_ERROR, "getAppendValue: Get returned OK but buffer is empty");

    const uint64_t S = ctx.appendSuffixSize > 0 ? ctx.appendSuffixSize : ctx.size;
    if (S == 0) return Status(K_INVALID, "getAppendValue: suffix size is 0");
    const uint64_t total = static_cast<uint64_t>(optBuf->GetSize());
    if (ctx.metrics) ctx.metrics->Record("append_segments", 0, 0, total / S);

    bool verifyFailed = false;
    if (total % S != 0) {
        SLOG_WARN("getAppendValue total size not segment-aligned: key=" << ctx.key
                  << " total=" << total << " S=" << S
                  << " traceId=" << ctx.traceId);
        if (ctx.verifyFailCount) (*ctx.verifyFailCount)++;
        verifyFailed = true;
    } else {
        const uint64_t n = total / S;
        if (n > 0 && ctx.appendParticipants > 0 && n > ctx.appendParticipants) {
            SLOG_WARN("getAppendValue segment count above participants: key=" << ctx.key
                      << " segments=" << n << " success=" << ctx.appendSuccess
                      << " participants=" << ctx.appendParticipants
                      << " traceId=" << ctx.traceId);
            if (ctx.verifyFailCount) (*ctx.verifyFailCount)++;
            verifyFailed = true;
        }
        if (n < ctx.appendSuccess) {
            SLOG_WARN("getAppendValue segment count below success echoes: key=" << ctx.key
                      << " segments=" << n << " success=" << ctx.appendSuccess
                      << " traceId=" << ctx.traceId);
            if (ctx.verifyFailCount) (*ctx.verifyFailCount)++;
            verifyFailed = true;
        }
        const char *base = static_cast<const char *>(optBuf->ImmutableData());
        // Per-segment verify config: skip the 8-byte instance stamp head.
        VerifyConfig segCfg = ctx.verifyCfg;
        segCfg.versionPrefixBytes = 8;
        std::unordered_set<int> seenStamps;
        for (uint64_t k = 0; k < n; k++) {
            const char *seg = base + k * S;
            const uint64_t stamp = ReadVersion(seg, S);
            const int stampId = static_cast<int>(stamp);
            // Identity is data-embedded: known reader, at most one segment per
            // reader per round. Unconditional (cheap 8-byte read) at every
            // verify level, unlike the content check below.
            const bool member = ctx.appendReaderIds.empty()
                || std::find(ctx.appendReaderIds.begin(), ctx.appendReaderIds.end(), stampId)
                       != ctx.appendReaderIds.end();
            if (!member || !seenStamps.insert(stampId).second) {
                SLOG_WARN("getAppendValue bad segment identity: key=" << ctx.key
                          << " segment=" << k << " stamp=" << stampId
                          << " reason=" << (member ? "duplicate" : "not_a_reader")
                          << " traceId=" << ctx.traceId);
                if (ctx.verifyFailCount) (*ctx.verifyFailCount)++;
                verifyFailed = true;
                continue;
            }
            VerifyFailReason reason = VerifyFailReason::NONE;
            std::optional<uint64_t> mismatchPos;
            bool vok = VerifyBuffer(seg, S, S, stampId, segCfg, &reason, &mismatchPos);
            if (!vok) {
                if (reason == VerifyFailReason::SIZE) {
                    SLOG_WARN("getAppendValue segment size mismatch: key=" << ctx.key
                              << " segment=" << k << " stamp=" << stampId
                              << " traceId=" << ctx.traceId);
                } else {
                    SLOG_WARN("getAppendValue segment content mismatch: key=" << ctx.key
                              << " segment=" << k << " stamp=" << stampId
                              << " level=" << static_cast<int>(segCfg.level)
                              << " traceId=" << ctx.traceId
                              << " mismatchPos=" << (mismatchPos ? std::to_string(*mismatchPos) : "unknown"));
                }
                if (ctx.verifyFailCount) (*ctx.verifyFailCount)++;
                verifyFailed = true;
            }
        }
    }
    if (verifyFailed && ctx.verifyCfg.failOp) {
        return Status(K_INVALID, "getAppendValue: verify failed");
    }
    return Status::OK();
}

// createBuffer: client->Create(key, size, param, buffer)
static Status OpCreateBuffer(PipelineContext &ctx, double &latencyMs) {
    std::shared_ptr<Buffer> buf;
    Status rc = Measure([&]() {
        return ctx.client->Create(ctx.key, ctx.size, ctx.param, buf);
    }, latencyMs);
    if (rc.IsOk() && buf) {
        ctx.buffer = buf;
    }
    return rc;
}

// memoryCopy: buffer->MemoryCopy(data, size)
static Status OpMemoryCopy(PipelineContext &ctx, double &latencyMs) {
    if (!ctx.buffer) {
        SLOG_WARN("memoryCopy: no buffer (createBuffer not called?)");
        latencyMs = 0;
        return Status(K_INVALID, "memoryCopy: no buffer");
    }
    return Measure([&]() {
        (void)ctx;
        // No-copy benchmark: keep this pipeline stage as a no-op so setBuffer
        // can publish the freshly created Buffer directly.
        // return ctx.buffer->MemoryCopy(ctx.data.data(), ctx.size);
        return Status::OK();
    }, latencyMs);
}

// setBuffer: client->Set(buffer)
static Status OpSetBuffer(PipelineContext &ctx, double &latencyMs) {
    if (!ctx.buffer) {
        SLOG_WARN("setBuffer: no buffer (createBuffer not called?)");
        latencyMs = 0;
        return Status(K_INVALID, "setBuffer: no buffer");
    }
    return Measure([&]() {
        return ctx.client->Set(ctx.buffer);
    }, latencyMs);
}

// mCreate: client->MCreate(keys, sizes, param, buffers)
static Status OpMCreate(PipelineContext &ctx, double &latencyMs) {
    std::vector<uint64_t> sizes(ctx.batchKeys.size(), ctx.size);
    return Measure([&]() {
        return ctx.client->MCreate(ctx.batchKeys, sizes, ctx.param, ctx.batchBuffers);
    }, latencyMs);
}

// mSet: client->MSet(buffers)
static Status OpMSet(PipelineContext &ctx, double &latencyMs) {
    if (ctx.batchBuffers.empty()) {
        SLOG_WARN("mSet: no buffers (mCreate not called?)");
        latencyMs = 0;
        return Status(K_INVALID, "mSet: no buffers");
    }
    if (ctx.batchBuffers.size() != ctx.batchKeys.size()) {
        SLOG_WARN("mSet: buffer/key count mismatch (" << ctx.batchBuffers.size()
                  << " vs " << ctx.batchKeys.size() << ")");
        latencyMs = 0;
        return Status(K_INVALID, "mSet: buffer/key count mismatch");
    }
    return Measure([&]() {
        return ctx.client->MSet(ctx.batchBuffers);
    }, latencyMs);
}

// mGet: client->Get(keys, buffers)
static Status OpMGet(PipelineContext &ctx, double &latencyMs) {
    Status rc = Measure([&]() {
        return ctx.client->Get(ctx.batchKeys, ctx.batchResults);
    }, latencyMs);
    if (!rc.IsOk()) return rc;
    if (ctx.batchResults.size() != ctx.batchKeys.size()) {
        return Status(K_RUNTIME_ERROR, "mGet: result/key count mismatch");
    }
    if (ctx.cudaBatchReadback) return Status::OK();
    bool anyFail = false;
    for (size_t i = 0; i < ctx.batchResults.size(); i++) {
        if (!ctx.batchResults[i]) {
            SLOG_WARN("mGet missing result: key=" << ctx.batchKeys[i]);
            if (ctx.verifyFailCount) (*ctx.verifyFailCount)++;
            if (ctx.verifyCfg.failOp) anyFail = true;
            continue;
        }
        VerifyFailReason reason = VerifyFailReason::NONE;
        bool vok = VerifyBuffer(ctx.batchResults[i]->ImmutableData(),
                                static_cast<uint64_t>(ctx.batchResults[i]->GetSize()),
                                ctx.size, ctx.senderId, ctx.verifyCfg, &reason);
        if (!vok) {
            if (reason == VerifyFailReason::SIZE) {
                SLOG_WARN("mGet size mismatch: key=" << ctx.batchKeys[i]
                          << " expected=" << ctx.size
                          << " got=" << ctx.batchResults[i]->GetSize());
            } else {
                SLOG_WARN("mGet content mismatch: key=" << ctx.batchKeys[i]
                          << " level=" << static_cast<int>(ctx.verifyCfg.level)
                          << " senderId=" << ctx.senderId);
            }
            if (ctx.verifyFailCount) (*ctx.verifyFailCount)++;
            if (ctx.verifyCfg.failOp) anyFail = true;
        }
    }
    return anyFail ? Status(K_INVALID, "mGet: verify failed") : Status::OK();
}

// cacheGetOrCreate: Get first, if miss → CreateBuffer + MemoryCopy + SetBuffer
// Records each sub-step to metrics using real API names (getBuffer/createBuffer/memoryCopy/setBuffer)
static Status OpCacheGetOrCreate(PipelineContext &ctx, double &latencyMs) {
    if (!ctx.metrics) {
        SLOG_WARN("cacheGetOrCreate: no metrics collector");
        return Status(K_INVALID, "cacheGetOrCreate: no metrics collector");
    }
    latencyMs = 0;

    // ---- Batch mGet path (mget_size_distribution enabled) ----
    if (ctx.batchKeys.size() > 1) {
        const auto &keys = ctx.batchKeys;
        std::vector<Optional<Buffer>> results;
        double getLat = 0;
        Status getRc = Measure([&]() {
            return ctx.client->Get(keys, results);
        }, getLat);
        latencyMs += getLat;
        uint64_t totalBytes = 0;
        for (size_t i = 0; i < keys.size(); i++) {
            totalBytes += (i < ctx.batchSizes.size()) ? ctx.batchSizes[i] : ctx.size;
        }
        ctx.metrics->Record(kOpMGet, getLat, getRc.GetCode(), totalBytes);

        bool anyFail = false;
        size_t n = std::min(keys.size(), results.size());
        for (size_t i = 0; i < n; i++) {
            const std::string &key = keys[i];
            uint64_t size = (i < ctx.batchSizes.size()) ? ctx.batchSizes[i] : ctx.size;

            if (results[i]) {
                // Hit: verify + record + optional cache-update re-Set.
                VerifyFailReason reason = VerifyFailReason::NONE;
                bool vok = VerifyBuffer(results[i]->ImmutableData(),
                                        static_cast<uint64_t>(results[i]->GetSize()),
                                        size, /*senderId=*/0, ctx.verifyCfg, &reason);
                if (!vok) {
                    if (reason == VerifyFailReason::SIZE) {
                        SLOG_WARN("cacheGetOrCreate size mismatch on hit: key=" << key
                                  << " expected=" << size << " got=" << results[i]->GetSize());
                    } else {
                        SLOG_WARN("cacheGetOrCreate content mismatch on hit: key=" << key
                                  << " level=" << static_cast<int>(ctx.verifyCfg.level)
                                  << " senderId=" << ctx.senderId);
                    }
                    if (ctx.verifyFailCount) (*ctx.verifyFailCount)++;
                }
                ctx.metrics->RecordCacheHit();
                uint64_t readVersion = ReadVersion(results[i]->ImmutableData(),
                                                   static_cast<uint64_t>(results[i]->GetSize()));
                ctx.batchHitKeys.push_back(key);
                ctx.batchHitVersions.push_back(readVersion);

                if (ctx.cacheUpdateProb > 0.0) {
                    static thread_local std::mt19937 updateRng(std::random_device{}());
                    static thread_local std::uniform_real_distribution<double> updateDist(0.0, 1.0);
                    if (updateDist(updateRng) < ctx.cacheUpdateProb) {
                        uint64_t version = NowNanos();
                        std::string newData = GenerateVersionedData(size, version);
                        double setLat = 0;
                        Status setRc = Measure([&]() {
                            return ctx.client->Set(key, StringView(newData), ctx.param);
                        }, setLat);
                        latencyMs += setLat;
                        ctx.metrics->Record(kOpCacheSetUpdate, setLat, setRc.GetCode(), size);
                        if (setRc.IsOk()) {
                            ctx.batchUpdatedKeys.push_back(key);
                            ctx.batchUpdatedVersions.push_back(version);
                        }
                    }
                }
                if (!vok && ctx.verifyCfg.failOp) anyFail = true;
            } else {
                // Miss: record + conditional backfill (Create + MemoryCopy + Set).
                ctx.metrics->RecordCacheMiss();
                if (ctx.missBackfillProb > 0.0) {
                    bool doBackfill = true;
                    if (ctx.missBackfillProb < 1.0) {
                        static thread_local std::mt19937 backfillRng(std::random_device{}());
                        static thread_local std::uniform_real_distribution<double> backfillDist(0.0, 1.0);
                        doBackfill = backfillDist(backfillRng) < ctx.missBackfillProb;
                    }
                    if (doBackfill) {
                        std::shared_ptr<Buffer> buf;
                        double createLat = 0;
                        Status createRc = Measure([&]() {
                            return ctx.client->Create(key, size, ctx.param, buf);
                        }, createLat);
                        latencyMs += createLat;
                        ctx.metrics->Record(kOpCreateBuffer, createLat, createRc.GetCode(), size);
                        if (createRc.IsOk() && buf) {
                            std::string fill = GenerateVersionedData(size, NowNanos());
                            double copyLat = 0;
                            Status copyRc = Measure([&]() {
                                return buf->MemoryCopy(fill.data(), size);
                            }, copyLat);
                            latencyMs += copyLat;
                            ctx.metrics->Record(kOpMemoryCopy, copyLat, copyRc.GetCode(), 0);
                            if (copyRc.IsOk()) {
                                double setLat = 0;
                                Status setRc = Measure([&]() {
                                    return ctx.client->Set(buf);
                                }, setLat);
                                latencyMs += setLat;
                                ctx.metrics->Record(kOpSetBuffer, setLat, setRc.GetCode(), size);
                                if (!setRc.IsOk()) anyFail = true;
                            }
                        }
                    }
                }
            }
        }
        return anyFail ? Status(K_INVALID, "cacheGetOrCreate: batch verify failed")
                       : Status::OK();
    }

    // Step 1: Get
    Optional<Buffer> optBuf;
    double getLat = 0;
    Status getRc = Measure([&]() {
        return ctx.client->Get(ctx.key, optBuf);
    }, getLat);
    latencyMs += getLat;
    ctx.metrics->Record(kOpGetBuffer, getLat, getRc.GetCode(), ctx.size);

    if (getRc.IsOk() && optBuf) {
        // Verify the cached payload. Previously the hit path did no check at
        // all. A corrupted hit still counts as a cache hit (the key was
        // present) but, with failOp=true, fails the op for success-rate stats.
        VerifyFailReason reason = VerifyFailReason::NONE;
        bool vok = VerifyBuffer(optBuf->ImmutableData(),
                                static_cast<uint64_t>(optBuf->GetSize()),
                                ctx.size, /*senderId=*/0, ctx.verifyCfg, &reason);
        if (!vok) {
            if (reason == VerifyFailReason::SIZE) {
                SLOG_WARN("cacheGetOrCreate size mismatch on hit: key=" << ctx.key
                          << " expected=" << ctx.size
                          << " got=" << optBuf->GetSize());
            } else {
                SLOG_WARN("cacheGetOrCreate content mismatch on hit: key=" << ctx.key
                          << " level=" << static_cast<int>(ctx.verifyCfg.level)
                          << " senderId=" << ctx.senderId);
            }
            if (ctx.verifyFailCount) (*ctx.verifyFailCount)++;
        }
        ctx.metrics->RecordCacheHit();
        ctx.hit = true;
        ctx.readVersionValue = ReadVersion(optBuf->ImmutableData(),
                                           static_cast<uint64_t>(optBuf->GetSize()));
        ctx.batchHitKeys.push_back(ctx.key);
        ctx.batchHitVersions.push_back(ctx.readVersionValue);

        // Cache-update-on-hit: with probability cacheUpdateProb, re-Set a
        // timestamped value (overwrite/write-through path). Disabled by default.
        if (ctx.cacheUpdateProb > 0.0) {
            static thread_local std::mt19937 updateRng(std::random_device{}());
            static thread_local std::uniform_real_distribution<double> updateDist(0.0, 1.0);
            if (updateDist(updateRng) < ctx.cacheUpdateProb) {
                uint64_t version = NowNanos();
                std::string newData = GenerateVersionedData(ctx.size, version);
                double setLat = 0;
                Status setRc = Measure([&]() {
                    return ctx.client->Set(ctx.key, StringView(newData), ctx.param);
                }, setLat);
                latencyMs += setLat;
                ctx.metrics->Record(kOpCacheSetUpdate, setLat, setRc.GetCode(), ctx.size);
                // Only flag/broadcast a successful write — a failed Set leaves
                // the old value in place, and broadcasting its stamp would make
                // readers flag stale on every subsequent read.
                if (setRc.IsOk()) {
                    ctx.updated = true;
                    ctx.updateVersionValue = version;
                    ctx.batchUpdatedKeys.push_back(ctx.key);
                    ctx.batchUpdatedVersions.push_back(version);
                }
            }
        }

        if (!vok && ctx.verifyCfg.failOp) return Status(K_INVALID, "cacheGetOrCreate: verify failed on hit");
        return Status::OK();
    }

    if (getRc.GetCode() != StatusCode::K_NOT_FOUND) {
        // Get error (timeout / connection / etc.): not a cache miss, so do not
        // backfill. Count it separately and warn throttled (once per 1000).
        ctx.metrics->RecordCacheGetError();
        static thread_local uint64_t getErrThrottle = 0;
        if (++getErrThrottle % 1000 == 1) {
            SLOG_WARN("cacheGetOrCreate Get error: key=" << ctx.key
                      << " code=" << getRc.GetCode() << " msg=" << getRc.GetMsg());
        }
        return getRc;
    }

    ctx.metrics->RecordCacheMiss();

    // Conditional backfill: the miss-backfill probability decides whether a
    // missed key is written back (making it present) or left absent. Leaving
    // it absent keeps it "not in the system" — no explicit delete needed.
    if (ctx.missBackfillProb <= 0.0) {
        return Status::OK();
    }
    if (ctx.missBackfillProb < 1.0) {
        static thread_local std::mt19937 backfillRng(std::random_device{}());
        static thread_local std::uniform_real_distribution<double> backfillDist(0.0, 1.0);
        if (backfillDist(backfillRng) >= ctx.missBackfillProb) {
            return Status::OK();
        }
    }

    // Step 2: CreateBuffer
    std::shared_ptr<Buffer> buf;
    double createLat = 0;
    Status createRc = Measure([&]() {
        return ctx.client->Create(ctx.key, ctx.size, ctx.param, buf);
    }, createLat);
    latencyMs += createLat;
    ctx.metrics->Record(kOpCreateBuffer, createLat, createRc.GetCode(), ctx.size);
    if (!createRc.IsOk() || !buf) return createRc.IsOk() ? Status(K_RUNTIME_ERROR, "cacheGetOrCreate: Create returned OK but no buffer") : createRc;

    // Step 3: MemoryCopy (fill the buffer with a timestamped value so the
    // backfilled key carries a comparable version stamp).
    double copyLat = 0;
    Status copyRc = Measure([&]() {
        std::string fill = GenerateVersionedData(ctx.size, NowNanos());
        return buf->MemoryCopy(fill.data(), ctx.size);
    }, copyLat);
    latencyMs += copyLat;
    ctx.metrics->Record(kOpMemoryCopy, copyLat, copyRc.GetCode(), 0);
    if (!copyRc.IsOk()) return copyRc;

    // Step 4: SetBuffer
    double setLat = 0;
    Status setRc = Measure([&]() {
        return ctx.client->Set(buf);
    }, setLat);
    latencyMs += setLat;
    ctx.metrics->Record(kOpSetBuffer, setLat, setRc.GetCode(), ctx.size);
    return setRc;
}

static Status CollectCudaHosts(PipelineContext &ctx, bool h2d, bool batch, std::vector<void *> &hosts) {
    const size_t count = batch ? ctx.batchKeys.size() : 1;
    if (count == 0 || (batch && (h2d ? ctx.batchResults.size() : ctx.batchBuffers.size()) != count)) {
        return Status(K_INVALID, "CUDA transfer buffer/key count mismatch");
    }
    hosts.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        Buffer *buffer = nullptr;
        if (h2d) {
            auto &result = batch ? ctx.batchResults[i] : ctx.readBuffer;
            if (result) buffer = &*result;
        } else {
            buffer = batch ? ctx.batchBuffers[i].get() : ctx.buffer.get();
        }
        if (!buffer || buffer->GetSize() <= 0 || static_cast<uint64_t>(buffer->GetSize()) != ctx.size) {
            return Status(K_INVALID, "CUDA transfer requires a present Buffer of the expected size");
        }
        void *host = h2d ? const_cast<void *>(buffer->ImmutableData()) : buffer->MutableData();
        if (!host) return Status(K_INVALID, "CUDA transfer received null Host address");
        hosts.push_back(host);
    }
    return Status::OK();
}

static Status OpCudaCopy(PipelineContext &ctx, double &latencyMs, bool h2d, bool batch) {
    if (!kvtest::CudaTransfersEnabled() || !ctx.cudaLane) return Status(K_INVALID, "CUDA transfer not initialized");
    std::vector<void *> hosts;
    Status rc = CollectCudaHosts(ctx, h2d, batch, hosts);
    if (!rc.IsOk()) return rc;
    if (!h2d && ctx.cudaLane->sourceSenderId != ctx.senderId) {
        double prepareMs = 0;
        rc = Measure([&ctx]() { return kvtest::PrepareCudaSource(*ctx.cudaLane, ctx.senderId); }, prepareMs);
        if (ctx.metrics) ctx.metrics->Record("cuda_prepare", prepareMs, rc.GetCode());
        if (!rc.IsOk()) return rc;
    }
    const std::string name = h2d ? (batch ? "mH2d" : "h2d") : (batch ? "mD2h" : "d2h");
    kvtest::CudaTiming timing;
    rc = kvtest::CopyCudaBuffers(*ctx.client, *ctx.cudaLane, hosts, ctx.size, h2d, timing);
    latencyMs = timing.totalMs;
    if (ctx.metrics) {
        ctx.metrics->Record(name + "_enqueue", timing.enqueueMs, rc.GetCode());
        ctx.metrics->Record(name + "_event", timing.eventMs, rc.GetCode());
        ctx.metrics->Record(name + "_wait", timing.waitMs, rc.GetCode());
    }
    if (!rc.IsOk() || !h2d || ctx.verifyCfg.level == VerifyLevel::OFF || ctx.verifyCfg.level == VerifyLevel::SIZE) return rc;
    bool matches = true;
    double verifyMs = 0;
    rc = Measure([&ctx, &hosts, &matches]() {
        return kvtest::VerifyCudaBuffers(*ctx.cudaLane, hosts.size(), ctx.size, ctx.senderId, ctx.verifyCfg, matches);
    }, verifyMs);
    if (!matches) {
        if (ctx.verifyFailCount) ++(*ctx.verifyFailCount);
        SLOG_WARN("CUDA content verification failed: key=" << ctx.key << " senderId=" << ctx.senderId);
    }
    if (ctx.metrics) ctx.metrics->Record("cuda_verify", verifyMs, !matches ? K_INVALID : rc.GetCode());
    if (rc.IsOk() && !matches && ctx.verifyCfg.failOp) return Status(K_INVALID, "CUDA content verification failed");
    return rc;
}

// ---- Registry ----

static const std::vector<std::pair<std::string, OpFunc>> kOpRegistry = {
    {kOpSetStringView, OpSetStringView},
    {kOpGetBuffer, OpGetBuffer},
    {kOpExist, OpExist},
    {kOpCreateBuffer, OpCreateBuffer},
    {kOpMemoryCopy, OpMemoryCopy},
    {kOpSetBuffer, OpSetBuffer},
    {kOpMCreate, OpMCreate},
    {kOpMSet, OpMSet},
    {kOpMGet, OpMGet},
    {kOpCacheGetOrCreate, OpCacheGetOrCreate},
    // Append relay ops. Registered for GetOpFunc lookup (notify_pipeline lists
    // "append" directly; the dispatcher resolves "getAppendValue") but
    // intentionally NOT in GetAllOpNames: legacy configs must not see
    // zero-rate metrics rows for ops they never run.
    {kOpAppend, OpAppend},
    {kOpGetAppendValue, OpGetAppendValue},
    {"d2h", [](PipelineContext &ctx, double &ms) { return OpCudaCopy(ctx, ms, false, false); }},
    {"h2d", [](PipelineContext &ctx, double &ms) { return OpCudaCopy(ctx, ms, true, false); }},
    {"mD2h", [](PipelineContext &ctx, double &ms) { return OpCudaCopy(ctx, ms, false, true); }},
    {"mH2d", [](PipelineContext &ctx, double &ms) { return OpCudaCopy(ctx, ms, true, true); }},
};

const std::vector<const char *> &GetAllOpNames(bool cacheMode) {
    static const std::vector<const char *> baseNames = {
        kOpSetStringView, kOpGetBuffer, kOpExist,
        kOpCreateBuffer, kOpMemoryCopy, kOpSetBuffer,
        kOpMCreate, kOpMSet, kOpMGet,
        kOpCacheGetOrCreate,
    };
    static const std::vector<const char *> cacheNames = {
        kOpCacheGetOrFillHit, kOpCacheExist,
        kOpCacheSetFill, kOpCacheGetOrFillMiss,
        kOpCacheSetUpdate,
    };
    // Cache mode only exercises a subset of the pipeline ops; drop the
    // pipeline-only ones (setStringView/exist/mCreate/mSet) so the periodic
    // rate log stays readable for the cache scenario.
    static const std::vector<const char *> cacheAllNames = [] {
        auto v = std::vector<const char *>{
            kOpGetBuffer, kOpCreateBuffer, kOpMemoryCopy, kOpSetBuffer,
            kOpMGet, kOpCacheGetOrCreate,
        };
        v.insert(v.end(), cacheNames.begin(), cacheNames.end());
        return v;
    }();
    return cacheMode ? cacheAllNames : baseNames;
}

OpFunc GetOpFunc(const std::string &name) {
    for (auto &[n, fn] : kOpRegistry) {
        if (n == name) return fn;
    }
    return nullptr;
}

Status WarmupCudaPipeline(const Config &cfg, const std::shared_ptr<KVClient> &client) {
    if (!kvtest::CudaTransfersEnabled()) return Status::OK();
    if (!client || cfg.dataSizes.empty()) return Status(K_INVALID, "CUDA warmup requires client and data size");
    kvtest::CudaLaneGuard lane(true);
    if (!lane.Get()) return Status(K_RUNTIME_ERROR, "CUDA warmup lane unavailable");
    const auto epoch = std::chrono::system_clock::now().time_since_epoch().count();
    const auto key = GenerateTraceId("kvtest_cuda_warmup", cfg.instanceId) + "-" + std::to_string(epoch);
    Status result;
    {
        PipelineContext ctx;
        ctx.client = client;
        ctx.key = key;
        ctx.size = cfg.dataSizes.front();
        ctx.senderId = cfg.instanceId;
        ctx.param.writeMode = WriteMode::NONE_L2_CACHE_EVICT;
        ctx.param.ttlSecond = 60;
        ctx.cudaLane = lane.Get();
        ctx.cudaReadback = true;
        ctx.verifyCfg = BuildVerifyConfig(cfg.verifyLevel, cfg.verifySampleBytes, cfg.verifySampleStepBytes, true);
        for (const char *op : {"createBuffer", "d2h", "setBuffer", "getBuffer", "h2d"}) {
            double latencyMs = 0;
            result = GetOpFunc(op)(ctx, latencyMs);
            SLOG_INFO("CUDA warmup: key=" << key << " op=" << op << " latency_ms=" << latencyMs
                      << " status=" << result.ToString());
            if (!result.IsOk()) break;
        }
    }
    const Status cleanup = client->Del(key);
    if (!cleanup.IsOk()) SLOG_ERROR("CUDA warmup cleanup failed: key=" << key << " status=" << cleanup.ToString());
    if (!result.IsOk()) return result;
    return cleanup;
}

bool ExecutePipeline(
    const std::vector<std::pair<std::string, OpFunc>> &ops,
    PipelineContext &ctx,
    MetricsCollector &metrics,
    std::atomic<uint64_t> &verifyFailCount,
    int instanceId) {
    bool needsCuda = false;
    ctx.cudaReadback = false;
    ctx.cudaBatchReadback = false;
    for (const auto &op : ops) {
        if (op.first == "h2d") ctx.cudaReadback = true;
        if (op.first == "mH2d") ctx.cudaBatchReadback = true;
        if (op.first == "d2h" || op.first == "mD2h" || ctx.cudaReadback || ctx.cudaBatchReadback) needsCuda = true;
    }
    kvtest::CudaLaneGuard lane(needsCuda);
    ctx.cudaLane = lane.Get();
    ctx.metrics = &metrics;
    ctx.verifyFailCount = &verifyFailCount;
    if (needsCuda && !ctx.cudaLane) {
        SLOG_ERROR("CUDA lane unavailable: check transfer_enabled and concurrent executor count");
        return false;
    }
    bool allOk = true;
    for (auto &[name, fn] : ops) {
        const bool isGetOperation = name == kOpGetBuffer || name == kOpMGet || name == kOpCacheGetOrCreate
            || name == kOpGetAppendValue;
        if (isGetOperation && !IsKvtestClientInitialized()) {
            continue;
        }
        ctx.traceId = GenerateTraceId(name.c_str(), instanceId);
        Status traceRc = Context::SetTraceId(ctx.traceId);
        if (!traceRc.IsOk()) {
            SLOG_WARN("Pipeline set trace id failed: traceId=" << ctx.traceId << " error=" << traceRc.GetMsg());
        }

        double latencyMs = 0;
        Status rc = fn(ctx, latencyMs);
        const bool batch = name == "mCreate" || name == "mSet" || name == "mGet" || name == "mD2h" || name == "mH2d";
        // The append op's payload is the S-byte suffix; ctx.size still carries
        // the notified keyA size (used by getBuffer verification), so bill the
        // actual suffix bytes instead.
        const uint64_t opBytes = (name == kOpAppend && ctx.appendSuffixSize > 0)
                                     ? ctx.appendSuffixSize
                                     : ctx.size;
        metrics.Record(name, latencyMs, rc.GetCode(), opBytes * (batch ? ctx.batchKeys.size() : 1));
        if (!rc.IsOk()) {
            SLOG_WARN("Pipeline op failed: " << name
                      << " key=" << ctx.key
                      << " traceId=" << ctx.traceId
                      << " rc=" << rc.GetCode()
                      << " msg=" << rc.GetMsg()
                      << " latency=" << latencyMs << "ms");
            allOk = false;
            break;
        }
    }
    ctx.cudaLane = nullptr;
    return allOk;
}
