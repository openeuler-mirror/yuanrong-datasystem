#include "test_harness.h"
#include "pipeline/pipeline.h"
#include "metrics/metrics.h"
#include <filesystem>
#include <random>

TEST(GetAllOpNames_Base) {
    auto &names = GetAllOpNames(false);
    ASSERT_EQ(names.size(), 10u);
}

TEST(GetAllOpNames_Cache) {
    auto &names = GetAllOpNames(true);
    ASSERT_EQ(names.size(), 11u);
}

TEST(GetAllOpNames_StableReference) {
    auto &a = GetAllOpNames(false);
    auto &b = GetAllOpNames(false);
    ASSERT_EQ(&a, &b);
}

TEST(GetOpFunc_KnownOps) {
    auto fn = GetOpFunc("setStringView");
    ASSERT_TRUE(fn != nullptr);
    fn = GetOpFunc("getBuffer");
    ASSERT_TRUE(fn != nullptr);
    fn = GetOpFunc("exist");
    ASSERT_TRUE(fn != nullptr);
    fn = GetOpFunc("mCreate");
    ASSERT_TRUE(fn != nullptr);
    fn = GetOpFunc("mSet");
    ASSERT_TRUE(fn != nullptr);
    fn = GetOpFunc("mGet");
    ASSERT_TRUE(fn != nullptr);
}

TEST(GetOpFunc_Unknown) {
    auto fn = GetOpFunc("unknownOp");
    ASSERT_TRUE(fn == nullptr);
}

TEST(OpNameConstants) {
    ASSERT_EQ(std::string(kOpSetStringView), "setStringView");
    ASSERT_EQ(std::string(kOpGetBuffer), "getBuffer");
    ASSERT_EQ(std::string(kOpExist), "exist");
    ASSERT_EQ(std::string(kOpCreateBuffer), "createBuffer");
    ASSERT_EQ(std::string(kOpMemoryCopy), "memoryCopy");
    ASSERT_EQ(std::string(kOpSetBuffer), "setBuffer");
    ASSERT_EQ(std::string(kOpMCreate), "mCreate");
    ASSERT_EQ(std::string(kOpMSet), "mSet");
    ASSERT_EQ(std::string(kOpMGet), "mGet");
    ASSERT_EQ(std::string(kOpCacheGetOrCreate), "cacheGetOrCreate");
}

TEST(ExecutePipeline_Empty) {
    MetricsCollector m(0, 1000, "/tmp/kvtest_pipeline_test");
    m.Start();
    std::atomic<uint64_t> vf{0};
    PipelineContext ctx;
    std::vector<std::pair<std::string, OpFunc>> ops;
    bool ok = ExecutePipeline(ops, ctx, m, vf, 0);
    ASSERT_TRUE(ok);
    m.Stop();
    std::filesystem::remove_all("/tmp/kvtest_pipeline_test");
}

TEST(SampleMgetBatchSize_Disabled_AlwaysOne) {
    Config::MgetSizeDistribution d;
    d.enabled = false;
    d.singleProb = 1.0;
    std::mt19937 rng(42);
    for (int i = 0; i < 1000; i++) {
        ASSERT_EQ(SampleMgetBatchSize(d, rng), 1);
    }
}

TEST(SampleMgetBatchSize_Distribution_FrequencyMatches) {
    Config::MgetSizeDistribution d;
    d.enabled = true;
    d.singleProb = 0.95;
    d.minBatch = 2;
    d.maxBatch = 5;
    std::mt19937 rng(12345);
    constexpr int N = 100000;
    int singleCount = 0;
    int batchCounts[6] = {0};  // index 2..5 used
    for (int i = 0; i < N; i++) {
        int b = SampleMgetBatchSize(d, rng);
        ASSERT_TRUE(b == 1 || (b >= 2 && b <= 5));
        if (b == 1) singleCount++;
        else batchCounts[b]++;
    }
    // 95% +/- 1% tolerance (Monte Carlo noise)
    double singleRatio = static_cast<double>(singleCount) / N;
    ASSERT_TRUE(singleRatio > 0.94 && singleRatio < 0.96);
    // Batch branch total should be ~5%
    int batchTotal = N - singleCount;
    double batchRatio = static_cast<double>(batchTotal) / N;
    ASSERT_TRUE(batchRatio > 0.04 && batchRatio < 0.06);
    // Each of [2,5] should be roughly 1/4 of the batch total
    int expectedPerBatch = batchTotal / 4;
    for (int b = 2; b <= 5; b++) {
        // Allow 30% relative tolerance for uniform distribution noise
        ASSERT_TRUE(batchCounts[b] > expectedPerBatch * 0.7);
        ASSERT_TRUE(batchCounts[b] < expectedPerBatch * 1.3);
    }
}

TEST(SampleMgetBatchSize_Edge_AllBatch) {
    // singleProb = 0 -> always batch path
    Config::MgetSizeDistribution d;
    d.enabled = true;
    d.singleProb = 0.0;
    d.minBatch = 3;
    d.maxBatch = 3;
    std::mt19937 rng(7);
    for (int i = 0; i < 1000; i++) {
        ASSERT_EQ(SampleMgetBatchSize(d, rng), 3);
    }
}

TEST(CacheKeySize_Modulo) {
    std::vector<uint64_t> sizes = {100, 200, 300};
    ASSERT_EQ(CacheKeySize(0, sizes), 100u);
    ASSERT_EQ(CacheKeySize(1, sizes), 200u);
    ASSERT_EQ(CacheKeySize(2, sizes), 300u);
    ASSERT_EQ(CacheKeySize(3, sizes), 100u);
    ASSERT_EQ(CacheKeySize(7, sizes), 100u);
    ASSERT_EQ(CacheKeySize(8, sizes), 200u);
    // Single entry degenerates to fixed size
    std::vector<uint64_t> single = {42};
    ASSERT_EQ(CacheKeySize(0, single), 42u);
    ASSERT_EQ(CacheKeySize(12345, single), 42u);
    // Empty is defensive-zero
    std::vector<uint64_t> empty;
    ASSERT_EQ(CacheKeySize(5, empty), 0u);
}

TEST(ParseCacheKeyIdx) {
    ASSERT_EQ(ParseCacheKeyIdx("cache_pool_0_42"), 42u);
    ASSERT_EQ(ParseCacheKeyIdx("cache_pool_12_2000000"), 2000000u);
    ASSERT_EQ(ParseCacheKeyIdx("cache_pool_3_0"), 0u);
    ASSERT_EQ(ParseCacheKeyIdx("badkey"), 0u);
    ASSERT_EQ(ParseCacheKeyIdx("cache_pool_1_"), 0u);
    ASSERT_EQ(ParseCacheKeyIdx("cache_pool_1_7x"), 0u);
}

// ---- Append relay ops (docs/append-flow-design.md §3) ----

namespace {
// Reader-side ctx wired the way the NotifyDispatcher does it: keyA key/size
// stay intact for getBuffer verification; the relay fields carry keyB / S and
// the LOCAL instance id (ctx.senderId stays the writer's id).
PipelineContext MakeAppendCtx(const std::shared_ptr<datasystem::KVClient> &client,
                              const std::string &keyA, uint64_t keyASize,
                              const std::string &keyB, uint64_t suffixSize, int instanceId) {
    PipelineContext ctx;
    ctx.client = client;
    ctx.key = keyA;
    ctx.size = keyASize;
    ctx.senderId = 99;  // writer's instance id on the notify path
    ctx.appendKey = keyB;
    ctx.appendSuffixSize = suffixSize;
    ctx.appendInstanceId = instanceId;
    ctx.appendInstanceIdSet = true;
    return ctx;
}

// Aggregator-side ctx for getAppendValue: key=keyB, size=S, plus the barrier
// snapshot (participants / success echoes / expected reader ids).
PipelineContext MakeVerifyCtx(const std::shared_ptr<datasystem::KVClient> &client,
                              const std::string &keyB, uint64_t suffixSize,
                              uint32_t participants, uint32_t success,
                              const std::vector<int> &readerIds) {
    PipelineContext ctx;
    ctx.client = client;
    ctx.key = keyB;
    ctx.size = suffixSize;
    ctx.appendKey = keyB;
    ctx.appendSuffixSize = suffixSize;
    ctx.appendParticipants = participants;
    ctx.appendSuccess = success;
    ctx.appendReaderIds = readerIds;
    ctx.verifyCfg = BuildVerifyConfig("full", 0, 0, true);
    return ctx;
}
}  // namespace

TEST(OpNameConstants_Append) {
    ASSERT_EQ(std::string(kOpAppend), "append");
    ASSERT_EQ(std::string(kOpGetAppendValue), "getAppendValue");
}

TEST(GetOpFunc_AppendOps) {
    ASSERT_TRUE(GetOpFunc(kOpAppend) != nullptr);
    ASSERT_TRUE(GetOpFunc(kOpGetAppendValue) != nullptr);
}

TEST(GetAllOpNames_ExcludesAppendOps) {
    // Legacy metrics rows must stay stable: the relay ops are registered for
    // GetOpFunc lookup only, never pre-created by GetAllOpNames.
    for (bool cacheMode : {false, true}) {
        for (const char *name : GetAllOpNames(cacheMode)) {
            ASSERT_TRUE(std::string(name) != kOpAppend);
            ASSERT_TRUE(std::string(name) != kOpGetAppendValue);
        }
    }
}

TEST(BuildAppendParam_MappingAndTtlFallback) {
    Config cfg;
    cfg.appendParam.writeMode = "NONE_L2_CACHE_EVICT";
    auto p = BuildAppendParam(cfg);
    ASSERT_TRUE(p.writeMode == datasystem::WriteMode::NONE_L2_CACHE_EVICT);
    // Unset append_param.ttl_second inherits set_param.ttl_second.
    cfg.ttlSeconds = 33;
    p = BuildAppendParam(cfg);
    ASSERT_EQ(p.ttlSecond, 33u);
    cfg.appendParam.ttlSecond = 7;
    cfg.appendParam.isUpdateTtl = true;
    cfg.appendParam.initialCapacityBytes = 4096;
    cfg.appendParam.maxTotalSizeBytes = 65536;
    p = BuildAppendParam(cfg);
    ASSERT_EQ(p.ttlSecond, 7u);
    ASSERT_TRUE(p.isUpdateTtl);
    ASSERT_EQ(p.initialCapacityBytes, 4096u);
    ASSERT_EQ(p.maxTotalSizeBytes, 65536ULL);
    cfg.appendParam.writeMode = "NONE_L2_CACHE";
    p = BuildAppendParam(cfg);
    ASSERT_TRUE(p.writeMode == datasystem::WriteMode::NONE_L2_CACHE);
    // Default (unconfigured write_mode) is EVICT, matching the writer-side
    // Set paths.
    Config defaults;
    ASSERT_EQ(defaults.appendParam.writeMode, "NONE_L2_CACHE_EVICT");
    ASSERT_TRUE(BuildAppendParam(defaults).writeMode
                == datasystem::WriteMode::NONE_L2_CACHE_EVICT);
}

TEST(OpAppend_WritesStampedSuffix) {
    auto client = std::make_shared<datasystem::KVClient>();
    auto ctx = MakeAppendCtx(client, "keyA", 12345, "keyB", 4096, 3);
    auto fn = GetOpFunc(kOpAppend);
    double latencyMs = 0;
    ASSERT_TRUE(fn(ctx, latencyMs).IsOk());
    ASSERT_TRUE(latencyMs >= 0);
    datasystem::Optional<datasystem::Buffer> optBuf;
    ASSERT_TRUE(client->Get("keyB", optBuf).IsOk());
    ASSERT_TRUE(static_cast<bool>(optBuf));
    ASSERT_EQ(static_cast<uint64_t>(optBuf->GetSize()), 4096u);
    // Identity is the LOCAL instance id, not the notify sender's.
    ASSERT_EQ(ReadVersion(optBuf->ImmutableData(), 4096), 3u);
    // Body is the stamped instance's pattern (skip the 8-byte head).
    const auto *base = static_cast<const char *>(optBuf->ImmutableData());
    for (uint64_t i = 8; i < 4096; i++) {
        ASSERT_EQ(base[i], static_cast<char>((3 + i) % 256));
    }
    // keyA itself is untouched (Set/Append key spaces are disjoint).
    datasystem::Optional<datasystem::Buffer> optA;
    ASSERT_TRUE(client->Get("keyA", optA).GetCode() == datasystem::K_NOT_FOUND);
}

TEST(OpAppend_ZeroInstanceIdStampsZero) {
    // Regression: instance_id=0 is a legal reader id. The "was it set" flag
    // must stamp 0 (the local id), not fall back to ctx.senderId (99).
    auto client = std::make_shared<datasystem::KVClient>();
    auto ctx = MakeAppendCtx(client, "keyA", 1024, "keyB", 64, 0);
    double latencyMs = 0;
    ASSERT_TRUE(GetOpFunc(kOpAppend)(ctx, latencyMs).IsOk());
    datasystem::Optional<datasystem::Buffer> optBuf;
    ASSERT_TRUE(client->Get("keyB", optBuf).IsOk());
    ASSERT_EQ(ReadVersion(optBuf->ImmutableData(), 64), 0u);
}

TEST(OpAppend_KeyFallbackDerivesApd) {
    auto client = std::make_shared<datasystem::KVClient>();
    auto ctx = MakeAppendCtx(client, "keyA", 1024, "", 64, 5);
    double latencyMs = 0;
    ASSERT_TRUE(GetOpFunc(kOpAppend)(ctx, latencyMs).IsOk());
    datasystem::Optional<datasystem::Buffer> optBuf;
    ASSERT_TRUE(client->Get("keyA_apd", optBuf).IsOk());
    ASSERT_EQ(static_cast<uint64_t>(optBuf->GetSize()), 64u);
}

TEST(OpAppend_SizeFallbackUsesKeyASize) {
    auto client = std::make_shared<datasystem::KVClient>();
    auto ctx = MakeAppendCtx(client, "keyA", 128, "keyB", 0, 5);
    double latencyMs = 0;
    ASSERT_TRUE(GetOpFunc(kOpAppend)(ctx, latencyMs).IsOk());
    datasystem::Optional<datasystem::Buffer> optBuf;
    ASSERT_TRUE(client->Get("keyB", optBuf).IsOk());
    ASSERT_EQ(static_cast<uint64_t>(optBuf->GetSize()), 128u);
}

TEST(OpAppend_ZeroSuffixSizeInvalid) {
    auto client = std::make_shared<datasystem::KVClient>();
    auto ctx = MakeAppendCtx(client, "keyA", 0, "keyB", 0, 5);
    double latencyMs = 0;
    auto rc = GetOpFunc(kOpAppend)(ctx, latencyMs);
    ASSERT_FALSE(rc.IsOk());
    ASSERT_TRUE(rc.GetCode() == datasystem::K_INVALID);
    datasystem::Optional<datasystem::Buffer> optBuf;
    ASSERT_TRUE(client->Get("keyB", optBuf).GetCode() == datasystem::K_NOT_FOUND);
}

TEST(OpAppend_OnSetCreatedKeyFails) {
    auto client = std::make_shared<datasystem::KVClient>();
    datasystem::SetParam sp;
    ASSERT_TRUE(client->Set("keyB", datasystem::StringView(std::string(16, 'x')), sp).IsOk());
    auto ctx = MakeAppendCtx(client, "keyA", 1024, "keyB", 64, 5);
    double latencyMs = 0;
    auto rc = GetOpFunc(kOpAppend)(ctx, latencyMs);
    ASSERT_FALSE(rc.IsOk());
    ASSERT_TRUE(rc.GetCode() == datasystem::K_INVALID);
}

TEST(OpAppend_MaxTotalSizeExceeded) {
    auto client = std::make_shared<datasystem::KVClient>();
    auto ctx = MakeAppendCtx(client, "keyA", 1024, "keyB", 64, 5);
    ctx.appendParam.maxTotalSizeBytes = 100;
    double latencyMs = 0;
    ASSERT_TRUE(GetOpFunc(kOpAppend)(ctx, latencyMs).IsOk());  // 64 <= 100
    auto rc = GetOpFunc(kOpAppend)(ctx, latencyMs);  // 64 + 64 > 100
    ASSERT_FALSE(rc.IsOk());
    ASSERT_TRUE(rc.GetCode() == datasystem::K_OUT_OF_RANGE);
}

TEST(OpAppend_TwoReadersAccumulateSegments) {
    auto client = std::make_shared<datasystem::KVClient>();
    for (int id : {3, 7}) {
        auto ctx = MakeAppendCtx(client, "keyA", 1024, "keyB", 4096, id);
        double latencyMs = 0;
        ASSERT_TRUE(GetOpFunc(kOpAppend)(ctx, latencyMs).IsOk());
    }
    datasystem::Optional<datasystem::Buffer> optBuf;
    ASSERT_TRUE(client->Get("keyB", optBuf).IsOk());
    ASSERT_EQ(static_cast<uint64_t>(optBuf->GetSize()), 8192u);
    const auto *base = static_cast<const char *>(optBuf->ImmutableData());
    ASSERT_EQ(ReadVersion(base, 4096), 3u);
    ASSERT_EQ(ReadVersion(base + 4096, 4096), 7u);
}

TEST(OpGetAppendValue_MultiSegmentOk) {
    auto client = std::make_shared<datasystem::KVClient>();
    for (int id : {3, 7}) {
        auto ctx = MakeAppendCtx(client, "keyA", 1024, "keyB", 4096, id);
        double latencyMs = 0;
        ASSERT_TRUE(GetOpFunc(kOpAppend)(ctx, latencyMs).IsOk());
    }
    auto ctx = MakeVerifyCtx(client, "keyB", 4096, 2, 2, {3, 7});
    std::atomic<uint64_t> vf{0};
    ctx.verifyFailCount = &vf;
    double latencyMs = 0;
    ASSERT_TRUE(GetOpFunc(kOpGetAppendValue)(ctx, latencyMs).IsOk());
    ASSERT_EQ(vf.load(), 0u);
}

TEST(OpGetAppendValue_NotFoundIsPropagated) {
    auto client = std::make_shared<datasystem::KVClient>();
    // Nobody appended successfully (e.g. timeout-only trigger).
    auto ctx = MakeVerifyCtx(client, "keyB", 4096, 2, 0, {3, 7});
    std::atomic<uint64_t> vf{0};
    ctx.verifyFailCount = &vf;
    double latencyMs = 0;
    auto rc = GetOpFunc(kOpGetAppendValue)(ctx, latencyMs);
    ASSERT_FALSE(rc.IsOk());
    ASSERT_TRUE(rc.GetCode() == datasystem::K_NOT_FOUND);
    ASSERT_EQ(vf.load(), 0u);  // a miss is not a verify failure
}

TEST(OpGetAppendValue_DuplicateStampFails) {
    auto client = std::make_shared<datasystem::KVClient>();
    // Two appends from the SAME instance id: one segment per reader per round,
    // the duplicate identity must be flagged.
    for (int i = 0; i < 2; i++) {
        auto ctx = MakeAppendCtx(client, "keyA", 1024, "keyB", 4096, 3);
        double latencyMs = 0;
        ASSERT_TRUE(GetOpFunc(kOpAppend)(ctx, latencyMs).IsOk());
    }
    auto ctx = MakeVerifyCtx(client, "keyB", 4096, 2, 2, {3, 7});
    std::atomic<uint64_t> vf{0};
    ctx.verifyFailCount = &vf;
    double latencyMs = 0;
    auto rc = GetOpFunc(kOpGetAppendValue)(ctx, latencyMs);
    ASSERT_FALSE(rc.IsOk());  // verifyCfg.failOp = true in MakeVerifyCtx
    ASSERT_TRUE(rc.GetCode() == datasystem::K_INVALID);
    ASSERT_EQ(vf.load(), 1u);
}

TEST(OpGetAppendValue_UnknownStampFails) {
    auto client = std::make_shared<datasystem::KVClient>();
    for (int id : {3, 7}) {
        auto ctx = MakeAppendCtx(client, "keyA", 1024, "keyB", 4096, id);
        double latencyMs = 0;
        ASSERT_TRUE(GetOpFunc(kOpAppend)(ctx, latencyMs).IsOk());
    }
    // Expected reader set does not contain the stamping instances.
    auto ctx = MakeVerifyCtx(client, "keyB", 4096, 2, 2, {5, 6});
    std::atomic<uint64_t> vf{0};
    ctx.verifyFailCount = &vf;
    double latencyMs = 0;
    ASSERT_FALSE(GetOpFunc(kOpGetAppendValue)(ctx, latencyMs).IsOk());
    ASSERT_EQ(vf.load(), 2u);  // both segments flagged as not_a_reader
}

TEST(OpGetAppendValue_SegmentCountAboveParticipants) {
    auto client = std::make_shared<datasystem::KVClient>();
    for (int id : {3, 7}) {
        auto ctx = MakeAppendCtx(client, "keyA", 1024, "keyB", 4096, id);
        double latencyMs = 0;
        ASSERT_TRUE(GetOpFunc(kOpAppend)(ctx, latencyMs).IsOk());
    }
    auto ctx = MakeVerifyCtx(client, "keyB", 4096, 1, 1, {3, 7});
    std::atomic<uint64_t> vf{0};
    ctx.verifyFailCount = &vf;
    double latencyMs = 0;
    ASSERT_FALSE(GetOpFunc(kOpGetAppendValue)(ctx, latencyMs).IsOk());
    // Count-above-participants flag only: the per-segment walk still runs and
    // both stamps are known readers, so no additional failures are counted.
    ASSERT_EQ(vf.load(), 1u);
}

TEST(OpGetAppendValue_SegmentCountBelowSuccess) {
    auto client = std::make_shared<datasystem::KVClient>();
    for (int id : {3, 7}) {
        auto ctx = MakeAppendCtx(client, "keyA", 1024, "keyB", 4096, id);
        double latencyMs = 0;
        ASSERT_TRUE(GetOpFunc(kOpAppend)(ctx, latencyMs).IsOk());
    }
    // Barrier snapshot claims 3 success echoes but only 2 segments exist.
    auto ctx = MakeVerifyCtx(client, "keyB", 4096, 3, 3, {3, 7});
    std::atomic<uint64_t> vf{0};
    ctx.verifyFailCount = &vf;
    double latencyMs = 0;
    ASSERT_FALSE(GetOpFunc(kOpGetAppendValue)(ctx, latencyMs).IsOk());
    ASSERT_EQ(vf.load(), 1u);
}

TEST(OpGetAppendValue_NotSegmentAligned) {
    auto client = std::make_shared<datasystem::KVClient>();
    auto ctx = MakeAppendCtx(client, "keyA", 1024, "keyB", 100, 3);
    double latencyMs = 0;
    ASSERT_TRUE(GetOpFunc(kOpAppend)(ctx, latencyMs).IsOk());
    ASSERT_TRUE(GetOpFunc(kOpAppend)(ctx, latencyMs).IsOk());  // total 200
    auto vctx = MakeVerifyCtx(client, "keyB", 64, 2, 2, {3});
    std::atomic<uint64_t> vf{0};
    vctx.verifyFailCount = &vf;
    ASSERT_FALSE(GetOpFunc(kOpGetAppendValue)(vctx, latencyMs).IsOk());
    ASSERT_EQ(vf.load(), 1u);  // 200 % 64 != 0, segments never walked
}

TEST(OpGetAppendValue_FailOpFalseCountsButSucceeds) {
    auto client = std::make_shared<datasystem::KVClient>();
    for (int id : {3, 7}) {
        auto ctx = MakeAppendCtx(client, "keyA", 1024, "keyB", 4096, id);
        double latencyMs = 0;
        ASSERT_TRUE(GetOpFunc(kOpAppend)(ctx, latencyMs).IsOk());
    }
    auto ctx = MakeVerifyCtx(client, "keyB", 4096, 2, 2, {5, 6});
    ctx.verifyCfg.failOp = false;  // getBuffer semantics: count, stay OK
    std::atomic<uint64_t> vf{0};
    ctx.verifyFailCount = &vf;
    double latencyMs = 0;
    ASSERT_TRUE(GetOpFunc(kOpGetAppendValue)(ctx, latencyMs).IsOk());
    ASSERT_EQ(vf.load(), 2u);
}

TEST(OpGetAppendValue_SizeFallbackUsesCtxSize) {
    auto client = std::make_shared<datasystem::KVClient>();
    auto ctx = MakeAppendCtx(client, "keyA", 1024, "keyB", 64, 3);
    double latencyMs = 0;
    ASSERT_TRUE(GetOpFunc(kOpAppend)(ctx, latencyMs).IsOk());
    // appendSuffixSize left 0: S falls back to ctx.size.
    auto vctx = MakeVerifyCtx(client, "keyB", 0, 1, 1, {3});
    vctx.size = 64;
    std::atomic<uint64_t> vf{0};
    vctx.verifyFailCount = &vf;
    ASSERT_TRUE(GetOpFunc(kOpGetAppendValue)(vctx, latencyMs).IsOk());
    ASSERT_EQ(vf.load(), 0u);
}

TEST(ExecutePipeline_AppendOpEndToEnd) {
    auto client = std::make_shared<datasystem::KVClient>();
    MetricsCollector m(0, 1000, "/tmp/kvtest_pipeline_append_test");
    m.Start();
    std::atomic<uint64_t> vf{0};
    auto ctx = MakeAppendCtx(client, "keyA", 12345, "keyB", 4096, 3);
    ctx.appendParam = BuildAppendParam(Config());
    std::vector<std::pair<std::string, OpFunc>> ops = {{kOpAppend, GetOpFunc(kOpAppend)}};
    ASSERT_TRUE(ExecutePipeline(ops, ctx, m, vf, 3));
    ASSERT_EQ(vf.load(), 0u);
    datasystem::Optional<datasystem::Buffer> optBuf;
    ASSERT_TRUE(client->Get("keyB", optBuf).IsOk());
    ASSERT_EQ(static_cast<uint64_t>(optBuf->GetSize()), 4096u);
    m.Stop();
    std::filesystem::remove_all("/tmp/kvtest_pipeline_append_test");
}
