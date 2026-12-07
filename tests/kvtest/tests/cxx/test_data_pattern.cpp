#include "test_harness.h"
#include "pipeline/data_pattern.h"

TEST(PatternGenerate_Size) {
    auto data = GeneratePatternData(1024, 0);
    ASSERT_EQ(data.size(), 1024u);
}

TEST(PatternGenerate_Content) {
    auto data = GeneratePatternData(256, 0);
    for (uint64_t i = 0; i < data.size(); i++) {
        ASSERT_EQ(data[i], static_cast<char>(i % 256));
    }
}

TEST(PatternGenerate_SenderId) {
    auto data = GeneratePatternData(10, 5);
    for (uint64_t i = 0; i < data.size(); i++) {
        ASSERT_EQ(data[i], static_cast<char>((5 + i) % 256));
    }
}

TEST(PatternVerify_Match) {
    auto data = GeneratePatternData(1024, 42);
    uint64_t missMatchPos = 0;
    ASSERT_TRUE(VerifyPatternData(data.data(), data.size(), 42, missMatchPos));
}

TEST(PatternVerify_Mismatch) {
    auto data = GeneratePatternData(1024, 0);
    uint64_t missMatchPos = 0;
    ASSERT_FALSE(VerifyPatternData(data.data(), data.size(), 1, missMatchPos));
}

TEST(PatternGenerate_ZeroSize) {
    auto data = GeneratePatternData(0, 0);
    ASSERT_EQ(data.size(), 0u);
}

TEST(PatternGenerate_LargeSize) {
    auto data = GeneratePatternData(1024 * 1024, 0);
    ASSERT_EQ(data.size(), 1024u * 1024);
    uint64_t missMatchPos = 0;
    ASSERT_TRUE(VerifyPatternData(data.data(), data.size(), 0, missMatchPos));
}

// ---- VerifyBuffer / BuildVerifyConfig tests ----

TEST(PatternByteAt_MatchesPattern) {
    for (int s : {0, 1, 42, 255}) {
        for (uint64_t i = 0; i < 512; i++) {
            ASSERT_EQ(PatternByteAt(i, s), static_cast<char>((s + i) % 256));
        }
    }
}

TEST(VerifyBuffer_Off_AlwaysTrue) {
    VerifyConfig vc; vc.level = VerifyLevel::OFF;
    char buf[16] = {0};
    std::optional<uint64_t> mismatchPos = 7;
    ASSERT_TRUE(VerifyBuffer(buf, 16, 16, 0, vc, nullptr, &mismatchPos));
    ASSERT_FALSE(mismatchPos.has_value());
    // even size mismatch passes when OFF
    mismatchPos = 7;
    ASSERT_TRUE(VerifyBuffer(buf, 8, 16, 0, vc, nullptr, &mismatchPos));
    ASSERT_FALSE(mismatchPos.has_value());
}

TEST(VerifyBuffer_Size_Match) {
    VerifyConfig vc; vc.level = VerifyLevel::SIZE;
    auto data = GeneratePatternData(64, 7);
    VerifyFailReason r = VerifyFailReason::CONTENT;
    std::optional<uint64_t> mismatchPos = 7;
    ASSERT_TRUE(VerifyBuffer(data.data(), 64, 64, 7, vc, &r, &mismatchPos));
    ASSERT_TRUE(r == VerifyFailReason::NONE);
    ASSERT_FALSE(mismatchPos.has_value());
}

TEST(VerifyBuffer_Size_Mismatch) {
    VerifyConfig vc; vc.level = VerifyLevel::SIZE;
    auto data = GeneratePatternData(64, 7);
    VerifyFailReason r = VerifyFailReason::NONE;
    std::optional<uint64_t> mismatchPos = 7;
    ASSERT_FALSE(VerifyBuffer(data.data(), 64, 128, 7, vc, &r, &mismatchPos));
    ASSERT_TRUE(r == VerifyFailReason::SIZE);
    ASSERT_FALSE(mismatchPos.has_value());
}

TEST(VerifyBuffer_Full_Match) {
    VerifyConfig vc; vc.level = VerifyLevel::FULL;
    auto data = GeneratePatternData(256, 3);
    std::optional<uint64_t> mismatchPos = 7;
    ASSERT_TRUE(VerifyBuffer(data.data(), 256, 256, 3, vc, nullptr, &mismatchPos));
    ASSERT_FALSE(mismatchPos.has_value());
}

TEST(VerifyBuffer_Full_ContentMismatch) {
    VerifyConfig vc; vc.level = VerifyLevel::FULL;
    auto data = GeneratePatternData(256, 3);
    data[10] = static_cast<char>(static_cast<unsigned char>(data[10]) ^ 0xFF);
    VerifyFailReason r = VerifyFailReason::NONE;
    std::optional<uint64_t> mismatchPos;
    ASSERT_FALSE(VerifyBuffer(data.data(), 256, 256, 3, vc, &r, &mismatchPos));
    ASSERT_TRUE(r == VerifyFailReason::CONTENT);
    ASSERT_TRUE(mismatchPos.has_value());
    ASSERT_EQ(*mismatchPos, 10ULL);
}

TEST(VerifyBuffer_Sample_Match) {
    VerifyConfig vc; vc.level = VerifyLevel::SAMPLE;
    vc.sampleBytes = 8;
    vc.sampleStepBytes = 64;
    auto data = GeneratePatternData(1024, 0);
    std::optional<uint64_t> mismatchPos = 7;
    ASSERT_TRUE(VerifyBuffer(data.data(), 1024, 1024, 0, vc, nullptr, &mismatchPos));
    ASSERT_FALSE(mismatchPos.has_value());
}

TEST(VerifyBuffer_Sample_CatchesHeadCorruption) {
    VerifyConfig vc; vc.level = VerifyLevel::SAMPLE;
    vc.sampleBytes = 8;
    vc.sampleStepBytes = 64;
    auto data = GeneratePatternData(1024, 0);
    data[2] = static_cast<char>(static_cast<unsigned char>(data[2]) ^ 0xFF);
    std::optional<uint64_t> mismatchPos;
    ASSERT_FALSE(VerifyBuffer(data.data(), 1024, 1024, 0, vc, nullptr, &mismatchPos));
    ASSERT_TRUE(mismatchPos.has_value());
    ASSERT_EQ(*mismatchPos, 2ULL);
}

TEST(VerifyBuffer_Sample_CatchesTailCorruption) {
    VerifyConfig vc; vc.level = VerifyLevel::SAMPLE;
    vc.sampleBytes = 8;
    vc.sampleStepBytes = 64;
    auto data = GeneratePatternData(1024, 0);
    data[1023] = static_cast<char>(static_cast<unsigned char>(data[1023]) ^ 0xFF);
    std::optional<uint64_t> mismatchPos;
    ASSERT_FALSE(VerifyBuffer(data.data(), 1024, 1024, 0, vc, nullptr, &mismatchPos));
    ASSERT_TRUE(mismatchPos.has_value());
    ASSERT_EQ(*mismatchPos, 1023ULL);
}

TEST(VerifyBuffer_Sample_CatchesMiddleSampleCorruption) {
    VerifyConfig vc; vc.level = VerifyLevel::SAMPLE;
    vc.sampleBytes = 8;
    vc.sampleStepBytes = 64;
    auto data = GeneratePatternData(1024, 0);
    // offset 128 is a sampled middle segment start (step=64: 64, 128, ...)
    data[128] = static_cast<char>(static_cast<unsigned char>(data[128]) ^ 0xFF);
    std::optional<uint64_t> mismatchPos;
    ASSERT_FALSE(VerifyBuffer(data.data(), 1024, 1024, 0, vc, nullptr, &mismatchPos));
    ASSERT_TRUE(mismatchPos.has_value());
    ASSERT_EQ(*mismatchPos, 128ULL);
}

TEST(VerifyBuffer_Sample_SkipsUnsampledByte) {
    VerifyConfig vc; vc.level = VerifyLevel::SAMPLE;
    vc.sampleBytes = 4;
    vc.sampleStepBytes = 256;
    auto data = GeneratePatternData(1024, 0);
    // offset 100 sits between head[0..3] and the next sample at 256; not sampled
    data[100] = static_cast<char>(static_cast<unsigned char>(data[100]) ^ 0xFF);
    ASSERT_TRUE(VerifyBuffer(data.data(), 1024, 1024, 0, vc, nullptr));
}

TEST(VerifyBuffer_Sample_BufferSmallerThanSegment) {
    VerifyConfig vc; vc.level = VerifyLevel::SAMPLE;
    vc.sampleBytes = 4096;  // larger than buffer
    vc.sampleStepBytes = 1024;
    auto data = GeneratePatternData(32, 0);
    ASSERT_TRUE(VerifyBuffer(data.data(), 32, 32, 0, vc, nullptr));
    data[5] = static_cast<char>(static_cast<unsigned char>(data[5]) ^ 0xFF);
    ASSERT_FALSE(VerifyBuffer(data.data(), 32, 32, 0, vc, nullptr));
}

TEST(VerifyBuffer_ZeroSize) {
    VerifyConfig vc; vc.level = VerifyLevel::FULL;
    ASSERT_TRUE(VerifyBuffer(nullptr, 0, 0, 0, vc, nullptr));
}

TEST(VerifyBuffer_SizeCheckBeforeContent) {
    // size mismatch with FULL level reports SIZE, not CONTENT
    VerifyConfig vc; vc.level = VerifyLevel::FULL;
    auto data = GeneratePatternData(64, 0);
    VerifyFailReason r = VerifyFailReason::NONE;
    ASSERT_FALSE(VerifyBuffer(data.data(), 64, 65, 0, vc, &r));
    ASSERT_TRUE(r == VerifyFailReason::SIZE);
}

TEST(BuildVerifyConfig_AllLevels) {
    ASSERT_TRUE(BuildVerifyConfig("off", 0, 0, false).level == VerifyLevel::OFF);
    ASSERT_TRUE(BuildVerifyConfig("size", 0, 0, false).level == VerifyLevel::SIZE);
    ASSERT_TRUE(BuildVerifyConfig("sample", 0, 0, false).level == VerifyLevel::SAMPLE);
    ASSERT_TRUE(BuildVerifyConfig("full", 0, 0, false).level == VerifyLevel::FULL);
}

TEST(BuildVerifyConfig_UnknownLevelFallsBackToSize) {
    auto vc = BuildVerifyConfig("garbage", 0, 0, true);
    ASSERT_TRUE(vc.level == VerifyLevel::SIZE);
}

TEST(BuildVerifyConfig_DefaultsOnZero) {
    auto vc = BuildVerifyConfig("sample", 0, 0, true);
    ASSERT_EQ(vc.sampleBytes, 4096ULL);
    ASSERT_EQ(vc.sampleStepBytes, 1024ULL * 1024);
    ASSERT_TRUE(vc.failOp);
}

// ---- GenerateSuffixData (append relay flow) tests ----

TEST(SuffixGenerate_StampRoundTrip) {
    for (int id : {0, 1, 7, 255, 65535}) {
        auto data = GenerateSuffixData(1024, id);
        ASSERT_EQ(data.size(), 1024u);
        // The 8-byte little-endian stamp must read back as the instance id.
        ASSERT_EQ(ReadVersion(data.data(), data.size()), static_cast<uint64_t>(id));
    }
}

TEST(SuffixGenerate_BodyIsInstancePattern) {
    auto data = GenerateSuffixData(1024, 42);
    for (uint64_t i = 8; i < data.size(); i++) {
        ASSERT_EQ(data[i], static_cast<char>((42 + i) % 256));
    }
}

TEST(SuffixGenerate_VerifyBufferWithStampSkipsHead) {
    // The exact verification OpGetAppendValue performs: per-segment
    // VerifyBuffer with the segment's stamp as senderId and an 8-byte
    // version prefix skip, at both SAMPLE and FULL levels.
    const uint64_t S = 4096;
    for (int id : {3, 17, 128}) {
        auto data = GenerateSuffixData(S, id);
        for (const char *lvl : {"sample", "full"}) {
            VerifyConfig vc = BuildVerifyConfig(lvl, 0, 0, false);
            vc.versionPrefixBytes = 8;
            VerifyFailReason reason = VerifyFailReason::NONE;
            std::optional<uint64_t> mismatchPos;
            ASSERT_TRUE(VerifyBuffer(data.data(), S, S, id, vc, &reason, &mismatchPos));
        }
        // A wrong senderId must fail the content check.
        VerifyConfig vc = BuildVerifyConfig("full", 0, 0, false);
        vc.versionPrefixBytes = 8;
        ASSERT_FALSE(VerifyBuffer(data.data(), S, S, id + 1, vc));
    }
}

TEST(SuffixGenerate_ShortSizePartialStamp) {
    // Same partial-stamp behavior as GenerateVersionedData: a segment shorter
    // than 8 bytes gets the stamp's low bytes, and ReadVersion reads it back
    // as 0 (unstamped). Config validation keeps S >= 9 so this is defensive.
    auto data = GenerateSuffixData(5, 42);
    ASSERT_EQ(data.size(), 5u);
    ASSERT_EQ(static_cast<unsigned char>(data[0]), 42u);
    for (uint64_t i = 1; i < data.size(); i++) {
        ASSERT_EQ(static_cast<unsigned char>(data[i]), 0u);
    }
    ASSERT_EQ(ReadVersion(data.data(), data.size()), 0u);
}

TEST(SuffixGenerate_ZeroSize) {
    auto data = GenerateSuffixData(0, 9);
    ASSERT_EQ(data.size(), 0u);
}


