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

#include "datasystem/common/metrics/json_lines_exporter.h"
#include "datasystem/common/metrics/metrics.h"
#include "datasystem/common/metrics/kv_metrics.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <random>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include <nlohmann/json.hpp>

#include "datasystem/common/constants.h"
#include "datasystem/common/flags/flags.h"
#include "datasystem/common/log/logging.h"
#include "datasystem/common/log/trace.h"
#include "datasystem/common/util/file_util.h"
#include "gtest/gtest.h"
#include "ut/common.h"

DS_DECLARE_bool(log_monitor);
DS_DECLARE_int32(log_monitor_interval_ms);
DS_DECLARE_string(log_dir);

namespace datasystem {
namespace ut {
namespace {
enum MetricId : uint16_t { COUNTER_ID = 0, GAUGE_ID = 1, HISTOGRAM_ID = 2 };
const metrics::MetricDesc DESCS[] = {
    { COUNTER_ID, "test_counter", metrics::MetricType::COUNTER, "count" },
    { GAUGE_ID, "test_gauge", metrics::MetricType::GAUGE, "count" },
    { HISTOGRAM_ID, "test_histogram", metrics::MetricType::HISTOGRAM, "us" },
};

void InitMetrics()
{
    metrics::ResetForTest();
    DS_ASSERT_OK(metrics::Init(DESCS, sizeof(DESCS) / sizeof(DESCS[0])));
}

void InitKvMetricsForTest()
{
    metrics::ResetKvMetricsForTest();
    DS_ASSERT_OK(metrics::InitKvMetrics());
}

// Rank formula matches PercentileFromBuckets: target = (n * p + 99) / 100 (ceil-style), then take
// the target-th smallest value (1-based rank into ascending order).
uint64_t GroundTruthPercentile(const std::vector<uint64_t> &samples, uint32_t percentile)
{
    if (samples.empty()) {
        return 0;
    }
    std::vector<uint64_t> sorted = samples;
    std::sort(sorted.begin(), sorted.end());
    const uint64_t n = static_cast<uint64_t>(sorted.size());
    uint64_t target = (n * static_cast<uint64_t>(percentile) + 99U) / 100U;
    if (target == 0) {
        target = 1;
    }
    if (target > n) {
        target = n;
    }
    return sorted[static_cast<size_t>(target - 1U)];
}

metrics::HistBuckets BuildBucketsFromSamples(const std::vector<uint64_t> &samples)
{
    metrics::HistBuckets buckets{};
    for (uint64_t v : samples) {
        buckets[metrics::BucketIndex(v)]++;
    }
    return buckets;
}

uint64_t HistogramPercentileFromSamples(const std::vector<uint64_t> &samples, uint32_t percentile)
{
    const auto buckets = BuildBucketsFromSamples(samples);
    const uint64_t count = static_cast<uint64_t>(samples.size());
    const uint64_t maxVal = *std::max_element(samples.begin(), samples.end());
    return metrics::PercentileFromBuckets(buckets, count, percentile, maxVal);
}

// Replay samples through the real histogram + DumpSummaryForTest (same JSON as production summary).
void ObserveSamplesAndLogMetricsSummary(const char *utCaseTag, const std::vector<uint64_t> &samples)
{
    InitMetrics();
    auto h = metrics::GetHistogram(HISTOGRAM_ID);
    for (uint64_t v : samples) {
        h.Observe(v);
    }
    LOG(INFO) << "[metrics_summary] " << utCaseTag << ' ' << metrics::DumpSummaryForTest();
}

std::string ScalarMetricJson(const std::string &name, int64_t total, int64_t delta)
{
    std::ostringstream os;
    os << "{\"name\":\"" << name << "\",\"total\":" << total << ",\"delta\":" << delta << '}';
    return os.str();
}


template <typename F, typename Rep, typename Period>
bool Retry(F const &func, const int times, std::chrono::duration<Rep, Period> interval)
{
    int count = 0;
    while (count < times) {
        ++count;
        if (func()) {
            return true;
        }
        std::this_thread::sleep_for(interval);
    }
    return false;
}

bool FileContains(const std::string &filePath, const std::string &content)
{
    std::string data;
    Status rc = ReadFileToString(filePath, data);
    return rc.IsOk() && data.find(content) != std::string::npos;
}

size_t CountFileOccurrences(const std::string &filePath, const std::string &content)
{
    std::string data;
    Status rc = ReadFileToString(filePath, data);
    if (rc.IsError() || content.empty()) {
        return 0;
    }
    size_t count = 0;
    size_t pos = 0;
    while ((pos = data.find(content, pos)) != std::string::npos) {
        ++count;
        pos += content.size();
    }
    return count;
}

std::vector<nlohmann::json> ReadMetricCycle(const std::string &filePath, uint64_t targetCycle)
{
    std::string data;
    if (ReadFileToString(filePath, data).IsError()) {
        return {};
    }
    std::vector<nlohmann::json> records;
    std::istringstream lines(data);
    std::string line;
    while (std::getline(lines, line)) {
        auto record = nlohmann::json::parse(line, nullptr, false);
        if (!record.is_discarded() && record.value("cycle", 0UL) == targetCycle) {
            records.emplace_back(std::move(record));
        }
    }
    return records;
}

testing::AssertionResult ValidateMetricCycle(const std::string &filePath, uint64_t targetCycle,
                                             const std::set<std::string> &expectedNames)
{
    const auto records = ReadMetricCycle(filePath, targetCycle);
    if (records.empty()) {
        return testing::AssertionFailure() << "cycle " << targetCycle << " has no records";
    }
    const auto partCount = records.front().value("part_count", 0UL);
    if (partCount == 0 || records.size() != partCount) {
        return testing::AssertionFailure() << "cycle " << targetCycle << " record count " << records.size()
                                           << " does not match part_count " << partCount;
    }
    std::set<size_t> partIndexes;
    std::set<std::string> metricNames;
    for (const auto &record : records) {
        if (record.value("cycle", 0UL) != targetCycle || record.value("part_count", 0UL) != partCount) {
            return testing::AssertionFailure() << "cycle metadata is inconsistent";
        }
        partIndexes.emplace(record.value("part_index", 0UL));
        if (!record.contains("metrics") || !record["metrics"].is_array()) {
            return testing::AssertionFailure() << "cycle record lacks metrics array";
        }
        for (const auto &metric : record["metrics"]) {
            metricNames.emplace(metric.value("name", std::string()));
        }
    }
    for (size_t index = 1; index <= partCount; ++index) {
        if (partIndexes.count(index) == 0) {
            return testing::AssertionFailure() << "cycle " << targetCycle << " misses part " << index;
        }
    }
    if (metricNames != expectedNames) {
        return testing::AssertionFailure() << "cycle " << targetCycle << " exported " << metricNames.size()
                                           << " metrics, expected " << expectedNames.size();
    }
    return testing::AssertionSuccess();
}

std::string HistogramMetricJson(const std::string &name, uint64_t totalCount, uint64_t totalAvg, uint64_t totalMax,
                                uint64_t totalP50, uint64_t totalP90, uint64_t totalP99, uint64_t deltaCount,
                                uint64_t deltaAvg, uint64_t deltaMax, uint64_t deltaP50, uint64_t deltaP90,
                                uint64_t deltaP99)
{
    std::ostringstream os;
    os << "{\"name\":\"" << name << "\",\"total\":{\"count\":" << totalCount << ",\"avg_us\":" << totalAvg
       << ",\"max_us\":" << totalMax << ",\"p50\":" << totalP50 << ",\"p90\":" << totalP90
       << ",\"p99\":" << totalP99 << "},\"delta\":{\"count\":" << deltaCount << ",\"avg_us\":" << deltaAvg
       << ",\"max_us\":" << deltaMax << ",\"p50\":" << deltaP50 << ",\"p90\":" << deltaP90
       << ",\"p99\":" << deltaP99 << "}}";
    return os.str();
}

class MetricsTest : public CommonTest {
public:
    void TearDown() override
    {
        metrics::ResetKvMetricsForTest();
        metrics::ResetForTest();
        FLAGS_log_monitor = true;
        FLAGS_log_monitor_interval_ms = 10000;
    }
};
}  // namespace

TEST_F(MetricsTest, counter_inc_test)
{
    InitMetrics();
    metrics::GetCounter(COUNTER_ID).Inc();
    metrics::GetCounter(COUNTER_ID).Inc(7);
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_NE(summary.find(ScalarMetricJson("test_counter", 8, 8)), std::string::npos);
}

TEST_F(MetricsTest, gauge_set_inc_dec_test)
{
    InitMetrics();
    auto gauge = metrics::GetGauge(GAUGE_ID);
    gauge.Set(10);
    gauge.Inc(5);
    gauge.Dec(3);
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_NE(summary.find(ScalarMetricJson("test_gauge", 12, 12)), std::string::npos);
}

TEST_F(MetricsTest, histogram_observe_test)
{
    InitMetrics();
    auto hist = metrics::GetHistogram(HISTOGRAM_ID);
    hist.Observe(10);
    hist.Observe(30);
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_NE(summary.find(HistogramMetricJson("test_histogram", 2, 20, 30, 30, 30, 30, 2, 20, 30, 30, 30, 30)),
              std::string::npos);
}

TEST_F(MetricsTest, histogram_empty_test)
{
    InitMetrics();
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_EQ(summary.find("test_histogram"), std::string::npos);
}

TEST_F(MetricsTest, scoped_timer_test)
{
    InitMetrics();
    metrics::GetHistogram(HISTOGRAM_ID).Observe(1);
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_NE(summary.find("\"name\":\"test_histogram\""), std::string::npos);
    { metrics::ScopedTimer timer(HISTOGRAM_ID); }
    summary = metrics::DumpSummaryForTest();
    EXPECT_NE(summary.find("\"count\":1"), std::string::npos);
}

TEST_F(MetricsTest, invalid_metric_id_test)
{
    InitMetrics();
    metrics::GetCounter(100).Inc();
    metrics::GetGauge(100).Set(10);
    metrics::GetHistogram(100).Observe(10);
    EXPECT_EQ(metrics::Init(nullptr, 0).GetCode(), StatusCode::K_OK);
    EXPECT_EQ(metrics::Init(nullptr, 1).GetCode(), StatusCode::K_INVALID);
}

TEST_F(MetricsTest, counter_concurrent_inc_test)
{
    InitMetrics();
    const int threads = 64;
    const int loops = 1000;
    std::vector<std::thread> workers;
    for (int i = 0; i < threads; ++i) {
        workers.emplace_back([&] {
            for (int j = 0; j < loops; ++j) {
                metrics::GetCounter(COUNTER_ID).Inc();
            }
        });
    }
    for (auto &worker : workers) {
        worker.join();
    }
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_NE(summary.find(ScalarMetricJson("test_counter", 64000, 64000)), std::string::npos);
}

TEST_F(MetricsTest, histogram_concurrent_observe_test)
{
    InitMetrics();
    const int threads = 64;
    const int loops = 1000;
    std::vector<std::thread> workers;
    for (int i = 0; i < threads; ++i) {
        workers.emplace_back([&] {
            for (int j = 0; j < loops; ++j) {
                metrics::GetHistogram(HISTOGRAM_ID).Observe(10);
            }
        });
    }
    for (auto &worker : workers) {
        worker.join();
    }
    auto summary = metrics::DumpSummaryForTest();
    // All 64000 samples in one us bucket (10,20]; P99 interpolates toward upper bound → 20 rather than 10.
    EXPECT_NE(summary.find(HistogramMetricJson("test_histogram", 64000, 10, 10, 10, 10, 10, 64000, 10, 10, 10, 10, 10)),
              std::string::npos);
}

TEST_F(MetricsTest, writer_summary_format_test)
{
    InitMetrics();
    metrics::GetCounter(COUNTER_ID).Inc(5);
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_EQ(summary.find("{\"event\":\"metrics_summary\""), 0ul);
    EXPECT_EQ(summary.find('\n'), std::string::npos);
    EXPECT_NE(summary.find("\"metrics\":["), std::string::npos);
    EXPECT_NE(summary.find(ScalarMetricJson("test_counter", 5, 5)), std::string::npos);
    EXPECT_EQ(summary.find("\"trace_id\":"), std::string::npos);
    EXPECT_NE(summary.find("\"part_index\":1"), std::string::npos);
    EXPECT_NE(summary.find("\"part_count\":1"), std::string::npos);
}

TEST_F(MetricsTest, writer_no_pipe_test)
{
    InitMetrics();
    EXPECT_EQ(metrics::DumpSummaryForTest().find('|'), std::string::npos);
}

TEST_F(MetricsTest, writer_no_type_unit_field_test)
{
    InitMetrics();
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_EQ(summary.find("type="), std::string::npos);
    EXPECT_EQ(summary.find("unit="), std::string::npos);
}

TEST_F(MetricsTest, print_summary_uses_metrics_trace_id_test)
{
    InitMetrics();
    metrics::ResetKvMetricsExporterForTest();
    testing::internal::CaptureStderr();
    metrics::PrintSummary();
    auto output = testing::internal::GetCapturedStderr();
    // LogSummary now emits a stable per-process "Metrics;<uuid>" traceID
    // (UUID is random per process, so assert on the literal prefix instead of
    // the full value). The previous "<podName>-metrics" literal leaked the
    // pod hostname into the traceID column and broke the role;<uuid>
    // convention used by other background threads.
    const std::string metricsTraceIdPrefix = "Metrics;";
    EXPECT_NE(output.find(" | " + metricsTraceIdPrefix), std::string::npos);
    EXPECT_NE(output.find("{\"event\":\"metrics_summary\""), std::string::npos);
    EXPECT_EQ(output.find("\"trace_id\":"), std::string::npos);
}

// LogSummary prints one INFO line per part; DumpSummaryForTest() is the first part only.
// Same histogram JSON fields including total/delta p50, p90, and p99.
TEST_F(MetricsTest, print_summary_histogram_json_includes_p99)
{
    InitMetrics();
    metrics::ResetKvMetricsExporterForTest();
    metrics::GetHistogram(HISTOGRAM_ID).Observe(10);
    metrics::GetHistogram(HISTOGRAM_ID).Observe(30);
    testing::internal::CaptureStderr();
    metrics::PrintSummary();
    std::string err = testing::internal::GetCapturedStderr();
    EXPECT_NE(err.find("{\"event\":\"metrics_summary\""), std::string::npos) << err;
    EXPECT_NE(err.find("\"p99\":30"), std::string::npos) << err;
    const auto expectedHistogram = HistogramMetricJson("test_histogram", 2, 20, 30, 30, 30, 30, 2, 20, 30,
                                                       30, 30, 30);
    EXPECT_NE(err.find(expectedHistogram), std::string::npos) << err;
    EXPECT_NE(err.find("\"p90\":30"), std::string::npos) << err;
    EXPECT_NE(err.find("\"p50\":30"), std::string::npos) << err;
}

TEST_F(MetricsTest, print_summary_omits_info_when_json_exporter_is_active)
{
    FLAGS_log_monitor = true;
    const std::string filePath = FLAGS_log_dir + "/" + KV_METRICS_LOG_NAME + ".log";
    (void)DeleteFile(filePath);
    InitMetrics();
    metrics::GetCounter(COUNTER_ID).Inc(5);

    testing::internal::CaptureStderr();
    metrics::PrintSummary();
    auto firstOutput = testing::internal::GetCapturedStderr();
    EXPECT_EQ(firstOutput.find("{\"event\":\"metrics_summary\""), std::string::npos) << firstOutput;

    testing::internal::CaptureStderr();
    for (int i = 0; i < 99; ++i) {
        metrics::PrintSummary();
    }
    auto laterOutput = testing::internal::GetCapturedStderr();
    EXPECT_EQ(laterOutput.find("{\"event\":\"metrics_summary\""), std::string::npos) << laterOutput;

    constexpr int retryTimes = 30;
    ASSERT_TRUE(Retry([&filePath]() {
        return CountFileOccurrences(filePath, "\"event\":\"metrics_summary\"") == 100;
    }, retryTimes, std::chrono::milliseconds(100)));
    ASSERT_TRUE(Retry([&filePath]() { return FileContains(filePath, "\"cycle\":1"); }, retryTimes,
                      std::chrono::milliseconds(100)));
    ASSERT_TRUE(Retry([&filePath]() { return FileContains(filePath, "\"cycle\":100"); }, retryTimes,
                      std::chrono::milliseconds(100)));
}

TEST_F(MetricsTest, print_summary_uses_info_when_json_exporter_is_unavailable)
{
    FLAGS_log_monitor = true;
    InitMetrics();
    metrics::ResetKvMetricsExporterForTest();
    metrics::GetCounter(COUNTER_ID).Inc(5);

    testing::internal::CaptureStderr();
    metrics::PrintSummary();
    auto output = testing::internal::GetCapturedStderr();

    EXPECT_NE(output.find("{\"event\":\"metrics_summary\""), std::string::npos) << output;
}

TEST_F(MetricsTest, print_summary_writes_all_parts_for_every_split_cycle_without_info)
{
    FLAGS_log_monitor = true;
    const std::string filePath = FLAGS_log_dir + "/" + KV_METRICS_LOG_NAME + ".log";
    (void)DeleteFile(filePath);
    metrics::ResetForTest();
    std::vector<std::string> names;
    std::vector<metrics::MetricDesc> descs;
    names.reserve(80);
    descs.reserve(80);
    for (uint16_t i = 0; i < 80; ++i) {
        names.emplace_back("metric_" + std::to_string(i) + "_" + std::string(320, 'x'));
        descs.push_back({ i, names.back().c_str(), metrics::MetricType::COUNTER, "count" });
    }
    DS_ASSERT_OK(metrics::Init(descs.data(), descs.size()));
    for (uint16_t i = 0; i < 80; ++i) {
        METRIC_ADD(i, 6);
    }
    const std::set<std::string> expectedNames(names.begin(), names.end());

    testing::internal::CaptureStderr();
    metrics::PrintSummary();
    metrics::PrintSummary();
    auto output = testing::internal::GetCapturedStderr();

    EXPECT_EQ(output.find("{\"event\":\"metrics_summary\""), std::string::npos) << output;
    constexpr int retryTimes = 30;
    ASSERT_TRUE(Retry([&filePath, &expectedNames]() {
        return ValidateMetricCycle(filePath, 1, expectedNames) && ValidateMetricCycle(filePath, 2, expectedNames);
    }, retryTimes, std::chrono::milliseconds(100)));
    EXPECT_TRUE(ValidateMetricCycle(filePath, 1, expectedNames));
    EXPECT_TRUE(ValidateMetricCycle(filePath, 2, expectedNames));
}

TEST_F(MetricsTest, print_summary_splits_large_payload_test)
{
    metrics::ResetForTest();
    std::vector<std::string> names;
    std::vector<metrics::MetricDesc> descs;
    names.reserve(80);
    descs.reserve(80);
    for (uint16_t i = 0; i < 80; ++i) {
        names.emplace_back("metric_" + std::to_string(i) + "_" + std::string(320, 'x'));
        descs.push_back({ i, names.back().c_str(), metrics::MetricType::COUNTER, "count" });
    }
    DS_ASSERT_OK(metrics::Init(descs.data(), descs.size()));
    metrics::ResetKvMetricsExporterForTest();
    for (uint16_t i = 0; i < 80; ++i) {
        METRIC_ADD(i, 6);
    }
    testing::internal::CaptureStderr();
    metrics::PrintSummary();
    auto output = testing::internal::GetCapturedStderr();
    EXPECT_GT(std::count(output.begin(), output.end(), '\n'), 1);
    EXPECT_NE(output.find("\"part_index\":1"), std::string::npos);
    EXPECT_NE(output.find("\"part_index\":2"), std::string::npos);
}

TEST_F(MetricsTest, dump_summaries_contains_all_parts_when_split)
{
    metrics::ResetForTest();
    std::vector<std::string> names;
    std::vector<metrics::MetricDesc> descs;
    names.reserve(80);
    descs.reserve(80);
    for (uint16_t i = 0; i < 80; ++i) {
        names.emplace_back("metric_" + std::to_string(i) + "_" + std::string(320, 'x'));
        descs.push_back({ i, names.back().c_str(), metrics::MetricType::COUNTER, "count" });
    }
    DS_ASSERT_OK(metrics::Init(descs.data(), descs.size()));
    for (uint16_t i = 0; i < 80; ++i) {
        METRIC_ADD(i, 6);
    }
    const auto parts = metrics::DumpSummariesForTest();
    ASSERT_GT(parts.size(), 1u);
    for (uint16_t i = 0; i < 80; ++i) {
        const std::string needle = "\"name\":\"" + names[i] + '\"';
        bool found = false;
        for (const auto &p : parts) {
            if (p.find(needle) != std::string::npos) {
                found = true;
                break;
            }
        }
        EXPECT_TRUE(found) << i;
    }
}

TEST_F(MetricsTest, writer_header_once_test)
{
    InitMetrics();
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_EQ(summary.find("\"cycle\":1"), summary.rfind("\"cycle\":1"));
    EXPECT_EQ(summary.find("\"interval_ms\":10000"), summary.rfind("\"interval_ms\":10000"));
}

TEST_F(MetricsTest, writer_total_and_delta_section_test)
{
    InitMetrics();
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_NE(summary.find("\"metrics\":"), std::string::npos);
}

TEST_F(MetricsTest, writer_counter_delta_test)
{
    InitMetrics();
    metrics::GetCounter(COUNTER_ID).Inc(5);
    (void)metrics::DumpSummaryForTest();
    metrics::GetCounter(COUNTER_ID).Inc(3);
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_NE(summary.find(ScalarMetricJson("test_counter", 8, 3)), std::string::npos);
}

TEST_F(MetricsTest, writer_gauge_delta_test)
{
    InitMetrics();
    metrics::GetGauge(GAUGE_ID).Set(10);
    (void)metrics::DumpSummaryForTest();
    metrics::GetGauge(GAUGE_ID).Set(6);
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_NE(summary.find(ScalarMetricJson("test_gauge", 6, -4)), std::string::npos);
}

TEST_F(MetricsTest, writer_histogram_delta_test)
{
    InitMetrics();
    metrics::GetHistogram(HISTOGRAM_ID).Observe(10);
    (void)metrics::DumpSummaryForTest();
    metrics::GetHistogram(HISTOGRAM_ID).Observe(30);
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_NE(summary.find(HistogramMetricJson("test_histogram", 2, 20, 30, 30, 30, 30, 1, 30, 30, 30, 30, 30)),
              std::string::npos);
}

TEST_F(MetricsTest, histogram_p99_total_even_split_test)
{
    InitMetrics();
    auto h = metrics::GetHistogram(HISTOGRAM_ID);
    for (int i = 0; i < 50; ++i) {
        h.Observe(10);
    }
    for (int i = 0; i < 50; ++i) {
        h.Observe(30);
    }
    auto summary = metrics::DumpSummaryForTest();
    // Bucket interpolation can exceed observed max; summary clamps p90/p99 to max_us (30).
    EXPECT_NE(summary.find(HistogramMetricJson("test_histogram", 100, 20, 30, 20, 30, 30, 100, 20, 30, 20, 30, 30)),
              std::string::npos)
        << summary;
}

TEST_F(MetricsTest, histogram_p99_total_and_delta_across_windows_test)
{
    InitMetrics();
    auto h = metrics::GetHistogram(HISTOGRAM_ID);
    for (int i = 0; i < 100; ++i) {
        h.Observe(10);
    }
    (void)metrics::DumpSummaryForTest();
    for (int i = 0; i < 100; ++i) {
        h.Observe(10);
    }
    h.Observe(100);
    auto summary = metrics::DumpSummaryForTest();
    // total: 201 samples, max=100; 200×10µs share (10,20] bin so P99 interpolates to 20 (< max, not 100).
    // sum=2100, avg=10; dSum=1100, dAvg=10; delta P99 matches same bucket math.
    EXPECT_NE(
        summary.find(HistogramMetricJson("test_histogram", 201, 10, 100, 16, 20, 20, 101, 10, 100, 16, 20, 20)),
        std::string::npos)
        << summary;
}

// PercentileFromBuckets unit checks (same implementation as BuildSummary P99 path).
TEST_F(MetricsTest, percentile_from_buckets_sparse_two_values_returns_overflow_max)
{
    metrics::HistBuckets buckets{};
    buckets[metrics::BucketIndex(10)]++;
    buckets[metrics::BucketIndex(30)]++;
    EXPECT_EQ(metrics::PercentileFromBuckets(buckets, 2, 99, 30), 30u);
}

TEST_F(MetricsTest, percentile_from_buckets_single_ten)
{
    metrics::HistBuckets buckets{};
    buckets[metrics::BucketIndex(10)]++;
    EXPECT_EQ(metrics::PercentileFromBuckets(buckets, 1, 99, 10), 10u);
}

TEST_F(MetricsTest, percentile_from_buckets_single_thirty)
{
    metrics::HistBuckets buckets{};
    buckets[metrics::BucketIndex(30)]++;
    EXPECT_EQ(metrics::PercentileFromBuckets(buckets, 1, 99, 30), 30u);
}

TEST_F(MetricsTest, percentile_from_buckets_overflow_bucket_uses_overflow_max)
{
    metrics::HistBuckets buckets{};
    buckets[metrics::BucketIndex(100000000)]++;
    EXPECT_EQ(metrics::PercentileFromBuckets(buckets, 1, 99, 100000000), 100000000u);
}

TEST_F(MetricsTest, percentile_from_buckets_empty)
{
    metrics::HistBuckets buckets{};
    EXPECT_EQ(metrics::PercentileFromBuckets(buckets, 0, 99, 0), 0u);
}

TEST_F(MetricsTest, percentile_from_buckets_even_split_interpolation)
{
    metrics::HistBuckets buckets{};
    for (int i = 0; i < 50; ++i) {
        buckets[metrics::BucketIndex(10)]++;
    }
    for (int i = 0; i < 50; ++i) {
        buckets[metrics::BucketIndex(30)]++;
    }
    EXPECT_EQ(metrics::PercentileFromBuckets(buckets, 100, 99, 30), 30u);
}

// Ground-truth order statistic vs fixed-bucket histogram (always <= observed max after clamp).
TEST_F(MetricsTest, histogram_percentile_vs_ground_truth_all_identical)
{
    std::vector<uint64_t> samples(5000, 777U);
    ObserveSamplesAndLogMetricsSummary("MetricsTest.histogram_percentile_vs_ground_truth_all_identical", samples);
    EXPECT_EQ(GroundTruthPercentile(samples, 99), 777u);
    EXPECT_EQ(HistogramPercentileFromSamples(samples, 99), 777u);
    EXPECT_EQ(GroundTruthPercentile(samples, 90), 777u);
    EXPECT_EQ(HistogramPercentileFromSamples(samples, 90), 777u);
}

TEST_F(MetricsTest, histogram_percentile_vs_ground_truth_two_point_mass)
{
    std::vector<uint64_t> samples;
    samples.reserve(100);
    for (int i = 0; i < 50; ++i) {
        samples.push_back(10);
    }
    for (int i = 0; i < 50; ++i) {
        samples.push_back(30);
    }
    ObserveSamplesAndLogMetricsSummary("MetricsTest.histogram_percentile_vs_ground_truth_two_point_mass", samples);
    const uint64_t gt99 = GroundTruthPercentile(samples, 99);
    const uint64_t apx99 = HistogramPercentileFromSamples(samples, 99);
    EXPECT_EQ(gt99, 30u);
    EXPECT_EQ(apx99, 30u);
}

TEST_F(MetricsTest, histogram_percentile_vs_ground_truth_sparse_outlier_documents_bias)
{
    std::vector<uint64_t> samples;
    samples.reserve(100);
    for (int i = 0; i < 99; ++i) {
        samples.push_back(10);
    }
    samples.push_back(10000);
    ObserveSamplesAndLogMetricsSummary(
        "MetricsTest.histogram_percentile_vs_ground_truth_sparse_outlier_documents_bias", samples);
    const uint64_t gt99 = GroundTruthPercentile(samples, 99);
    const uint64_t apx99 = HistogramPercentileFromSamples(samples, 99);
    EXPECT_EQ(gt99, 10u);
    EXPECT_EQ(apx99, 20u);
    EXPECT_LE(apx99, *std::max_element(samples.begin(), samples.end()));
}

// Rounded i.i.d. Gaussian: symmetric unimodal — tail quantiles sit above the sample mean (contrast with
// point-mass + rare huge outlier, where mean ≫ p99 order statistic).
TEST_F(MetricsTest, histogram_percentile_vs_ground_truth_near_gaussian)
{
    std::mt19937 gen(20260504);
    std::normal_distribution<double> dist(2500.0, 320.0);
    constexpr int kN = 12000;
    std::vector<uint64_t> samples;
    samples.reserve(static_cast<size_t>(kN));
    const double cap = static_cast<double>(metrics::HIST_BUCKET_UPPER.back());
    for (int i = 0; i < kN; ++i) {
        double x = dist(gen);
        if (x < 1.0) {
            x = 1.0;
        }
        if (x > cap) {
            x = cap;
        }
        samples.push_back(static_cast<uint64_t>(std::llround(x)));
    }
    ObserveSamplesAndLogMetricsSummary("MetricsTest.histogram_percentile_vs_ground_truth_near_gaussian", samples);
    uint64_t sum = 0;
    for (uint64_t v : samples) {
        sum += v;
    }
    const uint64_t avg = sum / static_cast<uint64_t>(kN);
    const uint64_t gt99 = GroundTruthPercentile(samples, 99);
    const uint64_t gt90 = GroundTruthPercentile(samples, 90);
    const uint64_t apx99 = HistogramPercentileFromSamples(samples, 99);
    const uint64_t apx90 = HistogramPercentileFromSamples(samples, 90);
    const uint64_t mx = *std::max_element(samples.begin(), samples.end());

    EXPECT_GT(gt99, avg);
    EXPECT_GT(gt90, avg);
    EXPECT_LE(apx99, mx);
    EXPECT_LE(apx90, mx);

    uint64_t maxSpan = 0;
    for (uint64_t v : samples) {
        const size_t bi = metrics::BucketIndex(v);
        const uint64_t lo = bi == 0 ? 0ULL : metrics::HIST_BUCKET_UPPER[bi - 1];
        const uint64_t span = metrics::HIST_BUCKET_UPPER[bi] - lo;
        if (span > maxSpan) {
            maxSpan = span;
        }
    }
    const auto abs64 = [](int64_t x) -> int64_t { return x < 0 ? -x : x; };
    const uint64_t tol = 8U * maxSpan + 50U;
    EXPECT_LE(abs64(static_cast<int64_t>(apx99) - static_cast<int64_t>(gt99)), static_cast<int64_t>(tol));
    EXPECT_LE(abs64(static_cast<int64_t>(apx90) - static_cast<int64_t>(gt90)), static_cast<int64_t>(tol));
}

// Tight bulk (+ smooth spread) plus a single enormous sample: p99 must stay with the bulk, not track max.
// (If p99 ≈ max here, summary would misrepresent typical latency — max already exposes the spike.)
TEST_F(MetricsTest, histogram_percentile_vs_ground_truth_smooth_bulk_one_spike)
{
    constexpr int kBulk = 12000;
    constexpr uint64_t kSpike = 8000000ULL;
    std::mt19937 gen(20260505);
    std::uniform_int_distribution<uint64_t> bulkDist(240, 260);
    std::vector<uint64_t> samples;
    samples.reserve(static_cast<size_t>(kBulk + 1));
    for (int i = 0; i < kBulk; ++i) {
        samples.push_back(bulkDist(gen));
    }
    samples.push_back(kSpike);

    ObserveSamplesAndLogMetricsSummary(
        "MetricsTest.histogram_percentile_vs_ground_truth_smooth_bulk_one_spike", samples);

    const uint64_t mx = *std::max_element(samples.begin(), samples.end());
    const uint64_t gt99 = GroundTruthPercentile(samples, 99);
    const uint64_t apx99 = HistogramPercentileFromSamples(samples, 99);
    ASSERT_EQ(mx, kSpike);

    EXPECT_LE(gt99, 280u);
    EXPECT_GE(gt99, 240u);
    EXPECT_LE(apx99, mx);
    EXPECT_LT(gt99, mx / 1000U);
    EXPECT_LT(apx99, mx / 1000U);

    uint64_t maxSpan = 0;
    for (uint64_t v : samples) {
        if (v == kSpike) {
            continue;
        }
        const size_t bi = metrics::BucketIndex(v);
        const uint64_t lo = bi == 0 ? 0ULL : metrics::HIST_BUCKET_UPPER[bi - 1];
        const uint64_t span = metrics::HIST_BUCKET_UPPER[bi] - lo;
        if (span > maxSpan) {
            maxSpan = span;
        }
    }
    const auto abs64 = [](int64_t x) -> int64_t { return x < 0 ? -x : x; };
    const uint64_t tol = 8U * maxSpan + 50U;
    EXPECT_LE(abs64(static_cast<int64_t>(apx99) - static_cast<int64_t>(gt99)), static_cast<int64_t>(tol));
}

TEST_F(MetricsTest, histogram_percentile_vs_ground_truth_random_single_bucket_tight)
{
    std::mt19937 gen(20260503);
    std::uniform_int_distribution<uint64_t> dist(150, 180);
    const int kIters = 300;
    const int kN = 900;
    for (int iter = 0; iter < kIters; ++iter) {
        std::vector<uint64_t> samples;
        samples.reserve(static_cast<size_t>(kN));
        for (int i = 0; i < kN; ++i) {
            samples.push_back(dist(gen));
        }
        if (iter == 0) {
            ObserveSamplesAndLogMetricsSummary(
                "MetricsTest.histogram_percentile_vs_ground_truth_random_single_bucket_tight/iter0", samples);
        }
        const uint64_t mx = *std::max_element(samples.begin(), samples.end());
        const uint64_t gt99 = GroundTruthPercentile(samples, 99);
        const uint64_t apx99 = HistogramPercentileFromSamples(samples, 99);
        const uint64_t gt90 = GroundTruthPercentile(samples, 90);
        const uint64_t apx90 = HistogramPercentileFromSamples(samples, 90);
        EXPECT_LE(apx99, mx) << "iter " << iter;
        EXPECT_LE(apx90, mx) << "iter " << iter;
        const int64_t d99 = static_cast<int64_t>(apx99) - static_cast<int64_t>(gt99);
        const int64_t d90 = static_cast<int64_t>(apx90) - static_cast<int64_t>(gt90);
        const size_t bi = metrics::BucketIndex(mx);
        const uint64_t bucketLo = bi == 0 ? 0ULL : metrics::HIST_BUCKET_UPPER[bi - 1];
        const uint64_t bucketSpan = metrics::HIST_BUCKET_UPPER[bi] - bucketLo;
        const uint64_t tol = bucketSpan + 1U;
        const auto abs64 = [](int64_t x) -> int64_t { return x < 0 ? -x : x; };
        EXPECT_LE(abs64(d99), static_cast<int64_t>(tol)) << "iter " << iter;
        EXPECT_LE(abs64(d90), static_cast<int64_t>(tol)) << "iter " << iter;
    }
}

TEST_F(MetricsTest, writer_zero_delta_test)
{
    InitMetrics();
    metrics::GetCounter(COUNTER_ID).Inc(5);
    (void)metrics::DumpSummaryForTest();
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_NE(summary.find(ScalarMetricJson("test_counter", 5, 0)), std::string::npos);
    EXPECT_EQ(summary.find("test_histogram"), std::string::npos);
}

TEST_F(MetricsTest, writer_tick_updates_delta_snapshot_test)
{
    InitMetrics();
    FLAGS_log_monitor_interval_ms = 0;
    metrics::GetCounter(COUNTER_ID).Inc(5);
    metrics::Tick();
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_NE(summary.find(ScalarMetricJson("test_counter", 5, 0)), std::string::npos);
}

TEST_F(MetricsTest, writer_print_summary_updates_delta_snapshot_test)
{
    InitMetrics();
    metrics::GetCounter(COUNTER_ID).Inc(5);
    metrics::PrintSummary();
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_NE(summary.find(ScalarMetricJson("test_counter", 5, 0)), std::string::npos);
}

// With JSON monitoring fixed on, Tick still emits summaries through kv_metrics.log when log_monitor is off.
TEST_F(MetricsTest, writer_tick_json_only_test)
{
    FLAGS_log_monitor = false;
    const std::string filePath = FLAGS_log_dir + "/" + KV_METRICS_LOG_NAME + ".log";
    (void)DeleteFile(filePath);
    InitMetrics();
    FLAGS_log_monitor_interval_ms = 0;
    metrics::GetCounter(COUNTER_ID).Inc(5);
    metrics::Tick();
    constexpr int retryTimes = 30;
    ASSERT_TRUE(Retry([&filePath]() { return FileContains(filePath, "\"name\":\"test_counter\""); }, retryTimes,
                      std::chrono::milliseconds(100)));
}

TEST_F(MetricsTest, writer_update_race_test)
{
    InitMetrics();
    std::atomic<bool> exit{ false };
    std::thread worker([&] {
        while (!exit.load()) {
            metrics::GetCounter(COUNTER_ID).Inc();
            metrics::GetHistogram(HISTOGRAM_ID).Observe(1);
        }
    });
    for (int i = 0; i < 20; ++i) {
        (void)metrics::DumpSummaryForTest();
    }
    exit = true;
    worker.join();
}

TEST_F(MetricsTest, writer_tick_race_test)
{
    InitMetrics();
    FLAGS_log_monitor_interval_ms = 0;
    std::thread worker([] {
        for (int i = 0; i < 1000; ++i) {
            metrics::GetCounter(COUNTER_ID).Inc();
        }
    });
    metrics::Tick();
    worker.join();
    EXPECT_NE(metrics::DumpSummaryForTest().find("\"name\":\"test_counter\""), std::string::npos);
}

TEST_F(MetricsTest, kv_metric_desc_test)
{
    size_t count = 0;
    auto descs = metrics::GetKvMetricDescs(count);
    ASSERT_NE(descs, nullptr);
    ASSERT_LE(count, static_cast<size_t>(metrics::KvMetricId::KV_METRIC_END));
    std::set<uint16_t> ids;
    for (size_t i = 0; i < count; ++i) {
        EXPECT_LT(descs[i].id, static_cast<uint16_t>(metrics::KvMetricId::KV_METRIC_END));
        EXPECT_TRUE(ids.emplace(descs[i].id).second);
        EXPECT_NE(descs[i].name, nullptr);
        EXPECT_NE(descs[i].unit, nullptr);
    }
}

TEST_F(MetricsTest, kv_metric_name_unique_test)
{
    size_t count = 0;
    auto descs = metrics::GetKvMetricDescs(count);
    std::set<std::string> names;
    for (size_t i = 0; i < count; ++i) {
        EXPECT_TRUE(names.emplace(descs[i].name).second);
    }
}

TEST_F(MetricsTest, kv_metric_id_mapping_test)
{
    DS_ASSERT_OK(metrics::InitKvMetrics());
    METRIC_INC(metrics::KvMetricId::CLIENT_PUT_REQUEST_TOTAL);
    metrics::GetGauge(static_cast<uint16_t>(metrics::KvMetricId::WORKER_ALLOCATED_MEMORY_SIZE))
        .Set(10);
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_NE(summary.find(ScalarMetricJson("client_put_request_total", 1, 1)), std::string::npos);
    EXPECT_NE(summary.find(ScalarMetricJson("worker_allocated_memory_size", 10, 10)), std::string::npos);
}

TEST_F(MetricsTest, client_ub_lifecycle_count_reports_window_peak_test)
{
    InitKvMetricsForTest();
    metrics::AddClientUbHoldingCount(1);
    metrics::AddClientUbHoldingCount(4);
    metrics::AddClientUbHoldingCount(-3);
    EXPECT_EQ(metrics::GetAndResetClientUbHoldingPeakCount(), 5);

    // A count which remains live across the reset is the following window's baseline.
    EXPECT_EQ(metrics::GetAndResetClientUbHoldingPeakCount(), 2);
    metrics::AddClientUbHoldingCount(-2);
    EXPECT_EQ(metrics::GetAndResetClientUbHoldingPeakCount(), 2);

    metrics::AddClientUbReleasingCount(3);
    metrics::AddClientUbReleasingCount(-2);
    metrics::AddClientUbReleasingCount(5);
    EXPECT_EQ(metrics::GetAndResetClientUbReleasingPeakCount(), 6);
}

TEST_F(MetricsTest, kv_event_metrics_counter_test)
{
    InitKvMetricsForTest();
    METRIC_ADD(metrics::KvMetricId::WORKER_KV_EVENT_PUBLISHED_BATCHES_TOTAL, 2);
    METRIC_ADD(metrics::KvMetricId::WORKER_KV_EVENT_PUBLISHED_EVENTS_TOTAL, 3);
    METRIC_ADD(metrics::KvMetricId::WORKER_KV_EVENT_DROPPED_TOTAL, 4);
    METRIC_ADD(metrics::KvMetricId::WORKER_KV_EVENT_SKIPPED_UNPARSED_KEYS_TOTAL, 5);

    auto summary = metrics::DumpSummaryForTest();
    EXPECT_NE(summary.find(ScalarMetricJson("worker_kv_event_published_batches_total", 2, 2)), std::string::npos);
    EXPECT_NE(summary.find(ScalarMetricJson("worker_kv_event_published_events_total", 3, 3)), std::string::npos);
    EXPECT_NE(summary.find(ScalarMetricJson("worker_kv_event_dropped_total", 4, 4)), std::string::npos);
    EXPECT_NE(summary.find(ScalarMetricJson("worker_kv_event_skipped_unparsed_keys_total", 5, 5)),
              std::string::npos);
}

TEST_F(MetricsTest, coordinator_metric_desc_test)
{
    size_t count = 0;
    auto descs = metrics::GetKvMetricDescs(count);
    ASSERT_NE(descs, nullptr);
    static const struct {
        metrics::KvMetricId id;
        const char *name;
        metrics::MetricType type;
        const char *unit;
    } coordinatorMetrics[] = {
        { metrics::KvMetricId::COORDINATOR_RPC_PUT_REQUEST_TOTAL, "coordinator_rpc_put_request_total",
          metrics::MetricType::COUNTER, "count" },
        { metrics::KvMetricId::COORDINATOR_RPC_RANGE_REQUEST_TOTAL, "coordinator_rpc_range_request_total",
          metrics::MetricType::COUNTER, "count" },
        { metrics::KvMetricId::COORDINATOR_RPC_DELETE_RANGE_REQUEST_TOTAL,
          "coordinator_rpc_delete_range_request_total", metrics::MetricType::COUNTER, "count" },
        { metrics::KvMetricId::COORDINATOR_RPC_WATCH_RANGE_REQUEST_TOTAL,
          "coordinator_rpc_watch_range_request_total", metrics::MetricType::COUNTER, "count" },
        { metrics::KvMetricId::COORDINATOR_RPC_CANCEL_WATCH_REQUEST_TOTAL,
          "coordinator_rpc_cancel_watch_request_total", metrics::MetricType::COUNTER, "count" },
        { metrics::KvMetricId::COORDINATOR_RPC_KEEP_ALIVE_REQUEST_TOTAL,
          "coordinator_rpc_keep_alive_request_total", metrics::MetricType::COUNTER, "count" },
        { metrics::KvMetricId::COORDINATOR_RPC_GET_COORDINATOR_ID_REQUEST_TOTAL,
          "coordinator_rpc_get_coordinator_id_request_total", metrics::MetricType::COUNTER, "count" },
        { metrics::KvMetricId::COORDINATOR_RPC_REPORT_TOPOLOGY_RECOVERY_CANDIDATE_REQUEST_TOTAL,
          "coordinator_rpc_report_topology_recovery_candidate_request_total", metrics::MetricType::COUNTER, "count" },
        { metrics::KvMetricId::COORDINATOR_RPC_GET_CLUSTER_RAW_SNAPSHOT_REQUEST_TOTAL,
          "coordinator_rpc_get_cluster_raw_snapshot_request_total", metrics::MetricType::COUNTER, "count" },
        { metrics::KvMetricId::COORDINATOR_RPC_EXCHANGE_BOOTSTRAP_OBSERVATION_REQUEST_TOTAL,
          "coordinator_rpc_exchange_bootstrap_observation_request_total", metrics::MetricType::COUNTER, "count" },
        { metrics::KvMetricId::COORDINATOR_RPC_ENSURE_LEADER_MEMBERSHIP_REQUEST_TOTAL,
          "coordinator_rpc_ensure_leader_membership_request_total", metrics::MetricType::COUNTER, "count" },
        { metrics::KvMetricId::COORDINATOR_RPC_REPORT_WORKER_LIVENESS_REQUEST_TOTAL,
          "coordinator_rpc_report_worker_liveness_request_total", metrics::MetricType::COUNTER, "count" },
        { metrics::KvMetricId::COORDINATOR_WATCH_NOTIFICATION_SENT_BATCHES_TOTAL,
          "coordinator_watch_notification_sent_batches_total", metrics::MetricType::COUNTER, "count" },
        { metrics::KvMetricId::COORDINATOR_WATCH_NOTIFICATION_SENT_EVENTS_TOTAL,
          "coordinator_watch_notification_sent_events_total", metrics::MetricType::COUNTER, "count" },
        { metrics::KvMetricId::COORDINATOR_WATCH_NOTIFICATION_SENT_BYTES_TOTAL,
          "coordinator_watch_notification_sent_bytes_total", metrics::MetricType::COUNTER, "bytes" },
        { metrics::KvMetricId::COORDINATOR_WATCH_RPC_LATENCY, "coordinator_watch_rpc_latency",
          metrics::MetricType::HISTOGRAM, "us" },
        { metrics::KvMetricId::COORDINATOR_WATCH_RPC_FAILURE_TOTAL, "coordinator_watch_rpc_failure_total",
          metrics::MetricType::COUNTER, "count" },
        { metrics::KvMetricId::COORDINATOR_WATCH_CHANNELS, "coordinator_watch_channels",
          metrics::MetricType::GAUGE, "count" },
        { metrics::KvMetricId::COORDINATOR_WATCH_FAN_OUT_EVENTS_TOTAL, "coordinator_watch_fan_out_events_total",
          metrics::MetricType::COUNTER, "count" },
        { metrics::KvMetricId::COORDINATOR_WATCH_NOTIFICATION_INFLIGHT_REQUESTS,
          "coordinator_watch_notification_inflight_requests", metrics::MetricType::GAUGE, "count" },
        { metrics::KvMetricId::COORDINATOR_WATCH_NOTIFICATION_INFLIGHT_BYTES,
          "coordinator_watch_notification_inflight_bytes", metrics::MetricType::GAUGE, "bytes" },
        { metrics::KvMetricId::COORDINATOR_WATCH_PROBE_INFLIGHT_REQUESTS,
          "coordinator_watch_probe_inflight_requests", metrics::MetricType::GAUGE, "count" },
        { metrics::KvMetricId::COORDINATOR_WATCH_PROBE_INFLIGHT_BYTES,
          "coordinator_watch_probe_inflight_bytes", metrics::MetricType::GAUGE, "bytes" },
    };
    for (size_t i = 0; i < sizeof(coordinatorMetrics) / sizeof(coordinatorMetrics[0]); ++i) {
        const auto wantId = static_cast<uint16_t>(coordinatorMetrics[i].id);
        const auto *desc = std::find_if(descs, descs + count,
            [wantId](const metrics::MetricDesc &d) { return d.id == wantId; });
        ASSERT_NE(desc, descs + count) << "coordinator metric id " << wantId << " not found";
        EXPECT_STREQ(desc->name, coordinatorMetrics[i].name);
        EXPECT_EQ(desc->type, coordinatorMetrics[i].type);
        EXPECT_STREQ(desc->unit, coordinatorMetrics[i].unit);
    }
}

TEST_F(MetricsTest, coordinator_metric_counter_test)
{
    InitKvMetricsForTest();
    METRIC_ADD(metrics::KvMetricId::COORDINATOR_RPC_PUT_REQUEST_TOTAL, 2);
    METRIC_ADD(metrics::KvMetricId::COORDINATOR_WATCH_NOTIFICATION_SENT_EVENTS_TOTAL, 3);
    METRIC_ADD(metrics::KvMetricId::COORDINATOR_WATCH_NOTIFICATION_SENT_BYTES_TOTAL, 5);
    METRIC_ADD(metrics::KvMetricId::COORDINATOR_WATCH_FAN_OUT_EVENTS_TOTAL, 7);

    auto summary = metrics::DumpSummaryForTest();
    EXPECT_NE(summary.find(ScalarMetricJson("coordinator_rpc_put_request_total", 2, 2)), std::string::npos);
    EXPECT_NE(summary.find(ScalarMetricJson("coordinator_watch_notification_sent_events_total", 3, 3)),
              std::string::npos);
    EXPECT_NE(summary.find(ScalarMetricJson("coordinator_watch_notification_sent_bytes_total", 5, 5)),
              std::string::npos);
    EXPECT_NE(summary.find(ScalarMetricJson("coordinator_watch_fan_out_events_total", 7, 7)), std::string::npos);
}

TEST_F(MetricsTest, kv_metric_urma_id_layout_test)
{
    size_t count = 0;
    auto descs = metrics::GetKvMetricDescs(count);
    ASSERT_NE(descs, nullptr);
    ASSERT_LE(count, static_cast<size_t>(metrics::KvMetricId::KV_METRIC_END));
    ASSERT_GT(count, static_cast<size_t>(metrics::KvMetricId::WORKER_GET_POST_QUERY_META_PHASE_LATENCY));

    // Numeric metric ids are stable contract for log/JSON consumers that key by number.
    // The descs array is not densely indexed by id (id holes exist), so look up by id
    // instead of descs[id]. Do not hardcode stale numeric ids here: inserting KvMetricId values above
    // this block shifts all following ids and breaks consumers that key by number — prefer appending
    // new ids before KV_METRIC_END when possible.
    static const struct {
        metrics::KvMetricId id;
        const char *name;
    } kTailMetrics[] = {
        { metrics::KvMetricId::URMA_IMPORT_JFR, "urma_import_jfr" },
        { metrics::KvMetricId::URMA_INFLIGHT_WR_COUNT, "urma_inflight_wr_count" },
        { metrics::KvMetricId::URMA_NANOSLEEP_LATENCY, "urma_nanosleep_latency" },
        { metrics::KvMetricId::WORKER_RPC_REMOTE_GET_INBOUND_LATENCY, "worker_rpc_remote_get_inbound_latency" },
        { metrics::KvMetricId::WORKER_GET_THREADPOOL_QUEUE_LATENCY, "worker_get_threadpool_queue_latency" },
        { metrics::KvMetricId::WORKER_GET_THREADPOOL_EXEC_LATENCY, "worker_get_threadpool_exec_latency" },
        { metrics::KvMetricId::WORKER_GET_META_ADDR_HASHRING_LATENCY, "worker_get_meta_addr_hashring_latency" },
        { metrics::KvMetricId::WORKER_GET_POST_QUERY_META_PHASE_LATENCY, "worker_get_post_query_meta_phase_latency" },
        { metrics::KvMetricId::WORKER_INFLIGHT_REMOTE_GET_REQUEST, "worker_inflight_remote_get_request" },
        { metrics::KvMetricId::URMA_CONNECTION_SETUP_LATENCY, "urma_connection_setup_latency" },
        { metrics::KvMetricId::URMA_JETTY_CREATE_LATENCY, "urma_jetty_create_latency" },
        { metrics::KvMetricId::URMA_JETTY_RECREATE_LATENCY, "urma_jetty_recreate_latency" },
        { metrics::KvMetricId::CLIENT_EXIST_REQUEST_TOTAL, "client_exist_request_total" },
        { metrics::KvMetricId::CLIENT_EXIST_ERROR_TOTAL, "client_exist_error_total" },
        { metrics::KvMetricId::WORKER_PROCESS_EXIST_LATENCY, "worker_process_exist_latency" },
        { metrics::KvMetricId::CLIENT_PUT_SHM_WRITE_TOTAL_BYTES, "client_put_shm_write_total_bytes" },
        { metrics::KvMetricId::CLIENT_PUT_LOCAL_WRITE_TOTAL_BYTES, "client_put_local_write_total_bytes" },
        { metrics::KvMetricId::BRPC_CLIENT_REQ_FRAMEWORK_LATENCY, "brpc_client_req_framework_latency" },
        { metrics::KvMetricId::BRPC_REMOTE_PROCESSING_LATENCY, "brpc_remote_processing_latency" },
        { metrics::KvMetricId::BRPC_CLIENT_RSP_FRAMEWORK_LATENCY, "brpc_client_rsp_framework_latency" },
        { metrics::KvMetricId::BRPC_SERVER_REQ_QUEUE_LATENCY, "brpc_server_req_queue_latency" },
        { metrics::KvMetricId::BRPC_SERVER_EXEC_LATENCY, "brpc_server_exec_latency" },
        { metrics::KvMetricId::BRPC_SERVER_RSP_QUEUE_LATENCY, "brpc_server_rsp_queue_latency" },
        { metrics::KvMetricId::BRPC_RPC_E2E_LATENCY, "brpc_rpc_e2e_latency" },
        { metrics::KvMetricId::BRPC_RPC_NETWORK_RESIDUAL_LATENCY, "brpc_rpc_network_residual_latency" },
        { metrics::KvMetricId::WORKER_FROM_CLIENT_PUBLISH_SHM_TOTAL_BYTES, "worker_from_client_publish_shm_total_bytes" },
        { metrics::KvMetricId::WORKER_FROM_CLIENT_PUBLISH_LOCAL_TOTAL_BYTES, "worker_from_client_publish_local_total_bytes" },
        { metrics::KvMetricId::WORKER_FROM_CLIENT_PUBLISH_TCP_TOTAL_BYTES, "worker_from_client_publish_tcp_total_bytes" },
        { metrics::KvMetricId::WORKER_FROM_CLIENT_PUBLISH_URMA_TOTAL_BYTES, "worker_from_client_publish_urma_total_bytes" },
        { metrics::KvMetricId::CLIENT_GET_SHM_READ_TOTAL_BYTES, "client_get_shm_read_total_bytes" },
        { metrics::KvMetricId::CLIENT_EXIST_REDIRECT_TOTAL, "client_exist_redirect_total" },
        { metrics::KvMetricId::CLIENT_EXIST_CONNECTION_RETRY_TOTAL, "client_exist_connection_retry_total" },
        { metrics::KvMetricId::CLIENT_DIRECT_BATCH_GET_RPC_TOTAL, "client_direct_batch_get_rpc_total" },
        { metrics::KvMetricId::CLIENT_DIRECT_BATCH_GET_OBJECT_TOTAL, "client_direct_batch_get_object_total" },
        { metrics::KvMetricId::CLIENT_DIRECT_BATCH_GET_REPLICA_RETRY_TOTAL,
          "client_direct_batch_get_replica_retry_total" },
        { metrics::KvMetricId::CLIENT_DIRECT_BATCH_GET_UB_SPLIT_TOTAL, "client_direct_batch_get_ub_split_total" },
        { metrics::KvMetricId::CLIENT_DIRECT_BATCH_GET_TCP_FALLBACK_TOTAL,
          "client_direct_batch_get_tcp_fallback_total" },
        { metrics::KvMetricId::WORKER_TO_CLIENT_GET_SHM_TOTAL_BYTES, "worker_to_client_get_shm_total_bytes" },
        { metrics::KvMetricId::WORKER_TO_CLIENT_GET_URMA_TOTAL_BYTES, "worker_to_client_get_urma_total_bytes" },
        { metrics::KvMetricId::WORKER_SHM_REF_HARD_RECLAIM_TOTAL, "worker_shm_ref_hard_reclaim_total" },
        { metrics::KvMetricId::CLIENT_AMBIGUOUS_CREATE_CLEANUP_DROPPED_TOTAL,
          "client_ambiguous_create_cleanup_dropped_total" },
        { metrics::KvMetricId::WORKER_EVICT_PRETRIGGER_TOTAL, "worker_evict_pretrigger_total" },
        { metrics::KvMetricId::CLIENT_FAST_TRANSPORT_MEM_LIMIT, "client_fast_transport_mem_limit" },
        { metrics::KvMetricId::CLIENT_FAST_TRANSPORT_MEM_REAL_USAGE, "client_fast_transport_mem_real_usage" },
        { metrics::KvMetricId::CLIENT_UB_HOLDING_COUNT, "client_ub_holding_count" },
        { metrics::KvMetricId::CLIENT_UB_RELEASING_COUNT, "client_ub_releasing_count" },
        { metrics::KvMetricId::HIXL_D2RH_WRITE_REQUEST_TOTAL, "hixl_d2rh_write_request_total" },
        { metrics::KvMetricId::HIXL_RH2D_READ_LATENCY, "hixl_rh2d_read_latency" },
        { metrics::KvMetricId::WR_TOKEN_WAIT_US, "wr_token_wait_us" },
        { metrics::KvMetricId::WR_TOKEN_WAIT_FAILED_TOTAL, "wr_token_wait_failed_total" },
    };
    EXPECT_EQ(static_cast<uint16_t>(metrics::KvMetricId::CLIENT_DIRECT_BATCH_GET_RPC_TOTAL), 95u);
    EXPECT_EQ(static_cast<uint16_t>(metrics::KvMetricId::CLIENT_DIRECT_BATCH_GET_OBJECT_TOTAL), 96u);
    EXPECT_EQ(static_cast<uint16_t>(metrics::KvMetricId::CLIENT_DIRECT_BATCH_GET_REPLICA_RETRY_TOTAL), 97u);
    EXPECT_EQ(static_cast<uint16_t>(metrics::KvMetricId::CLIENT_DIRECT_BATCH_GET_UB_SPLIT_TOTAL), 98u);
    EXPECT_EQ(static_cast<uint16_t>(metrics::KvMetricId::CLIENT_DIRECT_BATCH_GET_TCP_FALLBACK_TOTAL), 99u);
    // Lock the worker_to_client_get_* numeric IDs: TCP reuses id 20, SHM/URMA are appended at 141/142.
    // These ids are a stable contract for log/JSON consumers; drifting them breaks cross-version ops config.
    EXPECT_EQ(static_cast<uint16_t>(metrics::KvMetricId::WORKER_TO_CLIENT_GET_TCP_TOTAL_BYTES), 20u);
    EXPECT_EQ(static_cast<uint16_t>(metrics::KvMetricId::WORKER_TO_CLIENT_GET_SHM_TOTAL_BYTES), 141u);
    EXPECT_EQ(static_cast<uint16_t>(metrics::KvMetricId::WORKER_TO_CLIENT_GET_URMA_TOTAL_BYTES), 142u);
    EXPECT_EQ(static_cast<uint16_t>(metrics::KvMetricId::CLIENT_AMBIGUOUS_CREATE_CLEANUP_DROPPED_TOTAL), 144u);
    EXPECT_EQ(static_cast<uint16_t>(metrics::KvMetricId::WORKER_EVICT_PRETRIGGER_TOTAL), 145u);
    EXPECT_EQ(static_cast<uint16_t>(metrics::KvMetricId::HIXL_D2RH_WRITE_REQUEST_TOTAL), 150u);
    EXPECT_EQ(static_cast<uint16_t>(metrics::KvMetricId::HIXL_RH2D_READ_LATENCY), 157u);
    EXPECT_EQ(static_cast<uint16_t>(metrics::KvMetricId::WR_TOKEN_WAIT_US), 158u);
    EXPECT_EQ(static_cast<uint16_t>(metrics::KvMetricId::WR_TOKEN_WAIT_FAILED_TOTAL), 159u);
    EXPECT_EQ(static_cast<uint16_t>(metrics::KvMetricId::KV_METRIC_END), 160u);
    for (size_t k = 0; k < sizeof(kTailMetrics) / sizeof(kTailMetrics[0]); ++k) {
        const auto wantId = static_cast<uint16_t>(kTailMetrics[k].id);
        const auto *desc = std::find_if(descs, descs + count,
            [wantId](const metrics::MetricDesc &d) { return d.id == wantId; });
        ASSERT_NE(desc, descs + count) << "metric id " << wantId << " (" << kTailMetrics[k].name << ") not found";
        EXPECT_STREQ(desc->name, kTailMetrics[k].name);
        if (wantId >= static_cast<uint16_t>(metrics::KvMetricId::CLIENT_DIRECT_BATCH_GET_RPC_TOTAL)
            && wantId <= static_cast<uint16_t>(metrics::KvMetricId::CLIENT_DIRECT_BATCH_GET_TCP_FALLBACK_TOTAL)) {
            EXPECT_EQ(desc->type, metrics::MetricType::COUNTER);
            EXPECT_STREQ(desc->unit, "count");
        }
    }
    // worker_to_client_get_* are byte counters, not count counters.
    for (auto id : { metrics::KvMetricId::WORKER_TO_CLIENT_GET_TCP_TOTAL_BYTES,
                     metrics::KvMetricId::WORKER_TO_CLIENT_GET_SHM_TOTAL_BYTES,
                     metrics::KvMetricId::WORKER_TO_CLIENT_GET_URMA_TOTAL_BYTES }) {
        const auto wantId = static_cast<uint16_t>(id);
        const auto *desc = std::find_if(descs, descs + count,
            [wantId](const metrics::MetricDesc &d) { return d.id == wantId; });
        ASSERT_NE(desc, descs + count);
        EXPECT_EQ(desc->type, metrics::MetricType::COUNTER);
        EXPECT_STREQ(desc->unit, "bytes");
    }
}

TEST_F(MetricsTest, kv_metric_helper_inc_test)
{
    DS_ASSERT_OK(metrics::InitKvMetrics());
    METRIC_INC(metrics::KvMetricId::CLIENT_PUT_REQUEST_TOTAL);
    METRIC_ADD(metrics::KvMetricId::CLIENT_PUT_REQUEST_TOTAL, 6);
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_NE(summary.find(ScalarMetricJson("client_put_request_total", 7, 7)), std::string::npos);
}

TEST_F(MetricsTest, kv_metric_helper_timer_test)
{
    DS_ASSERT_OK(metrics::InitKvMetrics());
    metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::CLIENT_RPC_GET_LATENCY)).Observe(10);
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_NE(summary.find("\"name\":\"client_rpc_get_latency\""), std::string::npos);
    EXPECT_NE(summary.find("\"count\":1"), std::string::npos);
}

TEST_F(MetricsTest, kv_metric_error_if_test)
{
    DS_ASSERT_OK(metrics::InitKvMetrics());
    METRIC_ERROR_IF(false, metrics::KvMetricId::CLIENT_GET_ERROR_TOTAL);
    METRIC_ERROR_IF(true, metrics::KvMetricId::CLIENT_GET_ERROR_TOTAL);
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_NE(summary.find(ScalarMetricJson("client_get_error_total", 1, 1)), std::string::npos);
}

TEST_F(MetricsTest, kv_metrics_init_idempotent_test)
{
    DS_ASSERT_OK(metrics::InitKvMetrics());
    METRIC_INC(metrics::KvMetricId::CLIENT_GET_REQUEST_TOTAL);
    DS_ASSERT_OK(metrics::InitKvMetrics());
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_NE(summary.find(ScalarMetricJson("client_get_request_total", 1, 1)), std::string::npos);
}

TEST_F(MetricsTest, client_put_metrics_counter_test)
{
    InitKvMetricsForTest();
    METRIC_INC(metrics::KvMetricId::CLIENT_PUT_REQUEST_TOTAL);
    EXPECT_NE(metrics::DumpSummaryForTest().find(ScalarMetricJson("client_put_request_total", 1, 1)),
              std::string::npos);
}

TEST_F(MetricsTest, client_put_metrics_error_counter_test)
{
    InitKvMetricsForTest();
    METRIC_ERROR_IF(true, metrics::KvMetricId::CLIENT_PUT_ERROR_TOTAL);
    EXPECT_NE(metrics::DumpSummaryForTest().find(ScalarMetricJson("client_put_error_total", 1, 1)), std::string::npos);
}

TEST_F(MetricsTest, client_get_metrics_counter_test)
{
    InitKvMetricsForTest();
    METRIC_INC(metrics::KvMetricId::CLIENT_GET_REQUEST_TOTAL);
    EXPECT_NE(metrics::DumpSummaryForTest().find(ScalarMetricJson("client_get_request_total", 1, 1)),
              std::string::npos);
}

TEST_F(MetricsTest, client_get_metrics_error_counter_test)
{
    InitKvMetricsForTest();
    METRIC_ERROR_IF(true, metrics::KvMetricId::CLIENT_GET_ERROR_TOTAL);
    EXPECT_NE(metrics::DumpSummaryForTest().find(ScalarMetricJson("client_get_error_total", 1, 1)), std::string::npos);
}

TEST_F(MetricsTest, client_rpc_create_metrics_latency_test)
{
    InitKvMetricsForTest();
    metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::CLIENT_RPC_CREATE_LATENCY)).Observe(10);
    EXPECT_NE(metrics::DumpSummaryForTest().find("\"name\":\"client_rpc_create_latency\""), std::string::npos);
}

TEST_F(MetricsTest, client_rpc_publish_metrics_latency_test)
{
    InitKvMetricsForTest();
    metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::CLIENT_RPC_PUBLISH_LATENCY)).Observe(10);
    EXPECT_NE(metrics::DumpSummaryForTest().find("\"name\":\"client_rpc_publish_latency\""), std::string::npos);
}

TEST_F(MetricsTest, client_rpc_get_metrics_latency_test)
{
    InitKvMetricsForTest();
    metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::CLIENT_RPC_GET_LATENCY)).Observe(10);
    EXPECT_NE(metrics::DumpSummaryForTest().find("\"name\":\"client_rpc_get_latency\""), std::string::npos);
}

TEST_F(MetricsTest, worker_process_create_metrics_latency_test)
{
    InitKvMetricsForTest();
    metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::WORKER_PROCESS_CREATE_LATENCY)).Observe(10);
    EXPECT_NE(metrics::DumpSummaryForTest().find("\"name\":\"worker_process_create_latency\""), std::string::npos);
}

TEST_F(MetricsTest, worker_process_publish_metrics_latency_test)
{
    InitKvMetricsForTest();
    metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::WORKER_PROCESS_PUBLISH_LATENCY)).Observe(10);
    EXPECT_NE(metrics::DumpSummaryForTest().find("\"name\":\"worker_process_publish_latency\""), std::string::npos);
}

TEST_F(MetricsTest, worker_process_get_metrics_latency_test)
{
    InitKvMetricsForTest();
    metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::WORKER_PROCESS_GET_LATENCY)).Observe(10);
    EXPECT_NE(metrics::DumpSummaryForTest().find("\"name\":\"worker_process_get_latency\""), std::string::npos);
}

TEST_F(MetricsTest, worker_create_meta_metrics_latency_test)
{
    InitKvMetricsForTest();
    metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::WORKER_RPC_CREATE_META_LATENCY)).Observe(10);
    EXPECT_NE(metrics::DumpSummaryForTest().find("\"name\":\"worker_rpc_create_meta_latency\""), std::string::npos);
}

TEST_F(MetricsTest, worker_query_meta_metrics_latency_test)
{
    InitKvMetricsForTest();
    metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::WORKER_RPC_QUERY_META_LATENCY)).Observe(10);
    EXPECT_NE(metrics::DumpSummaryForTest().find("\"name\":\"worker_rpc_query_meta_latency\""), std::string::npos);
}

TEST_F(MetricsTest, worker_remote_get_metrics_latency_test)
{
    InitKvMetricsForTest();
    metrics::GetHistogram(
        static_cast<uint16_t>(metrics::KvMetricId::WORKER_RPC_REMOTE_GET_OUTBOUND_LATENCY)).Observe(10);
    EXPECT_NE(metrics::DumpSummaryForTest().find("\"name\":\"worker_rpc_remote_get_outbound_latency\""),
              std::string::npos);
}

TEST_F(MetricsTest, transport_bytes_test)
{
    InitKvMetricsForTest();
    METRIC_ADD(metrics::KvMetricId::CLIENT_PUT_URMA_WRITE_TOTAL_BYTES, 11);
    METRIC_ADD(metrics::KvMetricId::CLIENT_PUT_TCP_WRITE_TOTAL_BYTES, 13);
    METRIC_ADD(metrics::KvMetricId::CLIENT_GET_URMA_READ_TOTAL_BYTES, 17);
    METRIC_ADD(metrics::KvMetricId::CLIENT_GET_TCP_READ_TOTAL_BYTES, 19);
    METRIC_ADD(metrics::KvMetricId::WORKER_TO_CLIENT_GET_TCP_TOTAL_BYTES, 23);
    METRIC_ADD(metrics::KvMetricId::WORKER_TO_CLIENT_GET_SHM_TOTAL_BYTES, 29);
    METRIC_ADD(metrics::KvMetricId::WORKER_TO_CLIENT_GET_URMA_TOTAL_BYTES, 31);
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_NE(summary.find(ScalarMetricJson("client_put_urma_write_total_bytes", 11, 11)), std::string::npos);
    EXPECT_NE(summary.find(ScalarMetricJson("client_put_tcp_write_total_bytes", 13, 13)), std::string::npos);
    EXPECT_NE(summary.find(ScalarMetricJson("client_get_urma_read_total_bytes", 17, 17)), std::string::npos);
    EXPECT_NE(summary.find(ScalarMetricJson("client_get_tcp_read_total_bytes", 19, 19)), std::string::npos);
    EXPECT_NE(summary.find(ScalarMetricJson("worker_to_client_get_tcp_total_bytes", 23, 23)), std::string::npos);
    EXPECT_NE(summary.find(ScalarMetricJson("worker_to_client_get_shm_total_bytes", 29, 29)), std::string::npos);
    EXPECT_NE(summary.find(ScalarMetricJson("worker_to_client_get_urma_total_bytes", 31, 31)), std::string::npos);
}

TEST_F(MetricsTest, no_sensitive_data_test)
{
    InitKvMetricsForTest();
    METRIC_INC(metrics::KvMetricId::CLIENT_PUT_REQUEST_TOTAL);
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_EQ(summary.find("token"), std::string::npos);
    EXPECT_EQ(summary.find("secret"), std::string::npos);
    EXPECT_EQ(summary.find("access_key"), std::string::npos);
    EXPECT_EQ(summary.find("object_key"), std::string::npos);
}

TEST_F(MetricsTest, multi_client_put_metrics_test)
{
    InitKvMetricsForTest();
    const int threads = 8;
    const int loops = 1000;
    std::vector<std::thread> workers;
    for (int i = 0; i < threads; ++i) {
        workers.emplace_back([&] {
            for (int j = 0; j < loops; ++j) {
                METRIC_INC(metrics::KvMetricId::CLIENT_PUT_REQUEST_TOTAL);
            }
        });
    }
    for (auto &worker : workers) {
        worker.join();
    }
    EXPECT_NE(metrics::DumpSummaryForTest().find(ScalarMetricJson("client_put_request_total", 8000, 8000)),
              std::string::npos);
}

TEST_F(MetricsTest, multi_client_get_metrics_test)
{
    InitKvMetricsForTest();
    const int threads = 8;
    const int loops = 1000;
    std::vector<std::thread> workers;
    for (int i = 0; i < threads; ++i) {
        workers.emplace_back([&] {
            for (int j = 0; j < loops; ++j) {
                METRIC_INC(metrics::KvMetricId::CLIENT_GET_REQUEST_TOTAL);
            }
        });
    }
    for (auto &worker : workers) {
        worker.join();
    }
    EXPECT_NE(metrics::DumpSummaryForTest().find(ScalarMetricJson("client_get_request_total", 8000, 8000)),
              std::string::npos);
}

TEST_F(MetricsTest, mixed_put_get_metrics_test)
{
    InitKvMetricsForTest();
    for (int i = 0; i < 100; ++i) {
        METRIC_INC(metrics::KvMetricId::CLIENT_PUT_REQUEST_TOTAL);
        METRIC_INC(metrics::KvMetricId::CLIENT_GET_REQUEST_TOTAL);
    }
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_NE(summary.find(ScalarMetricJson("client_put_request_total", 100, 100)), std::string::npos);
    EXPECT_NE(summary.find(ScalarMetricJson("client_get_request_total", 100, 100)), std::string::npos);
}

TEST_F(MetricsTest, business_writer_race_test)
{
    InitKvMetricsForTest();
    std::atomic<bool> exit{ false };
    std::thread worker([&] {
        while (!exit.load()) {
            METRIC_INC(metrics::KvMetricId::CLIENT_PUT_REQUEST_TOTAL);
            METRIC_INC(metrics::KvMetricId::CLIENT_GET_REQUEST_TOTAL);
            metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::CLIENT_RPC_GET_LATENCY)).Observe(1);
        }
    });
    for (int i = 0; i < 20; ++i) {
        (void)metrics::DumpSummaryForTest();
    }
    exit = true;
    worker.join();
}

TEST_F(MetricsTest, kv_metrics_mset_success_test)
{
    InitKvMetricsForTest();
    METRIC_INC(metrics::KvMetricId::CLIENT_PUT_REQUEST_TOTAL);
    EXPECT_NE(metrics::DumpSummaryForTest().find(ScalarMetricJson("client_put_request_total", 1, 1)),
              std::string::npos);
}

TEST_F(MetricsTest, kv_metrics_mget_success_test)
{
    InitKvMetricsForTest();
    METRIC_INC(metrics::KvMetricId::CLIENT_GET_REQUEST_TOTAL);
    EXPECT_NE(metrics::DumpSummaryForTest().find(ScalarMetricJson("client_get_request_total", 1, 1)),
              std::string::npos);
}

TEST_F(MetricsTest, kv_metrics_mset_error_test)
{
    InitKvMetricsForTest();
    METRIC_INC(metrics::KvMetricId::CLIENT_PUT_ERROR_TOTAL);
    EXPECT_NE(metrics::DumpSummaryForTest().find(ScalarMetricJson("client_put_error_total", 1, 1)),
              std::string::npos);
}

TEST_F(MetricsTest, kv_metrics_mget_error_test)
{
    InitKvMetricsForTest();
    METRIC_INC(metrics::KvMetricId::CLIENT_GET_ERROR_TOTAL);
    EXPECT_NE(metrics::DumpSummaryForTest().find(ScalarMetricJson("client_get_error_total", 1, 1)),
              std::string::npos);
}

TEST_F(MetricsTest, kv_metrics_create_meta_test)
{
    InitKvMetricsForTest();
    metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::WORKER_RPC_CREATE_META_LATENCY)).Observe(10);
    EXPECT_NE(metrics::DumpSummaryForTest()
                  .find(HistogramMetricJson("worker_rpc_create_meta_latency", 1, 10, 10, 10, 10, 10, 1, 10, 10, 10, 10,
                                          10)),
              std::string::npos);
}

TEST_F(MetricsTest, kv_metrics_query_meta_test)
{
    InitKvMetricsForTest();
    metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::WORKER_RPC_QUERY_META_LATENCY)).Observe(10);
    EXPECT_NE(metrics::DumpSummaryForTest()
                  .find(HistogramMetricJson("worker_rpc_query_meta_latency", 1, 10, 10, 10, 10, 10, 1, 10, 10, 10, 10,
                                          10)),
              std::string::npos);
}

TEST_F(MetricsTest, kv_metrics_remote_get_test)
{
    InitKvMetricsForTest();
    metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::WORKER_RPC_REMOTE_GET_OUTBOUND_LATENCY))
        .Observe(10);
    EXPECT_NE(metrics::DumpSummaryForTest()
                  .find(HistogramMetricJson("worker_rpc_remote_get_outbound_latency", 1, 10, 10, 10, 10, 10, 1, 10, 10,
                                          10, 10, 10)),
              std::string::npos);
}

TEST_F(MetricsTest, kv_metrics_urma_path_test)
{
    InitKvMetricsForTest();
    METRIC_ADD(metrics::KvMetricId::CLIENT_GET_URMA_READ_TOTAL_BYTES, 32);
    metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::URMA_WRITE_LATENCY)).Observe(10);
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_NE(summary.find(ScalarMetricJson("client_get_urma_read_total_bytes", 32, 32)), std::string::npos);
    EXPECT_NE(summary.find(HistogramMetricJson("urma_write_latency", 1, 10, 10, 10, 10, 10, 1, 10, 10, 10, 10,
                                                 10)),
              std::string::npos);
}

TEST_F(MetricsTest, kv_metrics_tcp_fallback_test)
{
    InitKvMetricsForTest();
    METRIC_ADD(metrics::KvMetricId::CLIENT_GET_TCP_READ_TOTAL_BYTES, 64);
    metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::WORKER_TCP_WRITE_LATENCY)).Observe(10);
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_NE(summary.find(ScalarMetricJson("client_get_tcp_read_total_bytes", 64, 64)), std::string::npos);
    EXPECT_NE(
        summary.find(HistogramMetricJson("worker_tcp_write_latency", 1, 10, 10, 10, 10, 10, 1, 10, 10, 10, 10, 10)),
        std::string::npos);
}

TEST_F(MetricsTest, kv_metrics_summary_format_test)
{
    InitKvMetricsForTest();
    METRIC_INC(metrics::KvMetricId::CLIENT_PUT_REQUEST_TOTAL);
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_EQ(summary.find("{\"event\":\"metrics_summary\""), 0ul);
    EXPECT_EQ(summary.find('\n'), std::string::npos);
    EXPECT_NE(summary.find(ScalarMetricJson("client_put_request_total", 1, 1)), std::string::npos);
    EXPECT_EQ(summary.find("\"trace_id\":"), std::string::npos);
    EXPECT_EQ(summary.find('|'), std::string::npos);
    EXPECT_EQ(summary.find("type="), std::string::npos);
    EXPECT_EQ(summary.find("unit="), std::string::npos);
}

// With JSON monitoring fixed on, Tick still emits kv metrics through kv_metrics.log when log_monitor is off.
TEST_F(MetricsTest, kv_metrics_tick_json_only_test)
{
    FLAGS_log_monitor = false;
    const std::string filePath = FLAGS_log_dir + "/" + KV_METRICS_LOG_NAME + ".log";
    (void)DeleteFile(filePath);
    InitKvMetricsForTest();
    FLAGS_log_monitor_interval_ms = 0;
    METRIC_INC(metrics::KvMetricId::CLIENT_PUT_REQUEST_TOTAL);
    metrics::Tick();
    constexpr int retryTimes = 30;
    ASSERT_TRUE(Retry([&filePath]() {
        return FileContains(filePath, "\"name\":\"client_put_request_total\"");
    }, retryTimes, std::chrono::milliseconds(100)));
}

TEST_F(MetricsTest, client_ub_lifecycle_metrics_remain_enabled_in_json_only_mode_test)
{
    FLAGS_log_monitor = false;
    EXPECT_FALSE(metrics::IsClientUbLifecycleMetricsEnabled());
    InitKvMetricsForTest();
    EXPECT_TRUE(metrics::IsClientUbLifecycleMetricsEnabled());
}

TEST_F(MetricsTest, kv_metrics_long_running_test)
{
    InitKvMetricsForTest();
    for (int i = 0; i < 100; ++i) {
        METRIC_INC(metrics::KvMetricId::CLIENT_PUT_REQUEST_TOTAL);
        (void)metrics::DumpSummaryForTest();
    }
    EXPECT_NE(metrics::DumpSummaryForTest().find(ScalarMetricJson("client_put_request_total", 100, 0)),
              std::string::npos);
}

TEST_F(MetricsTest, kv_metrics_high_qps_test)
{
    InitKvMetricsForTest();
    const int threads = 16;
    const int loops = 1000;
    std::vector<std::thread> workers;
    for (int i = 0; i < threads; ++i) {
        workers.emplace_back([&] {
            for (int j = 0; j < loops; ++j) {
                METRIC_INC(metrics::KvMetricId::CLIENT_PUT_REQUEST_TOTAL);
                METRIC_INC(metrics::KvMetricId::CLIENT_GET_REQUEST_TOTAL);
            }
        });
    }
    for (auto &worker : workers) {
        worker.join();
    }
    auto summary = metrics::DumpSummaryForTest();
    EXPECT_NE(summary.find(ScalarMetricJson("client_put_request_total", 16000, 16000)), std::string::npos);
    EXPECT_NE(summary.find(ScalarMetricJson("client_get_request_total", 16000, 16000)), std::string::npos);
}

TEST_F(MetricsTest, kv_metrics_print_summary_test)
{
    InitKvMetricsForTest();
    METRIC_INC(metrics::KvMetricId::CLIENT_PUT_REQUEST_TOTAL);
    metrics::PrintSummary();
    EXPECT_NE(metrics::DumpSummaryForTest().find(ScalarMetricJson("client_put_request_total", 1, 0)),
              std::string::npos);
}

// WrapJsonWithPodCluster prepends pod_name/cluster_name as the first top-level fields of a
// metrics_summary body, without re-serializing the rest. Labels are JSON-escaped so a pod name
// containing a quote/backslash still yields valid JSON.

TEST_F(MetricsTest, client_metrics_summary_uses_json_log_without_info)
{
    FLAGS_log_monitor = true;
    const std::string filePath = FLAGS_log_dir + "/" + KV_METRICS_LOG_NAME + ".log";
    (void)DeleteFile(filePath);
    InitKvMetricsForTest();
    METRIC_INC(metrics::KvMetricId::CLIENT_PUT_REQUEST_TOTAL);

    testing::internal::CaptureStderr();
    metrics::PrintSummary();
    auto output = testing::internal::GetCapturedStderr();

    EXPECT_EQ(output.find("{\"event\":\"metrics_summary\""), std::string::npos) << output;
    constexpr int retryTimes = 30;
    ASSERT_TRUE(Retry([&filePath]() {
        return FileContains(filePath, "\"event\":\"metrics_summary\"") &&
               FileContains(filePath, "\"name\":\"client_put_request_total\"");
    }, retryTimes, std::chrono::milliseconds(100)));
}

TEST_F(MetricsTest, client_metrics_summary_uses_info_when_json_exporter_is_unavailable)
{
    FLAGS_log_monitor = true;
    InitKvMetricsForTest();
    metrics::ResetKvMetricsExporterForTest();
    METRIC_INC(metrics::KvMetricId::CLIENT_PUT_REQUEST_TOTAL);

    testing::internal::CaptureStderr();
    metrics::PrintSummary();
    auto output = testing::internal::GetCapturedStderr();

    EXPECT_NE(output.find("{\"event\":\"metrics_summary\""), std::string::npos) << output;
    EXPECT_NE(output.find("\"name\":\"client_put_request_total\""), std::string::npos) << output;
}

TEST_F(MetricsTest, wrap_with_pod_cluster_prepends_labels)
{
    const std::string body = R"({"event":"metrics_summary","cycle":1})";
    const std::string timestamp = "2023-06-02T14:58:32.081156";
    const auto wrapped = WrapJsonWithPodCluster(body, "worker_0", "recs", timestamp);
    EXPECT_EQ(wrapped, R"({"time":"2023-06-02T14:58:32.081156","pod_name":"worker_0","cluster_name":"recs",)" +
                      body.substr(1));
    EXPECT_TRUE(wrapped.find("{\"time\":\"2023-06-02T14:58:32.081156\",\"pod_name\":\"worker_0\",\"cluster_name\":") ==
                0);
    // Non-JSON input is returned unchanged.
    EXPECT_EQ(WrapJsonWithPodCluster("not json", "p", "c", timestamp), "not json");
    EXPECT_EQ(WrapJsonWithPodCluster("", "p", "c", timestamp), "");
    // Labels are JSON-escaped by the JSON library, including all control characters.
    const auto escaped = WrapJsonWithPodCluster(body, std::string(R"(a"b\c)") + '\b' + '\f' +
                                                '\x01' + '\0', "recs\ncluster", timestamp);
    EXPECT_EQ(escaped, R"({"time":"2023-06-02T14:58:32.081156","pod_name":"a\"b\\c\b\f\u0001\u0000",)"
                       R"("cluster_name":"recs\ncluster",)" + body.substr(1));
}

TEST_F(MetricsTest, client_exist_metrics_counter_test)
{
    InitKvMetricsForTest();
    METRIC_INC(metrics::KvMetricId::CLIENT_EXIST_REQUEST_TOTAL);
    EXPECT_NE(metrics::DumpSummaryForTest().find(ScalarMetricJson("client_exist_request_total", 1, 1)),
              std::string::npos);
}

TEST_F(MetricsTest, client_exist_metrics_error_counter_test)
{
    InitKvMetricsForTest();
    METRIC_ERROR_IF(true, metrics::KvMetricId::CLIENT_EXIST_ERROR_TOTAL);
    METRIC_ERROR_IF(false, metrics::KvMetricId::CLIENT_EXIST_ERROR_TOTAL);
    EXPECT_NE(metrics::DumpSummaryForTest().find(ScalarMetricJson("client_exist_error_total", 1, 1)),
              std::string::npos);
}

TEST_F(MetricsTest, worker_process_exist_latency_test)
{
    InitKvMetricsForTest();
    metrics::GetHistogram(static_cast<uint16_t>(metrics::KvMetricId::WORKER_PROCESS_EXIST_LATENCY)).Observe(10);
    EXPECT_NE(metrics::DumpSummaryForTest().find("\"name\":\"worker_process_exist_latency\""), std::string::npos);
}

TEST_F(MetricsTest, client_put_shm_write_bytes_counter_test)
{
    InitKvMetricsForTest();
    METRIC_ADD(metrics::KvMetricId::CLIENT_PUT_SHM_WRITE_TOTAL_BYTES, 100);
    EXPECT_NE(metrics::DumpSummaryForTest().find(ScalarMetricJson("client_put_shm_write_total_bytes", 100, 100)),
              std::string::npos);
}

TEST_F(MetricsTest, client_put_local_write_bytes_counter_test)
{
    InitKvMetricsForTest();
    METRIC_ADD(metrics::KvMetricId::CLIENT_PUT_LOCAL_WRITE_TOTAL_BYTES, 100);
    EXPECT_NE(metrics::DumpSummaryForTest().find(ScalarMetricJson("client_put_local_write_total_bytes", 100, 100)),
              std::string::npos);
}

TEST_F(MetricsTest, worker_from_client_shm_bytes_counter_test)
{
    InitKvMetricsForTest();
    METRIC_ADD(metrics::KvMetricId::WORKER_FROM_CLIENT_PUBLISH_SHM_TOTAL_BYTES, 100);
    EXPECT_NE(metrics::DumpSummaryForTest().find(ScalarMetricJson("worker_from_client_publish_shm_total_bytes", 100, 100)),
              std::string::npos);
}

TEST_F(MetricsTest, worker_from_client_local_bytes_counter_test)
{
    InitKvMetricsForTest();
    METRIC_ADD(metrics::KvMetricId::WORKER_FROM_CLIENT_PUBLISH_LOCAL_TOTAL_BYTES, 100);
    EXPECT_NE(metrics::DumpSummaryForTest().find(ScalarMetricJson("worker_from_client_publish_local_total_bytes", 100, 100)),
              std::string::npos);
}

TEST_F(MetricsTest, worker_from_client_tcp_bytes_counter_test)
{
    InitKvMetricsForTest();
    METRIC_ADD(metrics::KvMetricId::WORKER_FROM_CLIENT_PUBLISH_TCP_TOTAL_BYTES, 100);
    EXPECT_NE(metrics::DumpSummaryForTest().find(ScalarMetricJson("worker_from_client_publish_tcp_total_bytes", 100, 100)),
              std::string::npos);
}

TEST_F(MetricsTest, worker_from_client_urma_bytes_counter_test)
{
    InitKvMetricsForTest();
    METRIC_ADD(metrics::KvMetricId::WORKER_FROM_CLIENT_PUBLISH_URMA_TOTAL_BYTES, 100);
    EXPECT_NE(metrics::DumpSummaryForTest().find(ScalarMetricJson("worker_from_client_publish_urma_total_bytes", 100, 100)),
              std::string::npos);
}

TEST_F(MetricsTest, client_get_shm_read_bytes_counter_test)
{
    InitKvMetricsForTest();
    METRIC_ADD(metrics::KvMetricId::CLIENT_GET_SHM_READ_TOTAL_BYTES, 100);
    EXPECT_NE(metrics::DumpSummaryForTest().find(ScalarMetricJson("client_get_shm_read_total_bytes", 100, 100)),
              std::string::npos);
}

TEST_F(MetricsTest, client_create_request_counter_test)
{
    InitKvMetricsForTest();
    METRIC_INC(metrics::KvMetricId::CLIENT_CREATE_REQUEST_TOTAL);
    METRIC_INC(metrics::KvMetricId::CLIENT_CREATE_REQUEST_TOTAL);
    EXPECT_NE(metrics::DumpSummaryForTest().find(ScalarMetricJson("client_create_request_total", 2, 2)),
              std::string::npos);
}

TEST_F(MetricsTest, client_create_error_counter_test)
{
    InitKvMetricsForTest();
    METRIC_ERROR_IF(false, metrics::KvMetricId::CLIENT_CREATE_ERROR_TOTAL);
    METRIC_ERROR_IF(true, metrics::KvMetricId::CLIENT_CREATE_ERROR_TOTAL);
    EXPECT_NE(metrics::DumpSummaryForTest().find(ScalarMetricJson("client_create_error_total", 1, 1)),
              std::string::npos);
}

TEST_F(MetricsTest, client_create_allocated_bytes_counter_test)
{
    InitKvMetricsForTest();
    METRIC_ADD(metrics::KvMetricId::CLIENT_CREATE_ALLOCATED_BYTES, 1024);
    EXPECT_NE(metrics::DumpSummaryForTest().find(ScalarMetricJson("client_create_allocated_bytes", 1024, 1024)),
              std::string::npos);
}

TEST_F(MetricsTest, worker_create_allocated_bytes_counter_test)
{
    InitKvMetricsForTest();
    METRIC_ADD(metrics::KvMetricId::WORKER_CREATE_ALLOCATED_BYTES, 2048);
    EXPECT_NE(metrics::DumpSummaryForTest().find(ScalarMetricJson("worker_create_allocated_bytes", 2048, 2048)),
              std::string::npos);
}
}  // namespace ut
}  // namespace datasystem
