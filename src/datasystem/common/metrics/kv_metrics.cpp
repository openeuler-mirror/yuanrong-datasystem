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

#include "datasystem/common/metrics/kv_metrics.h"

#include <algorithm>
#include <atomic>
#include <mutex>

#include "datasystem/common/util/status_helper.h"

namespace datasystem::metrics {
namespace {
std::atomic<int64_t> g_clientUbHoldingCount{ 0 };
std::atomic<int64_t> g_clientUbReleasingCount{ 0 };
std::atomic<int64_t> g_clientUbHoldingPeakCount{ 0 };
std::atomic<int64_t> g_clientUbReleasingPeakCount{ 0 };
std::atomic<bool> g_clientUbLifecycleMetricsEnabled{ false };

void UpdatePeakCount(std::atomic<int64_t> &peakCount, int64_t value)
{
    auto peak = peakCount.load(std::memory_order_relaxed);
    while (peak < value
           && !peakCount.compare_exchange_weak(peak, value, std::memory_order_relaxed, std::memory_order_relaxed)) {
    }
}

int64_t GetAndResetPeakCount(std::atomic<int64_t> &count, std::atomic<int64_t> &peakCount)
{
    // Keep the current value as the next window's baseline, matching UB transport memory peak tracking.
    const auto countBeforeReset = count.load(std::memory_order_relaxed);
    const auto peak = peakCount.exchange(0, std::memory_order_relaxed);
    const auto countAfterReset = count.load(std::memory_order_relaxed);
    UpdatePeakCount(peakCount, countAfterReset);
    return std::max(peak, countBeforeReset);
}
constexpr MetricDesc KV_METRIC_DESCS[] = {
    { 0, "client_put_request_total", MetricType::COUNTER, "count" },
    { 1, "client_put_error_total", MetricType::COUNTER, "count" },
    { 2, "client_get_request_total", MetricType::COUNTER, "count" },
    { 3, "client_get_error_total", MetricType::COUNTER, "count" },
    { 4, "client_rpc_create_latency", MetricType::HISTOGRAM, "us" },
    { 5, "client_rpc_publish_latency", MetricType::HISTOGRAM, "us" },
    { 6, "client_rpc_get_latency", MetricType::HISTOGRAM, "us" },
    { 7, "client_put_urma_write_total_bytes", MetricType::COUNTER, "bytes" },
    { 8, "client_put_tcp_write_total_bytes", MetricType::COUNTER, "bytes" },
    { 9, "client_get_urma_read_total_bytes", MetricType::COUNTER, "bytes" },
    { 10, "client_get_tcp_read_total_bytes", MetricType::COUNTER, "bytes" },
    { 11, "worker_rpc_create_meta_latency", MetricType::HISTOGRAM, "us" },
    { 12, "worker_rpc_query_meta_latency", MetricType::HISTOGRAM, "us" },
    { 13, "worker_rpc_remote_get_outbound_latency", MetricType::HISTOGRAM, "us" },
    { 14, "worker_process_create_latency", MetricType::HISTOGRAM, "us" },
    { 15, "worker_process_publish_latency", MetricType::HISTOGRAM, "us" },
    { 16, "worker_process_get_latency", MetricType::HISTOGRAM, "us" },
    { 17, "urma_write_latency", MetricType::HISTOGRAM, "us" },
    { 18, "urma_wait_latency", MetricType::HISTOGRAM, "us" },
    { 19, "worker_tcp_write_latency", MetricType::HISTOGRAM, "us" },
    { 20, "worker_to_client_get_tcp_total_bytes", MetricType::COUNTER, "bytes" },
    { 21, "worker_object_count", MetricType::GAUGE, "count" },
    { 22, "worker_allocated_memory_size", MetricType::GAUGE, "bytes" },
    // RPC Queue Flow Latency (values via RecordLatencyMetric: ns sampled, histogram stores us)
    // Alloc/free counters: requested/logical bytes (see Allocator::AllocateMemory/FreeMemory comments).
    { 44, "allocator_alloc_bytes_total", MetricType::COUNTER, "bytes" },
    { 45, "allocator_free_bytes_total", MetricType::COUNTER, "bytes" },
    { 46, "shm_unit_created_total", MetricType::COUNTER, "count" },
    { 47, "shm_unit_destroyed_total", MetricType::COUNTER, "count" },
    { 48, "worker_shm_ref_add_total", MetricType::COUNTER, "count" },
    { 49, "worker_shm_ref_remove_total", MetricType::COUNTER, "count" },
    { 50, "worker_shm_ref_table_size", MetricType::GAUGE, "count" },
    { 51, "worker_shm_ref_table_bytes", MetricType::GAUGE, "bytes" },
    { 52, "worker_remove_client_refs_total", MetricType::COUNTER, "count" },
    { 53, "worker_object_erase_total", MetricType::COUNTER, "count" },
    { 54, "master_object_meta_table_size", MetricType::GAUGE, "count" },
    // Depth of TTL time queue (timedObj_); not a separate count of failedObjects_ retry metadata alone.
    { 55, "master_ttl_pending_size", MetricType::GAUGE, "count" },
    { 56, "master_ttl_fire_total", MetricType::COUNTER, "count" },
    { 57, "master_ttl_delete_success_total", MetricType::COUNTER, "count" },
    { 58, "master_ttl_delete_failed_total", MetricType::COUNTER, "count" },
    { 59, "master_ttl_retry_total", MetricType::COUNTER, "count" },
    { 60, "client_async_release_queue_size", MetricType::GAUGE, "count" },
    { 61, "client_dec_ref_skipped_total", MetricType::COUNTER, "count" },
    { 62, "urma_import_jfr", MetricType::HISTOGRAM, "us" },
    { 63, "urma_inflight_wr_count", MetricType::HISTOGRAM, "count" },
    { 64, "urma_nanosleep_latency", MetricType::HISTOGRAM, "us" },
    { 65, "worker_rpc_remote_get_inbound_latency", MetricType::HISTOGRAM, "us" },
    { 66, "worker_get_threadpool_queue_latency", MetricType::HISTOGRAM, "us" },
    { 67, "worker_get_threadpool_exec_latency", MetricType::HISTOGRAM, "us" },
    { 68, "worker_get_meta_addr_hashring_latency", MetricType::HISTOGRAM, "us" },
    { 69, "worker_get_post_query_meta_phase_latency", MetricType::HISTOGRAM, "us" },
    { 70, "worker_inflight_remote_get_request", MetricType::GAUGE, "count" },
    { 72, "urma_connection_setup_latency", MetricType::HISTOGRAM, "us" },
    { 73, "urma_jetty_create_latency", MetricType::HISTOGRAM, "us" },
    { 74, "urma_jetty_recreate_latency", MetricType::HISTOGRAM, "us" },
    { 75, "client_exist_request_total", MetricType::COUNTER, "count" },
    { 76, "client_exist_error_total", MetricType::COUNTER, "count" },
    { 77, "worker_process_exist_latency", MetricType::HISTOGRAM, "us" },
    { 78, "client_put_shm_write_total_bytes", MetricType::COUNTER, "bytes" },
    { 79, "client_put_local_write_total_bytes", MetricType::COUNTER, "bytes" },
    { 80, "brpc_client_req_framework_latency", MetricType::HISTOGRAM, "us" },
    { 81, "brpc_remote_processing_latency", MetricType::HISTOGRAM, "us" },
    { 82, "brpc_client_rsp_framework_latency", MetricType::HISTOGRAM, "us" },
    { 83, "brpc_server_req_queue_latency", MetricType::HISTOGRAM, "us" },
    { 84, "brpc_server_exec_latency", MetricType::HISTOGRAM, "us" },
    { 85, "brpc_server_rsp_queue_latency", MetricType::HISTOGRAM, "us" },
    { 86, "brpc_rpc_e2e_latency", MetricType::HISTOGRAM, "us" },
    { 87, "brpc_rpc_network_residual_latency", MetricType::HISTOGRAM, "us" },
    { 88, "worker_from_client_publish_shm_total_bytes", MetricType::COUNTER, "bytes" },
    { 89, "worker_from_client_publish_local_total_bytes", MetricType::COUNTER, "bytes" },
    { 90, "worker_from_client_publish_tcp_total_bytes", MetricType::COUNTER, "bytes" },
    { 91, "worker_from_client_publish_urma_total_bytes", MetricType::COUNTER, "bytes" },
    { 92, "client_get_shm_read_total_bytes", MetricType::COUNTER, "bytes" },
    { 93, "client_exist_redirect_total", MetricType::COUNTER, "count" },
    { 94, "client_exist_connection_retry_total", MetricType::COUNTER, "count" },
    { 95, "client_direct_batch_get_rpc_total", MetricType::COUNTER, "count" },
    { 96, "client_direct_batch_get_object_total", MetricType::COUNTER, "count" },
    { 97, "client_direct_batch_get_replica_retry_total", MetricType::COUNTER, "count" },
    { 98, "client_direct_batch_get_ub_split_total", MetricType::COUNTER, "count" },
    { 99, "client_direct_batch_get_tcp_fallback_total", MetricType::COUNTER, "count" },
    { 100, "client_create_request_total", MetricType::COUNTER, "count" },
    { 101, "client_create_error_total", MetricType::COUNTER, "count" },
    { 102, "client_create_allocated_bytes", MetricType::COUNTER, "bytes" },
    { 103, "worker_create_allocated_bytes", MetricType::COUNTER, "bytes" },
    { 104, "worker_kv_event_published_batches_total", MetricType::COUNTER, "count" },
    { 105, "worker_kv_event_published_events_total", MetricType::COUNTER, "count" },
    { 106, "worker_kv_event_dropped_total", MetricType::COUNTER, "count" },
    { 107, "worker_kv_event_skipped_unparsed_keys_total", MetricType::COUNTER, "count" },
    { 108, "shm_fresh_extent_oom_total", MetricType::COUNTER, "count" },
    { 109, "shm_reusable_extent_oom_total", MetricType::COUNTER, "count" },
    { 110, "client_shm_mmap_success_total", MetricType::COUNTER, "count" },
    { 111, "client_shm_mmap_fallback_total", MetricType::COUNTER, "count" },
    { 112, "client_shm_zero_copy_set_total", MetricType::COUNTER, "count" },
    { 113, "client_shm_payload_fallback_set_total", MetricType::COUNTER, "count" },
    { 114, "client_shm_get_degrade_to_transport_total", MetricType::COUNTER, "count" },
    { 115, "brpc_expired_request_drop_total", MetricType::COUNTER, "count" },
    { 116, "brpc_rpc_e2e_fail_latency", MetricType::HISTOGRAM, "us" },
    { 117, "brpc_rpc_network_residual_fail_latency", MetricType::HISTOGRAM, "us" },
    { 118, "coordinator_rpc_put_request_total", MetricType::COUNTER, "count" },
    { 119, "coordinator_rpc_range_request_total", MetricType::COUNTER, "count" },
    { 120, "coordinator_rpc_delete_range_request_total", MetricType::COUNTER, "count" },
    { 121, "coordinator_rpc_watch_range_request_total", MetricType::COUNTER, "count" },
    { 122, "coordinator_rpc_cancel_watch_request_total", MetricType::COUNTER, "count" },
    { 123, "coordinator_rpc_keep_alive_request_total", MetricType::COUNTER, "count" },
    { 124, "coordinator_rpc_get_coordinator_id_request_total", MetricType::COUNTER, "count" },
    { 125, "coordinator_rpc_report_topology_recovery_candidate_request_total", MetricType::COUNTER, "count" },
    { 126, "coordinator_rpc_get_cluster_raw_snapshot_request_total", MetricType::COUNTER, "count" },
    { 127, "coordinator_rpc_exchange_bootstrap_observation_request_total", MetricType::COUNTER, "count" },
    { 128, "coordinator_rpc_ensure_leader_membership_request_total", MetricType::COUNTER, "count" },
    { 129, "coordinator_rpc_report_worker_liveness_request_total", MetricType::COUNTER, "count" },
    { 130, "coordinator_watch_notification_sent_batches_total", MetricType::COUNTER, "count" },
    { 131, "coordinator_watch_notification_sent_events_total", MetricType::COUNTER, "count" },
    { 132, "coordinator_watch_notification_sent_bytes_total", MetricType::COUNTER, "bytes" },
    { 133, "coordinator_watch_rpc_latency", MetricType::HISTOGRAM, "us" },
    { 134, "coordinator_watch_rpc_failure_total", MetricType::COUNTER, "count" },
    { 135, "coordinator_watch_channels", MetricType::GAUGE, "count" },
    { 136, "coordinator_watch_fan_out_events_total", MetricType::COUNTER, "count" },
    { 137, "coordinator_watch_notification_inflight_requests", MetricType::GAUGE, "count" },
    { 138, "coordinator_watch_notification_inflight_bytes", MetricType::GAUGE, "bytes" },
    { 139, "coordinator_watch_probe_inflight_requests", MetricType::GAUGE, "count" },
    { 140, "coordinator_watch_probe_inflight_bytes", MetricType::GAUGE, "bytes" },
    { 141, "worker_to_client_get_shm_total_bytes", MetricType::COUNTER, "bytes" },
    { 142, "worker_to_client_get_urma_total_bytes", MetricType::COUNTER, "bytes" },
    { 143, "worker_shm_ref_hard_reclaim_total", MetricType::COUNTER, "count" },
    { 144, "client_ambiguous_create_cleanup_dropped_total", MetricType::COUNTER, "count" },
    { 145, "worker_evict_pretrigger_total", MetricType::COUNTER, "count" },
    { 146, "client_fast_transport_mem_limit", MetricType::GAUGE, "bytes" },
    { 147, "client_fast_transport_mem_real_usage", MetricType::GAUGE, "bytes" },
    { 148, "client_ub_holding_count", MetricType::GAUGE, "count" },
    { 149, "client_ub_releasing_count", MetricType::GAUGE, "count" },
    { 150, "hixl_d2rh_write_request_total", MetricType::COUNTER, "count" },
    { 151, "hixl_d2rh_write_error_total", MetricType::COUNTER, "count" },
    { 152, "hixl_d2rh_write_success_bytes", MetricType::COUNTER, "bytes" },
    { 153, "hixl_d2rh_write_latency", MetricType::HISTOGRAM, "us" },
    { 154, "hixl_rh2d_read_request_total", MetricType::COUNTER, "count" },
    { 155, "hixl_rh2d_read_error_total", MetricType::COUNTER, "count" },
    { 156, "hixl_rh2d_read_success_bytes", MetricType::COUNTER, "bytes" },
    { 157, "hixl_rh2d_read_latency", MetricType::HISTOGRAM, "us" },
    { 158, "wr_token_wait_us", MetricType::HISTOGRAM, "us" },
    { 159, "wr_token_wait_failed_total", MetricType::COUNTER, "count" },
};
static_assert(sizeof(KV_METRIC_DESCS) / sizeof(KV_METRIC_DESCS[0]) <= static_cast<size_t>(KvMetricId::KV_METRIC_END));

std::mutex g_initMutex;
bool g_inited = false;
}  // namespace

Status InitKvMetrics()
{
    std::lock_guard<std::mutex> lock(g_initMutex);
    if (g_inited) {
        return Status::OK();
    }
    RETURN_IF_NOT_OK(Init(KV_METRIC_DESCS, sizeof(KV_METRIC_DESCS) / sizeof(KV_METRIC_DESCS[0])));
    g_clientUbLifecycleMetricsEnabled.store(true, std::memory_order_relaxed);
    g_inited = true;
    return Status::OK();
}

bool IsClientUbLifecycleMetricsEnabled()
{
    return g_clientUbLifecycleMetricsEnabled.load(std::memory_order_relaxed);
}

const MetricDesc *GetKvMetricDescs(size_t &count)
{
    count = sizeof(KV_METRIC_DESCS) / sizeof(KV_METRIC_DESCS[0]);
    return KV_METRIC_DESCS;
}

void AddClientUbHoldingCount(int64_t delta)
{
    const auto count = g_clientUbHoldingCount.fetch_add(delta, std::memory_order_relaxed) + delta;
    if (delta > 0) {
        UpdatePeakCount(g_clientUbHoldingPeakCount, count);
    }
}

void AddClientUbReleasingCount(int64_t delta)
{
    const auto count = g_clientUbReleasingCount.fetch_add(delta, std::memory_order_relaxed) + delta;
    if (delta > 0) {
        UpdatePeakCount(g_clientUbReleasingPeakCount, count);
    }
}

int64_t GetClientUbHoldingCount()
{
    return g_clientUbHoldingCount.load(std::memory_order_relaxed);
}

int64_t GetClientUbReleasingCount()
{
    return g_clientUbReleasingCount.load(std::memory_order_relaxed);
}

int64_t GetAndResetClientUbHoldingPeakCount()
{
    return GetAndResetPeakCount(g_clientUbHoldingCount, g_clientUbHoldingPeakCount);
}

int64_t GetAndResetClientUbReleasingPeakCount()
{
    return GetAndResetPeakCount(g_clientUbReleasingCount, g_clientUbReleasingPeakCount);
}

void ResetKvMetricsForTest()
{
    std::lock_guard<std::mutex> lock(g_initMutex);
    ResetForTest();
    g_inited = false;
    g_clientUbHoldingCount.store(0, std::memory_order_relaxed);
    g_clientUbReleasingCount.store(0, std::memory_order_relaxed);
    g_clientUbHoldingPeakCount.store(0, std::memory_order_relaxed);
    g_clientUbReleasingPeakCount.store(0, std::memory_order_relaxed);
    g_clientUbLifecycleMetricsEnabled.store(false, std::memory_order_relaxed);
}
}  // namespace datasystem::metrics
