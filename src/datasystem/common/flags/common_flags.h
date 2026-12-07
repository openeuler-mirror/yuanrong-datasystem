/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2022. All rights reserved.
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

#ifndef DATASYSTEM_COMMON_FLAGS_COMMON_FLAGS_H
#define DATASYSTEM_COMMON_FLAGS_COMMON_FLAGS_H

#include "datasystem/common/flags/flags.h"

DS_DECLARE_bool(enable_sched_runtime);
DS_DECLARE_uint32(node_timeout_s);
DS_DECLARE_uint32(node_dead_timeout_s);
DS_DECLARE_bool(log_monitor);
DS_DECLARE_int32(log_monitor_interval_ms);
DS_DECLARE_bool(enable_urma);
DS_DECLARE_bool(urma_event_mode);
DS_DECLARE_bool(enable_ub_fault_isolation);
DS_DECLARE_uint32(ub_numa_rr_type);
DS_DECLARE_uint32(ub_numa_src_chip_policy);
DS_DECLARE_string(shared_memory_distribution_policy);
DS_DECLARE_bool(urma_register_whole_arena);
DS_DECLARE_uint32(urma_log_threshold_us);
DS_DECLARE_uint32(urma_send_jetty_lane_pool_size);
DS_DECLARE_uint32(urma_send_lane_count_per_peer);
DS_DECLARE_uint32(urma_perf_interval_ms);
DS_DECLARE_uint32(urma_orphan_conn_ttl_s);
DS_DECLARE_uint32(urma_orphan_sweep_interval_s);
DS_DECLARE_uint32(urma_orphan_sweep_batch);
DS_DECLARE_bool(enable_transport_fallback);
DS_DECLARE_bool(enable_rdma);
DS_DECLARE_bool(rdma_register_whole_arena);
DS_DECLARE_string(ascend_transfer_type);
DS_DECLARE_string(ascend_device_ids);
DS_DECLARE_string(ascend_hccs_buffer_pool);
DS_DECLARE_bool(ascend_fabric_mem_register_owner_only);
DS_DECLARE_bool(hixl_fabric_mem_enable_aicpu_unfold);
DS_DECLARE_bool(hixl_cs_enable);
DS_DECLARE_string(l2_cache_type);
DS_DECLARE_string(log_dir);
DS_DECLARE_string(monitor_config_file);
DS_DECLARE_string(unix_domain_socket_dir);
DS_DECLARE_string(log_filename);
DS_DECLARE_string(encrypt_kit);
DS_DECLARE_string(cluster_name);
DS_DECLARE_string(log_monitor_exporter);
DS_DECLARE_uint32(eviction_reserve_mem_threshold_mb);
DS_DECLARE_double(eviction_high_watermark_ratio);
DS_DECLARE_double(eviction_low_watermark_ratio);
DS_DECLARE_double(spill_high_watermark_ratio);
DS_DECLARE_double(spill_low_watermark_ratio);
DS_DECLARE_string(eviction_strategy);
DS_DECLARE_double(eviction_heat_half_life_primary_s);
DS_DECLARE_double(eviction_heat_half_life_local_s);
DS_DECLARE_double(eviction_heat_threshold);
DS_DECLARE_uint32(eviction_heat_max_counter);
DS_DECLARE_double(eviction_heat_initial_counter);
DS_DECLARE_uint32(data_migrate_rate_limit_mb);
DS_DECLARE_bool(enable_memory_rebalance);
DS_DECLARE_uint32(rebalance_source_usage_percent);
DS_DECLARE_uint32(rebalance_usage_gap_percent);
DS_DECLARE_uint32(rebalance_task_report_grace_ms);
DS_DECLARE_string(rebalance_strategy);
DS_DECLARE_double(rebalance_heat_hot_counter_threshold);
DS_DECLARE_uint32(rebalance_heat_source_usage_percent);
DS_DECLARE_uint32(rebalance_heat_source_hot_ratio_percent);
DS_DECLARE_uint32(rebalance_heat_source_usage_percent_low);
DS_DECLARE_uint32(rebalance_heat_target_usage_percent);
DS_DECLARE_uint32(rebalance_heat_target_hot_ratio_percent);
DS_DECLARE_bool(rebalance_keep_local_copy);
DS_DECLARE_string(etcd_address);
DS_DECLARE_string(kv_events_config);
DS_DECLARE_int32(sc_worker_worker_direct_port);
DS_DECLARE_bool(enable_pipeline_h2d);
DS_DECLARE_int32(pipeline_h2d_thread_num);
DS_DECLARE_double(request_sample_rate);
DS_DECLARE_double(access_sample_rate);
DS_DECLARE_double(diagnostic_sample_rate);
DS_DECLARE_uint64(slow_log_process_slower_than);
DS_DECLARE_uint64(slow_log_rpc_slower_than);
DS_DECLARE_uint64(client_slow_log_process_slower_than);
DS_DECLARE_uint64(client_slow_log_rpc_slower_than);
DS_DECLARE_int32(brpc_server_num_threads);
DS_DECLARE_int32(brpc_max_concurrency);
DS_DECLARE_bool(brpc_enable_builtin_services);
DS_DECLARE_bool(brpc_enable_circuit_breaker);
DS_DECLARE_int32(brpc_max_connection_pool_size);
DS_DECLARE_int32(brpc_event_dispatcher_num);
DS_DECLARE_bool(enable_load_aware_scheduler);

namespace datasystem {
/**
 * @brief Strict validation for node_timeout_s: value must be >= 3.
 * @param[in] value Candidate value.
 * @return True if valid; logs on violation.
 */
bool ValidateNodeTimeoutS(uint32_t value);

/**
 * @brief Strict validation for node_dead_timeout_s: value must be >= 3 and > node_timeout_s.
 * @param[in] value Candidate value.
 * @return True if valid; logs on violation.
 */
bool ValidateNodeDeadTimeoutS(uint32_t value);

/**
 * @brief Validate the current node_timeout_s/node_dead_timeout_s combination. Both rules are
 *        evaluated so a single call reports every violation; intended for server startup fail-fast.
 * @return True if the combination is valid; logs on violation.
 */
bool ValidateNodeTimeoutFlags();

/**
 * @brief Reject-only special validator for dynamic node_dead_timeout_s updates. Returns true
 *        ("special-handled", i.e. rejected) when flagName is node_dead_timeout_s and the parsed
 *        value violates ValidateNodeDeadTimeoutS; false for any other flag or unparsable value.
 * @param[in] flagName Flag name.
 * @param[in] newVal Candidate value.
 * @return True when the update must be rejected.
 */
bool NodeDeadTimeoutFlagValidateSpecial(const std::string &flagName, const std::string &newVal);

/**
 * @brief Sample-rate validator shared by DS_DEFINE_validator registrations and explicit startup
 *        checks. Referencing any symbol of common_flags_validate.cpp pulls its whole object file
 *        (all DS_DEFINE_validator static initializers) into the link, so shared validator
 *        implementations live in common_flags_strict.cpp instead.
 * @param[in] flagName Flag name used in the error log.
 * @param[in] value Candidate value; must be a finite value in [0.0, 1.0].
 * @return True if valid; logs on violation.
 */
bool ValidateSampleRateRange(const char *flagName, double value);

/**
 * @brief log_filename validator shared by DS_DEFINE_validator registrations and explicit startup
 *        checks; empty is allowed, otherwise only a-z, A-Z, 0-9 and underscore are accepted.
 * @param[in] flagName Flag name used in the error log.
 * @param[in] value Candidate value.
 * @return True if valid; logs on violation.
 */
bool ValidateOptionalLogName(const char *flagName, const std::string &value);

/**
 * @brief Startup-time validation of common flags consumed by the shared logging/brpc/metrics
 *        runtime (request/access/diagnostic_sample_rate, log_filename, brpc_server_num_threads,
 *        log_monitor_interval_ms). Every rule is evaluated so one call reports all violations.
 *        Intended for entries that cannot rely on DS_DEFINE_validator registration, e.g. hosts
 *        loading libdatasystem_coordinator.so where the registrar TU is deliberately not linked;
 *        such entries should also register these validators before parsing config so rejection
 *        happens before values are written; extend this list whenever a shared-runtime-consumed
 *        flag gains a validation rule.
 * @return True if valid; logs on violation.
 */
bool ValidateCommonStartupFlags();

// Polling readers use the published value because the first KV Init can follow another Client's URMA startup.
uint32_t GetUrmaLogThresholdUs();
bool ValidateAndPublishUrmaLogThresholdUs(const char *flagName, uint32_t value);
/** @brief Resolve enable_ub_fault_isolation into the process-level freeze; the first Client Init of any kind wins. */
void FreezeClientUbFaultIsolation();
/** @brief Read the process-level UB fault isolation switch; it mirrors the flag until a Client Init freezes it. */
bool IsClientUbFaultIsolationEnabled();
}  // namespace datasystem

#endif  // DATASYSTEM_COMMON_FLAGS_COMMON_FLAGS_H
