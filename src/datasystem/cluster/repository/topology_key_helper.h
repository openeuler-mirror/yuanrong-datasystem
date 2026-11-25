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

/**
 * Description: Validated cluster topology keyspace and watch-key classifier.
 */
#ifndef DATASYSTEM_CLUSTER_REPOSITORY_TOPOLOGY_KEY_HELPER_H
#define DATASYSTEM_CLUSTER_REPOSITORY_TOPOLOGY_KEY_HELPER_H

#include <cstdint>
#include <memory>
#include <string>

#include "datasystem/utils/status.h"

namespace datasystem::cluster {

/**
 * @brief Schema kind for one raw Coordinator topology physical key.
 */
enum class TopologyPhysicalKeyKind : uint8_t {
    UNKNOWN = 0,
    TOPOLOGY,
    LOCAL_NOTIFY,
    LOCAL_PROBE,
    MEMBERSHIP,
    MIGRATE_TASK,
    DELETE_TASK
};

/**
 * @brief Validated topology logical keyspace.
 */
class TopologyKeyHelper final {
public:
    /**
     * @brief Validate an optional cluster namespace and construct its only key helper.
     * @param[in] clusterName Optional cluster namespace to validate and consume.
     * @param[out] helper Constructed helper; unchanged on failure.
     * @return K_OK on success; K_INVALID when a non-empty clusterName violates the keyspace contract.
     */
    static Status Create(std::string clusterName, std::unique_ptr<TopologyKeyHelper> &helper);

    /**
     * @brief Destroy the validated key helper.
     */
    ~TopologyKeyHelper() = default;

    /**
     * @brief Return the validated cluster namespace.
     * @return Stable cluster-name reference.
     */
    const std::string &ClusterName() const noexcept;

    /**
     * @brief Return the logical singleton topology table.
     * @return Stable table-name reference.
     */
    const std::string &TopologyTable() const noexcept;

    /**
     * @brief Return the logical migrate-task collection.
     * @return Stable table-name reference.
     */
    const std::string &MigrateTaskTable() const noexcept;

    /**
     * @brief Return the logical delete-task collection.
     * @return Stable table-name reference.
     */
    const std::string &DeleteTaskTable() const noexcept;

    /**
     * @brief Return the logical per-address notify collection.
     * @return Stable table-name reference.
     */
    const std::string &NotifyTable() const noexcept;

    /**
     * @brief Return the logical per-witness probe collection.
     * @return Stable table-name reference.
     */
    const std::string &ProbeTable() const noexcept;

    /**
     * @brief Return the logical membership-lease collection.
     * @return Stable table-name reference.
     */
    const std::string &MembershipTable() const noexcept;

    /**
     * @brief Return the logical per-address UB health lease collection.
     * @return Stable table-name reference.
     */
    const std::string &UbHealthTable() const noexcept;

    /**
     * @brief Classify one raw physical key from a Coordinator watch.
     * @param[in] physicalKey Physical coordination key including its table prefix.
     * @param[in] localAddress Canonical local Worker address used for exact notify and probe matches.
     * @return Backend-schema key kind, or UNKNOWN for a key outside the registered topology keyspace.
     */
    TopologyPhysicalKeyKind ClassifyPhysicalKey(const std::string &physicalKey,
                                                const std::string &localAddress) const noexcept;

    /**
     * @brief Return the logical ScaleIn metadata-done marker collection.
     * @return Stable table-name reference.
     */
    const std::string &ScaleInMetadataDoneTable() const noexcept;

    /**
     * @brief Return the eviction-policy rollout control table.
     * @return Stable table-name reference.
     */
    const std::string &RolloutTable() const noexcept;

    /**
     * @brief Return the singleton topology relative key.
     * @return Stable empty-key reference.
     */
    static const std::string &TopologyKey() noexcept;

    /**
     * @brief Validate a deterministic task ID and build its exact relative key.
     * @param[in] taskId Deterministic task ID.
     * @param[out] key Exact relative key; unchanged on failure.
     * @return K_OK on success; K_INVALID for an invalid task ID.
     */
    static Status TaskKey(const std::string &taskId, std::string &key);

    /**
     * @brief Validate a canonical address and build its exact notify key.
     * @param[in] address Canonical member address.
     * @param[out] key Exact relative key; unchanged on failure.
     * @return K_OK on success; K_INVALID for an invalid address.
     */
    static Status NotifyKey(const std::string &address, std::string &key);

    /**
     * @brief Validate a canonical witness address and build its exact probe key.
     * @param[in] address Canonical witness address.
     * @param[out] key Exact relative key; unchanged on failure.
     * @return K_OK on success; K_INVALID for an invalid address.
     */
    static Status ProbeKey(const std::string &address, std::string &key);

    /**
     * @brief Validate a canonical address and build its exact membership key.
     * @param[in] address Canonical member address.
     * @param[out] key Exact relative key; unchanged on failure.
     * @return K_OK on success; K_INVALID for an invalid address.
     */
    static Status MembershipKey(const std::string &address, std::string &key);

    /**
     * @brief Validate a canonical Worker address and build its exact UB health key.
     * @param[in] address Canonical Worker address.
     * @param[out] key Exact relative key; unchanged on failure.
     * @return K_OK on success; K_INVALID for an invalid address.
     */
    static Status UbHealthKey(const std::string &address, std::string &key);

    /**
     * @brief Validate a ScaleIn metadata-done marker identity and build its exact relative key.
     * @param[in] batchEpoch Active ScaleIn batch epoch.
     * @param[in] sourceId Stable source member ID.
     * @param[in] taskId Deterministic migrate task ID.
     * @param[out] key Exact relative key; unchanged on failure.
     * @return K_OK on success; K_INVALID for invalid marker identity.
     */
    static Status ScaleInMetadataDoneKey(uint64_t batchEpoch, const std::string &sourceId, const std::string &taskId,
                                         std::string &key);

    /**
     * @brief Validate a ScaleIn metadata-done source scope and build its relative key prefix.
     * @param[in] batchEpoch Active ScaleIn batch epoch.
     * @param[in] sourceId Stable source member ID.
     * @param[out] prefix Relative key prefix; unchanged on failure.
     * @return K_OK on success; K_INVALID for invalid marker scope.
     */
    static Status ScaleInMetadataDonePrefix(uint64_t batchEpoch, const std::string &sourceId, std::string &prefix);

private:
    /**
     * @brief Construct prevalidated logical table names.
     * @param[in] clusterName Validated optional cluster namespace to consume.
     */
    explicit TopologyKeyHelper(std::string clusterName);

    std::string clusterName_;
    std::string topologyTable_;
    std::string migrateTaskTable_;
    std::string deleteTaskTable_;
    std::string notifyTable_;
    std::string probeTable_;
    std::string membershipTable_;
    std::string ubHealthTable_;
    std::string scaleInMetadataDoneTable_;
    std::string rolloutTable_;
};

}  // namespace datasystem::cluster

#endif  // DATASYSTEM_CLUSTER_REPOSITORY_TOPOLOGY_KEY_HELPER_H
