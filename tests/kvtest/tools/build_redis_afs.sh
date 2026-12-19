#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 3 ]]; then
    echo "Usage: $0 OUTPUT_DIR REDIS_TAG AFS_COMMIT" >&2
    exit 2
fi

output=$1
redis_tag=$2
afs_commit=$3
if [[ ! $redis_tag =~ ^[0-9]+\.[0-9]+\.[0-9]+$ || ! $afs_commit =~ ^[0-9a-f]{40}$ ]]; then
    echo 'Use a numeric Redis release and a full Agent Filesystem commit.' >&2
    exit 2
fi

if [[ -n ${REDIS_ARCHIVE:-} || -n ${AFS_ARCHIVE:-} ]]; then
    : "${REDIS_ARCHIVE:?Provide both source archives}"
    : "${AFS_ARCHIVE:?Provide both source archives}"
    : "${REDIS_SHA256:?Provide the Redis archive SHA-256}"
    : "${AFS_SHA256:?Provide the AFS archive SHA-256}"
    printf '%s  %s\n%s  %s\n' "$REDIS_SHA256" "$REDIS_ARCHIVE" "$AFS_SHA256" "$AFS_ARCHIVE" | sha256sum --check
    mkdir "$output"
    mkdir "$output/redis" "$output/agent-filesystem"
    tar -xzf "$REDIS_ARCHIVE" --strip-components=1 -C "$output/redis"
    tar -xzf "$AFS_ARCHIVE" --strip-components=1 -C "$output/agent-filesystem"
    printf '%s\n' "$REDIS_SHA256" >"$output/redis.archive-sha256"
    printf '%s\n' "$AFS_SHA256" >"$output/agent-filesystem.archive-sha256"
else
    mkdir "$output"
    git clone --depth 1 --branch "$redis_tag" https://github.com/redis/redis.git "$output/redis"
    git init "$output/agent-filesystem"
    git -C "$output/agent-filesystem" fetch --depth 1 https://github.com/redis/agent-filesystem.git "$afs_commit"
    git -C "$output/agent-filesystem" checkout --detach FETCH_HEAD
    git -C "$output/redis" rev-parse HEAD >"$output/redis.commit"
    git -C "$output/agent-filesystem" rev-parse HEAD >"$output/agent-filesystem.commit"
fi
printf '%s\n' "$redis_tag" >"$output/redis.requested-tag"
printf '%s\n' "$afs_commit" >"$output/agent-filesystem.requested-commit"

jobs=${BUILD_JOBS:-8}
make -C "$output/redis" -j "$jobs" MALLOC=libc "OPT=${REDIS_OPT:--O2}" redis-server redis-cli
make -C "$output/agent-filesystem" -j "$jobs" all
