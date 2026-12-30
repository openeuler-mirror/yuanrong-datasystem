# kvtest 用户操作指南

`kvtest` 是一个独立的 C++ 分布式 KV 性能测试工具，用于对 yuanrong-datasystem 集群进行端到端的读写性能测试和缓存命中率验证。

## 三种使用模式

| 模式 | 说明 | 详细指南 |
|------|------|---------|
| **Pipeline 模式** | Writer/Reader 角色分离，持续运行，QPS 控制，HTTP 通知机制 | [pipeline-guide.md](pipeline-guide.md) |
| **Cache 模式** | cacheGetOrCreate 流水线，Key Pool 管理，动态命中率控制 | [cache-guide.md](cache-guide.md) |
| **Benchmark 模式** | 16 种 Set/Get 测试模式（含 mixed 混合 + MSet/MGet 批量），round-based 执行 | [benchmark-guide.md](benchmark-guide.md) |

日志定向收集的完整命令示例见 [log-collection-guide.md](log-collection-guide.md)。

**共同特性：** 多节点部署、内置指标采集（CSV + HTML 报告）、CPU 亲和性、远程部署。

---

## 1. 环境准备

### 1.1 依赖

| 依赖 | 版本要求 | 说明 |
|------|---------|------|
| Bazel | >= 6.0 | 默认编译工具（in-tree datasystem，自包含二进制） |
| datasystem SDK | 与目标集群同版本 | 仅 cmake 模式需要；headers + libdatasystem.so |
| GCC | >= 10 | 支持 C++17 |
| CMake | >= 3.14 | 可选编译工具（`-b cmake` 时使用） |
| patch | 任意 | cmake+brpc 模式需要（apply 第三方 .patch） |
| Coordinator | 随 DataSystem 安装 | 集群注册发现 |
| datasystem Worker | 运行中 | 至少 1 个 Worker 节点 |

> 默认 Bazel 模式无需预装 SDK，直接构建 `//tests/kvtest:kvtest`，包含 in-tree `datasystem` 客户端，二进制自包含；并自动启用 `KVTEST_USE_BRPC` ---- brpc 控制面 + bthread pipeline/notify 池。
> CMake + brpc 后端（`./build.sh -b cmake`，默认 ON）会自动下载/编译 brpc/protobuf/gflags/absl 等第三方件（缓存到 `$DS_OPENSOURCE_DIR`），用户无需预装这些 dev 包；仍需预装 datasystem SDK。
> 仅 `./build.sh -b cmake --use-httplib` 才进入无第三方依赖的 fallback 路径。

### 1.2 获取 SDK（仅 cmake 模式需要；bazel 模式自包含，无需此步）

在 datasystem 源码目录执行 Bazel 编译：

```bash
bazel build //bazel:datasystem_sdk --config=release
mkdir -p output/cpp
tar xf bazel-bin/bazel/datasystem_sdk.tar.gz -C output/cpp/ --strip-components=1
cp bazel-bin/libdatasystem.so output/cpp/lib/
```

### 1.3 编译

默认走 Bazel 构建，产物自包含（无需预装 SDK，自动启用 brpc 控制面 + bthread pipeline/notify 池）：

```bash
cd tests/kvtest
./build.sh                  # 默认 bazel，in-tree datasystem，自包含二进制
./build.sh -d               # Debug 构建（bazel: --config=debug）
./build.sh -c -j$(nproc)    # 清理重建
```

如需构建自包含的 Bazel kvtest，并启用 URMA：

```bash
cd tests/kvtest
./build.sh -b bazel -X cpu:ub
```

`-X cpu:ub` 与仓库根目录 `build.sh` 的 URMA 开关保持一致，在 Bazel 模式下传递 `--config=urma`。Bazel
kvtest 不会动态加载外部 `libdatasystem.so`，所以 URMA 必须在 kvtest 本身的构建命令中开启。默认
`-X cpu`；CMake kvtest 的能力由其链接的预构建 SDK 决定。

可选 CMake 模式，**两种后端可编译期切换**：

```bash
# CMake + brpc 后端（默认 KVTEST_USE_BRPC=ON，行为与 bazel 一致）：
# 复用主仓 cmake/external_libs/*.cmake 自动下载编译 brpc/protobuf/gflags/absl/leveldb/openssl/zlib，
# 缓存到 $DS_OPENSOURCE_DIR（首次 5-10 分钟，之后秒级）。第三方件全部静态链进 binary。
./build.sh -b cmake
./build.sh -b cmake -s /path/to/sdk

# CMake + httplib 后端（fallback，无第三方依赖，无网络下载，纯 std::thread workers）：
./build.sh -b cmake --use-httplib
```

**第三方件离线 / 缓存**：cmake+brpc 模式默认从国内镜像下载第三方源码。如需离线或加速：
- `export DS_LOCAL_LIBS_DIR=/path/to/opensource_third_party` 指向主仓 `cmake/external_libs/*.cmake` 约定的本地源码包目录
- `export DS_OPENSOURCE_DIR=/persistent/cache/dir` 持久化编译产物缓存，避免重复编译

编译产物位于 `output/`：`kvtest` 可执行文件（静态链接 libstdc++ + 第三方件）、`deploy_client.py` 等。不再需要 `output/lib/` ---- kvtest 只动态依赖 `libdatasystem.so`（由部署环境的 container SDK 提供）。bazel 模式自包含二进制，无任何动态依赖。

### 1.4 Worker/Coordinator 独立部署测试程序

`build.sh` 同时编译 `coordinator_test` 和 `worker_test` 两个独立部署测试程序，用于验证 Worker/Coordinator 独立集成部署与服务发现对接：

```bash
# 编译全部三个目标（kvtest + coordinator_test + worker_test）
./build.sh -b bazel    # Bazel 源码集成模式
./build.sh -b cmake    # CMake SDK 链接模式

# 运行独立部署 E2E 测试（启动 mock 服务发现 + coordinator_test + worker_test）
bash tests/test_standalone_mode.sh
```

- `coordinator_test`：调用 `CoordinatorServer::GetInstance()->InitAndRun(options)` 启动 Coordinator，支持 `--jf`/`--hooks`/`--ttl`/`--expected-member-count` 参数
- `worker_test`：调用 `DataWorker::GetInstance()->InitAndRun(options)` 启动 Worker，支持 `--jf`/`--service` 参数
- `mock_jf_server.py`：模拟外部服务发现系统（注册/发现/心跳/TTL 过期），供测试验证对接流程

详细设计见 [jf-integration-design.md](jf-integration-design.md)。

---

## 2. 配置文件详解

### 2.1 公共配置模板

> 以下为**所有模式共用**的参数（代码默认值）。Pipeline/Cache/Benchmark 各自的特有参数见对应章节。

```json
{
  "mode": "pipeline",
  "instance_id": 0,
  "listen_port": 9000,
  "coordinator_address": "127.0.0.1:31511",
  "cluster_name": "",
  "host_id_env_name": "HOST_IP",
  "connect_options": {
    "connect_timeout_ms": 1000,
    "request_timeout_ms": 20,
    "enable_local_cache": false,
    "data_placement_policy": "PREFERRED_META_OWNER",
    "fast_transport_mem_size": "512MB"
  },
  "client_config": {
    "urma_send_lane_count_per_peer": 8,
    "urma_wr_token_capacity": 100,
    "urma_wr_token_wait_us": 5000,
    "urma_wr_token_recovery_timeout_ms": 5000
  },
  "data_sizes": ["1MB"],
  "set_param": {"ttl_second": 0},
  "num_threads": 4,
  "num_total_threads": 16,
  "metrics_interval_ms": 3000,
  "cpu_affinity": "",
  "numa_node": -1,
  "nodes": [],
  "peers": []
}
```

### 2.2 参数说明

#### 公共参数（所有模式）

| 参数 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `mode` | string | 自动推断 | 运行模式：`"pipeline"` / `"cache"` / `"benchmark"`，不设置时根据其他参数自动推断 |
| `instance_id` | int | 0 | 实例唯一标识，同一测试中不可重复 |
| `listen_port` | int | 9000 | HTTP 服务端口（接收通知） |
| `coordinator_address` | string | "" | Coordinator 的 IPv4 地址和端口，未配置 `jf_address` 时必填 |
| `jf_address` | string | "" | 外部服务发现地址，格式 `ip:port`。设置后通过 `UserCoordinatorDiscovery` 从服务发现获取 Coordinator 地址，优先级高于 `coordinator_address` |
| `jf_service` | string | "kvcache_coordinator" | 服务发现注册的服务名，配合 `jf_address` 使用 |
| `cluster_name` | string | "" | 集群名，多集群环境区分 |
| `host_id_env_name` | string | "HOST_IP" | Worker IP 环境变量名 |
| `connect_options.connect_timeout_ms` | int | 1000 | KVClient 连接超时（毫秒） |
| `connect_options.request_timeout_ms` | int | 20 | KVClient 请求超时（毫秒） |
| `connect_options.enable_local_cache` | bool | false | Get/MGet 走绑定 Worker；`false` 时按 metadata owner 走 Transport 层 |
| `connect_options.data_placement_policy` | string | "PREFERRED_META_OWNER" | Set/MSet 数据放置策略 |
| `connect_options.fast_transport_mem_size` | string | "512MB" | 快速传输内存大小，支持 KB/MB/GB 后缀 |
| `client_config.urma_send_lane_count_per_peer` | uint | SDK 默认值 8 | 单个远端 peer 可并发占用的 URMA send lane 上限，必须大于 0；实际值不超过 SDK 进程级 lane 池。省略 `client_config` 时不覆盖 SDK 配置。 |
| `client_config.urma_wr_token_capacity` | uint | SDK 默认值 100 | client 进程级 outstanding WR 额度，范围 [0, 65536]，0 关闭 WR 准入；首次 KVClient Init 固化。gen-config 对应 `--urma-wr-token-capacity`。 |
| `client_config.urma_wr_token_wait_us` | uint | SDK 默认值 5000 | 一次逻辑传输准入等待预算（微秒），范围 [0, 60000]；首次 KVClient Init 固化。gen-config 对应 `--urma-wr-token-wait-us`。 |
| `client_config.urma_wr_token_recovery_timeout_ms` | uint | SDK 默认值 5000 | WR 超龄回收阈值/隔离重试间隔/关闭排空预算（毫秒），范围 [1, 60000]；首次 KVClient Init 固化。gen-config 对应 `--urma-wr-token-recovery-timeout-ms`。 |
| `data_sizes` | string[] | ["1MB"] | 数据大小列表，支持 KB/MB/GB 后缀，随机选取 |
| `set_param.ttl_second` | uint | 0 | Set 操作 TTL（秒），0 = 永不过期。所有模式通用 |
| `num_threads` | int | 4 | Pipeline 写线程数 / Benchmark 并发线程数 / Cache 工作线程数 |
| `num_total_threads` | int | 16 | Pipeline 读写总线程数；仅显式配置 `num_threads` 时派生为其 2 倍，读线程数为 total 减 write |
| `metrics_interval_ms` | int | 3000 | 指标刷新间隔（毫秒） |
| `metrics_file` | string | 自动生成 | CSV 输出文件名，默认 `outputDir/latency_timeseries.csv` |
| `cpu_affinity` | string | "" | CPU 亲和性，如 "0-7" 或 "0,2,4,6"，空 = 自动检测。所有模式（Pipeline/Cache/Benchmark）均生效 |
| `numa_node` | int | -1 | NUMA 节点绑定，-1=禁用，非负=绑定到指定 node。需链接 libnuma，未编译时自动回退到 `cpu_affinity` |
| `nodes` | NodeInfo[] | [] | 集群节点列表（自动生成 peers） |
| `peers` | string[] | [] | Peer 地址列表，如 `["http://host:port"]` |
| `verify.level` | string | "size" | Get 数据校验级别：`"off"`（不校验）/ `"size"`（仅大小）/ `"sample"`（大小 + 采样内容）/ `"full"`（大小 + 全量内容）。Pipeline/Cache 模式生效 |
| `verify.sample_bytes` | string/int | "4KB" | `level=sample` 时每个采样段长度，支持 KB/MB 后缀 |
| `verify.sample_step` | string/int | "1MB" | `level=sample` 时采样段起始间隔，支持 KB/MB 后缀 |
| `verify.fail_op` | bool | false | 校验失败是否让操作计为失败（true=计入 Fail，false=仅记 verify_fail + 日志） |
| `env` | object | {} | 运行 kvtest 时注入的环境变量，部署时作为 `KEY=value` 前缀加到启动命令前。如 `{"HOST_IP": "10.0.0.1"}`（仅模板注入；`gen_config` 不再自动填充） |

#### Pipeline 模式参数

> 详细用法和示例见 [pipeline-guide.md](pipeline-guide.md)

| 参数 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `role` | string | "writer" | 角色：`"writer"` 或 `"reader"` |
| `pipeline` | string[] | ["setStringView"] | 写入流水线操作列表 |
| `notify_pipeline` | string[] | ["getBuffer"] | 收到通知后执行的操作列表 |
| `num_total_threads` | int | 16 | 读写总并发线程数；Pipeline 模式下必须大于 `num_threads`，write-only 配置按 2 倍派生 |
| `target_qps` | int | 100 | 目标 QPS，0 = 不限速；数组 = 多阶段压测 |
| `notify_count` | int | 10 | 每次操作后通知的 peer 数量 |
| `notify_interval_us` | int | 0 | 通知间隔（微秒），0 = 并行发送 |
| `notify_queue_max` | int | 65536 | 每个 notify 池的待处理任务上限；超出即丢弃并计数，0 = 无上限 |
| `enable_jitter` | bool | true | 启用随机抖动（在各线程自己的 lane 内错开请求时间）；关闭后严格按 slot 栅格触发 |
| `batch_keys_count` | int | 1 | 每次操作的 key 数量，用于 batch 操作 |
| `stage_duration_seconds` | int | 0 | 多阶段 QPS 时每阶段时长（秒） |

**可用操作类型：** `setStringView` / `getBuffer` / `exist` / `createBuffer` / `memoryCopy` / `setBuffer` / `mCreate` / `mSet` / `mGet` / `cacheGetOrCreate`

#### Cache 模式参数

> 详细用法和示例见 [cache-guide.md](cache-guide.md)

| 参数 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `key_pool_size` | int | 0 | Key 池初始大小，**0 = 禁用 Cache 模式** |
| `target_hit_rate` | double | 0.8 | 目标命中率，0 = 固定池大小（不自动调整），0.01~1.0 = 自动调整 |
| `max_key_pool_size` | int | 0 | Key 池上限，0 = 自动（`kMaxPoolSize` = 5M） |
| `inference_delay_ms` | int | 0 | 模拟推理延迟（毫秒），Cache miss 后的等待 |
| `warmup_retry_count` | int | 3 | 预热阶段每个 key 的最大重试次数 |
| `warmup_retry_delay_ms` | int | 1000 | 预热重试间隔（毫秒） |
| `warmup_timeout_seconds` | int | 300 | Reader 等待所有 Writer 预热完成的超时 |

#### Benchmark 模式参数

> 详细用法和示例见 [benchmark-guide.md](benchmark-guide.md)

| 参数 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `test_mode` | string | -- | 测试模式（16 种），详见 [benchmark-guide.md](benchmark-guide.md) |
| `worker_memory_mb` | int | 0 | Worker 共享内存上限（MB），用于计算每轮 key 数 |
| `duration_seconds` | int | 0 | Benchmark 轮次启动时限（秒），0 = 不限时；已启动轮次和子进程退出仍会完成 |
| `total_rounds` | int | 0 | 总轮数，0 = 不限轮 |
| `round_cleanup_wait_ms` | int | 3000 | `del` 清理后、下一轮开始前的等待时间（毫秒），0 = 不等待；等待不超过剩余运行时长 |
| `set_api` | string | "string_view" | Set API 路径：`"string_view"` 或 `"create_buffer"` |
| `cleanup_method` | string | "del" | 清理方式：`"del"`（每轮删除）、`"ttl"`（TTL 过期）或 `"none"`（仅 Set 模式，测量期间不清理，结束后统一删除） |
| `remote_worker.host` | string | "" | 远端 Worker 地址（部分模式必填）；`get_remote_direct` 留空时使用 ServiceDiscovery |
| `remote_worker.port` | int | 31501 | 远端 Worker 端口 |

---

## 3. 远程多节点部署

### 3.1 deploy_client.py 用法

```bash
python3 deploy_client.py deploy deploy.json config.json  # 部署 + 启动
python3 deploy_client.py stop deploy.json                 # 停止
python3 deploy_client.py collect deploy.json              # 收集结果
python3 deploy_client.py clean deploy.json                # 清理
```

### 3.2 部署配置文件

**`deploy.json` 示例（SSH 部署）：**
```json
{
  "remote_work_dir": "/tmp/kvclient_test",
  "transport": "ssh",
  "ssh_user": "root",
  "ssh_options": "-o StrictHostKeyChecking=no",
  "enable_procmon": false,
  "remote_sdk_dir": "/root/tmp/yr/datasystem/lib",
  "duration": "30s",
  "nodes": [
    {"host": "192.168.0.100", "ssh_port": 22, "instance_id": 0, "role": "writer", "port": 9000},
    {"host": "192.168.0.101", "ssh_port": 22, "instance_id": 1, "role": "reader", "port": 9001}
  ]
}
```

### 3.3 使用 gen-config 自动生成部署配置

通过 `--mode` 指定运行模式，生成对应的配置模板：

```bash
# Pipeline 模式：1 writer + N readers
python3 deploy_client.py gen-config -p ds-worker -n datasystem -w 1 \
  --mode pipeline --pipeline setStringView --target-qps 100

# Cache 模式：cacheGetOrCreate + 动态命中率
python3 deploy_client.py gen-config -p ds-worker -n datasystem -w 1 \
  --mode cache --pipeline cacheGetOrCreate --key-pool-size 100 \
  --target-hit-rate 0.8 --inference-delay 10

# Cache 模式 + 采样级数据校验（fail_op 让损坏计入 Fail）
python3 deploy_client.py gen-config -p ds-worker -n datasystem -w 1 \
  --mode cache --pipeline cacheGetOrCreate --key-pool-size 100 \
  --verify-level sample --verify-sample-bytes 4KB --verify-sample-step 1MB \
  --verify-fail-op

# Benchmark 模式：单节点 Set 性能测试（不需要 Pod 发现）
python3 deploy_client.py gen-config -p ds-worker -n datasystem \
  --mode benchmark --test-mode set_local --worker-memory-mb 4096 \
  --num-threads 16 --duration 30
```

**模式专属参数：**

| 参数 | 模式 | 说明 |
|------|------|------|
| `--mode` | 全部 | `pipeline` / `cache` / `benchmark`（必填） |
| `--pipeline` | Pipeline/Cache | 写入流水线操作，逗号分隔 |
| `--notify-pipeline` | Pipeline/Cache | 通知后操作，逗号分隔 |
| `--target-qps` | Pipeline/Cache | 目标 QPS（默认 100） |
| `--key-pool-size` | Cache（必填） | Key 池大小 |
| `--target-hit-rate` | Cache | 目标命中率 0.01~1.0 |
| `--inference-delay` | Cache | 模拟推理延迟（毫秒） |
| `--warmup-timeout` | Cache | 预热超时（秒） |
| `--test-mode` | Benchmark（必填） | `set_local`/`set_remote`/`get_local`/`get_cross_node`/`get_remote_direct`/`get_remote_cross` |
| `--worker-memory-mb` | Benchmark（必填） | Worker 共享内存（MB） |
| `--set-api` | Benchmark | `string_view` / `create_buffer` |
| `--duration` | Benchmark | 运行时长（秒） |
| `--total-rounds` | Benchmark | 总轮数 |
| `--ttl` | 全部 | TTL 秒数（默认 0，永不过期） |
| `--data-sizes` | 全部 | 数据大小，逗号分隔（默认 `1MB`） |
| `--num-threads` | 全部 | 工作线程数（默认 4） |
| `--num-total-threads` | Pipeline | 读写总线程数（默认 16）；读线程数为该值减去 `--num-threads` |
| `--verify-level` | Pipeline/Cache | Get 数据校验级别 `off`/`size`/`sample`/`full`（默认 `size`，仅传非默认值时写入 `verify` 块） |
| `--verify-sample-bytes` | Pipeline/Cache | `level=sample` 时每段长度（默认 `4KB`，支持 KB/MB/GB） |
| `--verify-sample-step` | Pipeline/Cache | `level=sample` 时采样段间隔（默认 `1MB`，支持 KB/MB/GB） |
| `--verify-fail-op` | Pipeline/Cache | 校验失败让操作计入 Fail（默认关，仅 `verify_fail`+1 + 告警） |
| `--enable-local-cache` | 全部 | 启用 SDK 客户端本地缓存（默认 `true`，裸 flag = `true`）。传 `false` 时 Get 走 Transport 层 |
| `--data-placement-policy` | 全部 | Set/MSet 数据放置策略，默认 `PREFERRED_SAME_NODE` |
| `--coordinator-address` | 全部 | 指定 Coordinator 地址 |

### 3.4 收集结果

`collect` 默认触发 summary 生成，并将各节点的 `metrics_*` 输出、`run.log`、
`resource_monitor.csv` 和 SDK 日志收集到 `collected/<节点>_<instance_id>/`。
SDK 日志目录默认为 `/root/.datasystem/logs`，默认收集 `*.log`、`*.log.gz`、`*.txt`。

只收集 access 接口日志及其 gzip 轮转文件：

```bash
python3 deploy_client.py collect deploy.json --sdk-only \
  --log-pattern '*access*.log' --log-pattern '*access*.gz' -o collected_access
```

`--sdk-only` 跳过 summary 生成、case 配置和 kvtest 输出收集。`--log-pattern` 是
共享选项 `--file-pattern` 的别名，可重复指定，
按文件名区分大小写匹配，多个模式取并集，递归扫描子目录；通配符需要加引号。
例如上述模式匹配 `access.log`、`client.access.log`、`access.log.1.gz`、`access.20260921.gz`，
不收集其他日志。使用 `--sdk-log-dir /path/to/logs` 可修改源目录。
单独使用 `--log-pattern` 会同时筛选 kvtest 输出和 SDK 日志；搭配 `--sdk-only`
仅扫描 SDK 目录，匹配文件保存在各节点收集目录的 `sdk/` 子目录中。
过滤在传输前执行，支持 SSH、kubectl 和 localhost；没有匹配文件时跳过日志传输。

使用 `--keyword` 时，远端默认通过 `grep -F` 做大小写敏感的固定字符串匹配；
可传 `--keyword-engine rg` 改用 `rg -F`。目标 Pod 或主机必须安装所选工具，
工具缺失或执行失败会将该目标标记为失败，不会退回 Python 匹配或全量下载。

---

## 4. 指标采集与分析

### 4.1 指标输出格式

**metrics CSV 格式：**
```csv
timestamp,op,count,success,fail,qps,avg_ms,p50_ms,p90_ms,p99_ms,p99_9_ms,min_ms,max_ms,bytes
```

**Summary 文件格式（退出时生成）：**
```
=== KVTest Summary ===
Instance ID: 0
Uptime: 33 seconds

--- cacheGetOrCreate ---
Total: 302, Success: 302, Fail: 0
Avg: 1.234ms, P90: 1.315ms, P99: 2.078ms, P99.9: 2.153ms
```

### 4.2 使用日志分析工具生成 HTML 报告

```bash
# Worker access log 报告
python3 scripts/generate_access_log_report.py /path/to/worker-logs \
  --since "2026-05-13T10:00:00" --interval 60000 -o report.html

# Worker resource log 报告
python3 scripts/generate_resource_report.py /path/to/worker-logs \
  --since "2026-05-13T10:00:00" --interval 60000 -o resource.html
```

### 4.3 采集并渲染进程资源报表

Worker 部署或启动时传入 `--enable-procmon`；Client 部署则在 `deploy.json` 中设置
`"enable_procmon": true`。采样结果写入 `resource_monitor.csv`，执行对应的 `collect`
命令后可生成独立 HTML 页面：

```bash
python3 parse_resource.py collected_worker_logs/<pod>/resource_monitor.csv \
  -o resource_monitor.html
```

每张图表底部都有带全量趋势预览的时间滑块，与 `kvcache_trace_report.py` 的横轴选择方式一致：
拖动左右两端调整起止时间，拖动滑块中间平移区间；图内滚轮缩放、按住鼠标拖动平移。
所有图表及滑块同步更新，点击“重置为全部时间”恢复全量视图。单击仍可锁定采样点，再次单击解锁。
时间范围包含两端；横轴使用浏览器本地时区，悬停仍显示原始采样时间。
也可在生成报告时指定初始范围，完整数据仍会保留在 HTML 中：

```bash
python3 parse_resource.py collected_worker_logs/<pod>/resource_monitor.csv \
  --start-time "2026-09-08T22:10:00+08:00" \
  --end-time "2026-09-08T22:30:00+08:00" -o resource_monitor.html
```

`--start-time` 和 `--end-time` 可以单独使用；不带时区偏移时，按生成报告的机器本地时区解释。

CSV 默认包含 CPU、RSS、匿名/共享内存、文件描述符、TCP 失败率和吞吐量。Worker 配置启用
`brpc_enable_builtin_services=true` 时，还会按秒采集 jemalloc 的
allocated、active、resident、metadata、mapped、retained、dirty 和 muzzy 指标。读取失败时
jemalloc 内存列留空，`jemalloc_stats_available` 与 `jemalloc_stats_read_failures` 用于判断缺口原因。

启用 `brpc_enable_builtin_services=true` 后，同一轮 HTTP `/vars` 采样还记录：

| CSV 列 | 含义 |
| --- | --- |
| `bthread_keytable_count` / `bthread_keytable_memory` | 存活 keytable 数及表结构内存（字节，包含缓存的表，不包含表指针指向的业务对象） |
| `bthread_count` | 已创建、尚未结束的 bthread 数，包含内部任务，不等于活跃请求数 |
| `bthread_worker_count` / `bthread_worker_usage` | 实际调度 worker 线程数 / CPU 时间折算的 worker 使用量 |
| `bthread_group_status` / `bthread_local_runqueue_count` | 非空本地运行队列 JSON（从 0 开始的组索引到长度）/ 所有组长度之和 |
| `brpc_active_requests` / `brpc_method_concurrency` | 目标端口各业务 RPC 方法 concurrency 的合计 / 仅非零方法的紧凑 JSON 明细 |
| `brpc_stats_available` / `brpc_stats_read_failures` | 本轮是否读到 `bthread_count` / 累计缺失次数；其他字段缺失时各自留空 |

这些统计不依赖 jemalloc profiling。RSS 已由 `rss_mb` 记录。
`bthread_concurrency` 是配置值，不采集。bRPC 1.15 的 `bthread_group_status` 只统计本地运行队列，
不包含 remote/priority 队列，也不包含挂起等待的 bthread，因此不导出未经证实的 pending/suspended 总数。
精确的全局 pending/suspended 计数需要在 bRPC 调度状态转换处增加统计。
活跃请求数只覆盖已经进入各业务 RPC 方法统计生命周期的请求，不含 SDK 的整个 Set/Get 生命周期、
入站解析队列或独立后台任务；各计数依次读取，并非原子快照。合计不使用可能因关闭限流而恒为零的
server 级 concurrency，也不累加 `max_concurrency`。HTML 分别展示 bthread/keytable 数量、keytable 结构内存（字节）、worker 使用量、活跃 RPC 与本地队列、采集状态图表。
图表沿用同步时间滑块和采样点提示；缺失值显示为缺口，全空指标不生成曲线。
`brpc_method_concurrency` 去掉重复的 `rpc_server_<port>_` 前缀和 `_concurrency` 后缀，保留服务及方法名，避免同名方法混淆。
`bthread_group_status` 仅保存非空队列的组索引和长度；组索引不是线程 TID。
这两列成功采集且全部为零时写 `{}`，不可用时留空；总量指标仍统计全部项。
新版明细格式为稀疏 JSON，升级采集器时应另起 CSV，避免与旧版完整名称/空格列表混用。
明细保留在 CSV，不转换为数值曲线。

手工采集示例（在目标 Worker 容器中，填写实际 PID、监听 IP 和 bRPC 端口）：

```bash
python3 tests/kvtest/tools/procmon.py --pid <worker-pid> -i 1 \
  --brpc-bvar-host <worker-ip> --brpc-bvar-port <worker-port> \
  --output /tmp/runtime-capture/resource_monitor.csv
```

先创建输出目录。内置服务已启用时，无需重启 Worker，只需使用新版 procmon 启动采集。
部署脚本的 `--enable-procmon` 会沿用原有端口配置自动采集。升级采集器前归档原 CSV；
新版拒绝向不同表头的旧 CSV 追加，以免新列与旧表头错位。回退脚本时也应使用新的输出文件。

### 4.4 采集 Worker jemalloc heap profile

先使用仓库根目录的 `build.sh -x on` 构建带 jemalloc profiling 能力的 Worker 包。使用
`deploy_worker.py` 的 `start` 或 `deploy` 子命令时，只需传入 `--jemalloc-prof-options`；该参数存在
即启用 profiling，不需要额外的开关：

```bash
python3 deploy_worker.py deploy -p ds-worker -n datasystem \
  -c worker.config --whl /path/to/datasystem.whl \
  --jemalloc-prof-options 'prof_final:true,lg_prof_sample:20,lg_prof_interval:30'
```

脚本会把配置传给 `dscli --jemalloc_prof_conf`。`dscli` 自动补充 `prof:true`；没有显式配置
`prof_prefix` 时，profile 默认写到 Worker `log_dir` 下的
`jemalloc/datasystem_worker.*.heap`。`prof_final:true` 在 Worker 正常退出时生成最终 profile，
`lg_prof_interval` 则按累计分配字节数生成周期 profile。该参数仅适用于 dscli 模式，不能与
`-S/--standalone` 同时使用。

### 4.5 向 Worker 进程注入环境变量

`deploy_worker.py` 的 `start` 或 `deploy` 子命令支持 `--env NAME=VALUE`（可重复），用于设置
`dscli` 没有对应命令行开关的环境变量。`dscli` 会把自己的环境原样传给 fork 出的服务进程，
因此该参数可以直达 Worker 二进制：

```bash
python3 deploy_worker.py deploy -p ds-worker -n datasystem \
  -c worker.config --whl /path/to/datasystem.whl \
  --env ASAN_OPTIONS=log_path=/var/log/datasystem/asan.%p.log
```

典型用途是让 ASan/UBSan 构建在运行期输出报告（构建方式见
`docs/source_zh_cn/installation/build_guide/bazel_build.md` 的 `-S address`）。这里应使用
`log_path` 而不是依赖 stderr：dscli 模式下 Worker 的 stderr 是 `dscli` 进程持有的管道，
`dscli start` 就绪退出后管道读端随之关闭，此后写入 stderr 的 sanitizer 报告不会落到任何地方。
`log_path` 直接写文件，`%p` 展开为 PID，多个 Worker 不会互相覆盖。

把 `log_path` 放在 Worker `log_dir` 下（上面的 `/var/log/datasystem` 需替换为配置里实际的
`log_dir`），`deploy_worker.py collect` 就能把它和其他日志一起收回来。

变量名必须是 shell 标识符（字母或下划线开头，只含字母、数字、下划线）；变量值由脚本做 shell
转义，可包含空格与 `=`。该参数仅适用于 dscli 模式，不能与 `-S/--standalone` 同时使用。

---

## 5. 故障排查

### 5.1 常见问题

| 问题 | 原因 | 解决方案 |
|------|------|---------|
| `KVClient init failed: connection refused` | Worker 未启动或端口不对 | 检查 `dscli start -w` |
| `Warmup Set failed permanently` | Worker 共享内存不足 | 增大 `--shared_memory_size_mb` 或减少 `key_pool_size` |
| `warmupTimeoutSeconds exceeded` | Reader 等待 Writer 预热超时 | 检查网络连通性，增大 `warmup_timeout_seconds` |
| `libdatasystem.so: not found` | LD_LIBRARY_PATH 未设置 | `export LD_LIBRARY_PATH=./lib:$LD_LIBRARY_PATH` |
| `GLIBCXX_3.4.30 not found` | 目标系统 GCC 版本低 | 已静态链接 libstdc++，检查其他动态库冲突 |
| 命中率始终 100% 不收敛 | TTL=0 导致 miss 后立即填充 | 设置 `set_param.ttl_second > 0` 或接受满池行为 |
| Pool 大小不调整 | `target_hit_rate` 未设置或为 0 | 设置 `target_hit_rate` 为 0.01~1.0 |
| `RocksDB LOCK: Resource temporarily unavailable` | 多 Worker 共享默认 RocksDB 目录 | 每个 Worker 使用独立 `rocksdb_store_dir` |

**多 Worker RocksDB 冲突解决：**
```bash
# Worker 1
dscli start -w --worker_address 127.0.0.1:31501 --coordinator_address 127.0.0.1:31511

# Worker 2（独立路径）
dscli generate_config -o ./
# 编辑 rocksdb_store_dir 和 worker_address
dscli start -f worker_config.json
```

### 5.2 优雅退出

`Ctrl+C` 或 `SIGTERM` 触发：停止写入线程 → 停止 HTTP 服务器 → 刷新指标 → 生成 Summary → 退出。Summary 写入 `summary_{instance_id}_{timestamp}.txt`。
