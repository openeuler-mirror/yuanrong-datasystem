# GLM-5.2 · PD 分离

openYuanrong KVCache 采用分布式元数据管理，支持千级节点部署，并针对昇腾 NPU 优化缓存存储与访问，提升 vLLM Ascend 的推理性能。

## 部署视图

- **openYuanrong SDK** 内置于 vLLM Worker，支持本地和跨节点读写 KV 块。
- **Worker** 使用本机 DDR 缓存 KV 块，各节点的 Worker 组成共享缓存池。
- **Coordinator** 管理 Worker 的注册和状态，支持[多节点高可用部署](../../deployment/dscli.md#coordinator-多节点部署)。本例在节点 0 单实例部署。

::::{tab-set}

:::{tab-item} A3
:sync: a3

本例采用 2P + 2D 部署，使用 4 台 A3 服务器，每台配置 16 个 NPU 逻辑设备。请求代理部署在节点 0。

- **Prefill（节点 0–1）**　各节点通过流水线并行组成一个实例（PP=2、TP=16），仅节点 0 接收代理转发的请求。
- **Decode（节点 2–3）**　DP=16、TP=2，每个节点运行 8 个 DP rank。

![A3 GLM-5.2 PD 分离，每个节点的 16 个 vLLM Worker 通过内置 SDK 访问各节点 Worker 组成的 KVCache 池](images/pd-2.svg)
:::

:::{tab-item} A2
:sync: a2

本例采用 4P + 4D 部署，使用 8 台 A2 服务器，每台配置 8 个 NPU 逻辑设备。请求代理部署在节点 0。

- **Prefill（节点 0–3）**　各节点通过流水线并行组成一个实例（PP=4、TP=8），仅节点 0 接收代理转发的请求。
- **Decode（节点 4–7）**　DP=16、TP=2，每个节点运行 4 个 DP rank。

![A2 GLM-5.2 PD 分离，每个节点的 8 个 vLLM Worker 通过内置 SDK 访问各节点 Worker 组成的 KVCache 池](images/pd-4.svg)
:::

::::

## 下载权重

**每台宿主机执行。** 已有完整权重可直接跳到「创建容器」。未安装 ModelScope 时先执行 `pip install modelscope`。

下载 [GLM-5.2 W8A8C8 量化权重](https://www.modelscope.cn/models/Eco-Tech/GLM-5.2-w8a8c8)。

```bash
modelscope download \
  --model Eco-Tech/GLM-5.2-w8a8c8 \
  --local_dir /home/models/GLM-5.2-w8a8c8
```

## 创建容器

**每台宿主机执行。** 安装[驱动和 Ascend Docker Runtime](environment.md#宿主机检查)后，使用 [vLLM Ascend v0.32.0rc1](https://docs.vllm.ai/projects/ascend/en/v0.32.0rc/tutorials/models/GLM5.2.html) 发布镜像创建一个 `yr-infer` 容器。

已有权重时，将最后一个 `-v` 中冒号前的路径换成权重目录，保留 `:/models:ro`。目录中应包含模型配置、分词器和全部权重分片。

::::{tab-set}

:::{tab-item} A3
:sync: a3

```bash
docker run -dit \
  --name yr-infer \
  --runtime ascend \
  --net=host \
  --ipc=host \
  -e ASCEND_VISIBLE_DEVICES=0-15 \
  -v /etc/hccn.conf:/etc/hccn.conf \
  -v /home/models/GLM-5.2-w8a8c8:/models:ro \
  quay.io/ascend/vllm-ascend:v0.32.0rc1-a3 bash
```
:::

:::{tab-item} A2
:sync: a2

```bash
docker run -dit \
  --name yr-infer \
  --runtime ascend \
  --net=host \
  --ipc=host \
  -e ASCEND_VISIBLE_DEVICES=0-7 \
  -v /etc/hccn.conf:/etc/hccn.conf \
  -v /home/models/GLM-5.2-w8a8c8:/models:ro \
  quay.io/ascend/vllm-ascend:v0.32.0rc1 bash
```
:::

::::

容器启动后，在各宿主机执行以下命令进入容器，完成安装和部署。

```bash
docker exec -it yr-infer bash
```

## 安装与配置

```{include} environment.md
:start-after: <!-- install-start -->
:end-before: <!-- install-end -->
```

```{include} environment.md
:start-after: <!-- patch-start -->
:end-before: <!-- patch-end -->
```

## 部署 openYuanrong KVCache

```{include} environment.md
:start-after: <!-- kv-cache-start -->
:end-before: <!-- kv-cache-end -->
```

如需在加载模型前单独检查 Worker 与 NPU 之间的数据传输，可在各容器执行[设备读写验证](environment.md#验证-kv-设备读写)。

## 启动推理

本例沿用 [vLLM Ascend 的共享部署配置](https://docs.vllm.ai/projects/ascend/en/v0.32.0rc/tutorials/models/GLM5.2.html)。上游 PD 分离测试使用 GLM-5.3 权重，GLM-5.2 的精度和性能需在目标环境验证。

在启动 Worker 的容器终端中执行以下命令，沿用 `WORKER_ADDR` 中的业务 IP。

> **确定网卡名**　在宿主机执行 `ip -br -4 addr`，找到该业务 IP 所在行，将第一列的网卡名填入 `NIC_NAME`。例如，输出为 `enp3s0 UP 192.0.2.10/24` 时，设置 `NIC_NAME=enp3s0`。

先在各 Decode 节点执行启动命令，再启动各 Prefill 节点。同组节点需同时运行，全部就绪后再启动请求代理。

`MultiConnector` 使用 Mooncake 在 Prefill 和 Decode 之间传输当前请求的 KV 块，通过 `AscendStoreConnector` 的 `yuanrong` 后端跨请求复用缓存。两端使用相同的模型和种子。

### Decode 节点

::::{tab-set}

:::{tab-item} A3
:sync: a3

在节点 2–3 分别启动 8 个进程，HTTP 端口范围为 8000–8007。

将 `NODE_ID` 设为部署图中的节点编号（示例为 `2`）。所有 Decode 节点的 `D0` 均设为节点 2 的业务 IP。

```bash
NIC_NAME=enp3s0
NODE_ID=2
D0=192.0.2.12
export VLLM_HOST_IP=${WORKER_ADDR%:*}
export HCCL_IF_IP="$VLLM_HOST_IP"
export HCCL_SOCKET_IFNAME="$NIC_NAME"
export GLOO_SOCKET_IFNAME="$NIC_NAME"
export TP_SOCKET_IFNAME="$NIC_NAME"
export PYTHONHASHSEED=0
export YR_CONFIG_PATH=/workspace/yuanrong.json
export PYTORCH_NPU_ALLOC_CONF=expandable_segments:True
export VLLM_USE_V2_MODEL_RUNNER=0
export ACL_OP_INIT_MODE=1
export ASCEND_LOCAL_COMM_RES='{"version":"1.2"}'
export VLLM_EXECUTE_MODEL_TIMEOUT_SECONDS=30000
export HCCL_CONNECT_TIMEOUT=1800
export HCCL_EXEC_TIMEOUT=1800
export OMP_PROC_BIND=false
export OMP_NUM_THREADS=10
export VLLM_ENGINE_READY_TIMEOUT_S=36000
export HCCL_OP_EXPANSION_MODE=AIV
export HCCL_BUFFSIZE=1024
devices=(0,1 2,3 4,5 6,7 8,9 10,11 12,13 14,15)

(
  pids=()
  trap 'kill "${pids[@]}" 2>/dev/null; exit 130' INT TERM
  for ((i=0; i<8; i++)); do
    rank=$(((NODE_ID - 2) * 8 + i))
    port=$((8000 + i))
    export ASCEND_RT_VISIBLE_DEVICES="${devices[i]}"

    vllm serve /models \
      --host "$VLLM_HOST_IP" \
      --port "$port" \
      --served-model-name glm-5.2 \
      --data-parallel-size 16 \
      --tensor-parallel-size 2 \
      --data-parallel-rank "$rank" \
      --data-parallel-address "$D0" \
      --data-parallel-rpc-port 10521 \
      --enable-expert-parallel \
      --enable-prefix-caching \
      --quantization ascend \
      --trust-remote-code \
      --seed 1024 \
      --max-model-len 200000 \
      --enable-auto-tool-choice \
      --tool-call-parser glm47 \
      --reasoning-parser glm47 \
      --kv-cache-dtype int8 \
      --attention_config.indexer_kv_dtype int8 \
      --enable-chunked-prefill \
      --safetensors-load-strategy prefetch \
      --gpu-memory-utilization 0.92 \
      --max-num-seqs 64 \
      --async-scheduling \
      --compilation-config '{"cudagraph_mode": "FULL_DECODE_ONLY"}' \
      --max-num-batched-tokens 256 \
      --speculative-config '{"method": "mtp", "num_speculative_tokens": 5, "enforce_eager": true}' \
      --additional-config '{
        "scheduler_config": {"recompute_scheduler_enable": true},
        "multistream_overlap_shared_expert": true
      }' \
      --kv-transfer-config '{
        "kv_connector": "MultiConnector",
        "kv_role": "kv_consumer",
        "kv_port": 30200,
        "kv_load_failure_policy": "fail",
        "kv_connector_extra_config": {
          "connectors": [
            {
              "kv_connector": "MooncakeConnectorV2",
              "kv_role": "kv_consumer",
              "kv_port": 30200,
              "kv_connector_extra_config": {
                "prefill": {
                  "dp_size": 1,
                  "tp_size": 16,
                  "pp_size": 2,
                  "pp_layer_partition": "42,36"
                },
                "decode": {"dp_size": 16, "tp_size": 2},
                "use_ascend_direct": true
              }
            },
            {
              "kv_connector": "AscendStoreConnector",
              "kv_role": "kv_consumer",
              "kv_connector_extra_config": {
                "backend": "yuanrong",
                "use_layerwise": false,
                "lookup_rpc_port": "0"
              }
            }
          ]
        }
      }' > "/workspace/serve-$port.log" 2>&1 &
    pids+=("$!")
  done
  wait
)
```
:::

:::{tab-item} A2
:sync: a2

在节点 4–7 分别启动 4 个进程，HTTP 端口范围为 8000–8003。

将 `NODE_ID` 设为部署图中的节点编号（示例为 `4`）。所有 Decode 节点的 `D0` 均设为节点 4 的业务 IP。

```bash
NIC_NAME=enp3s0
NODE_ID=4
D0=192.0.2.14
export VLLM_HOST_IP=${WORKER_ADDR%:*}
export HCCL_IF_IP="$VLLM_HOST_IP"
export HCCL_SOCKET_IFNAME="$NIC_NAME"
export GLOO_SOCKET_IFNAME="$NIC_NAME"
export TP_SOCKET_IFNAME="$NIC_NAME"
export PYTHONHASHSEED=0
export YR_CONFIG_PATH=/workspace/yuanrong.json
export PYTORCH_NPU_ALLOC_CONF=expandable_segments:True
export VLLM_USE_V2_MODEL_RUNNER=0
export ACL_OP_INIT_MODE=1
export ASCEND_LOCAL_COMM_RES='{"version":"1.2"}'
export VLLM_EXECUTE_MODEL_TIMEOUT_SECONDS=30000
export HCCL_INTRA_ROCE_ENABLE=1
export HCCL_CONNECT_TIMEOUT=1800
export HCCL_EXEC_TIMEOUT=1800
export OMP_PROC_BIND=false
export OMP_NUM_THREADS=10
export VLLM_ENGINE_READY_TIMEOUT_S=36000
export HCCL_OP_EXPANSION_MODE=AIV
export HCCL_BUFFSIZE=1024
devices=(0,1 2,3 4,5 6,7)

(
  pids=()
  trap 'kill "${pids[@]}" 2>/dev/null; exit 130' INT TERM
  for ((i=0; i<4; i++)); do
    rank=$(((NODE_ID - 4) * 4 + i))
    port=$((8000 + i))
    export ASCEND_RT_VISIBLE_DEVICES="${devices[i]}"

    vllm serve /models \
      --host "$VLLM_HOST_IP" \
      --port "$port" \
      --served-model-name glm-5.2 \
      --data-parallel-size 16 \
      --tensor-parallel-size 2 \
      --data-parallel-rank "$rank" \
      --data-parallel-address "$D0" \
      --data-parallel-rpc-port 10521 \
      --enable-expert-parallel \
      --enable-prefix-caching \
      --quantization ascend \
      --trust-remote-code \
      --seed 1024 \
      --max-model-len 200000 \
      --enable-auto-tool-choice \
      --tool-call-parser glm47 \
      --reasoning-parser glm47 \
      --kv-cache-dtype int8 \
      --attention_config.indexer_kv_dtype int8 \
      --enable-chunked-prefill \
      --safetensors-load-strategy prefetch \
      --gpu-memory-utilization 0.92 \
      --max-num-seqs 64 \
      --async-scheduling \
      --compilation-config '{"cudagraph_mode": "FULL_DECODE_ONLY"}' \
      --max-num-batched-tokens 256 \
      --speculative-config '{"method": "mtp", "num_speculative_tokens": 5, "enforce_eager": true}' \
      --additional-config '{
        "scheduler_config": {"recompute_scheduler_enable": true},
        "enable_shared_expert_dp": true
      }' \
      --kv-transfer-config '{
        "kv_connector": "MultiConnector",
        "kv_role": "kv_consumer",
        "kv_port": 30200,
        "kv_load_failure_policy": "fail",
        "kv_connector_extra_config": {
          "connectors": [
            {
              "kv_connector": "MooncakeConnectorV2",
              "kv_role": "kv_consumer",
              "kv_port": 30200,
              "kv_connector_extra_config": {
                "prefill": {
                  "dp_size": 1,
                  "tp_size": 8,
                  "pp_size": 4,
                  "pp_layer_partition": "20,20,20,18"
                },
                "decode": {"dp_size": 16, "tp_size": 2},
                "use_ascend_direct": true
              }
            },
            {
              "kv_connector": "AscendStoreConnector",
              "kv_role": "kv_consumer",
              "kv_connector_extra_config": {
                "backend": "yuanrong",
                "use_layerwise": false,
                "lookup_rpc_port": "0"
              }
            }
          ]
        }
      }' > "/workspace/serve-$port.log" 2>&1 &
    pids+=("$!")
  done
  wait
)
```
:::

::::

### Prefill 节点

::::{tab-set}

:::{tab-item} A3
:sync: a3

在节点 0–1 执行。节点 0 提供 HTTP 服务，其余节点以 `--headless` 模式参与流水线并行。

将 `NODE_ID` 设为部署图中的节点编号（示例为 `0`）。

```bash
NIC_NAME=enp3s0
NODE_ID=0
export VLLM_HOST_IP=${WORKER_ADDR%:*}
export HCCL_IF_IP="$VLLM_HOST_IP"
export HCCL_SOCKET_IFNAME="$NIC_NAME"
export GLOO_SOCKET_IFNAME="$NIC_NAME"
export TP_SOCKET_IFNAME="$NIC_NAME"
export PYTHONHASHSEED=0
export YR_CONFIG_PATH=/workspace/yuanrong.json
export PYTORCH_NPU_ALLOC_CONF=expandable_segments:True
export VLLM_USE_V2_MODEL_RUNNER=0
export ACL_OP_INIT_MODE=1
export ASCEND_LOCAL_COMM_RES='{"version":"1.2"}'
export VLLM_EXECUTE_MODEL_TIMEOUT_SECONDS=30000
export HCCL_CONNECT_TIMEOUT=1800
export HCCL_EXEC_TIMEOUT=1800
export OMP_PROC_BIND=false
export OMP_NUM_THREADS=10
export VLLM_ENGINE_READY_TIMEOUT_S=36000
export HCCL_OP_EXPANSION_MODE=AIV
export HCCL_BUFFSIZE=1024
export VLLM_PP_LAYER_PARTITION=42,36

EXTRA=()
if (( NODE_ID > 0 )); then
  EXTRA=(--headless)
fi

vllm serve /models \
  --host "$VLLM_HOST_IP" \
  --port 8000 \
  --served-model-name glm-5.2 \
  --tensor-parallel-size 16 \
  --enable-expert-parallel \
  --enable-prefix-caching \
  --pipeline-parallel-size 2 \
  --distributed-executor-backend mp \
  --master-addr "${COORDINATOR_ADDR%:*}" \
  --master-port 7060 \
  --nnodes 2 \
  --node-rank "$NODE_ID" \
  --quantization ascend \
  --trust-remote-code \
  --seed 1024 \
  --max-model-len 200000 \
  --enable-auto-tool-choice \
  --tool-call-parser glm47 \
  --reasoning-parser glm47 \
  --kv-cache-dtype int8 \
  --attention_config.indexer_kv_dtype int8 \
  --enable-chunked-prefill \
  --safetensors-load-strategy prefetch \
  --gpu-memory-utilization 0.92 \
  --max-num-seqs 64 \
  --enforce-eager \
  --max-num-batched-tokens 16384 \
  --async-scheduling \
  --speculative-config '{"method": "mtp", "num_speculative_tokens": 1, "enforce_eager": true}' \
  --additional-config '{
    "enable_dsa_cp": true,
    "enable_flashcomm1": true,
    "enable_shared_expert_dp": true,
    "enable_fused_mc2": 2
  }' \
  "${EXTRA[@]}" \
  --kv-transfer-config '{
    "kv_connector": "MultiConnector",
    "kv_role": "kv_producer",
    "kv_port": 30000,
    "kv_load_failure_policy": "fail",
    "kv_connector_extra_config": {
      "connectors": [
        {
          "kv_connector": "MooncakeConnectorV2",
          "kv_role": "kv_producer",
          "kv_port": 30000,
          "kv_connector_extra_config": {
            "prefill": {
              "dp_size": 1,
              "tp_size": 16,
              "pp_size": 2,
              "pp_layer_partition": "42,36"
            },
            "decode": {"dp_size": 16, "tp_size": 2},
            "use_ascend_direct": true
          }
        },
        {
          "kv_connector": "AscendStoreConnector",
          "kv_role": "kv_producer",
          "kv_connector_extra_config": {
            "backend": "yuanrong",
            "use_layerwise": false,
            "lookup_rpc_port": "0"
          }
        }
      ]
    }
  }'
```
:::

:::{tab-item} A2
:sync: a2

在节点 0–3 执行。节点 0 提供 HTTP 服务，其余节点以 `--headless` 模式参与流水线并行。启动前请核对 [Mooncake 本地 DP rank 兼容性](faq.md#mooncake-本地-dp-rank-兼容性)。

将 `NODE_ID` 设为部署图中的节点编号（示例为 `0`）。

```bash
NIC_NAME=enp3s0
NODE_ID=0
export VLLM_HOST_IP=${WORKER_ADDR%:*}
export HCCL_IF_IP="$VLLM_HOST_IP"
export HCCL_SOCKET_IFNAME="$NIC_NAME"
export GLOO_SOCKET_IFNAME="$NIC_NAME"
export TP_SOCKET_IFNAME="$NIC_NAME"
export PYTHONHASHSEED=0
export YR_CONFIG_PATH=/workspace/yuanrong.json
export PYTORCH_NPU_ALLOC_CONF=expandable_segments:True
export VLLM_USE_V2_MODEL_RUNNER=0
export ACL_OP_INIT_MODE=1
export ASCEND_LOCAL_COMM_RES='{"version":"1.2"}'
export VLLM_EXECUTE_MODEL_TIMEOUT_SECONDS=30000
export HCCL_INTRA_ROCE_ENABLE=1
export HCCL_CONNECT_TIMEOUT=1800
export HCCL_EXEC_TIMEOUT=1800
export OMP_PROC_BIND=false
export OMP_NUM_THREADS=10
export VLLM_ENGINE_READY_TIMEOUT_S=36000
export HCCL_OP_EXPANSION_MODE=AIV
export HCCL_BUFFSIZE=1024
export VLLM_PP_LAYER_PARTITION=20,20,20,18

EXTRA=()
if (( NODE_ID > 0 )); then
  EXTRA=(--headless)
fi

vllm serve /models \
  --host "$VLLM_HOST_IP" \
  --port 8000 \
  --served-model-name glm-5.2 \
  --tensor-parallel-size 8 \
  --enable-expert-parallel \
  --enable-prefix-caching \
  --pipeline-parallel-size 4 \
  --distributed-executor-backend mp \
  --master-addr "${COORDINATOR_ADDR%:*}" \
  --master-port 7060 \
  --nnodes 4 \
  --node-rank "$NODE_ID" \
  --quantization ascend \
  --trust-remote-code \
  --seed 1024 \
  --max-model-len 200000 \
  --enable-auto-tool-choice \
  --tool-call-parser glm47 \
  --reasoning-parser glm47 \
  --kv-cache-dtype int8 \
  --attention_config.indexer_kv_dtype int8 \
  --enable-chunked-prefill \
  --safetensors-load-strategy prefetch \
  --gpu-memory-utilization 0.92 \
  --max-num-seqs 64 \
  --enforce-eager \
  --max-num-batched-tokens 8192 \
  --no-async-scheduling \
  --speculative-config '{"method": "mtp", "num_speculative_tokens": 1, "enforce_eager": true}' \
  --additional-config '{
    "enable_dsa_cp": true,
    "enable_flashcomm1": true,
    "enable_shared_expert_dp": true,
    "scheduler_config": {"profiling_chunk_config": {"enabled": true}}
  }' \
  "${EXTRA[@]}" \
  --kv-transfer-config '{
    "kv_connector": "MultiConnector",
    "kv_role": "kv_producer",
    "kv_port": 30000,
    "kv_load_failure_policy": "fail",
    "kv_connector_extra_config": {
      "connectors": [
        {
          "kv_connector": "MooncakeConnectorV2",
          "kv_role": "kv_producer",
          "kv_port": 30000,
          "kv_connector_extra_config": {
            "prefill": {
              "dp_size": 1,
              "tp_size": 8,
              "pp_size": 4,
              "pp_layer_partition": "20,20,20,18"
            },
            "decode": {"dp_size": 16, "tp_size": 2},
            "use_ascend_direct": true
          }
        },
        {
          "kv_connector": "AscendStoreConnector",
          "kv_role": "kv_producer",
          "kv_connector_extra_config": {
            "backend": "yuanrong",
            "use_layerwise": false,
            "lookup_rpc_port": "0"
          }
        }
      ]
    }
  }'
```
:::

::::

### 请求代理

Prefill 日志输出到当前终端。Decode 日志按端口写入 `/workspace/serve-<端口>.log`。确认各 HTTP 实例的日志中均出现 `Application startup complete`。

在**节点 0 的宿主机另开终端**，先进入容器。

```bash
docker exec -it yr-infer bash
```

Prefill 组仅节点 0 对外提供服务，`P0` 填节点 0 的业务 IP。按节点编号升序将 Decode 组的业务 IP 填入 `D0`、`D1` 等变量，均不含端口。命令会先检查后端的 `/health`。若镜像缺少代理，先[提取官方代理](environment.md#准备请求代理)。

::::{tab-set}

:::{tab-item} A3
:sync: a3

```bash
P0=192.0.2.10
D0=192.0.2.12 D1=192.0.2.13
export no_proxy="$P0,$D0,$D1"
curl -fsS --fail-early "http://${P0}:8000/health" &&
curl -fsS --fail-early "http://${D0}:[8000-8007]/health" &&
curl -fsS --fail-early "http://${D1}:[8000-8007]/health" &&
python3 /vllm-workspace/vllm-ascend/examples/disaggregated_prefill_v1/load_balance_proxy_server_example.py \
  --host "$P0" \
  --port 18020 \
  --prefiller-hosts "$P0" \
  --prefiller-ports 8000 \
  --decoder-hosts $(yes "$D0" | head -n 8) \
    $(yes "$D1" | head -n 8) \
  --decoder-ports {8000..8007} {8000..8007}
```
:::

:::{tab-item} A2
:sync: a2

```bash
P0=192.0.2.10
D0=192.0.2.14 D1=192.0.2.15 D2=192.0.2.16 D3=192.0.2.17
export no_proxy="$P0,$D0,$D1,$D2,$D3"
curl -fsS --fail-early "http://${P0}:8000/health" &&
curl -fsS --fail-early "http://${D0}:[8000-8003]/health" &&
curl -fsS --fail-early "http://${D1}:[8000-8003]/health" &&
curl -fsS --fail-early "http://${D2}:[8000-8003]/health" &&
curl -fsS --fail-early "http://${D3}:[8000-8003]/health" &&
python3 /vllm-workspace/vllm-ascend/examples/disaggregated_prefill_v1/load_balance_proxy_server_example.py \
  --host "$P0" \
  --port 18020 \
  --prefiller-hosts "$P0" \
  --prefiller-ports 8000 \
  --decoder-hosts $(yes "$D0" | head -n 4) \
    $(yes "$D1" | head -n 4) \
    $(yes "$D2" | head -n 4) \
    $(yes "$D3" | head -n 4) \
  --decoder-ports {8000..8003} {8000..8003} {8000..8003} {8000..8003}
```
:::

::::

看到代理监听 18020 端口后保留该终端，继续验证。

## 验证推理

在**节点 0 的宿主机另开终端**，保留已启动的服务。

```bash
docker exec -it yr-infer bash
```

进入容器后执行下列命令。先检查代理接口，成功后向模型发送「你好」。把 `192.0.2.10` 换成节点 0 的业务 IP。

```bash
HOST_IP=192.0.2.10
export no_proxy="$HOST_IP"
export API="http://$HOST_IP:18020"
export MODEL=glm-5.2
export METRICS="http://$HOST_IP:8000/metrics"
curl -fsS "$API/healthcheck" &&
curl -fsS -w '\n' "$API/v1/chat/completions" \
  --max-time 180 \
  -H 'Content-Type: application/json' \
  -d '{"model":"glm-5.2","messages":[{"role":"user","content":"你好"}],"max_tokens":64}'
```

响应中 `choices[0].message` 含正文或思考内容，说明对话链路已通。

### 检查外部缓存命中

在刚才发送对话请求的终端继续执行。

```{include} performance.md
:start-after: <!-- hits-start -->
:end-before: <!-- hits-end -->
```

如需测量加速效果，请继续[对比首 token 时延](performance.md#对比首-token-时延)。

## 停止服务

```{include} environment.md
:start-after: <!-- stop-start -->
:end-before: <!-- stop-end -->
```

[常见问题与解答（Q&A）](faq.md)
