# DeepSeek-V4.1-Flash · PD 分离

openYuanrong KVCache 采用分布式元数据管理，支持千级节点部署，并针对昇腾 NPU 优化缓存存储与访问，提升 vLLM Ascend 的推理性能。

## 部署视图

- **openYuanrong SDK** 内置于 vLLM Worker，支持本地和跨节点读写 KV 块。
- **Worker** 使用本机 DDR 缓存 KV 块，各节点的 Worker 组成共享缓存池。
- **Coordinator** 管理 Worker 的注册和状态，支持[多节点高可用部署](../../deployment/dscli.md#coordinator-多节点部署)。本例在节点 0 单实例部署。

::::{tab-set}

:::{tab-item} A3
:sync: a3

本例采用 1P + 1D 部署，使用 2 台 A3 服务器，每台配置 16 个 NPU 逻辑设备。请求代理部署在节点 0。

- **Prefill（节点 0）**　DP=4、TP=1、PCP=4。
- **Decode（节点 1）**　DP=16、TP=1。

![A3 DeepSeek-V4.1-Flash PD 分离，每个节点的 16 个 vLLM Worker 通过内置 SDK 访问各节点 Worker 组成的 KVCache 池](images/pd-1.svg)
:::

:::{tab-item} A2
:sync: a2

本例采用 1P + 1D 部署，使用 2 台 A2 服务器，每台配置 8 个 NPU 逻辑设备。请求代理部署在节点 0。

- **Prefill（节点 0）**　DP=2、TP=1、PCP=4。
- **Decode（节点 1）**　DP=8、TP=1。

![A2 DeepSeek-V4.1-Flash PD 分离，每个节点的 8 个 vLLM Worker 通过内置 SDK 访问各节点 Worker 组成的 KVCache 池](images/pd-1-a2.svg)
:::

::::

## 下载权重

**每台宿主机执行。** 已有完整权重可直接跳到「创建容器」。未安装 ModelScope 时先执行 `pip install modelscope`。

下载 [DeepSeek-V4.1-Flash-1017 W4A8 量化权重](https://www.modelscope.cn/models/Eco-Tech/DeepSeek-V4.1-Flash-1017-w4a8)。

```bash
modelscope download \
  --model Eco-Tech/DeepSeek-V4.1-Flash-1017-w4a8 \
  --local_dir /home/models/DeepSeek-V4.1-Flash-1017-w4a8
```

## 创建容器

**每台宿主机执行。** 安装[驱动和 Ascend Docker Runtime](environment.md#宿主机检查)后，使用 [vLLM Ascend v0.32.0rc1](https://docs.vllm.ai/projects/ascend/en/v0.32.0rc/tutorials/models/DeepSeek-V4.1-Flash.html) 发布镜像创建一个 `yr-infer` 容器。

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
  -v /home/models/DeepSeek-V4.1-Flash-1017-w4a8:/models:ro \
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
  -v /home/models/DeepSeek-V4.1-Flash-1017-w4a8:/models:ro \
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

Engram 表会卸载到主机内存。设置 Worker 的 `--shared_memory_size_mb` 时，先为 Engram 表预留空间。

```{include} environment.md
:start-after: <!-- kv-cache-start -->
:end-before: <!-- kv-cache-end -->
```

如需在加载模型前单独检查 Worker 与 NPU 之间的数据传输，可在各容器执行[设备读写验证](environment.md#验证-kv-设备读写)。

## 启动推理

在启动 Worker 的容器终端中执行以下命令，沿用 `WORKER_ADDR` 中的业务 IP。

> **确定网卡名**　在宿主机执行 `ip -br -4 addr`，找到该业务 IP 所在行，将第一列的网卡名填入 `NIC_NAME`。例如，输出为 `enp3s0 UP 192.0.2.10/24` 时，设置 `NIC_NAME=enp3s0`。

先在各 Decode 节点执行启动命令，再启动各 Prefill 节点。同组节点需同时运行，全部就绪后再启动请求代理。

`MultiConnector` 使用 Mooncake 在 Prefill 和 Decode 之间传输当前请求的 KV 块，通过 `AscendStoreConnector` 的 `yuanrong` 后端跨请求复用缓存。两端使用相同的模型和种子。

### Decode 节点

::::{tab-set}

:::{tab-item} A3
:sync: a3

在节点 1 启动 16 个进程，HTTP 端口范围为 8000–8015。

```bash
NIC_NAME=enp3s0
export VLLM_HOST_IP=${WORKER_ADDR%:*}
export HCCL_IF_IP="$VLLM_HOST_IP"
export HCCL_SOCKET_IFNAME="$NIC_NAME"
export GLOO_SOCKET_IFNAME="$NIC_NAME"
export TP_SOCKET_IFNAME="$NIC_NAME"
export PYTHONHASHSEED=0
export YR_CONFIG_PATH=/workspace/yuanrong.json
export PYTORCH_NPU_ALLOC_CONF=expandable_segments:True
export VLLM_USE_V2_MODEL_RUNNER=1
export HCCL_CONNECT_TIMEOUT=1800
export HCCL_EXEC_TIMEOUT=1800
export OMP_PROC_BIND=false
export OMP_NUM_THREADS=10
export VLLM_ENGINE_READY_TIMEOUT_S=36000
export HCCL_OP_EXPANSION_MODE=AIV
export HCCL_BUFFSIZE=1024

(
  pids=()
  trap 'kill "${pids[@]}" 2>/dev/null; exit 130' INT TERM
  for ((i=0; i<16; i++)); do
    port=$((8000 + i))
    export ASCEND_RT_VISIBLE_DEVICES="$i"

    vllm serve /models \
      --host "$VLLM_HOST_IP" \
      --port "$port" \
      --served-model-name dsv41 \
      --data-parallel-size 16 \
      --tensor-parallel-size 1 \
      --data-parallel-rank "$i" \
      --data-parallel-address "$VLLM_HOST_IP" \
      --data-parallel-rpc-port 10521 \
      --enable-expert-parallel \
      --no-enable-prefix-caching \
      --quantization ascend \
      --trust-remote-code \
      --seed 1024 \
      --max-model-len 1048576 \
      --block-size 128 \
      --tokenizer-mode deepseek_v41 \
      --reasoning-parser deepseek_v41 \
      --enable-auto-tool-choice \
      --tool-call-parser deepseek_v41 \
      --safetensors-load-strategy lazy \
      --engram-config '{"cpu_offload": true, "dp_shared_memory": true}' \
      --async-scheduling \
      --compilation-config '{"cudagraph_mode": "FULL_DECODE_ONLY"}' \
      --max-num-seqs 72 \
      --max-num-batched-tokens 512 \
      --no-swa-bounded-replay \
      --gpu-memory-utilization 0.95 \
      --speculative-config '{"method": "dspark", "num_speculative_tokens": 5}' \
      --additional-config '{
        "ascend_compilation_config": {
          "enable_npugraph_ex": true,
          "enable_static_kernel": false
        },
        "enable_cpu_binding": true,
        "multistream_overlap_shared_expert": true,
        "scheduler_config": {"recompute_scheduler_enable": true}
      }' \
      --kv-transfer-config '{
        "kv_connector": "MultiConnector",
        "kv_role": "kv_consumer",
        "kv_port": 30100,
        "kv_load_failure_policy": "fail",
        "kv_connector_extra_config": {
          "connectors": [
            {
              "kv_connector": "MooncakeHybridConnector",
              "kv_role": "kv_consumer",
              "kv_port": 30100,
              "kv_connector_extra_config": {
                "prefill": {"dp_size": 4, "tp_size": 1},
                "decode": {"dp_size": 16, "tp_size": 1}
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

在节点 1 启动 8 个进程，HTTP 端口范围为 8000–8007。

```bash
NIC_NAME=enp3s0
export VLLM_HOST_IP=${WORKER_ADDR%:*}
export HCCL_IF_IP="$VLLM_HOST_IP"
export HCCL_SOCKET_IFNAME="$NIC_NAME"
export GLOO_SOCKET_IFNAME="$NIC_NAME"
export TP_SOCKET_IFNAME="$NIC_NAME"
export PYTHONHASHSEED=0
export YR_CONFIG_PATH=/workspace/yuanrong.json
export PYTORCH_NPU_ALLOC_CONF=expandable_segments:True
export VLLM_USE_V2_MODEL_RUNNER=1
export HCCL_INTRA_ROCE_ENABLE=1
export HCCL_CONNECT_TIMEOUT=1800
export HCCL_EXEC_TIMEOUT=1800
export OMP_PROC_BIND=false
export OMP_NUM_THREADS=10
export VLLM_ENGINE_READY_TIMEOUT_S=36000
export HCCL_OP_EXPANSION_MODE=AIV
export HCCL_BUFFSIZE=1800

(
  pids=()
  trap 'kill "${pids[@]}" 2>/dev/null; exit 130' INT TERM
  for ((i=0; i<8; i++)); do
    port=$((8000 + i))
    export ASCEND_RT_VISIBLE_DEVICES="$i"

    vllm serve /models \
      --host "$VLLM_HOST_IP" \
      --port "$port" \
      --served-model-name dsv41 \
      --data-parallel-size 8 \
      --tensor-parallel-size 1 \
      --data-parallel-rank "$i" \
      --data-parallel-address "$VLLM_HOST_IP" \
      --data-parallel-rpc-port 10521 \
      --enable-expert-parallel \
      --no-enable-prefix-caching \
      --quantization ascend \
      --trust-remote-code \
      --seed 1024 \
      --max-model-len 1048576 \
      --block-size 128 \
      --tokenizer-mode deepseek_v41 \
      --reasoning-parser deepseek_v41 \
      --enable-auto-tool-choice \
      --tool-call-parser deepseek_v41 \
      --safetensors-load-strategy lazy \
      --engram-config '{"cpu_offload": true, "dp_shared_memory": true}' \
      --async-scheduling \
      --compilation-config '{"cudagraph_mode": "FULL_DECODE_ONLY"}' \
      --max-num-seqs 72 \
      --max-num-batched-tokens 512 \
      --no-swa-bounded-replay \
      --gpu-memory-utilization 0.97 \
      --kv-cache-memory-bytes 4600000000 \
      --speculative-config '{"method": "dspark", "num_speculative_tokens": 5, "enforce_eager": true}' \
      --additional-config '{
        "ascend_compilation_config": {
          "enable_npugraph_ex": true,
          "enable_static_kernel": false
        },
        "enable_cpu_binding": true,
        "multistream_overlap_shared_expert": true,
        "scheduler_config": {"recompute_scheduler_enable": true}
      }' \
      --kv-transfer-config '{
        "kv_connector": "MultiConnector",
        "kv_role": "kv_consumer",
        "kv_port": 30100,
        "kv_load_failure_policy": "fail",
        "kv_connector_extra_config": {
          "connectors": [
            {
              "kv_connector": "MooncakeHybridConnector",
              "kv_role": "kv_consumer",
              "kv_port": 30100,
              "kv_connector_extra_config": {
                "prefill": {"dp_size": 2, "tp_size": 1},
                "decode": {"dp_size": 8, "tp_size": 1}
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

在节点 0 启动 4 个进程，HTTP 端口范围为 8000–8003。

```bash
NIC_NAME=enp3s0
export VLLM_HOST_IP=${WORKER_ADDR%:*}
export HCCL_IF_IP="$VLLM_HOST_IP"
export HCCL_SOCKET_IFNAME="$NIC_NAME"
export GLOO_SOCKET_IFNAME="$NIC_NAME"
export TP_SOCKET_IFNAME="$NIC_NAME"
export PYTHONHASHSEED=0
export YR_CONFIG_PATH=/workspace/yuanrong.json
export PYTORCH_NPU_ALLOC_CONF=expandable_segments:True
export VLLM_USE_V2_MODEL_RUNNER=1
export HCCL_CONNECT_TIMEOUT=1800
export HCCL_EXEC_TIMEOUT=1800
export OMP_PROC_BIND=false
export OMP_NUM_THREADS=10
export VLLM_ENGINE_READY_TIMEOUT_S=36000
export HCCL_OP_EXPANSION_MODE=AIV
export HCCL_BUFFSIZE=4096
devices=(0,1,2,3 4,5,6,7 8,9,10,11 12,13,14,15)

(
  pids=()
  trap 'kill "${pids[@]}" 2>/dev/null; exit 130' INT TERM
  for ((i=0; i<4; i++)); do
    port=$((8000 + i))
    export ASCEND_RT_VISIBLE_DEVICES="${devices[i]}"

    vllm serve /models \
      --host "$VLLM_HOST_IP" \
      --port "$port" \
      --served-model-name dsv41 \
      --data-parallel-size 4 \
      --tensor-parallel-size 1 \
      --data-parallel-rank "$i" \
      --data-parallel-address "${COORDINATOR_ADDR%:*}" \
      --data-parallel-rpc-port 10521 \
      --prefill-context-parallel-size 4 \
      --enable-expert-parallel \
      --enable-prefix-caching \
      --quantization ascend \
      --trust-remote-code \
      --seed 1024 \
      --max-model-len 1048576 \
      --block-size 128 \
      --tokenizer-mode deepseek_v41 \
      --reasoning-parser deepseek_v41 \
      --enable-auto-tool-choice \
      --tool-call-parser deepseek_v41 \
      --safetensors-load-strategy lazy \
      --engram-config '{"cpu_offload": true, "dp_shared_memory": true}' \
      --enforce-eager \
      --max-num-seqs 16 \
      --max-num-batched-tokens 8192 \
      --gpu-memory-utilization 0.9 \
      --swa-bounded-replay \
      --speculative-config '{"method": "dspark", "num_speculative_tokens": 5}' \
      --additional-config '{
        "enable_cpu_binding": true,
        "enable_flashcomm1": false,
        "enable_fused_mc2": 2
      }' \
      --kv-transfer-config '{
        "kv_connector": "MultiConnector",
        "kv_role": "kv_producer",
        "kv_port": 30000,
        "kv_load_failure_policy": "fail",
        "kv_connector_extra_config": {
          "connectors": [
            {
              "kv_connector": "MooncakeHybridConnector",
              "kv_role": "kv_producer",
              "kv_port": 30000,
              "kv_connector_extra_config": {
                "prefill": {"dp_size": 4, "tp_size": 1},
                "decode": {"dp_size": 16, "tp_size": 1}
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
      }' > "/workspace/serve-$port.log" 2>&1 &
    pids+=("$!")
  done
  wait
)
```
:::

:::{tab-item} A2
:sync: a2

在节点 0 启动 2 个进程，HTTP 端口范围为 8000–8001。

```bash
NIC_NAME=enp3s0
export VLLM_HOST_IP=${WORKER_ADDR%:*}
export HCCL_IF_IP="$VLLM_HOST_IP"
export HCCL_SOCKET_IFNAME="$NIC_NAME"
export GLOO_SOCKET_IFNAME="$NIC_NAME"
export TP_SOCKET_IFNAME="$NIC_NAME"
export PYTHONHASHSEED=0
export YR_CONFIG_PATH=/workspace/yuanrong.json
export PYTORCH_NPU_ALLOC_CONF=expandable_segments:True
export VLLM_USE_V2_MODEL_RUNNER=1
export HCCL_INTRA_ROCE_ENABLE=1
export HCCL_CONNECT_TIMEOUT=1800
export HCCL_EXEC_TIMEOUT=1800
export OMP_PROC_BIND=false
export OMP_NUM_THREADS=10
export VLLM_ENGINE_READY_TIMEOUT_S=36000
export HCCL_OP_EXPANSION_MODE=AIV
export HCCL_BUFFSIZE=1800
devices=(0,1,2,3 4,5,6,7)

(
  pids=()
  trap 'kill "${pids[@]}" 2>/dev/null; exit 130' INT TERM
  for ((i=0; i<2; i++)); do
    port=$((8000 + i))
    export ASCEND_RT_VISIBLE_DEVICES="${devices[i]}"

    vllm serve /models \
      --host "$VLLM_HOST_IP" \
      --port "$port" \
      --served-model-name dsv41 \
      --data-parallel-size 2 \
      --tensor-parallel-size 1 \
      --data-parallel-rank "$i" \
      --data-parallel-address "${COORDINATOR_ADDR%:*}" \
      --data-parallel-rpc-port 10521 \
      --prefill-context-parallel-size 4 \
      --enable-expert-parallel \
      --enable-prefix-caching \
      --quantization ascend \
      --trust-remote-code \
      --seed 1024 \
      --max-model-len 1048576 \
      --block-size 128 \
      --tokenizer-mode deepseek_v41 \
      --reasoning-parser deepseek_v41 \
      --enable-auto-tool-choice \
      --tool-call-parser deepseek_v41 \
      --safetensors-load-strategy lazy \
      --engram-config '{"cpu_offload": true, "dp_shared_memory": true}' \
      --enforce-eager \
      --max-num-seqs 16 \
      --max-num-batched-tokens 4096 \
      --gpu-memory-utilization 0.97 \
      --swa-bounded-replay \
      --speculative-config '{"method": "dspark", "num_speculative_tokens": 5}' \
      --additional-config '{
        "enable_cpu_binding": true,
        "enable_flashcomm1": false,
        "enable_fused_mc2": 1,
        "enable_shared_expert_dp": true
      }' \
      --kv-transfer-config '{
        "kv_connector": "MultiConnector",
        "kv_role": "kv_producer",
        "kv_port": 30000,
        "kv_load_failure_policy": "fail",
        "kv_connector_extra_config": {
          "connectors": [
            {
              "kv_connector": "MooncakeHybridConnector",
              "kv_role": "kv_producer",
              "kv_port": 30000,
              "kv_connector_extra_config": {
                "prefill": {"dp_size": 2, "tp_size": 1},
                "decode": {"dp_size": 8, "tp_size": 1}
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
      }' > "/workspace/serve-$port.log" 2>&1 &
    pids+=("$!")
  done
  wait
)
```
:::

::::

### 请求代理

各节点的日志按端口写入 `/workspace/serve-<端口>.log`。确认各 HTTP 实例的日志中均出现 `Application startup complete`。

在**节点 0 的宿主机另开终端**，先进入容器。

```bash
docker exec -it yr-infer bash
```

将 `P0` 设为节点 0（Prefill）的业务 IP，`D0` 设为节点 1（Decode）的业务 IP，均不含端口。命令会先检查后端的 `/health`。若镜像缺少代理，先[提取官方代理](environment.md#准备请求代理)。

::::{tab-set}

:::{tab-item} A3
:sync: a3

```bash
P0=192.0.2.10
D0=192.0.2.11
export no_proxy="$P0,$D0"
curl -fsS --fail-early "http://${P0}:[8000-8003]/health" &&
curl -fsS --fail-early "http://${D0}:[8000-8015]/health" &&
python3 /vllm-workspace/vllm-ascend/examples/disaggregated_prefill_v1/load_balance_proxy_server_example.py \
  --host "$P0" \
  --port 18020 \
  --prefiller-hosts $(yes "$P0" | head -n 4) \
  --prefiller-ports {8000..8003} \
  --decoder-hosts $(yes "$D0" | head -n 16) \
  --decoder-ports {8000..8015}
```
:::

:::{tab-item} A2
:sync: a2

```bash
P0=192.0.2.10
D0=192.0.2.11
export no_proxy="$P0,$D0"
curl -fsS --fail-early "http://${P0}:[8000-8001]/health" &&
curl -fsS --fail-early "http://${D0}:[8000-8007]/health" &&
python3 /vllm-workspace/vllm-ascend/examples/disaggregated_prefill_v1/load_balance_proxy_server_example.py \
  --host "$P0" \
  --port 18020 \
  --prefiller-hosts "$P0" "$P0" \
  --prefiller-ports {8000..8001} \
  --decoder-hosts $(yes "$D0" | head -n 8) \
  --decoder-ports {8000..8007}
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
export MODEL=dsv41
curl -fsS "$API/healthcheck" &&
curl -fsS -w '\n' "$API/v1/chat/completions" \
  --max-time 180 \
  -H 'Content-Type: application/json' \
  -d '{"model":"dsv41","messages":[{"role":"user","content":"你好"}],"max_tokens":64}'
```

响应中 `choices[0].message` 含正文或思考内容，说明对话链路已通。

### 检查外部缓存命中

在刚才的终端设置全部 Prefill 实例的指标地址。`HOST_IP` 沿用节点 0 的业务 IP。

::::{tab-set}

:::{tab-item} A3
:sync: a3

```bash
export METRICS="http://$HOST_IP:[8000-8003]/metrics"
```
:::

:::{tab-item} A2
:sync: a2

```bash
export METRICS="http://$HOST_IP:[8000-8001]/metrics"
```
:::

::::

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
