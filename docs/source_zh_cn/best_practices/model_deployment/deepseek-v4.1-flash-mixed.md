# DeepSeek-V4.1-Flash · PD 混部

openYuanrong KVCache 采用分布式元数据管理，支持千级节点部署，并针对昇腾 NPU 优化缓存存储与访问，提升 vLLM Ascend 的推理性能。

## 部署视图

- **openYuanrong SDK** 内置于 vLLM Worker，支持本地和跨节点读写 KV 块。
- **Worker** 使用本机 DDR 缓存 KV 块，各节点的 Worker 组成共享缓存池。
- **Coordinator** 管理 Worker 的注册和状态，支持[多节点高可用部署](../../deployment/dscli.md#coordinator-多节点部署)。本例在节点 0 单实例部署。

::::{tab-set}

:::{tab-item} A3
:sync: a3

本例在单台 A3 服务器上使用 16 个 NPU 逻辑设备，并行配置为 DP=4、TP=4。

![A3 DeepSeek-V4.1-Flash PD 混部，每个节点的 16 个 vLLM Worker 通过内置 SDK 读写 KV 块](images/mixed-1.svg)
:::

:::{tab-item} A2
:sync: a2

本例使用 2 台 A2 服务器，每台配置 8 个 NPU 逻辑设备。推理实例采用 DP=2、TP=8，每个节点运行一个 DP rank。节点 0（Head Node）对外提供服务，其余节点以 `--headless` 模式运行。

![A2 DeepSeek-V4.1-Flash PD 混部，每个节点的 8 个 vLLM Worker 通过内置 SDK 访问各节点 Worker 组成的 KVCache 池](images/mixed-2.svg)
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

同一实例执行 Prefill 和 Decode。`AscendStoreConnector` 使用 `yuanrong` 后端，`kv_both` 允许实例读取和写入 KV 块。

::::{tab-set}

:::{tab-item} A3
:sync: a3

在节点 0 执行。

```bash
NIC_NAME=enp3s0
export VLLM_HOST_IP=${WORKER_ADDR%:*}
export HCCL_IF_IP="$VLLM_HOST_IP"
export HCCL_SOCKET_IFNAME="$NIC_NAME"
export GLOO_SOCKET_IFNAME="$NIC_NAME"
export TP_SOCKET_IFNAME="$NIC_NAME"
export PYTHONHASHSEED=0
export YR_CONFIG_PATH=/workspace/yuanrong.json
export HCCL_BUFFSIZE=1024
export HCCL_OP_EXPANSION_MODE=AIV
export HCCL_CONNECT_TIMEOUT=1200
export VLLM_ENGINE_READY_TIMEOUT_S=36000
export OMP_NUM_THREADS=10
export OMP_PROC_BIND=false
export PYTORCH_NPU_ALLOC_CONF=expandable_segments:True
export VLLM_USE_V2_MODEL_RUNNER=1

vllm serve /models \
  --host "$VLLM_HOST_IP" \
  --port 8000 \
  --served-model-name dsv41 \
  --data-parallel-size 4 \
  --tensor-parallel-size 4 \
  --enable-expert-parallel \
  --enable-prefix-caching \
  --seed 1024 \
  --trust-remote-code \
  --quantization ascend \
  --max-model-len 150000 \
  --max-num-seqs 32 \
  --max-num-batched-tokens 8192 \
  --gpu-memory-utilization 0.9 \
  --block-size 128 \
  --tokenizer-mode deepseek_v41 \
  --reasoning-parser deepseek_v41 \
  --enable-auto-tool-choice \
  --tool-call-parser deepseek_v41 \
  --safetensors-load-strategy lazy \
  --engram-config '{"cpu_offload": true, "dp_shared_memory": true}' \
  --compilation-config '{"cudagraph_mode": "FULL_DECODE_ONLY"}' \
  --async-scheduling \
  --swa-bounded-replay \
  --additional-config '{
    "ascend_compilation_config": {
      "enable_npugraph_ex": true,
      "enable_static_kernel": false
    },
    "enable_cpu_binding": true,
    "enable_shared_expert_dp": true,
    "enable_flashcomm1": false,
    "enable_fused_mc2": 1
  }' \
  --kv-transfer-config '{
    "kv_connector": "AscendStoreConnector",
    "kv_role": "kv_both",
    "kv_load_failure_policy": "fail",
    "kv_connector_extra_config": {
      "backend": "yuanrong",
      "lookup_rpc_port": "0",
      "use_layerwise": false
    }
  }'
```
:::

:::{tab-item} A2
:sync: a2

先在节点 0 执行，随即在其余节点执行，无需等待节点 0 就绪。仅节点 0 提供 HTTP 服务。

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
export HCCL_BUFFSIZE=1024
export HCCL_OP_EXPANSION_MODE=AIV
export HCCL_CONNECT_TIMEOUT=1200
export VLLM_ENGINE_READY_TIMEOUT_S=36000
export OMP_NUM_THREADS=10
export OMP_PROC_BIND=false
export PYTORCH_NPU_ALLOC_CONF=expandable_segments:True
export VLLM_USE_V2_MODEL_RUNNER=1
export HCCL_INTRA_ROCE_ENABLE=1

EXTRA=()
if (( NODE_ID > 0 )); then
  EXTRA=(
    --headless
    --data-parallel-start-rank "$NODE_ID"
  )
fi

vllm serve /models \
  --host "$VLLM_HOST_IP" \
  --port 8000 \
  --served-model-name dsv41 \
  --data-parallel-size 2 \
  --tensor-parallel-size 8 \
  --data-parallel-size-local 1 \
  --data-parallel-address "${COORDINATOR_ADDR%:*}" \
  --data-parallel-rpc-port 12980 \
  --enable-expert-parallel \
  --enable-prefix-caching \
  --seed 1024 \
  --trust-remote-code \
  --quantization ascend \
  --max-model-len 1048576 \
  --max-num-seqs 32 \
  --max-num-batched-tokens 8192 \
  --gpu-memory-utilization 0.9 \
  --block-size 128 \
  --tokenizer-mode deepseek_v41 \
  --reasoning-parser deepseek_v41 \
  --enable-auto-tool-choice \
  --tool-call-parser deepseek_v41 \
  --safetensors-load-strategy lazy \
  --engram-config '{"cpu_offload": true, "dp_shared_memory": true}' \
  --compilation-config '{"cudagraph_mode": "FULL_DECODE_ONLY"}' \
  --async-scheduling \
  --speculative-config '{"method": "dspark", "num_speculative_tokens": 5, "enforce_eager": true}' \
  --additional-config '{
    "ascend_compilation_config": {
      "enable_npugraph_ex": true,
      "enable_static_kernel": false
    },
    "enable_cpu_binding": true,
    "enable_shared_expert_dp": true,
    "enable_flashcomm1": true
  }' \
  "${EXTRA[@]}" \
  --kv-transfer-config '{
    "kv_connector": "AscendStoreConnector",
    "kv_role": "kv_both",
    "kv_load_failure_policy": "fail",
    "kv_connector_extra_config": {
      "backend": "yuanrong",
      "lookup_rpc_port": "0",
      "use_layerwise": false
    }
  }'
```
:::

::::

待节点 0 显示 `Application startup complete` 后再验证。

## 验证推理

在**节点 0 的宿主机另开终端**，保留已启动的服务。

```bash
docker exec -it yr-infer bash
```

进入容器后执行下列命令。先检查推理接口，成功后向模型发送「你好」。把 `192.0.2.10` 换成节点 0 的业务 IP。

```bash
HOST_IP=192.0.2.10
export no_proxy="$HOST_IP"
export API="http://$HOST_IP:8000"
export MODEL=dsv41
export METRICS="http://$HOST_IP:8000/metrics"
curl -fsS "$API/health" &&
curl -fsS -w '\n' "$API/v1/chat/completions" \
  --max-time 180 \
  -H 'Content-Type: application/json' \
  -d '{"model":"dsv41","messages":[{"role":"user","content":"你好"}],"max_tokens":64}'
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
