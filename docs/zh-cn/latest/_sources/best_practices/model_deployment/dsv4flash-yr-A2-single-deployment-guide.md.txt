# DeepSeek-V4-Flash · PD 混部

openYuanrong KVCache 采用分布式元数据管理，支持千级节点部署，并针对昇腾 NPU 优化缓存存储与访问，提升 vLLM Ascend 的推理性能。

## 部署视图

- **openYuanrong SDK** 内置于 vLLM Worker，支持本地和跨节点读写 KV 块。
- **Worker** 使用本机 DDR 缓存 KV 块，各节点的 Worker 组成共享缓存池。
- **Coordinator** 管理 Worker 的注册和状态，支持[多节点高可用部署](../../deployment/dscli.md#coordinator-多节点部署)。本例在节点 0 单实例部署。

::::{tab-set}

:::{tab-item} A3
:sync: a3

本例在单台 A3 服务器上使用 16 个 NPU 逻辑设备，并行配置为 DP=4、TP=1、PCP=4。

![A3 DeepSeek-V4-Flash PD 混部，每个节点的 16 个 vLLM Worker 通过内置 SDK 读写 KV 块](images/mixed-1.svg)
:::

:::{tab-item} A2
:sync: a2

本例在单台 A2 服务器上使用 8 个 NPU 逻辑设备，并行配置为 DP=1、TP=8。

![A2 DeepSeek-V4-Flash PD 混部，每个节点的 8 个 vLLM Worker 通过内置 SDK 读写 KV 块](images/mixed-1-a2.svg)
:::

::::

## 下载权重

A3 使用 DSpark 权重，A2 使用 MTP 权重。切换机型时须同时更换权重和推测解码配置。

**每台宿主机执行。** 已有完整权重可直接跳到「创建容器」。未安装 ModelScope 时先执行 `pip install modelscope`。

::::{tab-set}

:::{tab-item} A3
:sync: a3

下载 [DeepSeek-V4-Flash-0731-w8a8](https://www.modelscope.cn/models/Eco-Tech/DeepSeek-V4-Flash-0731-w8a8)。

```bash
modelscope download \
  --model Eco-Tech/DeepSeek-V4-Flash-0731-w8a8 \
  --local_dir /home/models/DeepSeek-V4-Flash-0731-w8a8
```
:::

:::{tab-item} A2
:sync: a2

下载 [DeepSeek-V4-Flash-w8a8-mtp](https://www.modelscope.cn/models/Eco-Tech/DeepSeek-V4-Flash-w8a8-mtp)。

```bash
modelscope download \
  --model Eco-Tech/DeepSeek-V4-Flash-w8a8-mtp \
  --local_dir /home/models/DeepSeek-V4-Flash-w8a8-mtp
```
:::

::::

## 创建容器

**每台宿主机执行。** 安装[驱动和 Ascend Docker Runtime](environment.md#宿主机检查)后，使用 [vLLM Ascend v0.32.0rc1](https://docs.vllm.ai/projects/ascend/en/v0.32.0rc/tutorials/models/DeepSeek-V4-Flash.html) 发布镜像创建一个 `yr-infer` 容器。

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
  -v /home/models/DeepSeek-V4-Flash-0731-w8a8:/models:ro \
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
  -v /home/models/DeepSeek-V4-Flash-w8a8-mtp:/models:ro \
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

vllm serve /models \
  --host "$VLLM_HOST_IP" \
  --port 8000 \
  --served-model-name dsv4 \
  --data-parallel-size 4 \
  --tensor-parallel-size 1 \
  --prefill-context-parallel-size 4 \
  --enable-expert-parallel \
  --enable-prefix-caching \
  --seed 1024 \
  --trust-remote-code \
  --quantization ascend \
  --max-model-len 1048576 \
  --max-num-seqs 64 \
  --max-num-batched-tokens 10240 \
  --gpu-memory-utilization 0.9 \
  --block-size 32 \
  --no-disable-hybrid-kv-cache-manager \
  --tokenizer-mode deepseek_v4 \
  --reasoning-parser deepseek_v4 \
  --enable-auto-tool-choice \
  --tool-call-parser deepseek_v4 \
  --safetensors-load-strategy prefetch \
  --model-loader-extra-config '{"enable_multithread_load": true, "num_threads": 128}' \
  --attention_config.indexer_kv_dtype int8 \
  --compilation-config '{"cudagraph_mode": "FULL_DECODE_ONLY"}' \
  --speculative-config '{"method": "dspark", "num_speculative_tokens": 7, "enforce_eager": true}' \
  --async-scheduling \
  --additional-config '{
    "ascend_compilation_config": {
      "enable_npugraph_ex": true,
      "enable_static_kernel": false
    },
    "enable_cpu_binding": true,
    "multistream_overlap_shared_expert": true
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
export HCCL_INTRA_ROCE_ENABLE=1

vllm serve /models \
  --host "$VLLM_HOST_IP" \
  --port 8000 \
  --served-model-name dsv4 \
  --data-parallel-size 1 \
  --tensor-parallel-size 8 \
  --enable-expert-parallel \
  --enable-prefix-caching \
  --seed 1024 \
  --trust-remote-code \
  --quantization ascend \
  --max-model-len 204800 \
  --max-num-seqs 8 \
  --max-num-batched-tokens 4096 \
  --gpu-memory-utilization 0.9 \
  --block-size 128 \
  --no-disable-hybrid-kv-cache-manager \
  --tokenizer-mode deepseek_v4 \
  --reasoning-parser deepseek_v4 \
  --enable-auto-tool-choice \
  --tool-call-parser deepseek_v4 \
  --safetensors-load-strategy prefetch \
  --model-loader-extra-config '{"enable_multithread_load": true, "num_threads": 128}' \
  --compilation-config '{"cudagraph_mode": "FULL_DECODE_ONLY"}' \
  --speculative-config '{"method": "mtp", "num_speculative_tokens": 1, "enforce_eager": true}' \
  --async-scheduling \
  --additional-config '{
    "ascend_compilation_config": {
      "enable_npugraph_ex": true,
      "enable_static_kernel": false
    },
    "enable_cpu_binding": true,
    "multistream_overlap_shared_expert": true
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
export MODEL=dsv4
export METRICS="http://$HOST_IP:8000/metrics"
curl -fsS "$API/health" &&
curl -fsS -w '\n' "$API/v1/chat/completions" \
  --max-time 180 \
  -H 'Content-Type: application/json' \
  -d '{"model":"dsv4","messages":[{"role":"user","content":"你好"}],"max_tokens":64}'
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
