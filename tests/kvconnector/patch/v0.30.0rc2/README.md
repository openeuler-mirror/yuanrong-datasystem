# vLLM Ascend v0.30.0rc2 + Yuanrong KV Pool 调测指南

本文以 Qwen2.5-7B-Instruct 单机单卡推理为例，介绍如何在 A2 或 A3 容器中应用 [Yuanrong 后端补丁](001-yuanrong-backend.patch)，并通过 `AscendStoreConnector` 验证 KVCache 复用。

## 依赖与说明

| 机型 | vLLM Ascend 镜像 |
| --- | --- |
| A2 | `quay.io/ascend/vllm-ascend:v0.30.0rc2` |
| A3 | `quay.io/ascend/vllm-ascend:v0.30.0rc2-a3` |

- 宿主机已安装 Docker 和与镜像兼容的昇腾驱动，`npu-smi info` 可查看设备。
- 容器内使用支持 `DataPlacementPolicy` 和多缓冲区读写的 openYuanrong Datasystem SDK。
- 两种镜像共用本目录的补丁。多节点部署时，每个节点的容器都需要应用一次，其他版本的补丁见[版本与补丁](../../../../docs/source_zh_cn/best_practices/model_deployment/environment.md#版本与补丁)。该指南的启动参数针对 v0.32.0rc1，使用本目录的补丁时请遵循本文的版本要求。

## 环境准备

在宿主机的 `yuanrong-datasystem` 仓库根目录执行以下命令。按机型选择一个镜像，将 `MODEL_DIR` 改为模型权重所在的绝对路径。示例使用第 0 张 NPU。

```bash
# A2
export IMAGE=quay.io/ascend/vllm-ascend:v0.30.0rc2
# A3 请改用下一行
# export IMAGE=quay.io/ascend/vllm-ascend:v0.30.0rc2-a3

export MODEL_DIR=/path/to/Qwen2.5-7B-Instruct
docker pull "$IMAGE"
docker run -dit --name vllm-ascend --net=host --shm-size=32g \
  --device /dev/davinci0 \
  --device /dev/davinci_manager \
  --device /dev/devmm_svm \
  --device /dev/hisi_hdc \
  -v /usr/local/dcmi:/usr/local/dcmi:ro \
  -v /usr/local/bin/npu-smi:/usr/local/bin/npu-smi:ro \
  -v /usr/local/Ascend/driver/lib64:/usr/local/Ascend/driver/lib64:ro \
  -v /usr/local/Ascend/driver/version.info:/usr/local/Ascend/driver/version.info:ro \
  -v /etc/ascend_install.info:/etc/ascend_install.info:ro \
  -v "$MODEL_DIR:/models/Qwen2.5-7B-Instruct:ro" \
  "$IMAGE" bash
```

## 应用补丁

在宿主机将补丁复制到容器并进入容器。已有容器可直接从这一步开始，按实际情况替换容器名和模型路径。

```bash
docker cp tests/kvconnector/patch/v0.30.0rc2/001-yuanrong-backend.patch vllm-ascend:/tmp/
docker exec -it vllm-ascend bash
```

在容器内停止正在使用该源码的 vLLM 服务，然后检查并应用补丁。镜像以可编辑模式安装了 vLLM Ascend，补丁只修改 Python 文件，无需重新编译。

```bash
cd /vllm-workspace/vllm-ascend &&
git apply --check /tmp/001-yuanrong-backend.patch &&
git apply /tmp/001-yuanrong-backend.patch
```

若检查失败，先执行 `git apply -R --check /tmp/001-yuanrong-backend.patch`。反向检查通过说明补丁已应用，可继续下一步。若正反向检查均失败，请核对镜像版本和源码改动。

## 启用 Yuanrong 作为 KV Pool 后端

### 1. 安装 Datasystem

以下操作在同一个容器终端中执行。安装后检查补丁依赖的 SDK 接口。

```bash
python3 -m pip install openyuanrong-datasystem
python3 - <<'PY'
from yr.datasystem.hetero_client import HeteroClient
from yr.datasystem.kv_client import DataPlacementPolicy

print(DataPlacementPolicy.PREFERRED_META_OWNER)
for name in ("mget_h2d_from_multi_buffers", "mset_d2h_from_multi_buffers", "pre_register_device_memory"):
    print(getattr(HeteroClient, name))
PY
```

若缺少上述接口，请按[安装指南](../../../../docs/source_zh_cn/installation/installation_linux.md)安装与当前仓库版本匹配的 SDK。

### 2. 启动 Coordinator 和 Worker

单机调测使用回环地址，Worker 的共享内存上限为 20 GiB。多节点部署请使用节点间可达的 IP，所有 Worker 连接同一个 Coordinator。更多参数见 [dscli 使用指南](../../../../docs/source_zh_cn/deployment/dscli.md)。

```bash
export COORDINATOR_ADDR=127.0.0.1:31511
export WORKER_ADDR=127.0.0.1:31501

dscli start -c --coordinator_address "$COORDINATOR_ADDR"
dscli start -w \
  --worker_address "$WORKER_ADDR" \
  --coordinator_address "$COORDINATOR_ADDR" \
  --shared_memory_size_mb 20480
```

### 3. 配置 Yuanrong 后端

`YR_CONFIG_PATH` 指向后端配置文件。`worker_addr` 必须与本节点 Worker 的 `--worker_address` 一致。使用 HCCS 同步写入时，`PREFERRED_META_OWNER` 优先将数据写入元数据所在的 Worker，详见 [Yuanrong 后端配置](../../../../docs/source_zh_cn/best_practices/model_deployment/environment.md#vllm-ascend-yuanrong-后端配置)。

```bash
export PYTHONHASHSEED=0
export YR_CONFIG_PATH=/workspace/yuanrong.json
cat > "$YR_CONFIG_PATH" <<EOF_CONFIG
{
    "worker_addr": "$WORKER_ADDR",
    "data_placement_policy": "PREFERRED_META_OWNER"
}
EOF_CONFIG
```

### 4. 启动 vLLM

示例关闭本地前缀缓存，便于观察外部 KV Pool 的命中情况。共享 KV Pool 的实例应使用相同的 `PYTHONHASHSEED`。同一主机运行多个实例时，为各实例设置不同的 `lookup_rpc_port`。

```bash
vllm serve /models/Qwen2.5-7B-Instruct \
  --served-model-name qwen2.5-7b \
  --host 127.0.0.1 \
  --port 8100 \
  --enforce-eager \
  --no-enable-prefix-caching \
  --tensor-parallel-size 1 \
  --data-parallel-size 1 \
  --max-model-len 10000 \
  --block-size 128 \
  --max-num-batched-tokens 4096 \
  --kv-transfer-config '{
    "kv_connector": "AscendStoreConnector",
    "kv_role": "kv_both",
    "kv_connector_extra_config": {
      "lookup_rpc_port": "1",
      "backend": "yuanrong"
    }
  }'
```

## 验证

在宿主机另开终端，确认服务就绪后发送两次相同的请求。提示词应覆盖多个完整的 KV Block，过短的提示词可能无法命中缓存。

```bash
curl -fsS http://127.0.0.1:8100/health
payload=$(python3 - <<'PY'
import json

print(json.dumps({
    "model": "qwen2.5-7b",
    "prompt": "Explain how a distributed cache works. " * 64,
    "max_tokens": 16,
    "temperature": 0
}))
PY
)
for i in 1 2; do
  curl -fsS http://127.0.0.1:8100/v1/completions \
    -H "Content-Type: application/json" -d "$payload"
  echo
done
```

检查两次响应是否均包含 `choices`，再查看 vLLM 终端日志。第二次请求的 `kvpool hit tokens` 大于 0 表示查询命中了外部 KV Pool。若始终为 0，请确认首次写入完成后再重试，并检查 Worker 地址和后端读写错误日志。

## 停止服务与回退

在容器终端按 `Ctrl+C` 停止 vLLM，再依次停止本示例启动的 Worker 和 Coordinator。

```bash
dscli stop --worker_address "$WORKER_ADDR"
dscli stop --coordinator_address "$COORDINATOR_ADDR"
```

如需恢复镜像中的原始后端，在容器内执行以下命令，并在重启 vLLM 前恢复原有后端配置。

```bash
cd /vllm-workspace/vllm-ascend &&
git apply -R /tmp/001-yuanrong-backend.patch
```
