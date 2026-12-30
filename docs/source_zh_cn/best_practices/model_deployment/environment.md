# 环境准备

首次部署请从[模型指南](vllm-ascend.md)进入。各篇已经包含下列通用步骤和对应机型的参数，按所选指南操作一次即可。本页集中说明版本配套、环境检查和可选配置。

## 版本与补丁

本组示例使用 **vLLM Ascend v0.32.0rc1** 和 vLLM 0.32.0。A2 使用 `quay.io/ascend/vllm-ascend:v0.32.0rc1`，A3 使用 `quay.io/ascend/vllm-ascend:v0.32.0rc1-a3`。两种机型共用同一份 Yuanrong 后端补丁。根据[官方环境要求](https://docs.vllm.ai/projects/ascend/en/v0.32.0rc/getting_started/installation.html)核对 Python 3.12、CANN 9.2.1 和宿主机 HDK 26.2.RC1。PD 分离沿用[发布镜像配套的 Mooncake](https://docs.vllm.ai/projects/ascend/en/v0.32.0rc/community/versioning_policy.html)。

补丁位于 `tests/kvconnector/patch/<版本号>/`。链接直接指向对应文件。A2 和 A3 共用同版补丁。以容器中的 `python3 -m pip show vllm-ascend` 为准，只应用版本号完全相同的一份。

| vLLM Ascend | 配套 vLLM | Yuanrong 后端补丁 |
| --- | --- | --- |
| v0.34.0 | — | 仓库暂无正式版专用补丁 |
| v0.34.0rc1 | 0.34.0 | [001-yuanrong-backend.patch](https://gitcode.com/openeuler/yuanrong-datasystem/blob/master/tests/kvconnector/patch/v0.34.0rc1/001-yuanrong-backend.patch) |
| v0.32.0rc1（本文） | 0.32.0 | [001-yuanrong-backend.patch](https://gitcode.com/openeuler/yuanrong-datasystem/blob/master/tests/kvconnector/patch/v0.32.0rc1/001-yuanrong-backend.patch) |
| v0.30.0 | 0.30.0 | [001-yuanrong-backend.patch](https://gitcode.com/openeuler/yuanrong-datasystem/blob/master/tests/kvconnector/patch/v0.30.0/001-yuanrong-backend.patch) |
| v0.30.0rc2 | 0.30.0 | [001-yuanrong-backend.patch](https://gitcode.com/openeuler/yuanrong-datasystem/blob/master/tests/kvconnector/patch/v0.30.0rc2/001-yuanrong-backend.patch) |

表中列出 v0.30.0 至 v0.34.0 范围内仓库提供的补丁，另保留 v0.30.0rc2。未列出的版本没有配套文件。不可将 RC 补丁直接套用到正式版。切换版本需一并更换镜像、补丁下载地址和校验值，再按上游文档核实模型和启动参数。

## 宿主机检查

每台服务器安装驱动、Docker 和 [Ascend Docker Runtime 26.3.0 或更高版本](https://docs.vllm.ai/projects/ascend/en/v0.32.0rc/getting_started/installation.html#installation-ascend-docker-runtime)。容器共享主机网络和 IPC，接口未配置鉴权，请在可信的专用网络中使用。

```bash
docker info --format '{{json .Runtimes}}'
npu-smi info
ip -br -4 addr
free -h
df -h /dev/shm
```

- 运行时列表应包含 `ascend`。确认所有 NPU 逻辑设备均处于健康状态（A3 每台 16 个，A2 每台 8 个）。多机部署还需确保业务网络、NPU 网络和 HCCL 集合通信正常。
- 在 `ip -br -4 addr` 的输出中确认本机业务 IPv4 地址和对应的网卡名，分别用于启动 Worker 和推理服务。根据可用内存和共享内存容量，给模型加载和系统留足空间后再分配 Worker 内存。

### 创建容器

在[模型指南](vllm-ascend.md)选择机型后，按该页命令下载权重、创建容器。容器将权重目录只读挂载为 `/models`。容器启动时仅用 `ASCEND_VISIBLE_DEVICES` 指定可见设备。下列安装和缓存部署命令已在各指南中展示，同一容器只需执行一次。

## 安装与配置

<!-- install-start -->

### 安装 openYuanrong

**每个容器执行一次。** vLLM 和 vLLM Ascend 已在镜像内。安装 [openYuanrong Datasystem 0.10.1 完整包](https://pypi.org/project/openyuanrong-datasystem/0.10.1/)，获取 SDK、`dscli`、Coordinator、Worker 和 HiXL 插件。

```bash
pip install openyuanrong-datasystem==0.10.1
```

<!-- install-end -->

<!-- patch-start -->

### 应用补丁

**每个容器执行一次。** 先下载 [v0.32.0rc1 后端补丁](https://gitcode.com/openeuler/yuanrong-datasystem/blob/master/tests/kvconnector/patch/v0.32.0rc1/001-yuanrong-backend.patch)。其他镜像请查[版本与补丁](environment.md#版本与补丁)。

```bash
repo=https://raw.gitcode.com/openeuler/yuanrong-datasystem
rev=9ffe07740e0ffe308cb134000c74d56f05b0125f
curl -fL -o /tmp/yuanrong.patch \
  "$repo/raw/$rev/tests/kvconnector/patch/v0.32.0rc1/001-yuanrong-backend.patch"
```

下载成功后可先[校验文件](environment.md#校验补丁)，再在同一容器内应用补丁。

```bash
git -C /vllm-workspace/vllm-ascend apply /tmp/yuanrong.patch
```

Git 成功时没有输出。若[应用失败](faq.md#安装包或补丁不可用)，请先核对镜像版本和补丁状态。

<!-- patch-end -->

### 校验补丁

使用本文固定版本时，可在下载补丁的容器内执行。结果应与下面的示例一致。

```bash
sha256sum /tmp/yuanrong.patch
```

```text
8ba4d51eefbed417e9137e154353a4f524d81aedcda8eb255850059e66d2e6ba  /tmp/yuanrong.patch
```

### 准备请求代理

**仅在 PD 分离的节点 0 且镜像缺少代理时执行。** 在容器内从同版发布包提取官方代理，放到启动命令使用的位置。

```bash
curl -fL --retry 3 -o /tmp/ascend.tar.gz \
  https://files.pythonhosted.org/packages/f3/34/762bf6f5ee5ef2cfe69d0ec5526d114b6bf10d266578a6806294bd013162/vllm_ascend-0.32.0rc1.tar.gz &&
echo 'd4f43cc1366472bee3ed60bae922795d3b9363f913bf95bba7ab9bbbf6115747  /tmp/ascend.tar.gz' | sha256sum -c - &&
tar -xzf /tmp/ascend.tar.gz -C /vllm-workspace/vllm-ascend --strip-components=1 \
  vllm_ascend-0.32.0rc1/examples/disaggregated_prefill_v1/load_balance_proxy_server_example.py
```

## 部署 openYuanrong KVCache

<!-- kv-cache-start -->

### 启动 Coordinator

**仅在节点 0 的容器执行。** `COORDINATOR_ADDR` 格式为 `IPv4:端口`，将 `192.0.2.10` 替换为节点 0 的业务 IP。

```bash
COORDINATOR_ADDR=192.0.2.10:31511
dscli start -c --coordinator_address "$COORDINATOR_ADDR"
```

启动成功示例，IP 和 PID 以实际输出为准。

```text
[INFO] [  OK  ] Start coordinator service @ 192.0.2.10:31511 success, PID: 38100
```

### 启动 Worker

**每个容器执行一次，包括节点 0。** Worker 使用本机内存缓存 KV 块。以下命令以节点 0 为例。

- `COORDINATOR_ADDR` 在所有节点都填上一步的地址和端口。
- `WORKER_ADDR` 填 `本机业务 IPv4:端口`。例如节点 1 的 IP 是 `192.0.2.11`，就填 `192.0.2.11:18481`。
- `--shared_memory_size_mb` 按本机可用内存调整，须为模型和系统预留空间。`512000` 表示 500 GiB，若分配 64 GiB 则改为 `65536`。
- `--ascend_device_ids 0` 指定 Worker 使用逻辑设备 0 传输数据，不限制模型使用的设备数。单机也需保留设备编号、传输模式和缓冲池配置。

```bash
COORDINATOR_ADDR=192.0.2.10:31511
export WORKER_ADDR=192.0.2.10:18481
dscli start -t 600 \
  -w \
  --worker_address "$WORKER_ADDR" \
  --coordinator_address "$COORDINATOR_ADDR" \
  --shared_memory_size_mb 512000 \
  --ascend_device_ids 0 \
  --ascend_transfer_type HccsBufferPool \
  --ascend_hccs_buffer_pool "4:8" \
  --node_timeout_s 30 \
  --node_dead_timeout_s 60 \
  --health_check_path /workspace/worker
```

节点 0 的启动成功示例。

```text
[INFO] [  OK  ] Start worker service @ 192.0.2.10:18481 success, PID: 38101
```

### 核对集群

所有 Worker 启动后，在**节点 0 刚才的容器终端**执行。

```bash
dscli query cluster --coordinator_address "$COORDINATOR_ADDR"
```

输出示例，仅列出关键字段。核对 `nodes` 中每台机器各有一条记录，状态均为 `HEALTHY` 和 `ACTIVE`。

```text
{
  "status": "OK",
  "nodes": [
    {
      "worker_address": "192.0.2.10:18481",
      "health": "HEALTHY",
      "state": "ACTIVE"
    }
  ]
}
```

### vLLM-Ascend Yuanrong 后端配置

**在各节点启动 Worker 的终端中执行。** 将本机 Worker 地址写入连接器配置文件。`PREFERRED_META_OWNER` 优先将 KV 块写入元数据所在节点。

```bash
printf '{"worker_addr":"%s","data_placement_policy":"PREFERRED_META_OWNER"}\n' \
  "$WORKER_ADDR" > /workspace/yuanrong.json
```

保留各节点的终端，下一步沿用 `WORKER_ADDR` 和 `COORDINATOR_ADDR`。若重新进入容器，先重新执行「启动 Worker」开头的两行地址赋值，无需再次启动服务。

<!-- kv-cache-end -->

### 验证 KV 设备读写

设备列表和传输方式由 Worker 下发。不要在 JSON 中使用旧字段 `enable_remote_h2d` 或 `enable_exclusive_connection`。

集群就绪后，如需单独排查设备传输，在每个推理容器内执行。示例在逻辑设备 0 上准备两个独立缓冲区，使用 Yuanrong 后端调用的 SDK 接口写入随机命名的测试对象，再回读、比较并删除。若容器的设备映射不同，请调整 `set_device` 的参数。

```bash
python3 -c '
import os
import uuid

import torch
import torch_npu
from yr.datasystem.hetero_client import HeteroClient

torch.npu.set_device(0)
src = torch.full((4096,), 37, device="npu", dtype=torch.uint8)
dst = torch.zeros_like(src)
torch.npu.synchronize()
host, port = os.environ["WORKER_ADDR"].rsplit(":", 1)
client = HeteroClient(host, int(port), enable_local_cache=False)
client.init()
keys = ["kv-check-" + uuid.uuid4().hex]
size = src.numel() * src.element_size()
client.pre_register_device_memory([src.data_ptr(), dst.data_ptr()], [size, size])
client.mset_d2h_from_multi_buffers(keys, [[src.data_ptr()]], [[size]])
try:
    failed = client.mget_h2d_from_multi_buffers(keys, [[dst.data_ptr()]], [[size]])
    if failed or not torch.equal(src.cpu(), dst.cpu()):
        raise RuntimeError("KV 回读失败或数据不一致")
finally:
    if client.delete(keys):
        raise RuntimeError("清理测试对象失败")
print("KV 设备读写通过")'
```

未输出 `KV 设备读写通过` 时先不要启动模型。若出现 `K_NOT_SUPPORTED`，请检查 NPU 构建、HiXL 插件、Worker 的设备列表和传输模式。此检查只验证本机客户端与绑定 Worker 的读写，跨节点传输和模型的外部缓存命中还需单独验证。



## 分层健康检查

高可用场景请参考 [Coordinator 多节点部署](../../deployment/dscli.md#coordinator-多节点部署)。

### 检查 Worker 存活状态

在各节点容器内检查探针文件。正常情况下会输出 `/workspace/worker`。没有输出时检查 Worker 进程和最近的日志。

```bash
find /workspace/worker -mmin -0.5 -print
```

### 检查集群成员

在节点 0 按[核对集群](#核对集群)查询。对照部署图确认每个节点均有一个 Worker，地址无重复，状态均为 `ACTIVE` 和 `HEALTHY`。

## 停止服务

<!-- stop-start -->

停止接收新请求，等待当前请求结束。PD 分离先在代理终端按 Ctrl+C。再在各推理终端按 Ctrl+C，确认进程退出后，在原终端停止本机 Worker。

```bash
dscli stop --worker_address "$WORKER_ADDR"
```

全部 Worker 退出后，仅在节点 0 停止 Coordinator。

```bash
dscli stop --coordinator_address "$COORDINATOR_ADDR"
```

<!-- stop-end -->

若只需撤销补丁，在停止服务后的每个容器内执行。

```bash
git -C /vllm-workspace/vllm-ascend apply -R /tmp/yuanrong.patch
```

## 设备传输配置

各指南均使用默认租户和 `HccsBufferPool`。单机也需要在 Worker 上启用设备传输。客户端连接本机 Worker 后自动获取传输模式。

- **构建与运行环境**　检查 CANN 目录下的 `include/hixl/hixl.h`、`include/hixl/hixl_types.h`、`lib64/libcann_hixl.so` 和 `lib64/libmetadef.so`。构建机和容器中的 HiXL 均需支持 `comm_resource_config.listen_port`。
- **Worker 设备**　`--ascend_device_ids "0"` 表示 Worker 使用容器内的逻辑设备 0 建立传输引擎。它不限制模型的并行卡数。不要留空或填写重复 ID。使用 `HccsBufferPool` 时还须指定缓冲池规格，示例为 `--ascend_hccs_buffer_pool "4:8"`。
- **跨机通信**　各节点的 Worker 使用相同的传输模式，业务 IP 互通，并配置可用的 HCCS 或 RoCE 链路。走 HiXL 时，写入源和回读目标显存须预注册，Yuanrong 后端会调用 SDK 完成注册。

如果改用 RoCE 直传，请先在所有节点停流并停止推理和 Worker。切换前检查容器的锁页内存上限（`ulimit -l`），确保能锁定 Worker 共享内存。确认网卡、驱动和 HiXL 支持将共享 `memfd` 映射注册为 `MEM_HOST`，并在目标环境运行 `HixlRh2dSmokeTest.DISABLED_RoceWriteReadSharedMemfd` 验证。未验证时保留默认配置。

### 大页与直传（可选）

- 采用普通页即可进行首次验证。使用大页时，先按[大页指南](../../appendix/hugepage_guide.md)在宿主机分配并挂载，创建容器时挂载同一目录。若每页 2 MiB，500 GiB 需要至少 256000 个空闲页。Worker 启动时增加 `--arena_per_tenant 1 --enable_huge_tlb true`，将两个节点超时参数调为 300 秒和 600 秒。
- 满足上述直传条件后，使用非 CS RoCE 时，在各节点启动 Worker 和推理服务前执行 `export HCCL_INTRA_ROCE_ENABLE=1`。保留设备列表，将传输模式改为 `ROCE`，删除缓冲池参数。变更模式后重建客户端，先验证本机读写，再跨节点写入、回读并比较同一对象。

## 自行构建

仅在发布包不适用时自行构建。构建环境与推理容器的 Python 主次版本、CPU 架构和页大小须一致。在两处分别执行以下命令，确认构建环境的 glibc 版本不高于容器。

```bash
getconf GNU_LIBC_VERSION
```

从当前 `master` 构建 NPU 包时，按 [CMake 编译指南](../../installation/build_guide/cmake_build.md)安装构建依赖，准备好 CANN 和 HiXL。默认构建只包含 CPU 基础功能，需用 `-X npu` 显式启用 NPU。在构建机的仓库根目录执行，将第一行换成实际的 CANN 环境脚本路径。

```bash
source /usr/local/Ascend/ascend-toolkit/set_env.sh &&
bash build.sh -X npu
```

缺少 CANN 或 HiXL 时构建会失败。补齐或升级依赖后，重新加载环境并执行上述命令。

将构建出的完整 wheel 放到各宿主机的 `output/` 目录，确保只有一个匹配文件。在该目录的上一级执行，检查 HiXL 插件并复制到容器。

```bash
python3 -m zipfile -l output/openyuanrong_datasystem-*.whl | grep -F libds_hixl_plugin.so &&
docker cp output/openyuanrong_datasystem-*.whl yr-infer:/workspace/
```

进入容器后用下面的命令替代 PyPI 安装步骤。

```bash
python3 -m pip install /workspace/openyuanrong_datasystem-*.whl &&
dscli --build-info
```

确认 [构建信息](../../deployment/dscli.md#查看构建信息)的 `Built` 部分列出 `NPU` 及 `RoCE, HCCS`，再按[应用补丁](#应用补丁)继续。
