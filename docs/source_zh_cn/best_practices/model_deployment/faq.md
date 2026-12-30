# 常见问题

先按[环境准备](environment.md)核对当前节点，再按出错阶段排查。保留首次报错、节点编号、机型和版本信息。

## 安装包或补丁不可用

- 自行构建的 wheel 报 `not a supported wheel on this platform` 时，在推理容器中运行 `python3 -m pip debug --verbose`，检查兼容标签列表是否包含文件名末尾的标签，例如 `cp312-cp312-manylinux_2_35_aarch64`。不匹配时按[自行构建](environment.md#自行构建)重新选择构建环境。
- 应用补丁失败时，用 `python3 -m pip show vllm-ascend` 和[补丁列表](environment.md#版本与补丁)核对版本及安装路径。在发布镜像的容器内执行 `git -C /vllm-workspace/vllm-ascend apply -R --check /tmp/yuanrong.patch`。若通过，补丁已经应用。
- `yr.datasystem` 导入失败或缺少 `dscli` 时，执行 `python3 -m pip show openyuanrong-datasystem`，核对当前解释器及完整 wheel。发布包与容器不兼容时，参考[自行构建](environment.md#自行构建)。
- 缺少 HiXL 插件或设备接口返回 `K_NOT_SUPPORTED` 时，按[设备传输配置](environment.md#设备传输配置)检查构建开关、CANN 和插件，再执行[读写验证](environment.md#验证-kv-设备读写)。

## Coordinator 或 Worker 未就绪

`COORDINATOR_ADDR` 填节点 0 的业务 IP 和端口，例如 `192.0.2.10:31511`。新开终端时，先按[启动 Worker](environment.md#启动-worker)重新设置两行地址。首个 Worker 注册前，集群可能尚未就绪。

运行 `dscli query cluster --coordinator_address "$COORDINATOR_ADDR"`。本机地址未出现时检查 Worker 日志、18481 端口、共享内存和设备 0。成员不健康时，分别检查[进程与集群状态](environment.md#分层健康检查)。使用大页还需核对大页余量及挂载路径。

## `NIC_NAME` 需要 `export` 吗？

无需单独导出。`NIC_NAME` 只在当前 Shell 中使用，启动命令已将它的值导出到 `HCCL_SOCKET_IFNAME`、`GLOO_SOCKET_IFNAME` 和 `TP_SOCKET_IFNAME`。如果更换终端，请重新设置网卡名和地址变量。

## 推理启动超时或显存不足

- 在每个容器核对本机 IP、节点编号、镜像、权重和设备数量。多机需要同时启动同一通信组的全部节点。核对 `VLLM_HOST_IP`、HCCL、Gloo 和网卡设置，确认 NPU 互联、DP RPC、PP 和服务端口可达。
- 遇到 `Address already in use` 时，检查 HTTP、Mooncake 基准端口及各 rank 派生端口。用 `ss -lntp` 排查残留进程。`lookup_rpc_port` 是本机 IPC 标识，修改它无法解决 TCP 端口冲突。
- 核对首条错误。若定位到融合 MC2，可先将 `enable_fused_mc2` 设为 0 复测。只有确认权重仍在正常加载时才调大 `VLLM_ENGINE_READY_TIMEOUT_S`。
- 显存不足时检查量化版本和并行度，降低 `--max-num-seqs` 或 `--max-model-len`。开启 FFTS 后还要检查[内存预算](performance.md#ffts-并行拷贝与内存预算)。

## Mooncake 本地 DP rank 兼容性

GLM-5.2 和 GLM-5.3 在 A2 上采用 DP=1、PP=4 的 Prefill 配置。部分 v0.32.0rc1 镜像中，非首节点注册 KVCache 时可能报 `Mooncake worker requires a local DP rank`。在各 Prefill 容器内检查以下代码。

```bash
cd /vllm-workspace/vllm-ascend &&
grep -A 7 'if self.dp_rank is None:' vllm_ascend/distributed/kv_transfer/kv_p2p/mooncake/base_worker.py
```

若已有 `if self.dp_size != 1:` 判断并在单个本地 rank 时设置 `self.dp_rank = 0`，无需修改。

若分支直接抛出异常，将[上游兼容性说明](https://docs.vllm.ai/projects/ascend/en/v0.32.0rc/tutorials/models/GLM5.2.html#glm53-a2-rc1-compatibility)中的完整 diff 保存为宿主机当前目录下的 `mooncake.patch`，保留原有缩进和末尾换行。在每台需要修复的 Prefill 宿主机上执行，完成后再启动整组 Prefill。

```bash
docker cp mooncake.patch yr-infer:/tmp/mooncake.patch &&
docker exec yr-infer git -C /vllm-workspace/vllm-ascend apply /tmp/mooncake.patch
```

## 代理或对话请求失败

检查[请求代理](vllm-ascend.md#pd-分离的进程与端口)启动时最后打印的地址。逐一访问后端的 `/health`，PP 组只访问首个节点。代理在节点 0 提供 `/healthcheck`。返回模型不存在时，核对请求中的 `model` 与 `--served-model-name`。按[推理探针](performance.md#检查推理服务就绪状态)验证实际响应。

## 外部缓存没有命中

确认各进程的 `PYTHONHASHSEED`、模型、分词器和块大小一致。逐机核对 `yuanrong.json` 中的地址与本机 Worker 一致。查看连接器是否加载 `yuanrong` 后端，先排除[设备读写](environment.md#验证-kv-设备读写)失败，再用相同的长前缀[比较指标增量](performance.md#检查外部缓存命中)。本地命中、前缀不足一个完整块或缓存已被淘汰都会影响外部命中。
