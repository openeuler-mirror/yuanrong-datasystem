# 大模型推理加速

```{eval-rst}
.. toctree::
  :hidden:

  environment.md
  vllm-ascend.md
  performance.md
  faq.md
```

多轮问答、长文档分析等请求经常包含相同的前缀。openYuanrong Datasystem 将可复用的 KVCache 保存到各节点的主机内存。后续请求命中时，推理实例可以加载已有的 KV 块，减少重复的 Prefill 计算，缩短首 token 时延（TTFT）。

## 选择部署方案

**混部**时，同一实例处理 Prefill 和 Decode，可跨节点运行。**分离**时，两组实例分别处理，需配置请求代理。

```{include} vllm-ascend.md
:start-after: <!-- model-selector-start -->
:end-before: <!-- model-selector-end -->
:relative-docs: ./
```

有关并行参数、连接器和端口配置，请参阅 [vLLM Ascend](vllm-ascend.md)。

## 部署架构

各节点的 openYuanrong Worker 组成一个 KVCache 池。vLLM Worker 通过内置 SDK 读写本机或其他节点的 KV 块。

![各节点的 SDK 读写同一个 KVCache 池，节点 0 的 Coordinator 管理池中的所有 Worker](images/architecture.svg)

| 组件 | 部署位置 | 职责 |
| --- | --- | --- |
| Coordinator | 本例在节点 0 部署一个实例，也支持[多节点高可用部署](../../deployment/dscli.md#coordinator-多节点部署) | 管理 Worker 的注册和集群成员状态，不中转 KV 数据 |
| Worker | 每个节点一个 | 使用本机 DDR 缓存 KV 块，可选用 SSD 转储。示例未启用转储 |
| openYuanrong SDK | 每个 vLLM Worker 内 | 查询、读取和写入本机或其他节点的 KV 块 |
| 请求代理 | 仅 PD 分离，节点 0 | 路由请求到 Prefill 和 Decode 实例 |
| Mooncake 连接器 | 仅 PD 分离，推理进程内 | 传送本次请求的 P/D 数据，跨请求缓存复用由 openYuanrong 提供 |

## 第一次部署

1. 在上表中选择机型，点击对应模型和部署模式下的节点配置，按指南中的部署图准备服务器。
2. 在各宿主机下载权重并启动 vLLM Ascend 发布镜像。进入容器后安装 openYuanrong 完整包和[后端补丁](environment.md#版本与补丁)，按节点填写地址并启动 Coordinator 和各节点的 Worker。
3. 按指南启动推理并发送请求，再检查[外部缓存命中和首 token 时延](performance.md)。各篇已包含通用安装步骤，遇到问题时查阅[环境准备](environment.md)和[常见问题](faq.md)。
