# vLLM Ascend

```{eval-rst}
.. toctree::
  :hidden:

  DS-V4.1-Flash 混部 <deepseek-v4.1-flash-mixed.md>
  DS-V4.1-Flash 分离 <deepseek-v4.1-flash-pd.md>
  DS-V4-Flash 混部 <dsv4flash-yr-A2-single-deployment-guide.md>
  DS-V4-Flash 分离 <dsv4flash-yr-maxep-guide-v0.10.md>
  GLM-5.3 混部 <glm-5.3-mixed.md>
  GLM-5.3 分离 <glm-5.3-pd.md>
  GLM-5.2 混部 <glm-5.2-mixed.md>
  GLM-5.2 分离 <glm-5.2-pd.md>
  GLM-5.1 混部 <glm-5.1-mixed.md>
  GLM-5.1 分离 <deploy-glm5.1-on-a3-using-pd.md>
```

<!-- model-selector-start -->

::::{tab-set}

:::{tab-item} A3
:sync: a3

| 模型 | PD 混部 | PD 分离 |
| --- | :---: | :---: |
| DeepSeek-V4.1-Flash | [单机](./deepseek-v4.1-flash-mixed.md) | [1P + 1D](./deepseek-v4.1-flash-pd.md) |
| DeepSeek-V4-Flash | [单机](./dsv4flash-yr-A2-single-deployment-guide.md) | [1P + 1D](./dsv4flash-yr-maxep-guide-v0.10.md) |
| GLM-5.3 | [单机（32K）](./glm-5.3-mixed.md) | [2P + 2D](./glm-5.3-pd.md) |
| GLM-5.2 | [单机（32K）](./glm-5.2-mixed.md) | [2P + 2D](./glm-5.2-pd.md) |
| GLM-5.1 | [单机](./glm-5.1-mixed.md) | [2P + 2D](./deploy-glm5.1-on-a3-using-pd.md) |
:::

:::{tab-item} A2
:sync: a2

| 模型 | PD 混部 | PD 分离 |
| --- | :---: | :---: |
| DeepSeek-V4.1-Flash | [双机](./deepseek-v4.1-flash-mixed.md) | [1P + 1D](./deepseek-v4.1-flash-pd.md) |
| DeepSeek-V4-Flash | [单机](./dsv4flash-yr-A2-single-deployment-guide.md) | [4P + 4D](./dsv4flash-yr-maxep-guide-v0.10.md) |
| GLM-5.3 | [四机](./glm-5.3-mixed.md) | [4P + 4D](./glm-5.3-pd.md) |
| GLM-5.2 | [四机](./glm-5.2-mixed.md) | [4P + 4D](./glm-5.2-pd.md) |
| GLM-5.1 | [单机（32K）](./glm-5.1-mixed.md) | [4P + 4D](./deploy-glm5.1-on-a3-using-pd.md) |
:::

::::

1P + 1D 表示 1 个 Prefill 节点和 1 个 Decode 节点。32K 表示上下文长度上限为 32768 个 token。

<!-- model-selector-end -->

侧栏中的 DS 指 DeepSeek。指南中的 DP、TP、PCP、PP 分别表示数据并行、张量并行、Prefill 上下文并行和流水线并行。

## 接入 openYuanrong KVCache

本组示例使用 vLLM Ascend v0.32.0rc1、vLLM 0.32.0 和 openYuanrong Datasystem 0.10.1。安装[v0.32.0rc1 后端补丁](https://gitcode.com/openeuler/yuanrong-datasystem/blob/master/tests/kvconnector/patch/v0.32.0rc1/001-yuanrong-backend.patch)，其他版本见[版本与补丁](environment.md#版本与补丁)。

- **混部**采用[多机数据并行](https://docs.vllm.ai/en/v0.32.0/serving/data_parallel_deployment/)时，节点 0（Head Node）提供推理服务，其他节点使用 `--headless` 加入同一实例。单机和多机均使用 `AscendStoreConnector`，`kv_role` 为 `kv_both`。将 `backend` 设为 `yuanrong`，通过 `YR_CONFIG_PATH` 读取本机 Worker 地址。
- **分离**使用 `MultiConnector`。第一个子连接器负责 P 到 D 的传输，第二个子连接器 `AscendStoreConnector` 访问外部缓存。Prefill 和 Decode 使用相同的模型、种子和 `PYTHONHASHSEED`，分别设为 `kv_producer` 和 `kv_consumer`。
- 顶层 `kv_load_failure_policy` 使用 `fail`，避免混合注意力模型在加载失败时尝试不支持的重计算。示例均关闭逐层读写（`use_layerwise=false`）。`lookup_rpc_port` 用于本地 IPC，实际 Worker 端口由 `yuanrong.json` 指定。

## PD 分离的进程与端口

按模型页顺序启动 Decode、Prefill 和请求代理。每段命令都在对应节点的容器内执行，推理服务沿用[启动 Worker](environment.md#启动-worker)时填写的地址。代理在新终端中单独填写各组地址。

- **数据并行**　每个本地 rank 使用独立的 HTTP 端口。`ASCEND_RT_VISIBLE_DEVICES` 为每个进程分配 TP × PCP 个逻辑设备。节点间按同一组的首节点地址建立连接。
- **流水线并行**　跨机的 Prefill 组只有首节点提供 HTTP 接口，其余节点以 `--headless` 模式运行。
- **请求代理**　节点 0 逐个检查后端的 `/health`，全部就绪后在 18020 端口接收请求。代理依赖镜像中的 vLLM Ascend 示例，缺少文件时参考[环境准备](environment.md#准备请求代理)。
