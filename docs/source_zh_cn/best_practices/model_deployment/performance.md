# 缓存命中与性能

完成[模型部署](vllm-ascend.md)后，沿用节点 0 验证对话的容器终端。新开终端时先执行模型页「验证推理」的命令，设置 `API`、`MODEL` 和 `METRICS`。

## 检查外部缓存命中

<!-- hits-start -->

暂停其他流量。以下命令先读取外部缓存计数，连续发送两次前缀相同、结尾不同的长请求，再读取计数。

```bash
curl -fsS --fail-early --noproxy '*' "$METRICS" |
  grep -E '^vllm:external_prefix_cache_(queries|hits)_total'
prefix=$(printf '这是一段用于验证共享前缀的文本。%.0s' {1..256})
for question in 概括上文。 用一句话总结。; do
  curl -fsS -w '\n' "$API/v1/chat/completions" \
    --max-time 300 \
    -H 'Content-Type: application/json' \
    -d "{\"model\":\"$MODEL\",\"messages\":[{\"role\":\"user\",\"content\":\"$prefix$question\"}],\"max_tokens\":32}"
done
curl -fsS --fail-early --noproxy '*' "$METRICS" |
  grep -E '^vllm:external_prefix_cache_(queries|hits)_total'
```

- `queries_total` 和 `hits_total` 分别统计外部查询和命中的 token 数。分别汇总请求前、后的计数，用命中增量除以查询增量。例如新增查询 10000、命中 8500，外部命中率为 85%。
- PD 分离时，`METRICS` 覆盖所有提供 HTTP 服务的 Prefill 实例。流水线并行组只采集首节点。若任一接口访问失败或采集期间实例重启，请重新测量。
- 查询增量为零时无法计算外部命中率。先确认请求落在哪个实例，本地前缀缓存命中也会跳过外部查询。保持 Worker 运行，让同一前缀命中另一个本地缓存为空的实例，或重启推理服务后重试。结合 Worker 的读写日志确认来源，详见[常见问题](faq.md#外部缓存没有命中)。

<!-- hits-end -->

## 对比首 token 时延

分别测量首次请求和前缀复用请求。使用相同的权重、并行度、输入、并发和输出长度，记录外部命中率、首 token 时延（TTFT）的中位数和 P99、吞吐量。以下命令使用固定随机种子生成数据。命令直接使用创建容器时挂载的权重目录。

```bash
vllm bench serve \
  --backend openai-chat \
  --base-url "$API" \
  --endpoint /v1/chat/completions \
  --model "$MODEL" \
  --tokenizer /models \
  --dataset-name random \
  --random-input-len 4096 \
  --random-output-len 64 \
  --num-prompts 32 \
  --max-concurrency 4 \
  --seed 1024
```

固定种子再运行一次并记录计数器增量。做对照时，混部移除 `--kv-transfer-config`，分离保留 Mooncake 和原有 P/D 配置，仅从 `kv_connector_extra_config.connectors` 移除 `AscendStoreConnector`。重启全部推理进程，保持本地前缀缓存策略一致。若本地已命中，不能据此推断外部缓存的加速收益。

## 检查推理服务就绪状态

在节点 0 的容器内沿用验证对话时的变量，检查返回的 `choices[0].message` 是否含正文或思考内容。

```bash
curl -fsS "$API/v1/chat/completions" \
  --max-time 120 \
  -H 'Content-Type: application/json' \
  -d "{\"model\":\"$MODEL\",\"messages\":[{\"role\":\"user\",\"content\":\"你好\"}],\"max_tokens\":32}"
```

## 本地 KV 拷贝调优（可选）

先完成[外部缓存命中检查](#检查外部缓存命中)，再按相同输入、并发数和缓存状态比较调优前后的首 token 时延与吞吐量。这里的参数只影响与本机 Worker 通过共享内存进行的拷贝。请在启动 vLLM 前设置，修改后重启推理进程。

### Direct 并行拷贝

H2D 把缓存读到设备，D2H 把缓存写回主机。普通页使用 Direct。启用大页后，如需继续使用 Direct，在启动推理前将 `DS_H2D_MEMCPY_POLICY` 和 `DS_D2H_MEMCPY_POLICY` 都设为 `direct`。

两个方向分别配置。下表列出 H2D 参数，写入方向将变量名中的 `H2D` 换成 `D2H`，例如 `DS_D2H_PARALLEL_WORKER_NUM`。

| 环境变量 | 默认值 | 用途 |
| --- | --- | --- |
| `DS_H2D_PARALLEL_WORKER_NUM` | 1 | 每个设备的线程数，范围 1 至 16，设为 1 恢复串行 |
| `DS_H2D_PARALLEL_AGGREGATE_NUM` | 512 | 每批描述符数，范围 1 至 4096 |
| `DS_H2D_PARALLEL_MAX_PENDING_TASK_NUM` | 线程数的 2 倍 | 等待队列长度上限，最大 64 |
| `DS_H2D_PARALLEL_MIN_BYTES` | 25165824 | 总量小于 24 MiB 时使用串行拷贝 |
| `DS_H2D_PARALLEL_MAX_INFLIGHT_BATCH_NUM` | 线程数加 1 | 包括调用线程在内的并发批次数上限 |

当批次数少于线程数时仍走串行路径。调试时可检查客户端性能日志中的 `TOTAL_H2D_PARALLEL_MEMCPY` 和 `TOTAL_D2H_PARALLEL_MEMCPY`，确认实际执行了并行拷贝。

### FFTS 并行拷贝与内存预算

启用 HugeTLB 后，若要改用 FFTS，将对应方向的拷贝策略改为 `ffts`。两个方向按完整对象分片，线程数范围均为 1 至 16，设为 1 关闭并行。

| 方向 | 线程数变量（默认 4） | 并行阈值变量 | 默认阈值 |
| --- | --- | --- | --- |
| H2D | `DS_H2D_FFTS_PARALLEL_WORKER_NUM` | `DS_H2D_FFTS_PARALLEL_MIN_BYTES` | 128 MiB |
| D2H | `DS_D2H_FFTS_PARALLEL_WORKER_NUM` | `DS_D2H_FFTS_PARALLEL_MIN_BYTES` | 48 MiB |

每个客户端进程通过 `DS_DEVICE_ACL_SIZE` 和 `DS_HOST_ACL_SIZE` 设置中转显存和锁页内存上限，单位为字节，默认分别为 100 MiB 和 2.5 GiB。这两项预算不含模型和 KVCache 本身。

- 每个分片需要两份能容纳该分片最大对象的显存。若四个分片的最大对象分别为 8、7、6、5 MiB，共需 `2 × (8 + 7 + 6 + 5) = 52 MiB`。超出显存预算时回退到串行 FFTS，串行仍需最大对象大小的两倍。
- 两个方向均使用 Huge FFTS 时直接复用大页缓冲区。若只有一个方向使用 FFTS，另一个方向为 Direct，需额外预留该批对象总大小的主机中转内存。读写并发时应合计两边的占用并留出余量。

在客户端性能日志中检查 `TOTAL_H2D_PARALLEL_FFTS_MEMCPY` 和 `TOTAL_D2H_PARALLEL_FFTS_MEMCPY`。若调优后性能下降，恢复示例的 `direct` 策略和默认线程数。
