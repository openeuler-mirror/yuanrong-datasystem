# kvtest Pipeline 模式 Append 接力流设计

> **相关文档：** [Pipeline 模式指南](pipeline-guide.md) | [Benchmark 模式](benchmark-guide.md) | [编译部署与通用配置](user-guide.md)
>
> **状态：** 已实现（按 §7 清单落地，含单测与 gen-config 支持；基于 [PR #2757](https://gitcode.com/openeuler/yuanrong-datasystem/pull/2757)（`KVClient::Append` 接口）合入后的 master）。本设计对现有用法零行为变更，所有新行为都由新配置块 / 新 op / 新 role 触发，不配置即完全不启用（见 §5.6）。

---

## 1. 背景与目标

### 1.1 依赖接口：KVClient::Append（PR #2757）

```cpp
struct AppendParam {
    WriteMode writeMode = WriteMode::NONE_L2_CACHE;   // 仅 NONE_L2_CACHE / NONE_L2_CACHE_EVICT
    uint32_t ttlSecond = 0;
    bool isUpdateTtl = false;
    uint32_t initialCapacityBytes = 0;                // 新建 key 的初始分配，0 = 默认策略
    uint64_t maxTotalSizeBytes = 0;                   // 累计上限，0 = 内置 256 GiB
};
Status KVClient::Append(const std::string &key, const StringView &suffix, const AppendParam &param);
```

| 语义约束 | 说明 |
| --- | --- |
| 必须 routed 模式 | `enable_local_cache=false`，否则返回 `K_NOT_SUPPORTED` |
| 与 Set 互斥 | Set 创建的 key 上 Append 返回 `K_INVALID`，反之亦然 |
| 跨 client 追加 | key 由 Append 创建后，任意 client 可继续追加 |
| 容量与上限 | `initialCapacityBytes` ≤ 非零的 `maxTotalSizeBytes`；超上限返回 `K_OUT_OF_RANGE` |
| 读取 | `Get`/`MGet` 返回累积值 |
| TTL | 创建时绑定 `ttlSecond`；`isUpdateTtl=true` 时每次追加刷新 |

### 1.2 目标场景（三步接力流）

```
① writer   Set(keyA)
② writer   通知 N 个 worker-reader Get(keyA)；每个 get 成功后 Append(keyB, suffix)
③ 轮转裁判（每轮指派的 hybrid 实例）Get(keyB)，校验 N 段拼接结果
```

每轮节奏固定 **1 Set : N Get : N Append : 1 聚合 Get**，`target_qps` 控制整轮频率；N = `notify_count`（worker-reader 数量）。

典型规模：1 写 9 读 1 裁判（hybrid 同质，共 11 个实例；读者数 = `notify_count`，裁判每轮在剩余池轮转指派）。

### 1.3 现状与增量

`KVClient::Append` 接口已随 [PR #2757](https://gitcode.com/openeuler/yuanrong-datasystem/pull/2757) 合入主仓，但 kvtest 侧尚无任何 append 用例覆盖（benchmark 与 pipeline 均未接入）。本设计补齐 pipeline 模式：复用 pipeline 现有的 Set → HTTP 通知 → 通知侧 pipeline 机制，在其上追加 append 接力流。

---

## 2. 角色模型

### 2.1 hybrid 同质模式（role=hybrid，唯一模式）

每个 kvtest 实例**同时兼任三个角色**：writer（KVWorker 周期写）+ reader（notify_pipeline 收通知执行 get/append）+ 轮转裁判（judge）。裁判**不按配置固定，由 writer 在每轮 set-notify 里指派**：

1. 任一 hybrid 实例写完 keyA 后，从 `peers` 里照旧按 `notify_count` 抽样选出本轮 reader，再从**未被抽中的剩余池**（同一次洗牌的 `indices[count..]`）选 1 个实例当本轮裁判，把它的 `instance_id` 写进 set-notify 的 `aggregator_instance_id` 字段，通知只发给「N 个 reader + 1 个裁判」，未选中的实例不收任何消息。
2. 收到 set-notify 的 hybrid 实例按字段分流：`aggregator_instance_id == 本机 instance_id` → 当裁判（登记屏障条目，跳过 notify_pipeline）；否则 → 当 reader（跑 get/append 并把回音**定向发给该字段指名的裁判**）。
3. 屏障语义、聚合读、校验与 §3.4/§3.5 完全一致；`readerIds_`（成员校验全集）= 全部其他实例。

- 消息量恒定 **2N+1 条/轮**（1 set-notify 发 N+1 目标 + N 回音），不会随实例数平方膨胀（这是不做「全员都是聚合裁判」的原因：全员回音是 N×(实例数−1) 条/轮）。
- 裁判轮换是均匀随机的（洗牌剩余池的首个可解析实例），长期统计上每个实例承担裁判职责的次数趋同。
- 部署必须**全 hybrid**：`nodes` 里混入 `hybrid` 而本地 role 非 hybrid（或反之）→ 启动拒绝（路由语义二义）。hybrid 要求 `notify_pipeline` 含 `append`、节点数 ≥ 4（1 写 + ≥2 读 + 1 裁判）、`notify_count ≤ 节点数−2`（给裁判留位）。
- **隐式提升（implicit hybrid）**：writer/reader 同质部署——全 writer（`nodes` 全部 `role=writer`，webui / 手写配置的常见形态）或部分 writer/reader 混合（手写 static 拆分形态）——启用 append 接力时不再被「无 reader」/混合部署校验拒绝，按 `append_done` 块有无分流：
  - **带 `append_done` 块** → 加载时整体提升为 hybrid（本地 role 与全部 nodes 一并改写为 `hybrid`），走完整接力流含裁判聚合读；日志提示 promoted，显式标 `role=hybrid` 可跳过提升。
  - **无 `append_done` 块** → 纯 append 压测：全员照常收通知跑 get+append，回音无目标自然丢弃，无屏障无聚合读。
- `aggregator_instance_id` 仅在 hybrid writer 的通知里出现（指派成功才序列化，旧对端零感知）。

---

## 3. 流程设计（定稿）

### 3.1 keyB 与单段大小 S 的确定：set-notify 显式携带（方案 A）

set-notify 消息体新增 4 个可选字段（proto3 字段 + HTTP JSON body 同步，空值完全向后兼容，见 §4）：

| 新字段 | 类型 | 填充方 | 含义 |
| --- | --- | --- | --- |
| `append_key` | string | writer | 本轮 append 接力的目标 keyB。空则 reader/裁判 回退派生 `keyA + "_apd"` |
| `suffix_size` | uint64 | writer | 单段追加字节数 S。空则 = 通知携带的 `size`（即 keyA 数据大小） |
| `participants` | uint32 | writer | 本轮被通知的 worker-reader 数（= `notify_count`），供裁判做校验上界；空则回退取 `nodes` 中其他实例数 |
| `aggregator_instance_id` | uint32 | writer | 本轮裁判的 instance_id（§2.1）。**presence 显式**（proto optional / JSON 键存在）：instance_id 0 是合法指派值（gen-config 从 0 编号），值本身不做哨兵；字段缺失 = 未指派（无剩余可选裁判），reader 据此定向回音，被指名实例据此当裁判 |

单一事实源是 writer：reader 用通知里的 `append_key`/`suffix_size` 执行 append，裁判用同一份数据登记屏障条目，两侧天然一致，不依赖各实例配置同步。keyA 每轮由 pipeline 现有 key 序列生成，因此 keyB（`keyA + "_apd"` 或显式值）**每轮唯一**，不会与 Set 的 key 空间相撞（Append 与 Set 语义互斥）。

### 3.2 Writer 侧行为

1. `pipeline` 保持 `["setStringView"]`（或现有任意写 op），节奏由 `target_qps` 控制，**不变**。
2. `Set(keyA)` 成功后发 set-notify：通知目标 = 选出的 `notify_count` 个 reader + 剩余池轮转指派的 1 个裁判（额外发送，不占名额）。
3. 通知体按 §3.1 填充 `append_key` / `suffix_size` / `participants`（`suffix_size` 取自 writer 配置的 `append_param.suffix_size`，缺省即通知 `size`）。
4. writer 不参与回音处理，聚合完全下沉到裁判。

### 3.3 Reader 侧行为（notify_pipeline 扩展）

`notify_pipeline: ["getBuffer", "append"]`，收到 set-notify 后顺序执行，**任一步失败也以失败回音收场**（裁判据此提前判定，不必干等到超时）：

| 步骤 | 动作 | 失败处理 |
| --- | --- | --- |
| 1 | `Get(keyA)`（现有 getBuffer op） | 失败 → 向裁判发失败回音（`ok=false`），本轮结束 |
| 2 | 生成 suffix：`GeneratePatternData(S, 本实例 ID)` 再把前 8 字节覆写为本实例 instance_id（小端 uint64），S = 通知 `suffix_size`——与 cache 模式 `GenerateVersionedData` 同款手法，校验端可原样复用跳戳逻辑 | — |
| 3 | `client->Append(keyB, suffix, appendParam)`，keyB = 通知 `append_key` | 失败 → 向裁判发失败回音（`ok=false`），本轮结束 |
| 4 | 全部成功 → 只向裁判发成功回音 `action: "append_done"`（`ok` 缺省即成功），`keys=[keyB]`，`size=S` | — |

实现要点：目前只有 writer 的 KVWorker 持有 `NotifyPeers` 通知能力，reader 侧需给 `NotifyDispatcher` 增配 `PeerControlClient` 才能发回音。**回音定向发送**：目标 = set-notify 里 `aggregator_instance_id` 指名的裁判实例地址，不做全量广播——每轮回音消息量 N 条而不是 N×(实例数−1)，writer 和其他 reader 不收无关注消息。

`AppendParam` 由 reader 配置的 `append_param` 块映射（见 §5.1），`ttl_second` 缺省复用 `set_param.ttl_second`。

### 3.4 裁判屏障状态机（最终版）

```
pending: map<keyB → {deadline_ms, S, participants, success, failed}>     ← 只由 set-notify 创建

append_done(keyB, ok) 到达:
    查到 → ok ? success++ : failed++
           success ≥ fanout 或 participants − failed < fanout → 聚合读一次 → 删除条目
    查不到 → 直接丢弃（不建条目、不计数、不读）

定期扫描（独立 200ms 线程，比 3s metrics 周期细以保证 timeout_ms 精度）:
    deadline 到 → 聚合读一次 → 删除条目
```

- **每条目恰好读一次**：收齐 / 不可达 / 超时三类触发条件任一满足即读，读完立即删除。
- **迟到回音**（读后才到，成功失败同理）：查不到条目 → 直接丢弃。不做墓碑、不计数——回音在条目删除后没有任何处理价值。
- **回音先于 set-notify 到达**（网络乱序，成功失败同理）：同样查不到条目 → 丢弃。该轮退化为超时读，正确性不受影响（校验上界仍用 `participants × S`，见 §3.5），观测上该轮计入 `timeout_triggered`。
- **部分 reader get/append 失败 → 收不齐**：失败回音到达即判定 fanout 不可达，立即读一次收场，不等超时；失败回音也丢失时才落到超时兜底。

触发条件（任一满足即读一次并删除条目）：

| 条件 | 含义 |
| --- | --- |
| `success ≥ fanout` | 收齐：成功回音已够 |
| `participants − failed < fanout` | 不可达：失败回音表明剩余 reader 全部成功也凑不够 fanout（含「全部已汇报但成功数不足」），立即收场 |
| `deadline` 到 | 超时兜底：只服务「成败回音丢失」的场景 |

超时触发时的行为（**无论收到 0 个 / 部分回音（成功或失败），都读一次**）：

| 触发时已收成功回音 | 聚合读预期结果 | 含义 |
| --- | --- | --- |
| ≥ fanout | 不适用（收齐已提前触发） | — |
| 部分（1 .. fanout−1） | `OK`，段数 ∈ [success, participants] | 成败回音有丢失但 append 已成功，数据可能多于回音 |
| 0 | `K_NOT_FOUND` 或 `OK` | `K_NOT_FOUND` = 无人 append 成功；`OK` = 回音全丢但数据在（有诊断价值） |

fanout 语义：

| fanout 配置 | 行为 |
| --- | --- |
| = participants | 严格屏障：全部成功才读；任一失败回音即判定不可达，提前读 |
| < participants | 并发接力模拟：收满 fanout 个成功回音即读一次，**只读这一次**，剩余回音到达后按迟到丢弃。例如 1 写 10 读、fanout=5：收 5 个就读，用于模拟并发 append 与 get |
| ≥ 2 | fanout 由 `append_done.fanout` 配置，必须 ≤ participants（启动/收通知时校验） |

### 3.5 聚合读与数据校验

聚合读使用**新 op `getAppendValue`**（独立于 getBuffer 注册，避免 pattern 校验逻辑误用；仅由屏障状态机内部触发，不需要、也不建议写进用户 pipeline 名单）。校验复用现有 `verify` 配置块与 `data_pattern.h` 的 `VerifyBuffer` 机制（与 getBuffer 同一套 `off / size / sample / full` 四级 + `fail_op` 语义，零新配置）：

1. **取值**：`client->Get(keyB)`；`K_NOT_FOUND` = 无人 append 成功，不做后续校验。
2. **总量**：`size % S == 0`，段数 `n = size / S`，且 `n ∈ [触发时刻 success, participants]`（上界 = 一轮最多 N 段；下界 = 每个成功回音对应一段已发布数据）。
3. **逐段**（第 k 段 = 累积值 `[kS, (k+1)S)`；段序即 append 到达顺序，校验逐段独立、不依赖段序）：
   - **自证身份**：`stamp = ReadVersion(seg)`（段头 8 字节，小端）→ 即该段追加者的 instance_id。身份取自数据内嵌戳而非回音消息的 `sender` 字段（端到端：回音丢失不影响定责）；
   - **成员校验**：stamp ∈ 期望 reader 实例集（`nodes` 中全部其他实例的 instance_id，hybrid 同质全员可当 reader——writer 本轮选中了哪 N 个不透传，校验放宽到全集）；同一 stamp **不重复出现**（一轮一个 reader 只追加一段，重复即数据异常）；
   - **内容校验**：`VerifyBuffer(seg, S, S, stamp, verifyCfg{versionPrefixBytes=8})`——跳过 8 字节戳后按 `(stamp + i) % 256` 比对段内第 i 字节，`sample`/`full` 级别直接命中现有采样/全量逻辑。
4. **结果**：校验失败按现有 `verify.fail_op` 语义决定是否计为 op 失败；日志带段号 / stamp / `mismatchPos`，可定位到具体 reader 的具体字节。

### 3.6 设计取舍（已否决项，勿回加）

| 已否决方案 | 否决原因 | 替代 |
| --- | --- | --- |
| 读完转墓碑、后到回音计数 | 计数无人消费，无意义 | 读完删条目，迟到回音直接丢弃 |
| 回音早到时 create-on-echo 建条目兜底 | 引入「先斩后奏」状态，边界复杂 | 早到回音丢弃，该轮退化超时读 |

> 失败回音曾在一轮讨论中否决（当时拟「失败轮统一走超时」），后因失败轮只能干等到超时、白白拉高轮延迟，重新纳入定稿：失败回音不参与 fanout 计数，只用于让裁判提前判定 fanout 不可达（§3.4）。

---

## 4. 协议变更

通知消息（`NotifyReq`，proto3 + HTTP JSON body 双通道）**现有字段已含 `action` / `sender` / `keys` / `size` / `version`**（cache 模式 `action="warmup_done"` 已在用，空 action = 普通 set-notify 路径）。本设计新增 4 个可选字段、新增 1 个 action 取值，**全部为空值时与旧格式逐字段等价**：

```
message NotifyReq {
    string action = 1;                      // 现有；新增取值 "append_done"（回音）
    int32 sender = 2;                       // 现有；回音里即报数 reader 的 instance_id
    repeated string keys = 3;               // 现有；回音里 = [keyB]
    uint64 size = 4;                        // 现有；回音里 = S（失败回音可为 0）
    uint64 version = 5;                     // 现有，不动
    optional string append_key = 6;         // 新增（§3.1）
    optional uint64 suffix_size = 7;        // 新增（§3.1）
    optional uint32 participants = 8;       // 新增（§3.1）
    optional bool ok = 9;                   // 新增：回音成败，缺省不填 = 成功，失败回音填 false
}
```

| 消息 | action | 触发方 | 载荷 |
| --- | --- | --- | --- |
| set-notify（现有） | 空/缺省 | writer | `keys=[keyA]`、`size` + 新增 `append_key`/`suffix_size`/`participants` |
| append_done（新增，成功/失败两种） | `append_done` | worker-reader | `sender`=报数 reader、`keys=[keyB]`、`size=S`（失败回音可为 0）、`ok`（成功缺省 / 失败 false） |

- proto3 的 optional 字段对旧对端天然兼容；HTTP JSON 端新增键被旧解析器忽略。
- 回音**定向发送**给裁判实例，不做全量广播：writer 与其他 reader 不参与回音，不收无关注消息。
- 不产生任何 append op 时，writer 不会填新字段、reader 不会发任何回音（成功或失败），网络上不存在新消息。

---

## 5. 配置

### 5.1 新增配置项

| 配置块 / 字段 | 适用角色 | 类型 | 默认 | 说明 |
| --- | --- | --- | --- | --- |
| `nodes[].role = "hybrid"` | — | string | — | 唯一角色值：每实例兼任 writer/reader/轮转裁判 |
| `notify_pipeline` 合法 op `"append"` | reader | — | — | 追加 op，须与 `getBuffer` 组合使用 |
| `append_param.suffix_size` | writer（填通知）/ reader | 字符串（"64KB"） | 通知 `size` | 单段大小 S |
| `append_param.ttl_second` | reader | uint32 | `set_param.ttl_second` | 映射 `AppendParam.ttlSecond` |
| `append_param.is_update_ttl` | reader | bool | false | 映射 `AppendParam.isUpdateTtl` |
| `append_param.write_mode` | reader | string | `"NONE_L2_CACHE_EVICT"` | 仅 `NONE_L2_CACHE` / `NONE_L2_CACHE_EVICT`；默认与 writer 侧 Set 路径一致。EVICT 下 append 对象**空闲时**才可被淘汰（聚合读可能 `K_NOT_FOUND`），use / expiring 中受保护不淘汰（`K_NOT_READY` / `K_TRY_AGAIN`），且不 spill |
| `append_param.initial_capacity_bytes` | reader | uint32 | 0 | 映射 `AppendParam.initialCapacityBytes` |
| `append_param.max_total_size_bytes` | reader | uint64 | 0 | 映射 `AppendParam.maxTotalSizeBytes` |
| `append_done.fanout` | hybrid（裁判） | uint32 | `participants` | 收齐阈值（= participants 即严格屏障） |
| `append_done.timeout_ms` | hybrid（裁判） | uint32 | 2000 | 屏障超时 |

`append_param` / `append_done` 两块写在共享配置模板里即可，二进制按本实例 `role` 取用（reader 用 `append_param`、裁判用 `append_done`、writer 只读 `append_param.suffix_size` 填通知），hybrid 同质下全员共用一份模板无需拆分。

### 5.2 配置校验规则（启动时报错）

| # | 规则 |
| --- | --- |
| 1 | `notify_pipeline` 含 `append` 时，`connect_options.enable_local_cache` 必须为 `false`（接口硬约束） |
| 2 | 仅 pipeline 模式支持 append 接力流（`mode == "pipeline"`，非 cache） |
| 3 | `notify_pipeline` 含 `append` 时，序列中不得包含 `setStringView`/`createBuffer`/`setBuffer`/`mCreate`/`mSet`（Append 与 Set 建 key 语义互斥） |
| 4 | `batch_keys_count == 1`（接力流按单 key 轮转） |
| 5 | `append_done.fanout ≥ 2` 且 ≤ participants（运行期以 set-notify 携带值复核） |
| 6 | `append_param.initial_capacity_bytes ≤ max_total_size_bytes`（后者非零时） |
| 7 | `role=hybrid` 的实例必须配置 `append_done` 块（hybrid 人人可能当裁判；仅作用于该角色） |
| 8 | `append_param.suffix_size ≥ 9`（8 字节戳 + 至少 1 字节 pattern；实际建议 ≥ 4KB，采样校验才有意义）；`suffix_size` 缺省时 S 回退到 `data_sizes`（writer 每轮随机取一个元素），故每个元素都须 ≥ 9 且非零 |
| 9 | `mget_size_distribution` 与 append 接力流互斥（单 key 接力，无批量 mGet 空间） |
| 10 | `role` 合法值为 `writer`/`reader`/`hybrid` |
| 11 | hybrid 部署一致性：`nodes` 出现任一 `hybrid` 而本地 role 非 hybrid、或本地 `role=hybrid` 而 `nodes` 有非空且非 `hybrid` 的 role → 拒绝；**例外**：全 writer 同质 + `append_done` 块 = 隐式提升（§2.1，加载时整体 normalize 为 hybrid，提升后规则 12–14 照常套用）；全 writer 无 `append_done` = 纯 append 压测，豁免 reader 名额校验 |
| 12 | hybrid 必须 `notify_pipeline` 含 `append`（同质模式的意义就是接力流） |
| 13 | hybrid 节点数 ≥ 4（1 写 + ≥2 读 + 1 裁判） |
| 14 | hybrid `notify_count ≤ 节点数 − 2`（给裁判留 1 位、排除 writer 自己）；`append_done.fanout`（设了的话）≤ 节点数 − 1（reader 池 = 全部其他实例） |

### 5.3 手写配置示例（最小 4 实例：全 hybrid，1 写 2 读 1 轮转裁判）

4 个实例同机、端口 9000–9003；`notify_count=2`、`fanout=2`（严格屏障）。hybrid 同质模式**只有一份配置**：4 个实例共用同一 `nodes` 数组（全员 `role=hybrid`），仅 `instance_id` / `listen_port` 不同。示例已入库：`config/append-hybrid.json`。

**hybrid 单份配置（`config/append-hybrid.json`，`instance_id`/`listen_port` 按实例替换为 0–3 / 9000–9003）：**

```json
{
  "mode": "pipeline",
  "coordinator_address": "127.0.0.1:31511",
  "cluster_name": "",
  "instance_id": 0,
  "listen_port": 9000,
  "role": "hybrid",
  "pipeline": ["setStringView"],
  "notify_pipeline": ["getBuffer", "append"],
  "target_qps": 100,
  "num_threads": 4,
  "num_total_threads": 16,
  "data_sizes": ["1MB"],
  "nodes": [
    { "host": "127.0.0.1", "port": 9000, "instance_id": 0, "role": "hybrid" },
    { "host": "127.0.0.1", "port": 9001, "instance_id": 1, "role": "hybrid" },
    { "host": "127.0.0.1", "port": 9002, "instance_id": 2, "role": "hybrid" },
    { "host": "127.0.0.1", "port": 9003, "instance_id": 3, "role": "hybrid" }
  ],
  "connect_options": {
    "connect_timeout_ms": 1000,
    "request_timeout_ms": 20,
    "enable_local_cache": false,
    "data_placement_policy": "PREFERRED_SAME_NODE",
    "fast_transport_mem_size": "512MB"
  },
  "set_param": { "ttl_second": 0 },
  "append_param": { "suffix_size": "64KB" },
  "append_done": { "fanout": 2, "timeout_ms": 2000 },
  "notify_count": 2,
  "metrics_interval_ms": 3000
}
```

运行方式与现有 pipeline 一致（4 个实例同份配置、只改 `instance_id`/`listen_port`）：

```bash
cd output/
for i in 0 1 2 3; do
  LD_LIBRARY_PATH=./lib:$LD_LIBRARY_PATH ./kvtest config/append-hybrid-${i}.json &
done
```

### 5.4 用 deploy_client.py gen-config 生成（推荐，多实例部署）

`gen-config` 生成 `deploy.json`（节点清单 + 每节点角色/管线覆盖）+ `config.json`（共享模板，部署时由 `generate_config` 按节点注入 `instance_id`/`nodes`/`peers`/role 覆盖）。append 接力相关参数：

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `--append-suffix-size` | 空（= `data_sizes[0]`） | `append_param.suffix_size`（S） |
| `--append-fanout F` | 空（严格屏障：全部被通知 reader 成功才读） | `append_done.fanout` |
| `--append-timeout-ms T` | 2000 | `append_done.timeout_ms` |
| `--append-initial-capacity-bytes` | 0 | 透传 `AppendParam.initialCapacityBytes` |
| `--append-max-total-size-bytes` | 0 | 透传 `AppendParam.maxTotalSizeBytes` |

**11 实例 hybrid 同质模式（唯一模式，人人三职，9 读 1 裁判 + 写者本人，fanout=5）生成命令：**

```bash
python3 deploy_client.py gen-config \
  -m pipeline \
  --nodes "10.0.0.1:9000,10.0.0.2:9000,10.0.0.3:9000,10.0.0.4:9000,10.0.0.5:9000,10.0.0.6:9000,10.0.0.7:9000,10.0.0.8:9000,10.0.0.9:9000,10.0.0.10:9000,10.0.0.11:9000" \
  --notify-count 9 \
  --pipeline setStringView \
  --notify-pipeline getBuffer,append \
  --data-sizes 1MB \
  --target-qps 100 \
  --append-suffix-size 64KB \
  --append-fanout 5 \
  --append-timeout-ms 3000 \
  -o config/append-hybrid
```

hybrid 限制：不写 `--writer-count`（全员即 writer）；`--notify-count` ≤ 节点数−2（给裁判留位）；节点数 ≥ 4。生成的 `deploy.json` 每条 node 都是 `"role": "hybrid"` + `"pipeline": ["setStringView"]`（全员可写），`config.json` 模板 `role` 为 `hybrid`、`append_done` 必定生成（规则 7）。

**static 拆分 + append 选项 → 提升为同质 hybrid**：显式 `--writer-count`（部分 writer + 部分 reader）搭配任一 `--append-*` 选项或 `--role-mode hybrid` 时，gen-config 直接归一化为全 hybrid（每实例 writer + reader + 轮转裁判，全员携带 writer pipeline），`--writer-count` 被忽略并提示 note。混合布局若不提升会静默退化为无屏障纯 append 形态（reader 照常 get+append，回音无目标、无裁判、无聚合读），该退化只保留给「无 `append_done`/无屏障参数」的用法。二进制侧对称：手写 mixed 配置（writer/reader 混合 + `append_done` 块）在加载时同样整体提升 hybrid。

**`--role-mode` 已弃用（下版本删除）**：接力模式不再需要手动指定——只要 `--notify-pipeline` 含 `append`（或使用任一 `--append-*` 选项），部署即整体提升为同质 hybrid；显式传该参数仅打印弃用提示，行为本版本保持不变。

**生成的 `config/append-hybrid/deploy.json`（节选，共 11 条 node）：**

```json
{
  "remote_work_dir": "/home/user/kvclient_test",
  "transport": "ssh",
  "enable_procmon": false,
  "nodes": [
    {
      "host": "10.0.0.1", "port": 9000, "instance_id": 0,
      "role": "hybrid",
      "pipeline": ["setStringView"],
      "notify_pipeline": ["getBuffer", "append"]
    },
    {
      "host": "10.0.0.2", "port": 9000, "instance_id": 1,
      "role": "hybrid",
      "pipeline": ["setStringView"],
      "notify_pipeline": ["getBuffer", "append"]
    },
    "… instance_id 2–10 同上，role=hybrid …"
  ]
}
```

**生成的 `config/append-hybrid/config.json`（共享模板）：**

```json
{
  "mode": "pipeline",
  "cluster_name": "",
  "num_threads": 4,
  "num_total_threads": 16,
  "listen_port": 9000,
  "role": "hybrid",
  "pipeline": ["setStringView"],
  "notify_pipeline": ["getBuffer", "append"],
  "notify_count": 9,
  "target_qps": 100,
  "data_sizes": ["1MB"],
  "coordinator_address": "127.0.0.1:31511",
  "connect_options": {
    "connect_timeout_ms": 1000,
    "request_timeout_ms": 20,
    "enable_local_cache": false,
    "data_placement_policy": "PREFERRED_SAME_NODE",
    "fast_transport_mem_size": "512MB"
  },
  "set_param": { "ttl_second": 0 },
  "append_param": { "suffix_size": "64KB" },
  "append_done": { "fanout": 5, "timeout_ms": 3000 }
}
```

模板中的 `role`/`pipeline` 等字段是缺省值，部署时被 deploy.json 各 node 的同名字段覆盖；`append_param`/`append_done` 不分节点，由各实例按自身 role 取用（§5.1）。

### 5.5 部署与停止

与现有流程完全一致：

```bash
python3 deploy_client.py deploy config/append-hybrid/deploy.json config/append-hybrid/config.json
python3 deploy_client.py stop    config/append-hybrid/deploy.json
python3 deploy_client.py collect config/append-hybrid/deploy.json -o results/
```

### 5.6 兼容性保证（不影响以前的用法）

| 变更点 | 未启用（不配置）时 |
| --- | --- |
| `role: "hybrid"` | 不写即旧 writer/reader 部署，无接力流、无裁判指派 |
| `aggregator_instance_id` 字段 | 仅 hybrid writer 指派到裁判时才序列化；旧对端网络上不存在该字段 |
| `notify_pipeline` 的 `append` op | 不写即走旧 getBuffer 等序列，op 名单不变 |
| `append_param` / `append_done` 块 | 缺省 → 不启用接力流，writer 通知不带任何新字段 |
| `NotifyReq` 新字段 / `append_done` action | proto3 optional + JSON 空值，旧对端无感知；无 append op 时网络上不存在新消息 |
| gen-config 新参数 | 全部缺省（`--append-suffix-size`、`--append-fanout` 等）→ 生成的两份文件与旧版一致 |
| 二进制行为 | 所有新路径都以「新配置存在」为前置条件，旧配置走原代码路径 |

---

## 6. 指标与观测

| 类别 | 指标 | 说明 |
| --- | --- | --- |
| op 级 | `append` | qps / latency / 错误码分布（`K_OUT_OF_RANGE`、`K_INVALID` 等） |
| op 级 | `getAppendValue` | qps / latency / 结果分布（`OK` / `K_NOT_FOUND`）/ 校验失败类型（SIZE / CONTENT） |
| 屏障级 | `fanout_triggered` / `fail_triggered` / `timeout_triggered` | 收齐 / 不可达 / 超时三类触发次数；timeout 占比高 = 成败回音丢失 |
| 屏障级 | 失败回音计数 | reader 侧 get/append 失败率的直接观测 |
| 屏障级 | 超时时 success 直方 | 0 / 1..fanout−1 桶，区分「全没到」与「部分到」 |
| 屏障级 | 段数 n 直方 | `size / S`，对照 [success, participants] 区间看丢段情况 |
| 通知级 | 现有 notify drop 计数 | set-notify 丢失会导致该轮无聚合读（见 §8），从这里排查 |
| 通知级 | `cooling_peers`（指标行内联） | 当前冷却窗口内的 peer 数；非 0 = append 流正绕开死/抖动 peer 采样，participants 相应减少 |

每轮节奏核对：1 个 `setStringView` ↔ N 个 `getBuffer` ↔ N 个 `append` ↔ 1 个 `getAppendValue`，比例失衡即回音/通知有丢失；控制面消息量固定 **2N+1 条/轮**（1 个 set-notify 发 N+1 个目标 + N 条回音）。调参：`target_qps` 提轮频、`append_done.timeout_ms` 提容错、`fanout` 调收齐门槛。

---

## 7. 实现改动清单

| 文件 | 改动 |
| --- | --- |
| `pipeline.h` / `pipeline.cpp` | `kOpAppend` / `kOpGetAppendValue` 注册；`PipelineContext` 增加 `appendParam` / `appendKey` |
| `notify_dispatcher.h` / `notify_dispatcher.cpp` | action 路由（set-notify / append_done 成败回音）；回音定向发送（增配 PeerControlClient，目标 = 裁判实例）；裁判屏障状态机（独立 200ms 截止扫描线程） |
| `kv_worker.cpp` | `NotifyPeers` 目标集合 = N reader + 1 轮转裁判 |
| `config.h` / `config.cpp` | `append_param` / `append_done` 解析与 §5.2 校验；`role=hybrid`；op 合法名单 |
| `main.cpp` | hybrid 装配（KVWorker + NotifyDispatcher + 裁判屏障） |
| `kvtest_control.proto` / `peer_client.h` / `http_server.cpp` | `NotifyReq` 增 4 字段（`append_key`/`suffix_size`/`participants`/`ok`）与新 action 取值 `append_done` |
| `data_pattern.h` | suffix 生成（`GeneratePatternData` + 前 8B 戳覆写，复用 `GenerateVersionedData` 手法）；分段校验（复用 `VerifyBuffer`，`versionPrefixBytes=8`） |
| `deploy_client.py` | gen-config 新参数（§5.4） |
| `docs/` + `config/` | 本文档 + §5.3 示例配置入库 |

### 7.1 hybrid 同质模式增量

| 层 | 内容 |
| --- | --- |
| 协议层 | `NotifyReq.aggregator_instance_id`（field 10，optional uint32）；`NotifyFields.aggregatorId`；httplib JSON 与 brpc 双向序列化（>0 才写） |
| 配置层 | `role=hybrid` 合法化；§5.2 规则 10–14；reader 池口径（hybrid = 全部其他实例）；规则 7 扩展到 hybrid |
| 路由与指派 | `KVWorker::NotifyPeers` 洗牌剩余池选轮转裁判（`FindInstanceId` 查 nodes）；`NotifyDispatcher` 按通知逐条判定裁判身份；`SendAppendEcho` 带 `targetId` 定向回音；`readerIds_` hybrid 全集；`main.cpp` hybrid 装配 KVWorker |
| 启动就绪门 | `KVWorker::WaitForPeersReady`（`Start()` 开头，仅 `appendFlowEnabled`）：notify 池并行 ping 全部通知目标（peers 去重），2s 一轮、120s 截止；超时 WARN 列出不可达地址后照常开压。`DispatchNotify` 拦截 `ping`（空 keys，旧版 peer 也安全）；brpc 端 ping 强制探测绕过冷却，成功即清冷却并预热通道（§8） |
| 运行时故障自愈 | `PeerControlClient::CoolingPeers()`（冷却窗口内 peer 快照）；`NotifyPeers` 选 reader/裁判时跳过冷却中的 peer，participants = 实际选出的健康 reader 数（见 §8「运行中 peer 故障」）；`main.cpp` 指标行与启动说明加 `cooling_peers`；peer 持续失败每 10 次补一条周期 WARN（原首败后完全静默） |
| 工具与文档 | `deploy_client.py` hybrid 生成（§5.4）+ 全 writer 隐式提升镜像（append_done 生成/校验/note 提示）；`test_config.cpp` hybrid 校验用例 11 个（含隐式提升/纯压测/提升后校验仍生效）；本文档 §2.1/§3.1/§5.2/§5.4/§5.6/§7.1/§8 |

---

## 8. 边界与已知限制

| 场景 | 行为 |
| --- | --- |
| 回音先于 set-notify 到达（乱序） | 丢弃回音，该轮退化为超时读；正确性不受影响（上界校验用 `participants × S`） |
| set-notify 丢失 | 该轮无 pending 条目，全部回音被丢弃、无聚合读；从 notify drop 计数排查 |
| 部分 reader get/append 失败 | 失败回音使 fanout 不可达 → 立即读一次收场；失败回音也丢失才落到超时兜底；`K_NOT_FOUND` 即全失败 |
| keyB 的 TTL | 由首个 append 成功的 reader 创建时绑定；`is_update_ttl` 决定后续是否刷新 |
| 校验区间 | 段数下界取「触发时刻 success」：每个**成功**回音都代表一次已发布 append，故段数不会小于已收成功回音数；上界 `participants` 容纳回音丢失 / 失败回音误报（客户端报错但服务端已落数据）的情况 |
| keyB 唯一性 | 每轮随 keyA 派生（`_apd` 后缀或显式值），天然不跨轮、不与 Set key 空间冲突 |
| reader `instance_id=0` | 段头戳用「是否已设置」标志区分（`appendInstanceIdSet`），不再用 `!= 0` 当哨兵；`instance_id=0` 也能正确自证身份 |
| `suffix_size` 缺省且 `data_sizes` 任一值 < 9 | 启动校验拒绝：S 回退到 writer 每轮随机选取的 `data_sizes` 元素，任一 < 9 都可能让 `ReadVersion` 返回 0、逐段身份校验必失败 |
| 回音重复 / 重放 | 失败计数饱和到 `participants`，避免 `participants − failed` 无符号下溢使不可达判定失效 |
| hybrid 无裁判可指派 | 剩余池无可解析到 `nodes` 的实例（手写 peers 未列入 nodes）→ 不写 `aggregator_instance_id` 字段发出，reader 回音无目标丢弃（记日志），该轮无屏障读；gen-config 生成的部署不会触发 |
| `aggregator_instance_id` 的 presence 语义 | instance_id 0 是合法裁判指派（gen-config 从 0 编号）；字段「是否出现」用 proto optional / JSON 键存在判定，值不兼做哨兵。hybrid 部署中 id=0 的实例照常轮转当裁判 |
| hybrid 回音寻址失败 | 裁判 id 不在 `nodes` 表 → 回音丢弃 + WARN 日志；裁判侧条目靠 `timeout_ms` 兜底收场 |
| hybrid 收到不带 relay 字段的普通通知 | 裁判身份按 `aggregator_instance_id` 判定，与消息内容无关；未指名本机的通知一律走 reader 路径 |
| 全 writer 同质 + `append_done`（隐式 hybrid） | 加载时提升为 hybrid（含全部 nodes），提升后 hybrid 全套校验照跑（节点 ≥ 4 等）；日志带 promoted 提示，显式 `role=hybrid` 免提升 |
| 全 writer 同质 + append、无 `append_done` | 纯 append 压测：无屏障、无聚合读、回音丢弃（无裁判目标）；豁免 reader 名额校验 |
| 启动错峰 / peers 未就绪 | append 流（hybrid）开压前跑就绪门：并发 ping 全部通知目标（peers 去重），全通或 120s 截止才开压；超时 WARN 列出不可达地址后照常开压——fan-out 照旧被冷却丢弃、屏障 `timeout_ms` 兜底，但「谁没通」从静默退化变成启动日志里的一行。ping 绕过 peer 冷却，成功即清冷却并预热通道；旧版 peer 收到 ping 走空 keys 早退，无副作用。无 `append_done` 的部署不跑门，行为不变 |
| 运行中 peer 故障（进程退出/不可达） | 首次通知失败进入冷却（2s 起退避至 60s）；此后选 reader/裁判跳过冷却窗口内的 peer，participants = 实际选出的健康 reader 数 → 死 pod 不再占用回音名额，健康 reader 间恢复「收齐即读」（fanout_triggered 回升）。冷却**到期**的 peer 仍可选，发给它的通知即恢复探测，成功后自动回池（`Notify to ... recovered`）。冷却内的普通通知仍在发送端丢弃（`peer_cooldown_skipped` 累计），指标行 `cooling_peers` 直接显示冷却数，持续失败每 10 次补一条周期 WARN。候选全冷却 → 该轮退化为普通 set（不写 relay 字段，无屏障）。死 pod 场景的残余代价：每轮回音按健康数收齐，聚合读段数 < fanout 配置属预期 |
| pod 重建且 IP 变化 | peers 列表是启动快照：发往旧 IP 的探测永远失败（该 peer 无法自愈），新 IP 的 pod 无人知晓、收不到任何通知 → 只能重刷 deploy json 重启测试。冷却选人只能止损（不再浪费 reader 名额），不能复活重建的 pod |
| `write_mode` 默认改 `NONE_L2_CACHE_EVICT` | 与 writer 侧 Set 路径对齐（那些路径硬编码 EVICT）。注意（PR #2757 起）EVICT 下 append 对象**并非「随时可淘汰」**：空闲时（`CanEvict()==true`）走常规 end-life 淘汰 → 聚合读可能 `K_NOT_FOUND`、段数偏低，属该模式**预期行为**，勿误判为回音丢失；use 中或 expiring 时（`CanEvict()==false`）受保护——淘汰选择阶段 defer 并记 `K_NOT_READY`、执行阶段返回 `K_TRY_AGAIN`（`"Append is in use or expiring"`），不会被逐出；append 对象不 spill（不写穿 L2 / 磁盘）。需要不可淘汰的旧行为，显式配 `append_param.write_mode: NONE_L2_CACHE`（对新建 key 生效，枚举仅此两值） |
