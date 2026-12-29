# ROCE 下 MSetD2H / MGetH2D 的 HiXL 直传设计

范围是 Ascend 上的 `HeteroClient` 及其同步、异步和语言绑定入口。配置仍写 `ROCE`。**写按 key 选目标 Worker，分组并发写；读按 key 选元数据归属 Worker，分组并发查，再从实际持有数据的 Worker 并发读。**

写入本机绑定 Worker 或读取其驻留数据时，SDK 通过已注册的共享内存通道映射对象，按本地 D2H/H2D 策略拷贝（默认 FFTS）；其他 Worker 或没有可用共享内存通道时使用 HiXL。同一批内两条路径可并发。SDK 与 Worker 配套升级；普通 KV、设备间通信及其他 Ascend 模式不变。

## 1. 哪些代码复用，哪些规则要改

| 位置（当前源码） | 当前行为 | 调整 |
|---|---|---|
| [`ResolveDeviceTransfer`、`ReadClientAscendConfig`](src/datasystem/common/transfer/hixl/hixl_runtime.cpp)；[`PrepareDeviceTransfer`](src/datasystem/client/object_cache/object_client_impl.cpp) | 未指定 SDK 环境变量时，NPU 客户端可以协商出 ROCE，但没有构造 HiXL options。现有 HiXL 读写还会拿 *requested* 类型与 Worker 比较。 | 将用户偏好和一次调用的**有效模式**分开。按有效模式构造 options，读、写、预注册及重连复核均使用同一协商结果，不以 `hixlOptions_.has_value()` 推断对象布局。 |
| [`WorkerOCServer::InitRpcAndMemoryRuntime`](src/datasystem/worker/worker_oc_server.cpp)；[`WorkerAscendType`](src/datasystem/common/flags/common_flag_define.cpp) | 配置字符串默认是 ROCE，设备列表默认空；“配置默认值”不等于“启用设备”。 | ROCE 只在配置了有效 `ascend_device_ids` 时启动 HiXL。保持其他模式的配置校验。无设备的普通 Worker 不加载插件。 |
| [`MSetD2HImpl`、`MGetH2DImpl`](src/datasystem/client/object_cache/object_client_impl.cpp) | ROCE 写用 `DeviceDataCreate`、本地拷贝、`MultiPublish`；读用普通 `Get` 取 Buffer 再拷贝。 | 两个入口按有效模式进入设备批处理。读响应区分本地 SHM 对象和 HiXL 端点；写不创建 SDK 侧中转 Buffer。 |
| [`PrepareWrite`、`WriteHccsGroup`、`HixlReadBatch`](src/datasystem/client/object_cache/hixl_device_client.cpp) | 已有目标分配、保护、按 endpoint 批处理、发布、引用归还，以及按归属 Worker 分组的读。 | 抽出与 HCCS 无关的部分；复用 RPC 和结果归并，仅把内存布局和本地拷贝资格作为显式模式规则。 |
| [`HixlTransferExecutor`](src/datasystem/common/transfer/hixl/hixl_transfer_executor.cpp)、[`HixlTransport`](src/datasystem/common/transfer/hixl/hixl_transport.cpp) | 已有同步 READ/WRITE、连接代次、限流、截止时间、端点完成状态和隔离。当前非 FabricMem 模式按 BufferPool 处理。 | 增加内部 `RoceDirect` 模式：两端注册内存，无中继池。复用执行器和线程池，不复制一份传输栈。 |

### 按 key 分散的路由规则

对齐 `HccsBufferPool` 的 **`PREFERRED_META_OWNER` 分散路径**。该策略在现有 API 中称为 `data_placement_policy`；`ROCE` 选择传输引擎，两者不是同一个配置。本设计用 `PREFERRED_META_OWNER` 验收分散读写，不修改 [`ConnectOptions`](include/datasystem/utils/connection.h) 的全局默认值，也不把 `REQUIRED_SAME_NODE` 解释成允许跨机。

例如 SDK 绑定 A，同一批 `[k1, k2, k3]` 中 `k1`、`k3` 的归属是 B，`k2` 的归属是 C。节点健康、数据未迁移时：

| 调用 | 发往 B 的子批 | 发往 C 的子批 | A 的角色 |
|---|---|---|---|
| Set | 为 `[k1,k3]` 预留、WRITE、发布 | 为 `[k2]` 预留、WRITE、发布 | 提供绑定会话；不代收整批对象 |
| Get | 查 `[k1,k3]`，从 B 的数据端点 READ，填回槽位 0、2 | 查 `[k2]`，从 C 的数据端点 READ，填回槽位 1 | 不代查整批 key，也不转发 payload |

三种 HiXL 模式仅服务默认租户。设备读写复用 [`WorkerRouter::SelectWorkers` 和 `GroupReadsByOwner`](src/datasystem/client/object_cache/routing/worker_router.cpp) 对默认租户的 key 路由。同一 key 的所有 blob 作为一个对象路由；多个 key 命中同一 Worker 时合并为一个子批。每次调用取自己的路由快照。

## 2. 启动、协商与内存归属

```mermaid
flowchart TD
    A["Worker 配置 ROCE"] --> B{"ascend_device_ids 非空？"}
    B -->|否| C["普通 Worker：不启动 HiXL，也不宣告直传"]
    B -->|是| D["校验可见设备，在各自 ACL 设备上下文初始化 HiXL engine"]
    D --> E["对象 arena 交给传输层注册，注册成功才能导出地址"]
    E --> F["Worker 就绪，注册响应沿用 ROCE"]
    F --> G["SDK 结合注册响应、用户选择和实际设备解析有效模式"]
    G --> H{"本次 NPU 调用协商为 RoceDirect？"}
    H -->|是| I["按需创建 SDK HiXL session，读写共用"]
    H -->|不匹配| J["在发起对象操作前报错"]
```

- **配置与能力。** HeteroClient 从绑定 Worker 的注册响应获取模式、CS 开关以及该模式的参数；ROCE 使用 `RoceDirect`。设备、插件或对端不支持时返回 `K_NOT_SUPPORTED`；设备号、配置格式非法时返回 `K_INVALID`。初始化失败不发布半就绪 session。绑定 Worker 重注册后复核配置，不跨 Worker 重启沿用 DMA 地址。
- **物理链路。** 本设计使用设备侧 RoCE、无中继池；不读取 HCCS 池规格。两端按实际 CANN/HiXL 版本使用一致的协议选择方式：支持 CS 协议过滤时指定 `roce:device`；依赖 HCCL 开关的部署按要求在启动前设置 `HCCL_INTRA_ROCE_ENABLE=1`。SDK 不修改进程级环境。同机同卡跨进程按支持此拓扑的 CS 配置验证；直接绑定异机时用 `DS_HIXL_D2RH_LOCAL_IP` 选择本机可达地址。
- **Worker 启动注册。** RoCE Worker 在服务启动前创建默认租户的单个 `memfd` arena，通过 `Allocator::GetArenaInfo` 查询 `(base, length)`，调用一次 `RegisterMemory`。同一区间在每个可服务的 engine 上注册；任一失败则不启动服务。
- **映射生命周期。** Worker 在默认租户持有一笔小额分配，防止空闲回收已注册的 arena。关闭监听和入站链路、释放注册后再归还分配。租户限制由 SDK 和 Worker 的设备操作入口执行。部署前须在目标环境验证 `memfd` 实际注册及双向传输。
- **SDK 注册业务 HBM。** 应用在读写前通过 `PreRegisterDeviceMemory` 注册远端 READ 的目标和 WRITE 的源显存；SDK 将传输描述符提交给 HiXL，返回传输结果。绑定共享内存的本地拷贝无需设备注册。
- **连接顺序。** 先完成本地必要注册，再连接或复用可见这些注册的通道。Worker 重启或监听实例更换时，SDK 刷新连接；不能从 `epoch != 0` 推断内存模式。

### Mooncake 对照：绑定设备、注册内存、分配内存是三件事

以下对照固定在 Mooncake `888fc1d0` 的 Ascend Direct 源码，关注无中继的 RoCE，而非从其他传输模式推断。本仓不依赖 Mooncake。

| 问题 | Mooncake 实际流程 | 对本设计的含义 |
|---|---|---|
| 两端要绑设备吗？ | Classic 非 agent 从当前 ACL 上下文取逻辑卡号；agent 按设备上下文创建端点。[示例](https://github.com/kvcache-ai/Mooncake/blob/888fc1d09ac67f9aaa2d6690c3654a19b1dfd7df/mooncake-transfer-engine/example/transfer_engine_ascend_direct_perf.cpp#L346-L367) 在区分 initiator/target **之前**就 `aclrtSetDevice`。[TENT 的 `initEngines`](https://github.com/kvcache-ai/Mooncake/blob/888fc1d09ac67f9aaa2d6690c3654a19b1dfd7df/mooncake-transfer-engine/tent/src/transport/ascend/ascend_direct_transport.cpp#L295-L362) 同样为 engine 取得设备上下文。 | 要有可用的 NPU 上下文，即使数据端暴露的是主机内存。并非每次 Set/Get 都要求业务线程重新选卡，也不要求两端卡号相同。`ascend_device_ids` 是 DS 选择服务设备的配置，不是 Mooncake 的必填项。 |
| 要改 mmap 吗？ | Mooncake 把分配和注册分开：[Store 分配器](https://github.com/kvcache-ai/Mooncake/blob/888fc1d09ac67f9aaa2d6690c3654a19b1dfd7df/mooncake-transfer-engine/allocator/ascend_allocator/ascend_allocator.cpp#L557-L596) 的普通设备 RoCE 路径默认用 `aclrtMallocHost`，显式共享内存用 memfd；A5 Host RoCE 有独立的私有映射条件。[传输注册](https://github.com/kvcache-ai/Mooncake/blob/888fc1d09ac67f9aaa2d6690c3654a19b1dfd7df/mooncake-transfer-engine/src/transport/ascend_transport/ascend_direct_transport/transfer_executor_base.cpp#L757-L848) 接受已有地址、长度和类型，切到 engine 上下文后注册。 | 必需的是让 **DMA 使用的页始终被注册且有效**，不是换一种 mmap。Mooncake 的不同分配路径不能证明任意 DS 映射在目标卡和驱动上都可用；以第 8 节真机用例为准。 |
| HBM 要预注册吗？ | [示例](https://github.com/kvcache-ai/Mooncake/blob/888fc1d09ac67f9aaa2d6690c3654a19b1dfd7df/mooncake-transfer-engine/example/transfer_engine_ascend_direct_perf.cpp#L146-L176) 先 `registerLocalMemory(addr,len,"npu:…")` 注册整块，再打开对端 segment、提交读写。[传输层](https://github.com/kvcache-ai/Mooncake/blob/888fc1d09ac67f9aaa2d6690c3654a19b1dfd7df/mooncake-transfer-engine/src/transport/ascend_transport/ascend_direct_transport/ascend_direct_transport.cpp#L575-L585) 注册成功后发布本地范围；[HiXL 调用](https://github.com/kvcache-ai/Mooncake/blob/888fc1d09ac67f9aaa2d6690c3654a19b1dfd7df/mooncake-transfer-engine/tent/src/transport/ascend/hixl_engine.cpp#L72-L86) 区分 `MEM_DEVICE` 和 `MEM_HOST`。 | Mooncake 有**先注册、后传输**的流程，但调用的是通用内存注册 API。DS 应用通过 `PreRegisterDeviceMemory` 在提交远端设备读写前完成注册。 |

## 3. 对象布局：与 HccsBufferPool 共用连续 payload

每个 key 的对象数据就是按写入顺序拼接的业务字节。设 payload 起点为 `B`，`P = sum(blob.size)`。Worker 分配和发布的 `data_size`、读写描述符的 `region.size` 以及 Worker 间转发的对象大小均为 `P`。Worker 自用的对象元数据不计入该区间。

| 阶段 | 谁处理分段 |
|---|---|
| Create / WRITE | 新对象预留 `P` 字节。SDK 将各段按序拷入绑定 Worker 的共享内存 `[B,B+P)`；其他目标按 [`AppendHixlObject`](src/datasystem/client/object_cache/hixl_device_batch.h) 构造同一布局的 HiXL 批量写。 |
| Publish | 本地 SHM 和 HiXL 写入均发布 key、分配 ID、总长 `P` 和有序的写入段长。[Worker](src/datasystem/worker/object_cache/service/worker_oc_service_multi_publish_impl.cpp) 将段长写入对象元数据，供 `GetMetaInfo` 查询。 |
| Get / READ | 数据 Worker 返回同一个业务区间；SDK 以**本次读调用**提供的各目的长度切分。提交前验证地址、范围加法及总长度等于 `P`。 |

例如 `[3,5]` 写入和 `[4,4]` 读回都是 8 字节：Create 预留 8，Publish 发布 8，READ 分别向两个目的地址写 4。若目的总长为 7，该对象不能提交 READ。

## 4. MSetD2H：按 key 分组，各目标独立预留、直写、发布

```mermaid
sequenceDiagram
    participant C as SDK
    participant B as 本机绑定 Worker B
    participant D as 目标 Worker C
    C->>C: SelectWorkers 按 key 分为两组
    par k1 与 k3
        C->>B: MultiCreate k1、k3
        B-->>C: 存在性及新对象的 SHM 描述符
        C->>C: 映射目标并用 FFTS 执行 D2H
        C->>B: D2H 成功后 MultiPublish
        B-->>C: 本组发布结果
    and k2
        C->>D: MultiCreate k2
        D-->>C: 存在性及已保护的写描述符
        C->>D: HiXL WRITE 本组新对象
        C->>D: WRITE 确认成功后 MultiPublish
        D-->>C: 本组发布结果
    end
    C->>C: 汇总各组结果，只向实际分配者归还引用
```

1. 同步及异步 ROCE 写共用 `RouteSetWithHixlTransport` 的分组入口。`SelectWorkers` 一次产出 `Worker → keys`，只有一个目标时直接执行；有多个目标时复用 `DispatchD2HWrites` 并发执行。每组的 MultiCreate 和 MultiPublish 发给同一个目标。若有绑定 SHM 通道，本地组通过该会话分配、映射新对象，跳过已存在的 key，D2H 成功后普通发布并释放分配引用，不设置 `hixl_write_complete`。分配前复核绑定地址、SHM 能力及协商模式。
2. HiXL 写组为每个请求位置生成 allocation UUID。Worker 验证本端 HiXL 已就绪、物理卡号、UUID 数量、超时和身份，再分配；`exists` 命中的位置不需要 region。仅在确认新写的位置访问源数据。SDK 校验保护确认、数组长度、`shm_id`、索引存在性、region 与 epoch，再提交 DMA。
3. 每个对象按 blob 前缀和构造 `(设备源地址, Worker payload 地址, 长度)`；按 endpoint 合批。复用 `Transfer(Write)`、已有并发上限和带截止时间的连接。**传输完成不等于发布成功**。同组任一 WRITE 未确认则该组不 Publish；不同组之间没有跨 Worker 事务。
4. `outLocalSetKeys` 只取**绑定 Worker** 的可信 `local_published_indexes`，映射回本次确实新发布的 key；不包含已存在、其他 Worker、结果未知的 key，保留已确认部分。Create 未发送可直接清除客户端占位；Create/Publish 已发送但响应丢失，用原 UUID 和已有引用协调回收，不重新分配后重放写入。沿用 `CompleteHixlWrites`、`release_hixl_write`、`delay_release`，不通过通用对象释放绕过写保护。

## 5. MGetH2D：按 key 分散查描述符，按数据端点分散 READ

```mermaid
sequenceDiagram
    participant C as SDK
    participant B as 本机绑定及归属 Worker B
    participant D as 归属 Worker C
    participant E as 数据 Worker D
    C->>C: GroupReadsByOwner 按 key 分组并保存输入槽位
    par k1 与 k3 归 B
        C->>B: Get k1、k3
        Note over B,E: 本例中 k3 的可读副本在 D
        B->>E: 查询 k3 的读描述符
        E-->>B: D 的来源信息和读引用
        B-->>C: k1 的 SHM 描述符和 k3 的远端 region
    and k2 归 C
        C->>D: Get k2
        D-->>C: k2 的实际来源和 region
    end
    C->>C: 校验并按响应中的 HiXL endpoint 再次合批
    par 从 B 读 k1
        C->>C: 映射 B 的共享内存并用 FFTS 拷入槽位 0
    and 从 C 读 k2
        C->>D: HiXL READ 到槽位 1
    and 从 D 读 k3
        C->>E: HiXL READ 到槽位 2
    end
    C->>C: 按输入顺序汇总，分别向各数据 Worker 归还引用
```

1. 同步及异步 ROCE 分散读共用 `RouteGetWithHixlTransport`：`GroupReadsByOwner` 产出 `元数据归属 Worker → 输入槽位`，`FetchReadGroups` 并发发起每组一个 Get。非绑定目标使用 `routed_hixl_read` 和请求鉴权；组目标恰为绑定 Worker 时只对该组使用会话鉴权。确定该组 RPC 未发送才可改其元数据入口，其他组不重发。`subTimeoutMs` 只约束等对象时间，排队、连接和 DMA 共享剩余 API 截止时间。
2. 本机绑定 Worker 仅在有 SHM 会话且持有完整对象时返回本地描述符；跨 Worker 转发只传 HiXL 来源和引用，不转发 FD 或 payload。如果元数据入口不在本机、实际来源却是已建立 SHM 通道的绑定 Worker，SDK 合并这些槽位，在绑定会话补查一次（不等待订阅）以取得可映射的描述符。补查按最新响应处理迁移或缺失，不重放其他 key，不增加 RPC 类型。
3. 来源表按 endpoint 去重时保留真实 `worker_address`；相同 endpoint 若所有者冲突则拒绝。只有同一 engine 实例的 epoch 才能取最大值。保留原始输入槽位，重复 key 可以写入不同目的 HBM；同一份读引用只归还一次。即使响应有坏索引，也要收集并归还其他可识别的引用。
4. 混合批先向 HiXL 线程池提交远端 READ，调用线程并行完成本地 H2D 拷贝，然后汇合。纯本机读不创建 HiXL 客户端引擎。按原始槽位归并结果；完成状态不确定的 DMA 错误不能被另一条路径的成功掩盖。同步返回和异步 future 就绪使用同一完成边界；底层 HBM 仍属于调用者。

## 6. Proto：现有字段足够，消息定义不变

| 阶段 | 复用的消息和字段 | 接收侧规则 |
|---|---|---|
| 注册 | [`RegisterClientRspPb.ascend_transfer_type`](src/datasystem/protos/share_memory.proto) | 有效配置仍返回 `ROCE`；没有配置设备仍为空。设备操作才检查 SDK 选择与 Worker 能力，不在公共注册入口拒绝普通客户端。 |
| 分组写 | [`MultiCreateReqPb` / `MultiCreateRspPb`](src/datasystem/protos/object_posix.proto) | 原样使用 `physical_device_id`、`allocation_ids`、`protect_hixl_write`。有新分配时必须有保护确认、有效 region、endpoint 索引与对应注册代次；全已存在时无需 DMA。 |
| 发布 / 归还 | `MultiPublishReqPb.object_info`、`hixl_write_complete`、`DecreaseReferenceRequest` | 三种模式均以 `data_size` 表示 payload 总长，`blob_sizes` 记录写入时各段长度。归还按身份、allocation ID 和 DMA 安全状态处理。 |
| 分组读 | `GetReqPb.physical_device_id`、`routed_hixl_read`；`GetRspPb.objects`、`hixl_sources` | 物理卡号 0 有效，按字段存在性识别设备请求。`object_index` 是子批内位置；region 给出 payload 地址与总长，SDK 映射回原始输入并生成目的段。缺失对象不导出描述符。 |
| 数据在其他 Worker | [`HixlReaderPb`、`HixlReadLocationPb`、`BatchGetObjectRemoteRspPb`](src/datasystem/protos/worker_object.proto) | 转发物理设备号及读者身份；保留 region、source、`shm_id` 和批内 source 索引。`worker_address` 是引用所有者。 |

**部署边界。** 两个设备接口启流前，SDK、路由可能命中的元数据 Worker 和数据 Worker 必须同步升级并配置一致。注册只描述绑定 Worker，不是远端逐节点的版本证明。`CheckHixlTarget` 按本地有效模式检查地址和注册要求：ROCE 与 FabricMem 都可有非零 epoch，BufferPool 维持原有规则。不能用 epoch 区分两个注册型后端；由部署保证服务组一致。格式错误、区间越界或冲突的描述符一律在 DMA 前拒绝。

普通 Get/Create 没有设备请求字段时，沿用原数据路径；不因 Worker 启用 ROCE 就要求所有客户端初始化 HiXL。已有字段编号、注册值、签名、鉴权及其他设备模式语义不变。普通客户端与新 Worker、普通新客户端与旧 Worker 均列入回归。

## 7. 失败、生命周期与恢复

| 事件 | 必须保持的结果 |
|---|---|
| 注册失败／端点不可达／排队超时且未提交 DMA | 不发布；归还本次取得的对象引用。只在确认未发送时执行未发送分支。不要把元数据请求失败和设备写已提交混为同一类重试。 |
| HiXL 返回 `NOT_CONNECTED` | 本次操作报错，不自动重放。只使这个端点的缓存连接失效，下次请求重连；其他端点继续使用。 |
| WRITE 已提交，完成未知 | 整组不 Publish。复用执行器的 `safeToRelease=false`、session 隔离和 Worker 写保护延迟释放。不可仅因客户端 RPC 超时便重用目标对象。 |
| READ 已提交，完成未知 | 隔离 session，保留源引用和可能被写入的目的 HBM。不得在普通读批析构路径提前归还。对外返回/future 就绪后业务可能立即释放 HBM，**仅保留 SDK 注册句柄并不能保护调用者的内存**。上线前必须取得并测试 vendor 对错误返回后 DMA 停止的保证，或在错误返回前完成可证明的通道停止；做不到则该运行时不开放直传。Worker 侧宽限期也必须覆盖已验证的最长残余 DMA 时间。 |
| Worker 重启、回载、扩容、对象迁移 | 地址和句柄均为本进程临时状态，不持久化。重建 engine 和 arena 注册后重新查询描述符；不可重试旧地址。恢复后的 payload 须完整且位于有效注册范围内；未确认迁移、未完整或待删除对象不导出。 |
| 关闭与并发 | SDK 停止接单、等待已提交任务、释放长期注册后关闭 session；Worker 先停止接受/导出描述符再排空与释放。不得持对象表写锁等待网络或设备 DMA；创建/发布之间由保护引用而不是长持对象锁跨 RPC 保活。 |

## 8. 实施顺序、验证与上线

| 顺序 / 负责人领域 | 交付和验证门槛 |
|---|---|
| 1 · Ascend / 内存分配器 | 先在真机验证 **普通 Worker `memfd` 映射**的 `MEM_HOST` 注册、多 engine 注册、HBM 预注册后的 Connect/复用，以及 READ **和** WRITE。仓内 [HiXL 冒烟用例](tests/ut/device/ascend/hixl_rh2d_smoke_test.cpp) 使用 `aclrtMallocHost` 且只验证 READ，不足以证明生产内存和 WRITE 可用。覆盖同机同卡、同机异卡、跨机；不支持的组合要明确拒绝。 |
| 2 · SDK / RPC / Worker | 接入模式选择、arena 注册与回滚；用 [fake plugin 和 endpoint 批处理测试](tests/ut/common/rdma/hixl_endpoint_batch_test.cpp) 验证默认无设备、隐式/显式 ROCE、注册代次更新、单/批转发和索引 0。CMake/Bazel 编译受影响的 SDK、Worker；验证普通新旧客户端互通及无 HiXL 构建的普通 Worker。 |
| 3 · 对象写 / 读 | 用 `[3,5]` 写入，校验发布总长 8、`GetMetaInfo` 返回 `[3,5]`。用 `[4,4]` 读回并校验数据，总长不符时拒绝。覆盖 NX 跳过、部分发布确认、重复读 key、缺失 key、重复/重叠注册以及异常回收；核对实际 DMA 字节。 |
| 4 · 集成与性能 | 扩展 [设备系统测试](tests/st/device/dev_object_hetero_rh2d_test.cpp)：绑定 A，选取已知分别归 B、C 的 key，交错输入。同步/异步均断言 B、C 各收到本组 Create/Publish 和 Get，A 不代办，核对两个远端的实际 WRITE/READ 字节与输出槽位。再让 B 管理的一个 key 从 D 供数，断言 SDK 从 D 读并向 D 归还引用。注入单组失败，验证其他组不重放。测冷启动与稳态、小对象批量及大对象、单/多 endpoint、预注册区域复用，对照端到端 P50/P99、吞吐、注册次数和固定内存量。 |

**可观测性。** 启动记录有效模式、设备数、插件可用性和初始化失败阶段；请求复用 `AccessTransportKind::HIXL` 及 `HIXL_D2RH_WRITE_*`、`HIXL_RH2D_READ_*`。区分协商失败、注册失败、传输失败、传输成功但发布失败。验收以两个方向的实际调用/成功字节为准，不靠访问日志标签推断；不记录 HBM/host 原始地址、令牌或 payload。

**灰度与回滚。** 在隔离服务组停收设备请求、排空读写后，配套切换 SDK、所有参与 Worker 和插件。用新的设备对象命名空间写入或从业务源重建，覆盖内存、溢写和持久层；同时升级进程并不会转换已保存的对象。回滚时停止新请求、排空 DMA 与保护引用，成组回退并切回与该版本匹配的设备数据集；普通 KV 数据不需重建。上线前同步更新 [设备传输配置](docs/source_zh_cn/best_practices/model_deployment/environment.md#设备传输配置)、构建提示和公开 API 的预注册说明。本稿不声称已取得硬件或性能验证结果。
