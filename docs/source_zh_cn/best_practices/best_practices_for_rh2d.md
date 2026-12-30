# RH2D最佳实践

远端主机到设备数据传输（Remote Host to Device，RH2D）是一种基于昇腾（Ascend）NPU（Neural Processing Unit）的，支持从远端节点主机侧共享内存到设备侧 HBM 内存的跨节点数据传输机制。通过 NPU 驱动及 CANN 工具包的支持，RH2D 提供了一个高效的数据传输通道，支持异构计算单元间的高效协同，支持大规模的并行计算、AI 训练等高性能计算任务。

`HeteroClient` 的 `ROCE` 模式下，`MSetD2H` 写入本机绑定 Worker、`MGetH2D` 读取该 Worker 的驻留数据时，均优先使用已建立的共享内存通道和本地设备拷贝（普通页使用 Direct，HugeTLB 默认使用 Huge FFTS）。其他 Worker 或没有可用共享内存通道时走 HiXL WRITE/READ。混合批内本地拷贝与远端传输可并发，每个写组在拷贝成功后才发布。读写接口及其异步版本均支持 `PREFERRED_META_OWNER` 按 key 分散请求；默认放置策略不变。

## 链路选择与约束

| 项目 | HiXL ROCE 直传 | HiXL HCCS 模式 |
| --- | --- | --- |
| 适用环境 | 配置并打通 RoCE 网络的 Ascend 节点 | HIXL 可用且 HCCS 或 RoCE 可达的 Atlas A2/A3 环境 |
| Worker 传输类型 | `--ascend_transfer_type ROCE`，默认值 | `--ascend_transfer_type HccsFabricMem` 或 `HccsBufferPool` |
| Client 传输类型 | 从绑定 Worker 获取，使用 NPU 时启用 | 从绑定 Worker 获取传输类型和对应的 HIXL 参数 |
| Worker Host内存 | 注册到 NPU，需要锁页 | BufferPool 不注册业务 Host 内存；FabricMem 预分配 Host arena，默认共享注册，也可只向分配设备的 engine 注册 |
| 传输后端及依赖 | HiXL 插件及可达的 RoCE 网络，无中继池 | HiXL 插件及 HCCS/RoCE 运行环境 |

使用时需满足以下约束：

三种 HiXL 模式的设备读写和显存预注册仅支持默认租户（空租户 ID）。SDK 和 Worker 在设备操作入口拒绝具名租户；普通共享内存分配不检查 HiXL 模式。FabricMem 的专用 backing 由 Worker 在启动时分给默认租户。

ROCE Worker 启动时查询默认租户 arena 的地址和长度，一次注册到配置的所有 engine，停服时释放。客户端必须预注册远端读目的和写源显存。每个 key 保存连续业务字节，元数据另存原始 blob 长度。按 `[3,5]` 写入后，`GetMetaInfo` 返回 `[3,5]`，仍可按 `[4,4]` 读回。SDK 和可能命中的 Worker 需配套升级并使用一致模式；停流后切到新设备对象命名空间或从业务源重建，不直接复用旧版 ROCE 对象。回滚同样先停流、排空 DMA，再成组回退软件及数据集。

上线前须确认目标卡、驱动和 HiXL 版本支持将普通 `memfd` 映射注册为 `MEM_HOST`，并运行 `HixlRh2dSmokeTest.DISABLED_RoceWriteReadSharedMemfd`。例如 [CANN 9.1 的 RegisterMem 说明](https://www.hiascend.com/doc_center/source/en/CANNCommunityEdition/910/commlib/hixlug/llmcrv2_42_27.html) 对列出的 A2/A3 产品要求 `aclrtMallocHost`；不能仅凭版本号或一次注册成功就认定该组合支持直传。对于未确认支持的组合，不启用此模式。发生 DMA 超时后还须验证客户端 engine 关闭能停止设备访问，再允许复用 HBM。

1. 两端的传输类型区分大小写，必须匹配。只有 `HccsBufferPool` 读取池规格。`HCCL_INTRA_ROCE_ENABLE` 只影响 HIXL 自身的网络协议。
2. 在 Worker 上设置类型。SDK 注册时获取配置，可在绑定 NPU 前初始化，首次设备操作才使用设备 ID。所需设备或依赖不可用时返回错误，不自动改用其他传输后端。
3. Client 进程仅使用一个 NPU device id。Worker 可配置多个 device id，每个 device 初始化一个 HIXL engine。
4. HCCS 场景要求构建产物包含 HIXL 支持，且使用的 `cann_hixl` 需支持 `comm_resource_config.listen_port`。构建时未发现 HIXL 头文件、`libcann_hixl.so` 或 `libmetadef.so`，将无法使用 `HCCS` 链路。
5. 三种 Ascend 模式的同步和异步设备写均按配置的 `data_placement_policy` 分流。默认策略写绑定 Worker；选择 `PREFERRED_META_OWNER` 可让数据与元数据优先同址，使后续读取少一次 Worker 间回源。Client 的 HIXL 本端 IP 默认取绑定 Worker 的 IP；绑定本机 Worker、读取异机副本时无需另配。若 Client **直接绑定异机 Worker**，请在创建 Client 前设置 `DS_HIXL_D2RH_LOCAL_IP` 为 Worker 可达的 **Client 本机 IPv4 地址**。此变量不决定对象放在哪个 Worker；跨机通信不能使用回环或通配地址。
6. `HccsBufferPool`：在 Worker 上设置 `--ascend_hccs_buffer_pool`（如 `4:8`），Client 自动获取。只有 Client 与本机绑定 Worker 已建立共享内存通道时，两者之间的 H2D/D2H 才走本地拷贝（昇腾普通页使用 Direct，HugeTLB 默认使用 Huge FFTS），无需预注册。未建立通道时，即使同机也走 HiXL；走 HiXL 的写源和读目的显存均需预注册。
7. `HccsFabricMem`：Worker 自动关闭传统共享内存路径。原始 `shared_memory_size_mb` 必须是设备数 × `1024` MiB 的正整数倍。两卡时可配 `2048` 或 `4096`，不可配 `3072`。默认每块 arena 只注册到分配它的 engine，也可配置为注册到所有 engine。需要含 ADXL 分配、释放接口和 `libllm_datadist.so` 的配套构建；Client 无需预注册显存。
8. 需要 HIXL 搬运的对象（FabricMem 全部对象、BufferPool 不走共享内存的对象）按目标 **engine endpoint** 合批，各调用一次 `TransferSync`。一次读可同时包含同机与跨机数据。`DS_HIXL_TRANSFER_THREAD_NUM` 控制 HIXL 并发线程数（默认 16，范围 1–64）。写入确认后才发布；设备完成状态不确定时停止请求、保留内存并重启 SDK，不能直接重写。
9. 两种 HIXL 模式都要求 Worker 配置非空、无重复的 NPU 设备列表。设备或插件不可用时 Worker 不会报告就绪。
10. 两种 HCCS 模式与 ROCE 相同：`GetMetaInfo` 返回每个 key 的原始写入段长，`MGetH2D` 按本次提供的目标长度切分连续数据，总字节数必须匹配。
11. HCCS 的同步 `MGetH2D` 和异步 `AsyncMGetH2D` 都使用客户端初始化时的 `data_placement_policy`。选择 `PREFERRED_META_OWNER` 时，SDK 按 key 的元数据归属分组，并发向各组 Worker 发 Get；选择 `PREFERRED_SAME_NODE`（默认）或 `REQUIRED_SAME_NODE` 时，整批发给绑定 Worker。例如 SDK 绑定 A、所有 key 归 B 且数据在 B 时，前者只请求 B，后者只请求 A，由 A 向 B 回源。两种方式均保留输入顺序，并向持有内存的 Worker 归还引用。此选择与 `enable_local_cache` 无关。请配套升级 SDK 和 Worker；ACL 运行时需能查询 SDK 的物理设备 ID，供 Worker 选取 engine。

## Client 无本地 Worker 的 Pipeline H2D

Client-direct Pipeline H2D 允许 Client 所在节点不部署本地 Worker。Client 复用普通 Get 的元数据查询和
副本选择流程，直接连接对象所在 Worker；Client 侧使用 fast transport 内存池作为接收内存，并在初始化时
一次性完成 Host 内存注册，避免在每次 `MGetH2D` 中重复注册。

C++ 配置示例：

```cpp
ConnectOptions options;
options.host = "192.168.1.10";
options.port = 18481;
options.deviceId = "0";
options.fastTransportMemSize = 1024ULL * 1024 * 1024;
options.enableClientDirectPipelineH2D = true;
options.clientDirectPipelineH2DThreadNum = 64;

KVClient client(options);
RETURN_IF_NOT_OK(client.Init());
```

配置与运行规则：

1. `enableClientDirectPipelineH2D` 默认值为 `false`；仅在显式开启时初始化 Client-direct Pipeline H2D 资源。
2. `clientDirectPipelineH2DThreadNum` 默认值为 `64`，仅在上述开关开启时生效；有效范围为 `[8, 128]`，
   配置超出该范围时使用默认值 `64`。
3. 如果 Client 可连接本地 Worker，即使开启 Client-direct 能力，也优先使用原有本地 Worker RH2D 路径。
4. 对象大小小于等于默认分片长度 2 MiB 时，不启动 MLCacheDirect，直接通过一次 URMA write 写入 Client
   接收内存并执行 H2D；大于 2 MiB 时使用 MLCacheDirect 分片传输。
5. 大对象的 MLCacheDirect receiver 启动失败时，自动回退到一次 URMA write 后执行 H2D。
6. 请求超时、失败 key 和副本重试语义与普通 Get 保持一致。

## 源码编译安装

源码编译安装前请确保编译环境中在正常编译依赖的基础上具备如下软件依赖：

|软件名称|版本|作用|
|-|-|-|
|Ascend-hdk-npu-driver|25.5.0+|Ascend驱动依赖|
|Ascend-cann-toolkit|HiXL 8.5.2+；直传 CS RoCE 需 HiXL 9.1.0+|Ascend工具包依赖|

Atlas A2/A3 的 [HiXL Initialize（表 1，OPTION_LOCAL_COMM_RES）](https://www.hiascend.com/doc_center/source/en/CANNCommunityEdition/910/commlib/hixlug/llmcrv2_42_25.html) 指出：使用 `version="1.3"` 通过 HixlCS 建链需要 HDK ≥ 25.5.0、Toolkit ≥ 9.1.0。构建版本门槛不是对每个运行库、拓扑或 `protocol_desc` 取值的能力证明。

### 下载源码

```bash
git clone https://gitcode.com/openeuler/yuanrong-datasystem.git
```

### 编译

RH2D 需要显式编译 NPU 能力，编译环境中需要具备 CANN 和 HIXL 依赖。

```bash
bash build.sh -X npu
```

构建 HiXL 设备传输时，CANN 安装目录中必须包含 `include/hixl/hixl.h`、`include/hixl/hixl_types.h`、`lib64/libcann_hixl.so` 和 `lib64/libmetadef.so`。缺少插件时，配置了 ROCE 设备的 Worker 启动失败，不会降级；未启用设备的普通 Worker 不受影响。

> 注意：RH2D over HIXL HCCS 的 Worker 侧会通过 HIXL `OPTION_GLOBAL_RESOURCE_CONFIG` 设置 `comm_resource_config.listen_port`，因此仅满足 CANN toolkit 版本要求并不代表在复杂场景可用。已知 CANN 9.0.0 自带的 `cann_hixl` 仍不支持该配置项，使用 HCCS 链路前需手动编译并安装支持该配置项的新版本 HIXL，并确保编译期和运行期加载的都是升级后的 `libcann_hixl.so`。以 aarch64 run 包为例：
>
> ```bash
> bash cann-hixl-9.1.0_linux-aarch64.run --upgrade --quiet --pylocal
> ```
>
> 安装后重新执行 `bash build.sh -X npu`，让构建过程重新探测新版本 HIXL。若在容器中运行，也需要挂载升级后的 CANN/HIXL 安装目录，避免运行期仍加载旧版本 `libcann_hixl.so`。

编译成功后，会在output目录下产生如下编译产物：

```text
output/
├── openyuanrong_datasystem-x.x.x-cp311-cp311-manylinux_2_34_x86_64.whl
└── yr-datasystem-vx.x.x.tar.gz
```

### 安装

```bash
pip install output/openyuanrong_datasystem-*.whl --force-reinstall
```

## 部署指南

部署前，请确保满足以下必要条件：
1. 节点准备：须至少在 2 个 已配备 NPU 硬件并安装相应驱动、固件和工具包的节点上部署服务端组件。
2. 在 Coordinator 节点启动服务，Worker 使用同一地址加入集群。

```bash
export coordinator_address="<Coordinator节点IPv4>:31511"
dscli start -c --coordinator_address "$coordinator_address"
```

::::{tab-set}

:::{tab-item}  进程部署

openYuanrong datasystem 进程部署主要通过 dscli 工具，在使用前请确保在两个节点中已安装 openYuanrong datasystem wheel 包。

> **容器内进程部署注意事项**
>
> 🔔 **重要提示**：在拉起容器时，请挂载如下宿主机目录，确保容器内可以使用驱动依赖及NPU相关二进制：
> | 宿主机路径 | 容器挂载路径 |
> |--|--|
> | /usr/local/Ascend/driver | /usr/local/Ascend/driver |
> | /usr/local/bin/npu-smi | /usr/local/bin/npu-smi |
> | /usr/local/Ascend/driver/tools/hccn_tool | /usr/local/bin/hccn_tool |
> | /etc/hccn.conf | /etc/hccn.conf |
> | /etc/ascend_install.info | /etc/ascend_install.info |
>
>  并配置设备（需要根据实际情况配置，例如如果设备上没有NPU 7，那么/dev/davinci7不存在），确保容器内可以使用NPU设备：
> | 设备样例 |
> |--|
> | /dev/davinci0 |
> | /dev/davinci1 |
> | /dev/davinci2 |
> | /dev/davinci3 |
> | /dev/davinci4 |
> | /dev/davinci5 |
> | /dev/davinci6 |
> | /dev/davinci7 |
> | /dev/davinci_manager |
> | /dev/devmm_svm |
> | /dev/hisi_hdc |
>
> 以及注意针对大页配置和锁定内存需要**特权容器**配置。
>
> **容器启动样例命令如下**：
>
> ```bash
> docker run -itd -u root --ipc host --net host --privileged=true \
>   --device=/dev/davinci0 --device=/dev/davinci1 --device=/dev/davinci2 \
>   --device=/dev/davinci3 --device=/dev/davinci4 --device=/dev/davinci5 \
>   --device=/dev/davinci6 --device=/dev/davinci7 --device=/dev/davinci_manager \
>   --device=/dev/devmm_svm --device=/dev/hisi_hdc \
>   -v /usr/local/Ascend/driver:/usr/local/Ascend/driver \
>   -v /usr/local/bin/npu-smi:/usr/local/bin/npu-smi \
>   -v /usr/local/Ascend/driver/tools/hccn_tool:/usr/local/bin/hccn_tool \
>   -v /etc/hccn.conf:/etc/hccn.conf \
>   -v /etc/ascend_install.info:/etc/ascend_install.info \
>   --name "<docker name>" <image_name> /bin/bash
> ```

分别在两个节点执行如下命令。非空的 `ascend_device_ids` 会启用 Worker 侧 RH2D。

HiXL ROCE 非 CS 链路使用以下命令（Client 进程也要设置同一环境变量）：

```bash
# 根据共享内存大小提升最大锁定内存大小
ulimit -l unlimited
export HCCL_INTRA_ROCE_ENABLE=1
# 启动datasystem worker
dscli start \
    -w \
    --worker_address "${node_address}" \
    --coordinator_address "${coordinator_address}" \
    --arena_per_tenant 1 \
    --shared_memory_size_mb 51200 \
    --ascend_device_ids "0" \
    --ascend_transfer_type ROCE
```

HIXL HCCS 链路使用以下命令：

```bash
dscli start \
    -w \
    --worker_address "${node_address}" \
    --coordinator_address "${coordinator_address}" \
    --arena_per_tenant 1 \
    --shared_memory_size_mb 51200 \
    --ascend_device_ids "0" \
    --ascend_transfer_type HccsBufferPool \
    --ascend_hccs_buffer_pool "4:8" \
    --hixl_cs_enable false
```

使用两卡 FabricMem 时，配置 Worker：

```bash
dscli start -w --worker_address "${node_address}" --coordinator_address "${coordinator_address}" \
    --ascend_device_ids "0,1" --ascend_transfer_type HccsFabricMem --shared_memory_size_mb 2048
```

默认按归属卡注册：一次批量读写可以使用同一 Worker 的两个 engine，每个对象走分配其内存的 engine。Client 无需配置注册策略。
升级时先暂停 HIXL 写入，配套升级 SDK 和 Worker 后再恢复。若要保留所有 engine 共享注册的行为，启动 Worker 时显式设置 `--ascend_fabric_mem_register_owner_only=false`。
FabricMem 的 AICPU unfold 默认启用。若要关闭，在 Worker 设置 `--hixl_fabric_mem_enable_aicpu_unfold=false`，Client 同步采用该值。

Worker 参数说明：

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `worker_address` | - | 当前节点通信地址，格式为 `IP:Port`，例如：`192.168.0.1:31501`。HCCS 场景中的 IP 还会作为 HIXL endpoint IP |
| `coordinator_address` | - | Coordinator 集群访问地址列表，多个 `IP:Port` 使用逗号分隔 |
| `arena_per_tenant` | - | 不应超过系统内存资源限制，避免初始化失败，初始建议值为 `1` |
| `shared_memory_size_mb` | `1024` | Worker 可用于缓存数据的共享内存上限，单位为 MB；RH2D 场景推荐值为 `51200`，普通场景可使用默认值 |
| `ascend_device_ids` | 空 | 多个逻辑设备 ID 使用逗号分隔，例如 `0,1,2,3,4,5,6,7`。空列表不启用 ROCE；两种 HCCS 模式均要求非空 |
| `ascend_transfer_type` | `ROCE` | 支持 `ROCE`、`HccsFabricMem`、`HccsBufferPool`，区分大小写 |
| `ascend_fabric_mem_register_owner_only` | `true` | 仅 `HccsFabricMem` 生效。`true` 只向每块 arena 的归属设备注册；`false` 注册到所有 engine |
| `hixl_fabric_mem_enable_aicpu_unfold` | `true` | 仅 `HccsFabricMem` 生效。设为 `false` 关闭 Worker 和 Client engine 的 AICPU unfold |
| `ascend_hccs_buffer_pool` | `0:0` | `0:0` 与空均表示未配置池。仅 `HccsBufferPool` 必填：两个正整数 `<count>:<size>`，例如 `4:8` |
| `hixl_cs_enable` | `False` | 通过 HiXL `LocalCommRes` version 1.3 启用 CS。ROCE 直传在 CS 下使用 `roce:device`；两端 CS 配置必须一致 |


:::

::::

### Client配置

Client 无需在 Python 或 C++ 构造函数中传启用参数。设备读写使用本次 `DeviceBlobList` 的 NPU ID，预注册使用当前绑定的 NPU。Worker 在注册响应中声明实际启用的类型；请配套升级 SDK 和 Worker。C++ 应用须使用新头文件重新编译；Python 的 `enable_local_cache` 和 `data_placement_policy` 按关键字传入。
升级前请停流并保存旧清单：移除 `enable_remote_h2d` / `enableRemoteH2D` 和 `DS_ENABLE_REMOTE_H2D`。Worker 将 `remote_h2d_device_ids`、`remote_h2d_link_type` 换成 `ascend_device_ids`、`ascend_transfer_type`。旧 HCCS 正数池改用 `HccsBufferPool` 和 Worker 的 `ascend_hccs_buffer_pool`。

先升级 Worker，再升级 SDK。旧 SDK 仍需原配置；新版 HeteroClient 不再读取 `DS_ASCEND_TRANSFER_TYPE`、`DS_ASCEND_HCCS_BUFFER_POOL`、`DS_HIXL_FABRIC_MEM_ENABLE_AICPU_UNFOLD`、`DS_HIXL_CS_ENABLE`。Worker 声明 HiXL 类型时必须下发 CS 开关，HCCS 模式还须下发对应参数，否则 HeteroClient 初始化失败。回滚时一并恢复旧应用、SDK、Worker 和清单后再放流。

Worker 未配置设备时不支持这两个设备读写接口。重连后若传输类型、HiXL CS 开关、池规格或 FabricMem 的 AICPU 设置与首次注册不一致，设备传输会报错。请恢复原配置，或停止传输并重建 Client。同进程共享 HiXL 引擎的 Client 必须采用一致的配置。

非 CS 的 ROCE 直传要求在两端进程启动前设置 `HCCL_INTRA_ROCE_ENABLE=1`。该变量不改变内存模式。

如果使用 CS RoCE 直传，请在 Worker 设置 `--hixl_cs_enable=true`，Client 自动采用该设置。两端通过 `roce:device` 指定物理链路，无需 HCCL 开关。

| 配置 | 默认值 | 说明 |
| --- | --- | --- |
| `HCCL_INTRA_ROCE_ENABLE` | 未设置 | 非 CS 的 ROCE 直传要求两端设置为 `1`。HCCS 模式仍由 HiXL 根据部署环境选择链路。 |

## 快速验证

通过跨节点拉取数据的样例可快速验证RH2D的能力。

在节点1执行以下Python脚本：

```python
import acl
from yr.datasystem import (HeteroClient, Blob, DeviceBlobList)

acl.init()
device_id = 0
acl.rt.set_device(device_id)
client = HeteroClient("192.168.0.1", 31501)
client.init()
expected_val = "value"
blob_size = len(expected_val)
dev_ptr, _ = acl.rt.malloc(blob_size, 0)
acl.rt.memcpy(dev_ptr, blob_size, acl.util.bytes_to_ptr(expected_val.encode()), blob_size, 1)
client.pre_register_device_memory([dev_ptr], [blob_size])
in_data_blob_list = [DeviceBlobList(device_id, [Blob(dev_ptr, blob_size)])]
client.mset_d2h(["key"], in_data_blob_list)
print("[OK] Set value")
```


在节点2执行以下Python脚本：

```python
import acl
from yr.datasystem import (HeteroClient, Blob, DeviceBlobList)

acl.init()
device_id = 2
acl.rt.set_device(device_id)
client = HeteroClient("192.168.0.2", 31501)
client.init()
key = "key"
expected_val = "value"
blob_size = len(expected_val)
dev_ptr, _ = acl.rt.malloc(blob_size, 0)
client.pre_register_device_memory([dev_ptr], [blob_size])
out_data_blob_list = [DeviceBlobList(device_id, [Blob(dev_ptr, blob_size)])]
client.mget_h2d([key], out_data_blob_list, 60000)
output_byte = bytes("0", "utf-8").zfill(blob_size)
output_ptr = acl.util.bytes_to_ptr(output_byte)
acl.rt.memcpy(output_ptr, blob_size, dev_ptr, blob_size, 2)
assert output_byte == expected_val.encode()
print("[OK] Get value")
```

> 注意：
> 
> 脚本中初始化HeteroClient的入参需要替换为节点1/节点2服务端组件的IP和端口号。

当脚本执行完均打印OK时说明验证成功。

## 推荐配置

为确保RH2D组件在生产环境中达到最佳性能与稳定性，请参考以下配置建议。


### 开启共享内存大页内存

开启大页内存可有效提升内存的分配与拷贝性能。在910B机器的RH2D场景，驱动版本25.5.0+支持将大于21G的共享内存注册到NPU，在此时需要启用大页内存。开启大页内存可参考附录文档：[大页内存配置指南](../appendix/hugepage_guide.md)。

运行环境开启大页内存之后，启动数据系统服务端组件时需要启用大页内存配置项：

::::{tab-set}

:::{tab-item}  进程部署

```bash
dscli start -w \
    --worker_address "${node_address}" \
    --coordinator_address "${coordinator_address}" \
    --arena_per_tenant 1 \
    --ascend_device_ids "0" \
    --enable_huge_tlb true
```

:::

::::

### Worker启用多个NPU

在多client进程场景建议worker配置使用多个NPU，轮询使用这些NPU建立传输连接，这可以有效提高总传输带宽。

部署时启用多个NPU的样例命令如下：

::::{tab-set}

:::{tab-item}  进程部署

```bash
dscli start -w \
    --worker_address "${node_address}" \
    --coordinator_address "${coordinator_address}" \
    --arena_per_tenant 1 \
    --ascend_device_ids "0,1,2,3,4,5,6,7" \
    --enable_huge_tlb true
```

表示worker在部署时使用0-7的全部NPU。

:::

::::


### 绑定NUMA节点

绑定NUMA节点可减少远程内存访问，提升缓存访问性能。并且在RH2D场景，NUMA和NPU的亲和性也会提高传输性能，作为参考在910B设备上经测试单client进程场景会有约2GB/s的差异。

> **注意**：当启用共享内存大页时，即使设置了 cpunodebind 参数，内存分配仍将根据大页分配到 NUMA 节点。

部署时绑定NUMA节点的样例命令如下：

::::{tab-set}

:::{tab-item}  进程部署

```bash
dscli start \
    --cpunodebind 0 \
    --localalloc \
    -w \
    --worker_address "${node_address}" \
    --coordinator_address "${coordinator_address}" \
    --arena_per_tenant 1 \
    --ascend_device_ids "0"
```


表示绑定到 NUMA 节点 0 的 CPU，并在节点 NUMA 0 分配内存。
更多 dscli 绑定 NUMA 节点部署详细信息请参考：[dscli命令参数说明](../deployment/dscli.md#命令行参数说明)。

查看NPU和NUMA亲和性并通过CPU核心作对应的命令如下：
```bash
# 显示NPU和CPU核心的亲和性对应情况
npu-smi info -t topo
# 显示每个NUMA节点的CPU核心分配情况
lscpu | grep -i numa
```

:::

::::

### worker到worker的对象数据批量获取

在RH2D场景支持批量化获取，在这个基础上通过启用worker到worker的对象数据批量获取可以进一步减少请求耗时。

worker 到 worker 的对象数据批量获取已默认启用，部署命令如下：

::::{tab-set}

:::{tab-item}  进程部署

```bash
dscli start -w \
    --worker_address "${node_address}" \
    --coordinator_address "${coordinator_address}" \
    --arena_per_tenant 1 \
    --ascend_device_ids "0"
```

:::

::::

### HiXL 设备内存预注册

远端 ROCE/BufferPool 读写前请一次注册整块显存，后续批次复用其子区间。Python 使用 `HeteroClient.pre_register_device_memory(dev_ptrs, sizes)`，C++ 使用 `HeteroClient::PreRegisterDeviceMemory(devPtrs, sizes)`。

使用该接口时需满足以下约束：

1. `ROCE` 和 `HccsBufferPool` 的 HiXL READ/WRITE 均要求本端显存已注册，`HccsFabricMem` 无需预注册。此接口不适用于 GPU。
2. 调用前需完成 ACL 初始化、设置当前 device，并完成 `HeteroClient.init()`；当前 device 应与后续 MGetH2D 的 `DeviceBlobList` 中的 device id 一致。
3. 预注册句柄由 Client 管理，并在 `HeteroClient` shutdown 或析构时释放；用户无需在每次 MGetH2D 后手动释放。
4. 推荐预注册一块或少量大连续 HBM 目标池，再把后续 MGetH2D 的目标 Blob 切分到这些范围内。避免把大量离散小块逐个预注册，以免占满 HIXL MEM_DEVICE 注册预算。
5. SDK 不逐段查注册表。应用负责正确预注册；HiXL 对传输请求的错误会返回给调用方，不保证未注册时的具体厂商错误码。

示例：

```python
import acl
from yr.datasystem import HeteroClient, Blob, DeviceBlobList

acl.init()
device_id = 0
acl.rt.set_device(device_id)

client = HeteroClient("192.168.0.2", 31501)
client.init()

pool_size = 1024 * 1024 * 1024
pool_ptr, _ = acl.rt.malloc(pool_size, 0)
client.pre_register_device_memory([pool_ptr], [pool_size])

# 后续 MGetH2D 的 Blob 目标地址应落在 [pool_ptr, pool_ptr + pool_size) 范围内。
out_data_blob_list = [DeviceBlobList(device_id, [Blob(pool_ptr, 1024 * 1024)])]
client.mget_h2d(["key"], out_data_blob_list, 60000)
```

## 性能测试

要单独比较元数据请求时延，可在编译系统测试后运行：

```bash
./build/tests/st/ds_device_llt --gtest_also_run_disabled_tests \
  --gtest_filter=BoundShmCopyTest.DISABLED_CompareHixlGetMetadataIngress
```

用例启动两个 Worker，将相同的 32 个 key 放在 B，交替测量经绑定 Worker A 回源和直接向 B 发 Get 的时延。
每种路径预热 8 次，采样 100 次，输出 P50/P95。计时截止到收到数据范围，不包括归还引用或拷贝到设备；测试结果不是端到端带宽。

在启动 Coordinator 并根据需求（共享内存大小，NPU IDs，NUMA亲和，共享内存大页，worker到worker对象数据批量获取，等）部署完worker之后，通过tests/benchmark/hetero_h2d_d2h_benchmark.py的性能测试脚本可以进行基础的性能验证。运行可以选择单client进程或多client进程场景，以及各种数据大小规格。

在节点1执行以下命令：

```bash
python hetero_h2d_d2h_benchmark.py -i 192.168.0.1 -p 31501 --set-only --pre-register-device-memory --no-warmup -n 1process_1thread_32key_1024KB
```

将生成的keys.json通过scp拷贝到节点2的benchmark路径，并在节点2执行以下命令：

```bash
python hetero_h2d_d2h_benchmark.py -i 192.168.0.2 -p 31501 --get-only --pre-register-device-memory --no-warmup -n 1process_1thread_32key_1024KB
```

> 注意事项：
> 
> 1. 参数包括
>
> | 参数名称 | 描述 | 默认值 |
> |--|--|--|
> | --set-only | 仅运行MSetD2H操作 | False |
> | --get-only | 仅运行MGetH2D操作 | False |
> | -i, --ip | Worker组件的IP地址 | 127.0.0.1 |
> | -p, --port | Worker组件的端口号 | 31699|
> | -k, --keys | 保存对象key的路径。set-only场景生成对象key，再由get-only场景读取生成的对象key | ./keys.json |
> | --key-seed | 确定性生成 key 的种子。跨节点 set/get 使用相同 seed 时，可以不通过 `keys.json` 传递 key | "" |
> | --no-warmup | 跳过预热。在RH2D场景预热是无效的 | False|
> | -n, --name | 测试名称。如果未设置则运行所有测试，而这在仅运行set或get的场景里是无法跑通的 | None |
> | -d, --device-ids | 使用的 NPU device id 列表，多个 id 以逗号分隔。多进程场景按列表轮询分配 | 0,1,2,3,4,5,6,7 |
> | --get-multiplier | 倍数重复相同的 get 请求。多 client 进程测试 MGetH2D 时建议设置该参数，增加每个进程的 get 请求数量，减少进程启动和同步开销对带宽结果的影响 | 1 |
> | --show-all-request-times | 展示每个请求的时延信息 | False |
> | --perf-path | datasystem perf 日志记录输出路径 | `datasystem_perf_<timestamp>.csv` |
> | --pre-register-device-memory | ROCE 和 HccsBufferPool 跨节点传输时开启。按实际读写方向预注册写源和读目标显存，计时期间复用；开启预热时两个方向都注册。 | False |
>
> 入参IP和端口号需要替换为节点1/节点2 Worker组件的IP和端口号。
>
> 多进程 MGetH2D 性能测试时，建议结合 `--get-multiplier` 增大 get 请求量，例如 `--get-multiplier 50` 或更高，避免每个进程请求过少导致总带宽被初始化和连接等开销稀释。
>
> 2. 根据需求设置-n参数，来选择测试场景
>
> | 测试名称 | 描述 |
> |--|--|
> | 1process_1thread_1key_72KB         | 1 client 进程 1 key * 61 blobs * 72KB                          |
> | 1process_1thread_1key_144KB        | 1 client 进程 1 key * 61 blobs * 144KB                         |
> | 1process_1thread_1key_1024KB       | 1 client 进程 1 key * 28 blobs * 1024KB                        |
> | 1process_1thread_32key_72KB        | 1 client 进程 32 keys * 61 blobs * 72KB                        |
> | 1process_1thread_32key_144KB       | 1 client 进程 32 keys * 61 blobs * 144KB                       |
> | 1process_1thread_32key_1024KB      | 1 client 进程 32 keys * 28 blobs * 1024KB                      |
> | 1process_8thread_32key_72KB        | 1 client 进程 32 keys * 61 blobs * 72KB (8 threads)            |
> | 1process_8thread_32key_144KB       | 1 client 进程 32 keys * 61 blobs * 144KB (8 threads)           |
> | 1process_8thread_32key_1024KB      | 1 client 进程 32 keys * 28 blobs * 1024KB (8 threads)          |
> | 8process_1thread_1key_72KB         | 8 client 进程 1 key * 61 blobs * 72KB                          |
> | 8process_1thread_1key_144KB        | 8 client 进程 1 key * 61 blobs * 144KB                         |
> | 8process_1thread_1key_1024KB       | 8 client 进程 1 key * 28 blobs * 1024KB                        |
> | 8process_1thread_32key_72KB        | 8 client 进程 32 keys * 61 blobs * 72KB                        |
> | 8process_1thread_32key_144KB       | 8 client 进程 32 keys * 61 blobs * 144KB                       |
> | 8process_1thread_32key_1024KB      | 8 client 进程 32 keys * 28 blobs * 1024KB                      |
> | 1process_1key_16blob_8MB           | 1 client 进程 1 key * 16 blobs * 8MB                           |
> | 1process_1key_32blob_4MB           | 1 client 进程 1 key * 32 blobs * 4MB                           |
> | 1process_1key_64blob_2MB           | 1 client 进程 1 key * 64 blobs * 2MB                           |
> | 1process_1key_128blob_1MB          | 1 client 进程 1 key * 128 blobs * 1MB                          |
> | 1process_1key_256blob_512KB        | 1 client 进程 1 key * 256 blobs * 512KB                        |
> | 1process_1key_512blob_256KB        | 1 client 进程 1 key * 512 blobs * 256KB                        |
>
> 3. 运行完成get的部分之后，数据会被清除，再运行需要重新完成set操作
> 4. 针对较大blob num * blob size的场景，可能会需要配置DS_DEVICE_ACL_SIZE环境变量，其默认值为100MB。样例命令如下：
> ```bash
> export DS_DEVICE_ACL_SIZE=419430400
> ```

## vLLM Ascend 端到端运行

本示例依赖 vLLM Ascend `v0.30.0rc2`。请按机型选择镜像。

| 机型 | Docker 镜像 |
| --- | --- |
| A2 | `quay.io/ascend/vllm-ascend:v0.30.0rc2` |
| A3 | `quay.io/ascend/vllm-ascend:v0.30.0rc2-a3` |

请按[容器补丁说明](best_practices_for_kvcache.md#容器补丁)在每个容器内应用 `001-yuanrong-backend.patch`，并按本文的[部署指南](#部署指南)启动 Worker。

在容器内创建 `/workspace/yuanrong.json`，将 `worker_addr` 设为 Worker 的 `--worker_address`。

```json
{
    "worker_addr": "<Worker IP>:31501",
    "data_placement_policy": "PREFERRED_META_OWNER"
}
```

启动 vLLM 服务。

```bash
export PYTHONHASHSEED=0
export YR_CONFIG_PATH=/workspace/yuanrong.json

python3 -m vllm.entrypoints.openai.api_server \
    --model /xxxxx/Qwen2.5-7B-Instruct \
    --port 8100 \
    --trust-remote-code \
    --enforce-eager \
    --no-enable-prefix-caching \
    --tensor-parallel-size 1 \
    --data-parallel-size 1 \
    --max-model-len 10000 \
    --block-size 128 \
    --max-num-batched-tokens 4096 \
    --kv-transfer-config \
    '{
    "kv_connector": "AscendStoreConnector",
    "kv_role": "kv_both",
    "kv_connector_extra_config": {
        "lookup_rpc_port": "1",
        "backend": "yuanrong"
    }
}'
```

## 常见问题FAQ

排查 HiXL 初始化或首次读写建链失败时，先在客户端与 Worker 日志中查 `HIXL session init`（本机 IP、设备列表和 CS 开关），再查 `HIXL engine init`（实际引擎端点和传给插件的选项）。客户端对每次实际建链记录 `HIXL connect begin` 和 `HIXL connect end`；按 `local`、`remote` 对照读写方向、超时预算与实际耗时。失败的 `end` 为 ERROR，`result` 是插件返回码，`vendor` 是底层返回码。已有连接被复用时不会再次输出这对日志。

::::{tab-set}

:::{tab-item}  错误码500000

acl错误码500000对应未知内部错误，但在容器场景有可能是驱动未在容器中挂载所致，请参考部署指南中的容器内进程部署注意事项。

:::

:::{tab-item}  错误码328004

libRA错误码328004对应网口down，在机器上确定有NPU设备时有可能是光模块故障或链路不通等环境问题，所以RH2D over RoCE无法启用。

确认本机RoCE端口是否正常工作，以及RoCE网络是否互通的命令如下：

```bash
# 查看NPU拓扑结构，正常表现为NPU对之间显示为HCCS或HCCS_SW，无NA、SYS、PHB等降级连接
npu-smi info -t topo
# 检查NPU的RoCE光模块状态，present: present代表光模块已成功检测到，反之则未被检测到
hccn_tool -i <本地NPU卡号> -optical -g
# 检查NPU的RoCE链路全局状态，link status: UP代表NPU的RoCE物理链路已正常启用且连接有效
for i in {0..7}; do hccn_tool -i $i -link -g; done
# 获取IP地址和子网掩码
hccn_tool -i <本地NPU卡号> -ip -g
# 获取指定设备到目的地的地址的ping结果
hccn_tool -i <本地NPU卡号> -ping -g address <目标NPU的IP>
```

:::

:::{tab-item}  错误码107001

acl错误码107001对应无效的Device ID，请检查Device ID是否合法。可能的情况是提供的NPU卡号超出可用设备范围，例如
1. 在只有0-7的8张卡可用的情况下配置使用了卡号=8超过了范围
2. 受到环境变量ASCEND_RT_VISIBLE_DEVICES的影响导致设备映射关系变化，在ASCEND_RT_VISIBLE_DEVICES = 4, 5, 6, 7的情况下4-7卡映射到了ID 0-3，这时使用了卡号=4就超过了范围

:::

:::{tab-item} RegisterHostMemory Failed

"RegisterHostMemory Failed"错误日志表示将共享内存注册到NPU的操作失败了，可能的情况是
1. 910B环境25.5.0以下驱动版本不支持设备侧2M大页映射的功能，所以有21G共享内存的限制
2. 910B环境25.5.0及以上的驱动版本需要开启大页支持大于21G的共享内存

:::

::::

其他acl错误码可以参考[aclError定义](https://www.hiascend.com/document/detail/zh/CANNCommunityEdition/850/API/appdevgapi/aclcppdevg_03_1345.html)
