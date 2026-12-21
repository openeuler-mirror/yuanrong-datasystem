# 扩展 kvtest 验证分布式 Agent 文件系统

## 1. 测什么，在哪里跑

一次跨节点验证至少有三个参与者：控制机、节点 A 上的写者、节点 B 上的读者。控制机通过已有 kvtest inventory 选实例、发阶段指令、收结果。写者和读者在各自真实挂载点运行 POSIX 操作或 rg，文件内容经过被测文件系统。控制通道只传文件名、版本、摘要和结果。这样，SSH 往返和 Kubernetes API Server 的延迟不会混进每次 read、stat 或 grep 的计时。

第一版沿用 worker 内嵌 FUSE，同一组用例覆盖裸进程和 K8s。部署环境（SSH/kubectl）、服务布局（合并/分离）和产品接口（POSIX/API）分别记录。拆分部署后，只需更换 FUSE 挂载提供者和 worker endpoint；数据集、角色和答案清单继续共用。SDK 或托管服务的搜索结果另按接口契约比较。

## 2. 在 kvtest 哪里扩展

**复用。** deploy_client.py 的 Deployer 已有实例编号与 SSH、localhost、kubectl 执行通道；standalone_launcher.py 负责启动/停止记录的进程；collect 和 log_collect.py 能从目标收日志。现有 brpc 控制面只声明 Notify、Stats、Stop、Summary，Notify 的载荷是 KV keys。coordinator_test 是被测 DS 服务的验证程序，FS 测试的阶段协调由压测控制机负责。

**已落地。** deploy_client.py fs-check 分派到 fs_check.py，按实例选择角色、核对节点身份并收集 JSON。tools/fs_mount_probe.py 在目标进程所在的挂载命名空间执行检查；依赖 Python 3 和 Linux procfs。它复用 SSH/kubectl，无需在客户端安装 DS SDK。发布一轮只生成一个唯一文件，支持重复和并发运行。

**后续性能执行器。** 建议在 src/main.cpp 的 KVClient 初始化之前增加文件系统模式，在 src/benchmark/ 下实现挂载负载，共用限速、资源采样和日志设施。场景描述给出 case、角色、数据集摘要、并发、冷/热策略和验证规则；部署描述仅给出角色到实例、挂载或 API 端点的映射。常驻执行器一次接收整个阶段，按阶段返回直方图和正确性结果。扩展 brpc 时为运行编号、阶段、参与者和重试序号定义独立消息，并与启用的 HTTP fallback 对齐。Bazel 和 CMake 都注册同一执行器；既有 KV Set/Get 参数与结果格式继续独立演进。

## 3. 同一用例在裸进程和 K8s 怎么跑

**裸进程。** 两台 Linux 主机各提供同一集群的挂载。DS 合并部署可用 dscli up 加集群配置，或在每台主机用 dscli start 加 worker 配置。PR 中 worker 识别 enable_fuse 和 fuse_mount_point，前提是服务端编译启用了 FUSE。用 kvtest 的 SSH inventory 定位执行负载的主机；控制端需要 SSH 访问，两端执行用户需要挂载访问权限。以下为部署描述示例，地址由测试环境替换。

```json
{"transport":"ssh","ssh_user":"bench","nodes":[
  {"instance_id":0,"host":"fs-a","fs_mount":"/mnt/agent"},
  {"instance_id":1,"host":"fs-b","fs_mount":"/mnt/agent"}]}
```

**Kubernetes。** 用已有 worker Helm DaemonSet 或接入现有集群，选分属不同 Node 的两个 Pod。最短路径是在各自已经可见 FUSE 挂载的容器内执行。独立负载容器要另行提供挂载传播或 CSI 发布，并从该容器验挂载；共享空目录本身不能证明 FUSE 已传播。控制端使用当前 kubectl context，需要读取这两个 Pod 和 exec 到指定容器。第一版只接入已就绪挂载，独立 FUSE server 和 dscli 单独部署它的子命令属于后续设计。

```json
{"transport":"kubectl","nodes":[
  {"instance_id":0,"namespace":"ds","pod_name":"worker-a","fs_container":"worker","fs_mount":"/mnt/agent"},
  {"instance_id":1,"namespace":"ds","pod_name":"worker-b","fs_container":"worker","fs_mount":"/mnt/agent"}]}
```

**两种环境用相同命令。** 将对应 inventory 保存为 deploy.json，从 tests/kvtest 运行。指定新的结果文件。写者需要创建和删除测试文件，读者需要能读取该文件。Pod 名称、容器名称按实际部署填写。

```sh
python3 deploy_client.py fs-check deploy.json --writer 0 --reader 1 --timeout 10 --output visibility.json
```

## 4. 一个可执行的跨节点验收

预检在每端打开挂载根目录，用目录 fd 的 mount ID 核对 Linux mountinfo 的实际类型和挂载路径。节点 boot ID 要不同；K8s 还检查 Pod 的 Node 和 UID。每阶段复核挂载身份，任何一端落入普通本地目录时，在写之前退出。

A 以排他创建方式写入本轮随机的 4 KiB，执行 fsync 并关闭，然后回传 SHA-256。B 在自己的挂载上按文件名重新打开并校验；尚未出现的文件可以在观察窗口内重试，已读到错误字节直接失败。确认写入后，即使读者失败，也尝试由 A 核对摘要并删除本轮文件。写确认丢失时，结果记录唯一文件名供核查，不自动重放写入。

JSON 给出角色、挂载和节点身份、写读摘要、观察尝试次数、清理状态和最终 passed；失败返回非零。observer_seconds 起于 B 开始观察，控制机是在 A 确认后才下发观察，因此该值只用于诊断，不能还原从 fsync 返回到全局首次可见的时间。该用例验证新文件发布；已有文件覆盖后的缓存失效、断电持久性及恢复各有独立用例。

## 5. 如何扩成可排名的负载

**G1 代码搜索。** A 导入冻结的 Code/Tiny/Wide/Deep 语料，B 独立核对清单，在本地挂载执行固定版本与参数的 rg。按“仓库相对路径＋行号”核对完整答案，零命中也要通过；搜索词覆盖常见和稀有词。报告每棵树的完成时间、扫描字节、FUSE 请求数及后端 RPC。冷挂载、同词热读、多 Agent 并发分别归档。

**M1 元数据。** 在不同深度、宽度的代码树运行 stat/open/readdir，比较单客户端和跨节点 1/8/32 并发。节点内计时并保留直方图，区分页缓存/目录项命中、进入 daemon 的请求、后端实际发生的通信。Rust/C++ 对照在此套用同一 VFS、同一语料与同一部署形态。

**W2 跨节点更新。** B 先读旧版本并持续观测，A 收到就绪信号后覆盖、fsync；记录确认点、最后一次旧值和首次新值。分别校验 reopen 和持有旧 fd 的契约。跨主机单向差值只有在时钟偏差已测量且小于目标精度时才发布；否则用同一控制机时钟报告覆盖通信的上界，并列出轮询间隔。当前 fs-check 是这组用例的前置验收。

**L1 恢复。** 仅在框架拥有的测试实例对指定进程或 Pod 注入重启，组内记录已确认版本。恢复后由独立读者校验版本和字节，检查是否有回退或部分内容；记录恢复到首次连续成功的时间、错误数和不可用窗口。分别标注重启的是 FUSE 进程、worker 还是整个 Pod。合并部署下的一次进程重启会同时影响两个角色。

## 6. 执行协议与交付顺序

每次运行冻结 run ID、配置摘要、实际节点映射、服务版本、数据集哈希与挂载选项。阶段顺序为预检、准备数据、全员就绪、预热、计时、核对、收集、清理。协调者等待全部必需角色到齐再释放阶段；常驻执行器按单调时钟在节点内计时。连接中断以 run ID 和阶段去重，失联、迁移、答案不全和清理失败均保留证据；重跑产生新 attempt。attach 模式仅回收本轮数据，managed 模式另记录由本轮创建的进程或工作负载。

汇总时先判定正确性与完成率，通过后才比较耗时。按 case、版本、拓扑、冷/热及并发分组，合并同桶边界的直方图再求 p95/p99，吞吐用共同测量窗口的成功总量除以时长。保留每节点结果、慢节点、错误/超时数、CPU/请求、FUSE opcode、后端字节与尝试次数；未观测指标记缺失。排行榜同时呈现裸进程与 K8s 的配置指纹，允许读者比较相同条件。

交付顺序：先在两个真实 Linux 挂载验收 fs-check 的 SSH、kubectl 两条路径；接着实现 G1/M1 的常驻执行器，将已有 raw KV、直调 VFS 和挂载 POSIX 基线关联；再加入 W2/L1、多轮聚合与分离部署。首轮技术门槛是两种部署都能通过跨节点正确性且产出可追溯结果。榜单录入从同一语料、同一语义的重复实测开始。

### 多用例执行和报告

在已挂载的 Linux 测试端运行 fixture 工具。它创建独立目录并生成带正确性摘要的 JSON 配置。多个实现可用同一语料，设置各自的 implementation 和 instance。已有大语料可以通过 JSON 定义相对路径、预期答案摘要、语料摘要、预热与采样次数。

```sh
python3 tools/fs_fixture.py /mnt/agent --implementation datasystem-pr2748 --suite ds.json
python3 deploy_client.py fs-bench deploy.json ds.json --output results/ds
python3 fs_report.py results/ds results/redis results/openviking --output results/index.html
```

执行端支持 read、stat、readdir 和普通字面量 rg。报告按同一用例定义、摘要和部署 transport 渲染中位数排名及失败列表。计时原始值和执行端 stderr 按用例保留。POSIX 比较要求 Redis 和 OpenViking 已配置 Linux FUSE 挂载。API 搜索、覆盖写和重启恢复指标需要各自的执行器与验收。

### 阶段记录

- 2026-11-29 设计阶段确定复用 kvtest inventory 和执行通道，提交首个双节点 fsync 可见性检查。
- 2026-11-29 实现多用例 JSON 配置、POSIX 执行端、原始计时及离线 HTML 排名。天梯云已确认 /dev/fuse 可用，Kubernetes 只有一个 Ready 节点。

- 2026-11-29 天梯云验证范围确认使用单节点。裸进程和 Kubernetes 的可见性检查都使用两个独立挂载，并给 fs-check 加 --same-node。

- 2026-11-29 将 PR 2748 固定源码上传到天梯云。在隔离目录接入与主机运行库匹配的 libfuse 3.10.2 头文件后，CMake 已开始编译第三方依赖。Redis AFS 新增固定版本的构建脚本。

### Trace 关联

用例 JSON 同时保存单调时钟耗时和执行端 Unix 时间窗口。保留同一轮 Worker 日志，再按固定源码运行 Trace triage。

```sh
python3 scripts/ds_trace_analysis.py triage ./worker-logs --code-ref d59aa777aca3b467601dbeb35144916663650022 --output-json trace-triage.json --output-md trace-triage.md
```

同节点时先对照采样窗口与 FUSE ledger 的操作数、用户字节、KV 字节和调用次数。以单轮独占窗口为单位报告这些计数和放大系数。对可匹配的 DS trace 再展开排队、请求处理和后端等待。缺少 FUSE 回调到 KV trace 的请求标识时，只报告时间窗层面的关联，保留原始日志供复查。

### 构建复现记录

- 天梯云 Redis 8.2.2 使用 GCC 11、`MALLOC=libc OPT=-O2` 编译，隔离 Unix socket 上通过 PING、SET、GET 冒烟测试。GCC 11 默认 LTO 链接报告内部错误，原日志保留在 `redis-compile.log`。
- `tools/build_redis_afs.sh` 支持 Git 拉取，也支持通过 `REDIS_ARCHIVE`、`AFS_ARCHIVE` 和对应 SHA-256 离线导入两个源包。Go 依赖仍需可访问的模块镜像或预先填充的 `GOMODCACHE`。
- 原生 `fuse_vfs_bench` 使用内存 KV 后端。它的 raw、VFS、FUSE 分层结果用于定位调用和字节放大。真实 Worker Trace 使用同一提交及同一轮用例时间窗口独立归因。

- 2026-11-29 Redis AFS 固定提交 `5e5bf711` 的 Linux CLI、控制面和 FUSE helper 使用 Go 1.24.10 编译。天梯云挂载类型确认为 `fuse.agent-filesystem`。同一轮两文件语料的 5 次采样全部通过摘要校验，read 中位数 17.21 ms、stat 2.76 µs、rg 24.75 ms。样本用于验证执行链路。rg 样本包含进程启动，读操作的拆分归因待补同轮观测。

- 2026-11-29 PR `d59aa777` 的原生三层诊断在天梯云通过，原始 CSV 有 45 行，每项 64 个样本，KV 失败计数为零。4 KiB 热读 p50 在直调 VFS 和实际 FUSE 挂载分别为 0.82 µs 和 14.46 µs，两者都是每次 2 个逻辑 KV 调用。create 的逻辑调用从 4 次增至 8 次，p50 从 14.02 µs 增至 166.48 µs。目录容器 100 与 1,000 项解码分别为 13.47 µs 和 165.92 µs。此轮使用内存 KV，且 Worker 仍在编译。数据用于定位层级开销，真实 Worker 的性能与 Trace 等独立用例确认。

- 2026-11-29 固定 PR Worker 在天梯云裸进程完成真实 FUSE 挂载和两文件对照。read、stat、rg 中位数依次为 4.795 ms、2.391 µs、30.520 ms。Worker ledger 汇总 18 次 OPEN 对应 72 次 GET、18 次 READ 对应 36 次 GET。READ 回调累计 16.405 ms，其中 KV 调用累计 16.293 ms。Trace pipeline 识别 293 条记录，读写 TopN 无可归因 trace。保留原始日志、机器可读分析和 HTML。
- 同日给生成的基准语料添加完整文件清单校验。执行端在采样前校验目录集合与每个文件摘要，因此带 manifest 的用例属于预检后暖缓存口径，和旧的未预检用例分组。

- 2026-11-29 同一台天梯云的专用 Kubernetes Pod 完成 DataSystem 三项挂载校验。通过 kubectl transport 收回原始记录，read、stat、rg 中位数依次为 4.202 ms、2.573 µs、26.183 ms。该轮纳入 Kubernetes 组。
- 2026-11-29 独立 benchmark 草稿 [PR #2750](https://gitcode.com/openeuler/yuanrong-datasystem/pull/2750) 与 [RFC #1407](https://gitcode.com/openeuler/yuanrong-datasystem/issues/1407) 已公开。PR 基于 master，验证使用 PR 2748 的固定产物。
- 2026-11-29 OpenViking 0.5.6 的 HTTP 服务和 VikingBot 实验 FUSE 均启动。通过内容 API 预置两个原文文件，语义处理延后。挂载 read 报 EISDIR，stat 与 rg 摘要不符，结果保留为失败并排除出耗时排名。后续需确认挂载属性与文件系统 API 返回字段之间的映射。
- 2026-11-29 使用 OpenViking 0.5.6 上游未修改的 ALL scope FUSE 挂载，inventory 配置 `fs_subdir: "resources"`。原 RESOURCES scope 的 URI 根目录指向资源区，但子路径没有自动补 resources 前缀。保留失败记录。
- 2026-11-29 三种实现按 DataSystem → Redis AFS → OpenViking、OpenViking → Redis AFS → DataSystem 运行两轮。两文件语料全清单一致，read、stat、readdir、rg 每项预热 3 次、计时 30 次，24 个用例结果均通过。DataSystem 独立 Kubernetes 组的同口径 4 个用例也通过。
- 2026-11-29 两轮 Worker Trace triage 分别识别 1,509 和 1,505 条记录。标准读写阶段均无完整可归因 trace。配套 FUSE ledger 中每次 OPEN、READ、READDIR 分别有 4、2、3 次逻辑 KV 调用。两轮 READ 累计回调时间的约 99.3% 位于 KV 调用内。

### 与 OpenViking 对照

OpenViking 0.5.6 用 `MountScope.ALL` 挂载，通过内容 API 预置合成原文并延后语义处理。部署清单实例的 `fs_mount` 指向实际挂载点，`fs_subdir` 指向 `resources`，用例路径继续相对于统一语料根。目录文件和摘要由执行端读取及核对。另两种实现保持挂载根作为起点。语料工具支持 `--warmup 3 --runs 30`，生成含 read、stat、readdir 和 rg 的 suite。
