# RFC · Agent 文件系统基准

## 决策

在 kvtest 内扩展 mounted POSIX 基准。控制机复用现有 SSH 和 kubectl inventory，各用例在执行端使用单调时钟计时。以同一台天梯云节点分别测裸进程和 Kubernetes，保留两种部署的独立基线。首轮比较 DataSystem PR 2748、Redis Agent Filesystem live mount 和 OpenViking 实验 FUSE 挂载。

## 实验协议

JSON suite 固定用例、语料摘要、预期结果摘要、预热和采样次数。比较组记录部署资源、缓存条件和测试批次。写入可见性由独立的 fs-check 验证，同节点需要两个独立挂载。性能用例保留每次样本与执行端 stderr，HTML 按用例给出中位数排名、p95、可比较覆盖率和失败原因。

## 验收

- 用固定源码提交构建产品，保留构建版本、镜像和挂载配置。
- 两种部署跑同一组用例。三种实现验收同一份目录与文件内容后才比较。
- 使用 DataSystem Trace 归因，关联用例时段与 FUSE 计数。单独记录适配层排队、元数据访问和数据放大。
- 输出可重跑命令、原始文件、排行榜和阶段时间线，benchmark 变更单独提交 PR。

## 回退

停用新增的 kvtest 子命令即可回到原有 KV 测试流程。接入现有挂载的运行只产生用例记录。服务生命周期由各部署工具负责。
