# 引擎（Engine）

[English](README.md) | 简体中文

Orcheng 引擎本体——broker 进程的一切组成部分：流程模型解析、Raft 复制的分区事件日志、
BPMN / DMN / 脚本执行引擎、网关接入面与存储层。这里的一个模块就是一个 Gradle 子工程
（`engine/<分组>/<模块>` ↔ `:<engine>:<分组>:<模块>`）。

| 分组 | 模块 | 内容 |
|------|------|------|
| `model/` | `bpm-common`、`bpmn-model`、`dmn-model`、`xml-model`、`model-parse` | BPMN / DMN / XML 模型与解析 |
| `broker/` | `broker`、`broker-client` | broker 进程及其客户端（核心传输、business 与 admin 两个面） |
| `cluster/` | `cluster`、`cluster-config`、`cluster-dispatch`、`cluster-raft` | 集群成员、Raft 复制、分区调度 |
| `execution/` | `bpmn-execution`、`dmn-execution`、`script-execution` | 流程、决策与脚本执行 |
| `query/` | `query` | 只读查询通道（不进 Raft 组） |
| `gateway/` | `gateway`、`gateway-grpc`、`gateway-job`、`gateway-protocol`、`gateway-rest`、`gateway-webapp` | 无状态网关接入面与集群控制台 webapp |
| `protocol/` | `protocol-admin(-impl)`、`protocol-business(-impl)`、`protocol-common` | 线上 Record 与生命周期定义 |
| `store/` | `admin-store`、`business-store` | admin 分区（SQLite）与业务分区（RocksDB）存储 |
| `eventlog/` | `eventlog` | 分区事件日志：单临界区定序器、EL 批帧、AIMD 流控 |
| `actor/` | `actor-runtime`、`actor-scheduling` | Actor 调度器与公共定时调度框架 |
| `sink/` | `sink-api`、`sink`、`sink-query-repository` | 日志外发 SPI 与运行时；出站实现在顶层 `sinks/` 树 |
| `structpack/` | `structpack` | Record 序列化（key-id 自描述帧） |
| `configuration/` | `configuration` | 引擎配置模型 |
| `utils/` | `utils` | 公共工具 |
| `application/` | — | boot 应用、配置模板、发行包与 jib 镜像 |

更深入的设计说明见仓库文档；模块布局遵循根 README 描述的顶层目录规则。

## 许可

多许可仓库——见顶层 [licenses](../licenses/) 目录。
