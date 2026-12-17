# 外发实现（Sinks）

[English](README.md) | 简体中文

出站 sink 实现——导出的日志记录最终落地的地方。SPI 与运行时在引擎内（`engine/sink/`）；
本树存放可插拔的实现，broker 运行时从 uber jar 目录加载它们。

| 实现 | 构件 | 落地到 |
|------|------|--------|
| [`sink-rdbms`](sink-rdbms/) | `orcheng-sink-rdbms` | 关系型数据库（MySQL / MariaDB / PostgreSQL / H2 方言），基于 mapper 的写入器，schema 由 Liquibase 管理 |

如何实现、打包（shadow uber jar）、注册启用与运维一个 sink，见
[docs/sink-integration.md](../docs/sink-integration.md)——`sink-rdbms` 同时是该文档的参考实现。

## 许可

Mozilla Public License 2.0——见本树的 [LICENSE](LICENSE) 与 [NOTICE](NOTICE)。
