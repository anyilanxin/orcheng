# 文档（Docs）

[English](README.md) | 简体中文

仓库的公开用户文档。

| 路径 | 内容 |
|------|------|
| [`user-guide/`](user-guide/) | 入门指南（`getting-started.md` / `getting-started.zh-CN.md` 中英双版），含本地 docker-compose 引擎 |
| [`sink-integration.md`](sink-integration.md) | Sink 开发者指南：实现 SPI、打包 uber jar、在 broker 上注册与运维（参考实现：`sinks/sink-rdbms`） |
| [`element-template-generation.md`](element-template-generation.md) | 连接器实现的 element-template 自动生成（BPMN 建模侧配置面板由该模板驱动） |
| [`standards/`](standards/) | BPMN 2.0.2 规范正文与官方非规范性示例 PDF，及 DMN 规范参考 |
| [`brand/`](brand/) | 品牌资产（logo 单形与锁版、明暗、中英） |
| `orcheng-overview-*.svg` | README 总览图（明暗 × 中英） |
| `build-offline-image.sh` | 离线构建引擎镜像的辅助脚本 |

入口是根 README；想启动一台本地引擎，从 user-guide 开始。

## 许可

多许可仓库——见顶层 [licenses](../licenses/) 目录。
