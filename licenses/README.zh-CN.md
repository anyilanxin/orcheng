# 许可（Licenses）

[English](README.md) | 简体中文

本仓库使用的各许可全文。仓库为多许可，**默认 GNU-AGPL-3.0**：除非目录被明确指定为其他
许可，其代码一律适用 GNU-AGPL-3.0。客户端 SDK、外发实现与引擎对外契约模块为 MPL-2.0
（保留上游 Apache 代码处为双协议 Apache-2.0/MPL-2.0）。connector 树**按文件定协议**：
上游文件保留其原始协议（绝大多数 Apache-2.0），自研文件（单行 anyilanxin 版权）一律
MPL-2.0。

| 文件 | 许可 | 典型范围 |
|------|------|---------|
| [`GNU-AGPL-3.0.txt`](GNU-AGPL-3.0.txt) | GNU Affero GPL 3.0 | 默认——引擎核心（含 protocol impl 与 broker/execution 内部实现）及未被另行指定的目录 |
| [`APACHE-2.0.txt`](APACHE-2.0.txt) | Apache License 2.0 | connector 树的上游文件、纯上游的 BPMN 模型模块（`xml-model`、`dmn-model`）、引擎内保留的上游 fork |
| [`MPL-2.0.txt`](MPL-2.0.txt) | Mozilla Public License 2.0 | 客户端 SDK、外发实现、引擎对外契约（sink API、protocol、BPMN common）、connector 树自研文件 |

说明：

- 上游文件保留其原始协议头——请勿删除或改动；自研文件按所属模块的协议带头
  （connector 树内为 MPL-2.0）。
- 许可合规反馈：提 GitHub issue 或写信至 anyilanxin@aliyun.com——完整声明见根 README 的
  Licenses 章节。
