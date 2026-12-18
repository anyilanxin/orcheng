# Licenses

English | [简体中文](README.zh-CN.md)

Full texts of the licenses used across this repository. The repository is multi-licensed
with **GNU-AGPL-3.0 as the default**: unless a directory is explicitly designated
otherwise, its code is licensed under GNU-AGPL-3.0. The client SDKs, the sink
implementations and the engine's client-facing contract modules are MPL-2.0 (dual
Apache-2.0/MPL-2.0 where upstream Apache code is kept). The connector tree is licensed
**file by file**: upstream files keep their original licenses (mostly Apache-2.0), while
self-written files (single anyilanxin copyright line) are MPL-2.0.

| File | License | Typical scope |
|------|---------|---------------|
| [`GNU-AGPL-3.0.txt`](GNU-AGPL-3.0.txt) | GNU Affero GPL 3.0 | Default — engine core (including protocol impl and broker/execution internals) and anything not designated otherwise |
| [`APACHE-2.0.txt`](APACHE-2.0.txt) | Apache License 2.0 | Upstream files of the connector tree, the pure-upstream BPMN model modules (`xml-model`, `dmn-model`), upstream forks kept inside the engine |
| [`MPL-2.0.txt`](MPL-2.0.txt) | Mozilla Public License 2.0 | Client SDKs, sinks, engine client-facing contracts (sink API, protocol, BPMN common), self-written connector files |

Notes:

- Upstream files keep their original license headers — do not remove or alter them;
  self-written files carry the license of their module (MPL-2.0 in the connector tree).
- License-compliance feedback: open a GitHub issue or write to anyilanxin@aliyun.com —
  see the root README's Licenses section for the full notice.
