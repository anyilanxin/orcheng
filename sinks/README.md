# Sinks

English | [简体中文](README.zh-CN.md)

Outbound sink implementations — where exported log records land. The SPI and runtime live
in the engine (`engine/sink/`); this tree holds the pluggable implementations that a
broker loads at runtime from a directory of uber jars.

| Implementation | Artifact | Exports to |
|----------------|----------|-----------|
| [`sink-rdbms`](sink-rdbms/) | `orcheng-sink-rdbms` | Relational databases (MySQL / MariaDB / PostgreSQL / H2 dialects) via a mapper-based writer with Liquibase-managed schema |

How to implement, package (uber jar with shadow), register and operate a sink is documented
in [docs/sink-integration.md](../docs/sink-integration.md) — `sink-rdbms` doubles as its
reference implementation.

## License

Mozilla Public License 2.0 — see [LICENSE](LICENSE) and [NOTICE](NOTICE) in this tree.
