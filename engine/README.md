# Engine

English | [简体中文](README.zh-CN.md)

The Orcheng engine itself — everything the broker process is made of: process-model parsing,
a partitioned event log replicated with Raft, the execution engines for BPMN / DMN / scripts,
the gateway front end, and the storage layers. A module here is a Gradle subproject
(`engine/<group>/<module>` ↔ `:<engine>:<group>:<module>`).

| Group | Modules | What it holds |
|-------|---------|---------------|
| `model/` | `bpm-common`, `bpmn-model`, `dmn-model`, `xml-model`, `model-parse` | BPMN / DMN / XML models and parsing |
| `broker/` | `broker`, `broker-client` | The broker process and its client (core transport, business and admin faces) |
| `cluster/` | `cluster`, `cluster-config`, `cluster-dispatch`, `cluster-raft` | Cluster membership, Raft replication, partition scheduling |
| `execution/` | `bpmn-execution`, `dmn-execution`, `script-execution` | Process, decision and script execution |
| `query/` | `query` | Read-only query plane (not part of the Raft groups) |
| `gateway/` | `gateway`, `gateway-grpc`, `gateway-job`, `gateway-protocol`, `gateway-rest`, `gateway-webapp` | Stateless gateway front end and the cluster console webapp |
| `protocol/` | `protocol-admin(-impl)`, `protocol-business(-impl)`, `protocol-common` | Wire records and life cycles |
| `store/` | `admin-store`, `business-store` | Admin partition (SQLite) and business partition (RocksDB) storage |
| `eventlog/` | `eventlog` | Partition event log: single-critical-section sequencer, EL batch frames, AIMD flow control |
| `actor/` | `actor-runtime`, `actor-scheduling` | Actor dispatcher and the shared timer-scheduling framework |
| `sink/` | `sink-api`, `sink`, `sink-query-repository` | Log-export SPI and runtime; outbound implementations live in the top-level `sinks/` tree |
| `structpack/` | `structpack` | Record serialization (key-id self-describing frames) |
| `configuration/` | `configuration` | Engine configuration model |
| `utils/` | `utils` | Shared utilities |
| `application/` | — | Boot application, config templates, distribution and jib image |

Deeper design notes live in the repository's documentation; module layout follows the
top-level directory rules described in the root README.

## License

Multi-licensed — see the top-level [licenses](../licenses/) directory.
