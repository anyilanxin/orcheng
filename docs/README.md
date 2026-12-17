# Docs

English | [简体中文](README.zh-CN.md)

Public user-facing documentation of the repository.

| Path | Content |
|------|---------|
| [`user-guide/`](user-guide/) | Getting started, bilingual (`getting-started.md` / `getting-started.zh-CN.md`) with a local docker-compose engine |
| [`sink-integration.md`](sink-integration.md) | Sink developer guide: implement the SPI, package an uber jar, register and operate on a broker (Chinese; reference implementation: `sinks/sink-rdbms`) |
| [`element-template-generation.md`](element-template-generation.md) | Element-template generation for connector implementations (Chinese) |
| [`standards/`](standards/) | BPMN 2.0.2 specification PDFs and official non-normative examples, plus DMN references |
| [`brand/`](brand/) | Brand assets (logo mark and lockups, light/dark, Chinese/English) |
| `orcheng-overview-*.svg` | README overview diagrams (light/dark × Chinese/English) |
| `build-offline-image.sh` | Helper for building the engine image offline |

The root README is the entry point; start with the user guide to boot a local engine.

## License

Multi-licensed — see the top-level [licenses](../licenses/) directory.
