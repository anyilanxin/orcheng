# Clients

English | [简体中文](README.zh-CN.md)

Client SDKs for the Orcheng engine. Applications embed one of these to deploy process
models, start process instances, complete jobs and query the engine — over gRPC against
a gateway.

| Module | Artifact | For |
|--------|----------|-----|
| [`client-java`](client-java/README.md) | `orcheng-client` | Plain Java (or any JVM framework): builder-based configuration, typed commands, job workers |
| [`spring-boot-starter-client`](spring-boot-starter-client/README.md) | `orcheng-client-spring-boot-starter` | Spring Boot: auto-configuration from `application.yml`, annotation-driven job workers (`@JobWorker`) and deployments (`@Deployment`), actuator integration |

Both READMEs are full configuration handbooks — connection, transport security (plaintext
vs TLS), job workers, authentication, multi-tenancy and request language.

The one setting every application must get right: the engine address
(`grpc-address`), which has to point at a reachable gateway at startup.

## License

Dual-licensed (Apache-2.0 or MPL-2.0, MPL by default) — see the [LICENSE](LICENSE) and
[licenses](licenses/) in this tree.
