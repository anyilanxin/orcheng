# 客户端（Clients）

[English](README.md) | 简体中文

Orcheng 引擎的客户端 SDK。应用嵌入其中之一，即可部署流程模型、启动流程实例、完成 job、
查询引擎——通过 gRPC 连接 gateway。

| 模块 | 构件 | 适用 |
|------|------|------|
| [`client-java`](client-java/README.zh-CN.md) | `orcheng-client` | 纯 Java（或任意 JVM 框架）：builder 式配置、类型化命令、job worker |
| [`spring-boot-starter-client`](spring-boot-starter-client/README.zh-CN.md) | `orcheng-client-spring-boot-starter` | Spring Boot：从 `application.yml` 自动配置、注解式 job worker（`@JobWorker`）与部署（`@Deployment`）、Actuator 集成 |

两份 README 都是完整的配置手册——连接、传输加密（明文 / TLS）、job worker、认证、
多租户与请求语言。

每个应用都必须配对的一项：引擎地址（`grpc-address`）——启动时它必须指向可达的 gateway。

## 许可

双许可（Apache-2.0 或 MPL-2.0，默认 MPL）——见本树的 [LICENSE](LICENSE) 与
[licenses](licenses/)。
