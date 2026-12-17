# Orcheng 连接器

本目录承载引擎的连接器生态：编写连接器的 SDK、把连接器作为 worker 挂到引擎 gRPC 接入点执行的运行时、开箱即用的连接器实现，以及 element-template 模板生成工具链。

[English](./README.md)

## 目录结构

| 目录 | 用途 |
|------|------|
| [`sdk/`](sdk) | 编写连接器的 API 与辅助件：`core`（注解、上下文、密钥 API）、`validation`（bean 校验接线）、`test`（连接器函数测试基座） |
| [`commons/`](commons) | 公共构件：`http-base` / `http-client`（HTTP 基础设施）、`connector-object-mapper`、`connector-utils`、`host-ip-validator(-annotation)`、`connector-test-utils` |
| [`runtime/`](runtime) | 连接器运行时：`connector-runtime-core`（无框架核心）、`connector-runtime-spring`（Spring 接线）、`spring-boot-starter-connectors`（推荐接入方式）、`connector-feel` / `jackson-datatype-feel`（FEEL 支持） |
| [`application/`](application) | 可独立运行的启动器：`runtime`（纯运行时，类路径不带连接器）、`bundle`（聚合全部开箱连接器的可执行 boot jar） |
| [`connectors/`](connectors) | 开箱连接器：`script-outbound-connector`、`rest-outbound-connector`、`dingtalk-outbound-connector`、`email-watch-inbound-connector`、`file-watch-inbound-connector` |
| [`template-generator/`](template-generator) | 模板工具链：`annotations`、`generator-core`、Maven/Gradle 双插件、`http-dsl`、`openapi-parser`、`postman-collections-parser`、`congen-cli`、`validator`、`uniquet` |

## 坐标

全部模块以 `com.anyilanxin.orcheng` 为 group 发布，制品名统一 `orcheng-` 前缀（如
`com.anyilanxin.orcheng:orcheng-connector-spring-boot-starter`）。

## 快速开始

在你的 Spring Boot 应用中接入连接器运行时：

```xml
<dependency>
  <groupId>com.anyilanxin.orcheng</groupId>
  <artifactId>orcheng-connector-spring-boot-starter</artifactId>
  <version>${version.orcheng-connector}</version>
</dependency>
```

```yaml
orcheng:
  client:
    grpc-address: http://127.0.0.1:24108
```

该地址在启动时必须可达——未配置时客户端回落到占位地址，启动即失败
（`Unable to discover any reachable gateway`）。可通过配置文件、启动参数
（`--orcheng.client.grpc-address=…`）、JVM 系统属性或环境变量
`ORCHENG_CLIENT_GRPCADDRESS`（`orcheng.client.grpc-address` 的 Spring Boot 松绑定写法；
`ORCHENG_CLIENT_GRPC_ADDRESS` 映射不到该键、不生效）设置。

传输加密按地址 scheme 自动推导——`http://` 走明文，`https://` 走 TLS。引擎 gRPC
端点默认明文，本地/开发环境用 `http://` 地址即可。`orcheng.client.plaintext`
可显式覆盖（不设置跟随 scheme、`true` 强制明文、`false` 强制 TLS）。

类路径上的连接器函数会被自动发现并注册为 job worker。配置、发现机制与密钥体系见
[运行时 README](runtime/README.md)，模板工具链见
[生成器 README](template-generator/README.md)。

## 来源与变更

本树源自 Camunda Connectors 项目并已按本引擎适配（命名空间、客户端、契约、模板）。
全部调整清单见 [CHANGES.zh-CN.md](CHANGES.zh-CN.md)。

## 许可

依据 [Apache License, Version 2.0](http://www.apache.org/licenses/LICENSE-2.0) 使用
