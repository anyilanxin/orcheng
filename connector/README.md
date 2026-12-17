# Orcheng Connectors

This directory hosts the Connector ecosystem of the engine: the SDK for writing connectors, the
runtime that executes them as workers against the engine's gRPC endpoint, the out-of-the-box
connectors, and the element-template generator tooling.

[中文](./README.zh-CN.md)

## Layout

| Directory | Purpose |
|-----------|---------|
| [`sdk/`](sdk) | API and helpers for writing connectors: `core` (annotations, contexts, secret API), `validation` (bean validation wiring), `test` (test harness for connector functions) |
| [`commons/`](commons) | Shared building blocks: `http-base` / `http-client` (HTTP plumbing), `connector-object-mapper`, `connector-utils`, `host-ip-validator(-annotation)`, `connector-test-utils` |
| [`runtime/`](runtime) | The connector runtime: `connector-runtime-core` (framework-free core), `connector-runtime-spring` (Spring wiring), `spring-boot-starter-connectors` (recommended entry point), `connector-feel` / `jackson-datatype-feel` (FEEL support) |
| [`application/`](application) | Runnable launchers: `runtime` (runtime only, no connectors on the classpath), `bundle` (executable boot jar bundling every out-of-the-box connector) |
| [`connectors/`](connectors) | Out-of-the-box connectors: `script-outbound-connector`, `rest-outbound-connector`, `dingtalk-outbound-connector`, `email-watch-inbound-connector`, `file-watch-inbound-connector` |
| [`template-generator/`](template-generator) | Element-template tooling: `annotations`, `generator-core`, Maven/Gradle plugins, `http-dsl`, `openapi-parser`, `postman-collections-parser`, `congen-cli`, `validator`, `uniquet` |

## Coordinates

All modules are published under the group `com.anyilanxin.orcheng` with artifact names prefixed
`orcheng-` (for example `com.anyilanxin.orcheng:orcheng-connector-spring-boot-starter`).

## Quick start

Run connectors in your Spring Boot application:

```xml
<dependency>
  <groupId>com.anyilanxin.orcheng</groupId>
  <artifactId>orcheng-connector-spring-boot-starter-connectors</artifactId>
  <version>${version.orcheng-connector}</version>
</dependency>
```

```yaml
orcheng:
  client:
    grpc-address: http://127.0.0.1:24108
```

The address is required at startup — if the property is absent the client falls back to a
placeholder and fails with `Unable to discover any reachable gateway`. Set it via
configuration, a program argument (`--orcheng.client.grpc-address=…`), a JVM system property,
or the environment variable `ORCHENG_CLIENT_GRPCADDRESS` (the Spring Boot relaxed-binding
spelling of `orcheng.client.grpc-address`; `ORCHENG_CLIENT_GRPC_ADDRESS` does not apply).

Transport security is inferred from the address scheme — `http://` opens a plaintext
channel, `https://` uses TLS. The engine's gRPC endpoint is plaintext by default, so a
local/dev engine takes an `http://` address. `orcheng.client.plaintext` overrides the
inference (unset follows the scheme, `true` forces plaintext, `false` forces TLS).

Connector functions on the classpath are discovered automatically and registered as job workers.
See the [runtime README](runtime/README.md) for configuration, discovery and secrets,
and the [generator README](template-generator/README.md) for element-template tooling.

## Provenance & changes

This tree originates from the Camunda Connectors project and was adapted to this engine
(namespace, client, contracts, templates). See [CHANGES.md](CHANGES.md) for the full list of
adjustments.

## License

Use under terms of the [Apache License, Version 2.0](http://www.apache.org/licenses/LICENSE-2.0)
