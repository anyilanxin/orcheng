# Connector Bundle Application

A standalone Spring Boot application that aggregates the [Connector Runtime](../../README.md)
together with **every out-of-the-box connector** of this tree (`connector/connectors/`) in a
single runnable jar: script, REST, e-mail watch and file watch. Run it as one self-contained
process next to the engine when you want all connectors available without picking jars
yourself.

The classpath aggregation is driven by `build.gradle`: every module found under
`connector/connectors/` with a `build.gradle` is added as a dependency, so a newly added
connector joins the bundle automatically.

## Run

Build the executable jar and point it at the engine:

```bash
./gradlew :connector:application:bundle:bootJar
java -jar connector/application/bundle/build/libs/orcheng-connector-bundle-application-VERSION.jar
```

### Docker

```bash
./gradlew :connector:application:bundle:bootJar
docker build -t orcheng-connector-bundle connector/application/bundle
```

The image runs `/start.sh`, which launches the jar through the Spring Boot PropertiesLauncher
with `-Dloader.path=/opt/custom/`: mount additional connector jars, secret providers or other
libraries into `/opt/custom/` to extend the bundle without rebuilding the image.

## Configuration

The bundled configuration (`src/main/resources/application.yml`) tunes worker defaults; the
engine endpoint is set at startup:

```yaml
orcheng:
  client:
    grpc-address: http://127.0.0.1:24108
    worker:
      defaults:
        max-jobs-active: 100
        stream-enabled: true
```

An `http://` address opens a plaintext channel, an `https://` address uses TLS — the
transport security is inferred automatically from the address scheme. All
`orcheng.client.*` options of the engine client starter apply. The engine's default gRPC
endpoint is `127.0.0.1:24108` (derived from `start-port − port-offset`).

### Transport security (plaintext or TLS)

| `grpc-address` scheme | Channel |
|-----------------------|---------|
| `http://…`            | plaintext (no TLS) |
| `https://…`           | TLS |

The engine's gRPC endpoint is **plaintext by default** (gateway `network.security` is
disabled out of the box), so against a local or development engine the address is
`http://…`. When the gateway has TLS enabled, use `https://…` and, if needed, point
`orcheng.client.ca-certificate-path` at the CA certificate, or set
`orcheng.client.override-authority` to adjust TLS hostname verification.

`orcheng.client.plaintext` overrides the inference explicitly — it is a three-state flag:
**unset follows the address scheme**, `true` forces plaintext, `false` forces TLS
(environment variable form: `ORCHENG_CLIENT_PLAINTEXT`).

### The engine address must be reachable at startup

The client performs an eager gateway discovery while the application starts. If
`orcheng.client.grpc-address` is not set, it falls back to the placeholder
`https://0.0.0.0:24108`, which is never connectable, and startup fails with
`Unable to discover any reachable gateway`. Point the property at a reachable engine before
launching — no other special environment setup is required.

Any of the following forms works (Spring Boot resolves them with its usual precedence):

| Form | Example |
|------|---------|
| Program argument | `--orcheng.client.grpc-address=http://localhost:24108` |
| JVM system property | `-Dorcheng.client.grpc-address=http://localhost:24108` |
| Environment variable | `ORCHENG_CLIENT_GRPCADDRESS=http://localhost:24108` |
| `application.yml` | `orcheng.client.grpc-address: http://localhost:24108` |

Notes:

- The environment-variable spelling follows Spring Boot relaxed binding: dots become
  underscores, dashes are removed, letters are uppercased — `orcheng.client.grpc-address`
  maps to `ORCHENG_CLIENT_GRPCADDRESS`. Writing `ORCHENG_CLIENT_GRPC_ADDRESS` selects the
  different, non-existent key `orcheng.client.grpc.address` and does not apply.
- When launching `ConnectorBundleApplication` from an IDE, set the environment variable in
  the run configuration (or add the program argument / JVM property there).
- For `docker run`, pass `-e ORCHENG_CLIENT_GRPCADDRESS=…` with an address reachable from
  the container network.

## Endpoints

- `GET /outbound` — lists the registered outbound connectors with their job types
- `/actuator/health` — readiness (`orchengClient`), liveness (`orchengClient`) and startup
  (`startupCheck`) health groups
- `/actuator/prometheus`, `/actuator/metrics`, `/actuator/loggers` — metrics and log inspection

The HTTP port defaults to `8080` (`server.port`).

## License

Use under terms of the [Apache License, Version 2.0](http://www.apache.org/licenses/LICENSE-2.0)
