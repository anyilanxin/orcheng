# Orcheng Spring Boot Starter (`spring-boot-starter-client`)

Spring Boot auto-configuration for the [Orcheng Java client](../client-java/README.md): it
creates and manages the `OrchengClient` bean from `application.yml`, wires it into the
Actuator (health, Micrometer metrics), and adds annotation-driven job workers and
deployments.

- Artifact: `com.anyilanxin.orcheng:orcheng-client-spring-boot-starter`
- License: Mozilla Public License 2.0

```xml
<dependency>
  <groupId>com.anyilanxin.orcheng</groupId>
  <artifactId>orcheng-client-spring-boot-starter</artifactId>
  <version>${orcheng.version}</version>
</dependency>
```

## Quick start

```java
@SpringBootApplication
public class Application {
  public static void main(String[] args) {
    SpringApplication.run(Application.class, args);
  }

  @JobWorker(type = "payment")
  public void handlePayment(final JobClient client, final ActivatedJob job) {
    // ... do the work ...
    client.newCompleteCommand(job).send();
  }
}
```

```yaml
orcheng:
  client:
    grpc-address: http://localhost:24108
```

That is all that is required: the `OrchengClient` bean is created at startup and the
annotated method is registered as a job worker for the `payment` job type.

## Configuration handbook

All properties live under the `orcheng.client` prefix and can be set from **any** Spring
Boot configuration source — `application.yml`, profiles, program arguments
(`--orcheng.client.grpc-address=…`), JVM system properties
(`-Dorcheng.client.grpc-address=…`), or environment variables.

### Environment-variable spelling (relaxed binding)

Spring Boot maps environment variables onto property keys by: dots → underscores, **dashes
removed**, letters uppercased.

| Property | Environment variable |
|----------|----------------------|
| `orcheng.client.grpc-address` | `ORCHENG_CLIENT_GRPCADDRESS` |
| `orcheng.client.plaintext` | `ORCHENG_CLIENT_PLAINTEXT` |
| `orcheng.client.worker.defaults.max-jobs-active` | `ORCHENG_CLIENT_WORKER_DEFAULTS_MAXJOBSACTIVE` |
| `orcheng.client.worker.override.payment.timeout` | `ORCHENG_CLIENT_WORKER_OVERRIDE_PAYMENT_TIMEOUT` |

Writing `ORCHENG_CLIENT_GRPC_ADDRESS` binds the *different* key
`orcheng.client.grpc.address`, which does not exist — the setting is silently ignored.

> The plain client's `ORCHENG_GRPC_ADDRESS`, `ORCHENG_INSECURE_CONNECTION`, … variables are
> **not read on this path**: the starter builds the client through its own configuration
> class and skips the builder's environment-override step. Use the relaxed-binding names
> above.

### Top-level properties

| Property | Default | Description |
|----------|---------|-------------|
| `orcheng.client.enabled` | `true` | Master switch. `false` creates no client bean |
| `orcheng.client.grpc-address` | `https://0.0.0.0:24108` | gRPC address of a gateway; absolute URL including scheme. **The default is a placeholder — set a reachable address** |
| `orcheng.client.plaintext` | _unset_ | Connection security. Unset: inferred from the `grpc-address` scheme. `true` forces plaintext, `false` forces TLS |
| `orcheng.client.ca-certificate-path` | _none_ | Path to a root CA certificate used instead of the default trust store |
| `orcheng.client.override-authority` | _none_ | Overrides the authority for TLS virtual hosting / hostname verification. Does not change the host connected to |
| `orcheng.client.gateway-discover` | `10s` | Period for refreshing the gateway list from the cluster; first discovery fires on channel startup |
| `orcheng.client.gateway-load-query` | `10s` | Period for polling each gateway's active-connection count (load balancing). `null` → builder default |
| `orcheng.client.keep-alive` | `45s` | Interval between gRPC keep-alive PINGs |
| `orcheng.client.request-timeout` | `10s` | Request timeout, unless a command sets its own |
| `orcheng.client.max-message-size` | `4 MB` | Maximum inbound gRPC message size (`DataSize`, e.g. `4MB`, `16MB`) |
| `orcheng.client.max-metadata-size` | `16 KB` | Maximum inbound gRPC metadata size (`DataSize`) |
| `orcheng.client.execution-threads` | `1` | Thread pool size shared by all job workers |
| `orcheng.client.prefer-rest-over-grpc` | `false` | Prefers REST over gRPC for operations supported by both |
| `orcheng.client.tenant-id` | `<default>` | Tenant identifier used for tenant-aware commands when none is set |
| `orcheng.client.language` | _none_ | Request language tag (`zh-CN`, `zh-TW`, `en`); when set every gRPC call carries the `x-orcheng-language` header |
| `orcheng.client.deployment.enabled` | `true` | Enables `@Deployment` annotation processing |

### Transport security (plaintext or TLS)

| `grpc-address` scheme | Channel |
|-----------------------|---------|
| `http://…`            | plaintext (no TLS) |
| `https://…`           | TLS |

The engine's gRPC endpoint is **plaintext by default** (gateway `network.security` is
disabled out of the box), so against a local or development engine the address is
`http://…`. When the gateway has TLS enabled, use `https://…` and, if needed,
`ca-certificate-path` (private CA) or `override-authority` (hostname verification).

`orcheng.client.plaintext` overrides the inference — a three-state flag: **unset follows
the address scheme**, `true` forces plaintext, `false` forces TLS.

### Job workers

Worker defaults apply to every job worker (annotated or programmatic) unless overridden.

| Property | Default | Description |
|----------|---------|-------------|
| `orcheng.client.worker.defaults.type` | _none_ | Default job type |
| `orcheng.client.worker.defaults.name` | `default` | Worker name (metrics, streaming) |
| `orcheng.client.worker.defaults.timeout` | `5m` | Job timeout: a job not completed in time becomes available again |
| `orcheng.client.worker.defaults.max-jobs-active` | `32` | Maximum jobs activated at once per worker |
| `orcheng.client.worker.defaults.request-timeout` | `10s` | Request timeout for activation calls |
| `orcheng.client.worker.defaults.poll-interval` | `100ms` | Polling interval in non-streaming mode |
| `orcheng.client.worker.defaults.auto-complete` | `true` | Complete the job automatically after the handler returns normally |
| `orcheng.client.worker.defaults.fetch-variables` | _all_ | Variable names to fetch with the job (list) |
| `orcheng.client.worker.defaults.force-fetch-all-variables` | `false` | Fetch all variables even when `fetch-variables` is set |
| `orcheng.client.worker.defaults.enabled` | `true` | Worker activation switch |
| `orcheng.client.worker.defaults.tenant-ids` | `[<default>]` | Tenants the worker subscribes to (comma-separated list) |
| `orcheng.client.worker.defaults.stream-enabled` | `false` | Streaming activation (`true`) vs. polling (`false`) |
| `orcheng.client.worker.defaults.stream-timeout` | `1h` | How long a stream may stay open before it is re-established |
| `orcheng.client.worker.defaults.max-retries` | `-1` | Maximum number of retries for a job (`-1` = engine default) |

**Per-type overrides** — keyed by job type, applied on top of the defaults:

```yaml
orcheng:
  client:
    worker:
      defaults:
        max-jobs-active: 32
      override:
        payment:                 # job type
          max-jobs-active: 8
          timeout: 30s
          fetch-variables: [orderId, amount]
```

Every property available under `defaults` is also available under `override.<type>`.

### Annotations

**`@JobWorker`** — registers the annotated method as a job worker. Attributes mirror the
worker properties; unset values (`-1`, `""`, `false`) fall back to `orcheng.client.worker.*`:

| Attribute | Description |
|-----------|-------------|
| `type` (required) | Job type to subscribe to |
| `name` | Worker name |
| `timeout` | Job timeout in **milliseconds** |
| `maxJobsActive` | Maximum jobs activated at once |
| `requestTimeout` | Activation request timeout in **milliseconds** |
| `pollInterval` | Polling interval in **milliseconds** |
| `fetchVariables` | Variable names to fetch |
| `fetchAllVariables` | Fetch all variables |
| `autoComplete` (default `true`) | Complete the job automatically after a normal return |
| `enabled` (default `true`) | Whether the worker is opened |
| `tenantIds` (default `<default>`) | Tenants to subscribe to |
| `streamEnabled` | Streaming activation (gRPC only) |
| `streamTimeout` (default `3600000`) | Stream timeout in **milliseconds** |
| `maxRetries` (default `-1`) | Maximum retries for a job |

The method's parameters are resolved by type / annotation, in declaration order:

| Parameter | Injected |
|-----------|----------|
| `ActivatedJob` | The activated job |
| `JobClient` | The client for completing / failing the job |
| `@Variable(name = "orderId") String orderId` | A single variable, converted to the parameter type |
| `@VariablesAsType Order order` | All variables mapped onto a POJO |
| `@CustomHeaders Map<String, String>` | The job's custom headers |

> `@Variable` is **optional by default**: a missing variable is injected as `null` rather
> than failing the job. Declare `@Variable(name = "…", optional = false)` when the handler
> cannot proceed without it.

**`@Deployment(resources = …)`** (type-level) — deploys the listed resources when the
application starts, controlled by `orcheng.client.deployment.enabled`. Resource strings use
Spring resource notation, including Ant-style classpath patterns:

```java
@Deployment(resources = "classpath*:processes/**/*.bpmn")
@SpringBootApplication
public class Application { … }
```

### Authentication

| Property | Default | Description |
|----------|---------|-------------|
| `orcheng.client.auth.method` | _unset_ → anonymous | `none` (or unset), `oidc`, or `basic`. **`basic` is not implemented by this client** and fails startup with an `IllegalStateException` — use `oidc`, `none`, or a custom `CredentialsProvider` bean |
| `orcheng.client.auth.credentials-cache-path` | `~/.orcheng/credentials` | File where obtained tokens are cached |
| `orcheng.client.auth.connect-timeout` | `5s` | Connect timeout towards the OAuth provider |
| `orcheng.client.auth.read-timeout` | `5s` | Read timeout towards the OAuth provider |

Unset or `none` connects anonymously. `oidc` builds an OAuth2 credentials provider from
the following properties (client credentials, or client assertion through a keystore):

| Property | Description |
|----------|-------------|
| `orcheng.client.auth.client-id` | Client ID |
| `orcheng.client.auth.client-secret` | Client secret |
| `orcheng.client.auth.token-url` | Token endpoint |
| `orcheng.client.auth.audience` | Requested audience |
| `orcheng.client.auth.scope` | Requested scope |
| `orcheng.client.auth.resource` | Requested resource |
| `orcheng.client.auth.keystore-path` | Keystore for TLS towards the authorization server (applied only if the file exists) |
| `orcheng.client.auth.keystore-password` | Keystore password |
| `orcheng.client.auth.keystore-key-password` | Key password |
| `orcheng.client.auth.truststore-path` | Truststore for the authorization server TLS |
| `orcheng.client.auth.truststore-password` | Truststore password |

**Client assertion** (private-key JWT, nested under `auth.client-assertion`): `keystore-path`,
`keystore-password`, `keystore-key-alias`, `keystore-key-password`.

> The OAuth provider on this path is built with environment overrides **disabled**: the
> plain client's `ORCHENG_CLIENT_ID`, `ORCHENG_AUTHORIZATION_SERVER_URL`, … variables are
> not read here. Configure authentication through the properties above.

### Actuator

| Feature | Property | Description |
|---------|----------|-------------|
| Health indicator | `management.health.orcheng.enabled` (default `true`) | Contributes to the `/actuator/health` liveness/readiness groups as `orchengClient` |
| Metrics | — (always on when Micrometer is present) | Records client metrics through the `MeterRegistry` bean |

To include the client in health groups:

```yaml
management:
  endpoint:
    health:
      group:
        readiness:
          include: orchengClient
```

### Extending the client

| Bean | Effect |
|------|--------|
| `CredentialsProvider` | Replaces the auto-configured authentication |
| `ClientInterceptor` (any number) | Added to the gRPC channel |
| `AuthorizationMetadataProvider` | Supplies per-request authorization metadata |
| `AuthorizationTokenProvider` | Supplies per-request bearer tokens |
| `JobWorkerValueCustomizer` | Programmatic customization of every job worker before registration |
| `OrchengClientConfiguration` | Replace the whole client configuration bean |

## Usage notes

- **The gRPC address must be reachable at startup.** The starter performs an eager gateway
  discovery while creating the `OrchengClient` bean; with the placeholder default, startup
  fails with `Unable to discover any reachable gateway`.
- **Durations** use Spring Boot's `Duration` syntax (`10s`, `5m`, `500ms`); **sizes** use
  `DataSize` syntax (`4MB`, `16KB`).
- **Disable the client** (`orcheng.client.enabled=false`) in tests or in applications that
  only use the engine's model/DMN modules and should not open a channel.
- **Property key mismatch:** the plain client's `Properties` keys (e.g.
  `orcheng.client.gateway.grpc.address`) are a *different* naming scheme and do not apply
  here — this starter reads the keys in the tables above.
- **Annotated job workers** run on the shared job-worker executor
  (`execution-threads`); a blocking handler occupies a thread for its whole duration.

## License

Use under terms of the Mozilla Public License, Version 2.0 (see [LICENSE](../LICENSE)).
