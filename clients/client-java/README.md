# Orcheng Client (`client-java`)

The Java client for the Orcheng engine: a typed API to deploy process models, create and
manage process instances, work on jobs and user tasks, and publish messages — plus a
built-in job worker runtime. It talks to the engine's **gateway** over gRPC.

- Artifact: `com.anyilanxin.orcheng:orcheng-client`
- License: Mozilla Public License 2.0
- Spring Boot users: prefer the [Spring Boot starter](../spring-boot-starter-client/README.md),
  which configures this client from `application.yml`.

## Quick start

```java
import com.anyilanxin.orcheng.client.OrchengClient;
import java.net.URI;

OrchengClient client = OrchengClient.newClientBuilder()
    .grpcAddress(URI.create("http://localhost:24108"))
    .build();

// ... use the client: client.newDeployCommand()..., client.newWorker()...

client.close();
```

The engine's gRPC endpoint is plaintext by default (`network.security` is disabled out of
the box), so a local or development engine takes an `http://` address.

## Configuration handbook

The client has **three configuration layers**, applied in this order:

| Priority | Layer | Applies to |
|----------|-------|-----------|
| 1 (highest) | Environment variables (`ORCHENG_*`) | `newClientBuilder()` only |
| 2 | Builder methods / `withProperties` | `newClientBuilder()` only |
| 3 (lowest) | Defaults | everywhere |

> **Spring Boot users:** the starter binds `orcheng.client.*` from `application.yml` and
> builds the client through its own configuration class, which does **not** run the
> environment-variable override step. In a Spring Boot application, configure the client
> with `orcheng.client.*` properties (any Spring Boot source: yaml, program arguments,
> system properties, relaxed-binding environment variables); the `ORCHENG_*` variables
> documented below are only read by the plain builder path.

### Connection

| Builder method | Default | Description |
|----------------|---------|-------------|
| `grpcAddress(URI)` | `https://0.0.0.0:24108` | gRPC address of a gateway. Must be an absolute URL including the scheme. **The default is a placeholder — set a reachable address.** |
| `applyEnvironmentVariableOverrides(boolean)` | `true` | Whether environment variables may override builder settings (see below) |
| `gatewayDiscover(Duration)` | `10s` | Period for refreshing the gateway list from the cluster. The first discovery fires immediately on channel startup |
| `gatewayLoadQuery(Duration)` | `10s` | Period for polling each gateway's active-connection count (used for load balancing). First poll fires immediately and whenever a new gateway is discovered |
| `keepAlive(Duration)` | `45s` | Interval between gRPC keep-alive PINGs |
| `defaultRequestTimeout(Duration)` | `10s` | Request timeout, unless a specific command sets its own |
| `maxMessageSize(int)` | `4 MB` | Maximum inbound gRPC message size |
| `maxMetadataSize(int)` | `16 KB` | Maximum inbound gRPC metadata size |

### Transport security (plaintext or TLS)

| `grpcAddress` scheme | Channel |
|----------------------|---------|
| `http://…`            | plaintext |
| `https://…`          | TLS |

In the plain builder, **the scheme decides**: an `https://` address opens a TLS channel, an
`http://` address opens a plaintext one. The following options tune the TLS side:

| Builder method / env var | Description |
|--------------------------|-------------|
| `usePlaintext()` / `ORCHENG_INSECURE_CONNECTION` | Forces a plaintext channel regardless of the scheme |
| `caCertificatePath(String)` / `ORCHENG_CA_CERTIFICATE_PATH` | Path to a root CA certificate used instead of the default trust store |
| `overrideAuthority(String)` / `ORCHENG_OVERRIDE_AUTHORITY` | Overrides the authority used for TLS virtual hosting / hostname verification. Does not change the host actually connected to |
| `withInterceptors(ClientInterceptor...)` | Custom gRPC client interceptors |

### Multi-tenancy

| Builder method | Default | Description |
|----------------|---------|-------------|
| `defaultTenantId(String)` | `<default>` | Tenant identifier used for tenant-aware commands when none is set |
| `defaultJobWorkerTenantIds(List<String>)` | `[<default>]` | Tenants a job worker is subscribed to |

### Request language

| Builder method | Default | Description |
|----------------|---------|-------------|
| `language(LanguageType)` | _none_ | When set, every gRPC call carries the `x-orcheng-language` header (`zh-CN`, `zh-TW`, `en`). Unset sends no header |

### Job worker defaults

These apply to every job worker created through `client.newWorker()` unless overridden per
worker.

| Builder method | Default | Description |
|----------------|---------|-------------|
| `numJobWorkerExecutionThreads(int)` | `1` | Thread pool size shared by all job workers |
| `defaultJobWorkerMaxJobsActive(int)` | `32` | Maximum jobs activated at once per worker |
| `defaultJobWorkerName(String)` | `default` | Worker name (used for metrics and streaming) |
| `defaultJobTimeout(Duration)` | `5m` | Job timeout: a job not completed in time is made available again |
| `defaultJobPollInterval(Duration)` | `100ms` | Polling interval in non-streaming mode |
| `defaultJobWorkerStreamEnabled(boolean)` | `false` | Streaming activation (`true`) vs. polling (`false`) |

Streaming is a client-wide default here; per-worker overrides (timeout, `max-retries`,
`fetch-variables`, …) are available through the worker builder steps and, in Spring Boot,
through `orcheng.client.worker.override.<type>.*`.

### Authentication

| Builder method | Description |
|----------------|-------------|
| `credentialsProvider(CredentialsProvider)` | Supplies the bearer token appended to every call. Without it the client connects anonymously |

`OAuthCredentialsProviderBuilder` builds an OIDC / OAuth2 provider (client credentials,
client assertion via keystore). If the environment defines both `ORCHENG_CLIENT_ID` and
`ORCHENG_CLIENT_SECRET`, a default OAuth credentials provider is created automatically when no
provider is set explicitly.

### Retries

| Builder method | Default | Description |
|----------------|---------|-------------|
| `useDefaultRetryPolicy(boolean)` | `false` | Whether to apply the client's default gRPC retry policy |

### `withProperties(Properties)`

Loads configuration from a `java.util.Properties` object. **Property names differ from the
Spring Boot keys** — use the `ClientProperties` constants:

| `ClientProperties` key | Maps to |
|------------------------|---------|
| `orcheng.client.gateway.grpc.address` | `grpcAddress` |
| `orcheng.client.gateway.discover` | `gatewayDiscover` (milliseconds) |
| `orcheng.client.gateway.loadQuery` | `gatewayLoadQuery` (milliseconds) |
| `orcheng.client.tenantId` | `defaultTenantId` |
| `orcheng.client.language` | `language` |
| `orcheng.client.worker.tenantIds` | `defaultJobWorkerTenantIds` (comma-separated) |
| `orcheng.client.worker.threads` | `numJobWorkerExecutionThreads` |
| `orcheng.client.worker.maxJobsActive` | `defaultJobWorkerMaxJobsActive` |
| `orcheng.client.worker.name` | `defaultJobWorkerName` |
| `orcheng.client.job.timeout` | `defaultJobTimeout` (milliseconds) |
| `orcheng.client.job.pollinterval` | `defaultJobPollInterval` (milliseconds) |
| `orcheng.client.requestTimeout` | `defaultRequestTimeout` (milliseconds) |
| `orcheng.client.security.plaintext` | `usePlaintext` |
| `orcheng.client.security.certpath` | `caCertificatePath` |
| `orcheng.client.keepalive` | `keepAlive` (milliseconds) |
| `orcheng.client.overrideauthority` | `overrideAuthority` |
| `orcheng.client.maxMessageSize` | `maxMessageSize` |
| `orcheng.client.maxMetadataSize` | `maxMetadataSize` |
| `orcheng.client.worker.stream.enabled` | `defaultJobWorkerStreamEnabled` |
| `orcheng.client.useDefaultRetryPolicy` | `useDefaultRetryPolicy` |
| `orcheng.client.applyEnvironmentVariableOverrides` | `applyEnvironmentVariableOverrides` |

> Durations in `Properties` are **milliseconds** (numeric); the Spring Boot starter accepts
> the richer `Duration` syntax (`10s`, `5m`) for the same concepts.

### Environment variables

Environment variables are read in `build()` **after** all builder calls, so they override
whatever was set through the builder or `withProperties`. Disable this with
`applyEnvironmentVariableOverrides(false)` when the application must fully control the
configuration (tests, or when another framework owns the settings).

| Variable | Overrides | Format |
|----------|-----------|--------|
| `ORCHENG_GRPC_ADDRESS` | `grpcAddress` | absolute URL |
| `ORCHENG_INSECURE_CONNECTION` | `usePlaintext` | `true` / `false` |
| `ORCHENG_CA_CERTIFICATE_PATH` | `caCertificatePath` | file path |
| `ORCHENG_KEEP_ALIVE` | `keepAlive` | milliseconds |
| `ORCHENG_OVERRIDE_AUTHORITY` | `overrideAuthority` | string |
| `ORCHENG_GATEWAY_DISCOVER` | `gatewayDiscover` | milliseconds |
| `ORCHENG_GATEWAY_LOAD_QUERY` | `gatewayLoadQuery` | milliseconds |
| `ORCHENG_DEFAULT_TENANT_ID` | `defaultTenantId` | string |
| `ORCHENG_DEFAULT_JOB_WORKER_TENANT_IDS` | `defaultJobWorkerTenantIds` | comma-separated |
| `ORCHENG_CLIENT_LANGUAGE` | `language` | language tag |
| `ORCHENG_CLIENT_USE_DEFAULT_RETRY_POLICY` | `useDefaultRetryPolicy` | `true` / `false` |
| `ORCHENG_CLIENT_WORKER_STREAM_ENABLED` | `defaultJobWorkerStreamEnabled` | `true` / `false` |

The constants `ORCHENG_REST_ADDRESS` and `ORCHENG_PREFER_REST` are **declared but not read**
by the builder — setting them has no effect on this client.

#### OAuth environment variables

Read by `OAuthCredentialsProviderBuilder` (and by the automatic default provider):

| Variable | Description |
|----------|-------------|
| `ORCHENG_CLIENT_ID` / `ORCHENG_CLIENT_SECRET` | Client credentials |
| `ORCHENG_AUTHORIZATION_SERVER_URL` | Token endpoint |
| `ORCHENG_TOKEN_AUDIENCE` | Requested audience |
| `ORCHENG_TOKEN_SCOPE` | Requested scope |
| `ORCHENG_TOKEN_RESOURCE` | Requested resource |
| `ORCHENG_SSL_CLIENT_KEYSTORE_PATH` | Client-assertion keystore (path) |
| `ORCHENG_SSL_CLIENT_KEYSTORE_SECRET` | Keystore password |
| `ORCHENG_SSL_CLIENT_KEYSTORE_KEY_SECRET` | Key password |
| `ORCHENG_SSL_CLIENT_TRUSTSTORE_PATH` | Truststore for the authorization server TLS |
| `ORCHENG_SSL_CLIENT_TRUSTSTORE_SECRET` | Truststore password |
| `ORCHENG_CLIENT_CONFIG_PATH` | Credentials cache file path |
| `ORCHENG_AUTH_CONNECT_TIMEOUT` / `ORCHENG_AUTH_READ_TIMEOUT` | Timeouts towards the authorization server |

## Usage notes

- **The client is thread-safe** and meant to be shared; create one per application and
  close it on shutdown (`client.close()`), otherwise job workers keep polling.
- **The gRPC address must be reachable at startup.** The client performs an eager gateway
  discovery when the channel starts; with the placeholder default it fails with
  `Unable to discover any reachable gateway`.
- **Job workers** are created with `client.newWorker().jobType("…").handler(handler).open()`.
  The handler runs on the shared job-worker executor (`numJobWorkerExecutionThreads`).
- **Tenant-aware commands** accept an explicit tenant: `command.tenantId("acme")`.
- **Errors** surface as `ClientException` subclasses — a rejected command is a
  `ClientStatusException` whose `status()` exposes the engine's error code; an internal
  client fault is an `InternalClientException`.
- **Gotchas**
  - The default gRPC address is a placeholder; always set `grpcAddress` explicitly.
  - The default request timeout (10 s) is hard-wired in the client and applies to every
    command that does not set its own timeout; a slow command must set `.requestTimeout(…)`
    on its command builder.
  - The `Properties` keys are **not** the Spring Boot keys; do not copy yaml keys into a
  properties file.
  - The automatic OAuth provider is only created when **both** `ORCHENG_CLIENT_ID` and
    `ORCHENG_CLIENT_SECRET` are defined — defining only one has no effect.
  - An idle job worker with streaming disabled polls every `pollInterval`; a small interval
  on many workers multiplies the load on the gateway.

## License

Use under terms of the Mozilla Public License, Version 2.0 (see [LICENSE](../LICENSE)).
