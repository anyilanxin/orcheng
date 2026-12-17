# Orcheng 客户端（`client-java`）

Orcheng 引擎的 Java 客户端：提供类型化 API，用于部署流程模型、创建与管理流程实例、
处理 job 与用户任务、发布消息，并内建 job worker 运行时。客户端通过 gRPC 连接引擎的
**gateway**。

- 构件坐标：`com.anyilanxin.orcheng:orcheng-client`
- 许可证：Mozilla Public License 2.0
- Spring Boot 用户：建议直接使用 [Spring Boot starter](../spring-boot-starter-client/README.zh-CN.md)，
  它从 `application.yml` 完成客户端配置。

## 快速开始

```java
import com.anyilanxin.orcheng.client.OrchengClient;
import java.net.URI;

OrchengClient client = OrchengClient.newClientBuilder()
    .grpcAddress(URI.create("http://localhost:24108"))
    .build();

// ... 使用客户端：client.newDeployCommand()...、client.newWorker()...

client.close();
```

引擎 gRPC 端点默认**明文**（`network.security` 出厂关闭），因此本地或开发环境的引擎
使用 `http://` 地址。

## 配置手册

客户端有**三层配置**，按以下顺序生效：

| 优先级 | 层 | 作用范围 |
|--------|----|---------|
| 1（最高） | 环境变量（`ORCHENG_*`） | 仅 `newClientBuilder()` 路径 |
| 2 | builder 方法 / `withProperties` | 仅 `newClientBuilder()` 路径 |
| 3（最低） | 默认值 | 全部 |

> **Spring Boot 用户注意**：starter 绑定 `application.yml` 中的 `orcheng.client.*`，并通过
> 自己的配置类构建客户端，**不会执行**环境变量覆盖这一步。在 Spring Boot 应用里请用
> `orcheng.client.*` 属性配置（任意 Spring Boot 配置源：yaml、启动参数、系统属性、
> 松绑定环境变量）；下文列出的 `ORCHENG_*` 变量只在纯 builder 路径被读取。

### 连接

| builder 方法 | 默认值 | 说明 |
|--------------|--------|------|
| `grpcAddress(URI)` | `https://0.0.0.0:24108` | gateway 的 gRPC 地址，必须是带 scheme 的绝对 URL。**默认值是占位地址——必须设置为可达地址** |
| `applyEnvironmentVariableOverrides(boolean)` | `true` | 是否允许环境变量覆盖 builder 设置（见下文） |
| `gatewayDiscover(Duration)` | `10s` | 向集群刷新 gateway 列表的周期。通道启动时立即执行首次发现 |
| `gatewayLoadQuery(Duration)` | `10s` | 轮询各 gateway 活跃连接数的周期（用于负载均衡）。首次轮询立即执行，且每发现新 gateway 都会再执行 |
| `keepAlive(Duration)` | `45s` | gRPC keep-alive PING 的间隔 |
| `defaultRequestTimeout(Duration)` | `10s` | 请求超时；具体命令自带超时时以命令为准 |
| `maxMessageSize(int)` | `4 MB` | gRPC 入站消息最大体积 |
| `maxMetadataSize(int)` | `16 KB` | gRPC 入站元数据最大体积 |

### 传输加密（明文或 TLS）

| `grpcAddress` 的 scheme | 通道 |
|-------------------------|------|
| `http://…`              | 明文 |
| `https://…`            | TLS |

在纯 builder 路径上**由 scheme 决定**：`https://` 地址建立 TLS 通道，`http://` 地址建立
明文通道。以下选项用于调整 TLS 侧：

| builder 方法 / 环境变量 | 说明 |
|-------------------------|------|
| `usePlaintext()` / `ORCHENG_INSECURE_CONNECTION` | 强制明文通道，忽略 scheme |
| `caCertificatePath(String)` / `ORCHENG_CA_CERTIFICATE_PATH` | 根 CA 证书路径，替代默认信任库 |
| `overrideAuthority(String)` / `ORCHENG_OVERRIDE_AUTHORITY` | 覆盖 TLS 虚拟托管 / 主机名校验使用的 authority，不改变实际连接的主机 |
| `withInterceptors(ClientInterceptor...)` | 自定义 gRPC 客户端拦截器 |

### 多租户

| builder 方法 | 默认值 | 说明 |
|--------------|--------|------|
| `defaultTenantId(String)` | `<default>` | 租户感知命令未显式指定租户时使用的租户标识 |
| `defaultJobWorkerTenantIds(List<String>)` | `[<default>]` | job worker 订阅的租户列表 |

### 请求语言

| builder 方法 | 默认值 | 说明 |
|--------------|--------|------|
| `language(LanguageType)` | _无_ | 设置后每次 gRPC 调用自动携带 `x-orcheng-language` 头（`zh-CN`、`zh-TW`、`en`）；未设置不发头 |

### job worker 默认值

通过 `client.newWorker()` 创建的每个 job worker 默认沿用以下设置，除非按 worker 单独覆盖。

| builder 方法 | 默认值 | 说明 |
|--------------|--------|------|
| `numJobWorkerExecutionThreads(int)` | `1` | 全部 job worker 共享的线程池大小 |
| `defaultJobWorkerMaxJobsActive(int)` | `32` | 每个 worker 同时激活的 job 上限 |
| `defaultJobWorkerName(String)` | `default` | worker 名称（用于指标与流式激活） |
| `defaultJobTimeout(Duration)` | `5m` | job 超时：超时未完成的 job 重新变为可激活 |
| `defaultJobPollInterval(Duration)` | `100ms` | 非流式模式下的轮询间隔 |
| `defaultJobWorkerStreamEnabled(boolean)` | `false` | 流式激活（`true`）或轮询（`false`） |

流式开关在此处是客户端级默认；按 worker 的覆盖（超时、`max-retries`、`fetch-variables` 等）
可通过 worker builder 步骤设置，在 Spring Boot 下则通过 `orcheng.client.worker.override.<type>.*`。

### 认证

| builder 方法 | 说明 |
|--------------|------|
| `credentialsProvider(CredentialsProvider)` | 为每次调用附加 bearer token。未设置时客户端匿名连接 |

`OAuthCredentialsProviderBuilder` 用于构建 OIDC / OAuth2 凭据提供方（客户端凭据模式、
基于 keystore 的客户端断言）。若环境同时定义了 `ORCHENG_CLIENT_ID` 与
`ORCHENG_CLIENT_SECRET`，在未显式设置凭据提供方时会自动创建默认的 OAuth 凭据提供方。

### 重试

| builder 方法 | 默认值 | 说明 |
|--------------|--------|------|
| `useDefaultRetryPolicy(boolean)` | `false` | 是否应用客户端默认的 gRPC 重试策略 |

### `withProperties(Properties)`

从 `java.util.Properties` 对象加载配置。**属性名与 Spring Boot 的键不同**——请使用
`ClientProperties` 常量：

| `ClientProperties` 键 | 对应 |
|-----------------------|------|
| `orcheng.client.gateway.grpc.address` | `grpcAddress` |
| `orcheng.client.gateway.discover` | `gatewayDiscover`（毫秒） |
| `orcheng.client.gateway.loadQuery` | `gatewayLoadQuery`（毫秒） |
| `orcheng.client.tenantId` | `defaultTenantId` |
| `orcheng.client.language` | `language` |
| `orcheng.client.worker.tenantIds` | `defaultJobWorkerTenantIds`（逗号分隔） |
| `orcheng.client.worker.threads` | `numJobWorkerExecutionThreads` |
| `orcheng.client.worker.maxJobsActive` | `defaultJobWorkerMaxJobsActive` |
| `orcheng.client.worker.name` | `defaultJobWorkerName` |
| `orcheng.client.job.timeout` | `defaultJobTimeout`（毫秒） |
| `orcheng.client.job.pollinterval` | `defaultJobPollInterval`（毫秒） |
| `orcheng.client.requestTimeout` | `defaultRequestTimeout`（毫秒） |
| `orcheng.client.security.plaintext` | `usePlaintext` |
| `orcheng.client.security.certpath` | `caCertificatePath` |
| `orcheng.client.keepalive` | `keepAlive`（毫秒） |
| `orcheng.client.overrideauthority` | `overrideAuthority` |
| `orcheng.client.maxMessageSize` | `maxMessageSize` |
| `orcheng.client.maxMetadataSize` | `maxMetadataSize` |
| `orcheng.client.worker.stream.enabled` | `defaultJobWorkerStreamEnabled` |
| `orcheng.client.useDefaultRetryPolicy` | `useDefaultRetryPolicy` |
| `orcheng.client.applyEnvironmentVariableOverrides` | `applyEnvironmentVariableOverrides` |

> `Properties` 中的时长一律是**毫秒**（数值）；Spring Boot starter 对同一概念接受更丰富的
> `Duration` 写法（`10s`、`5m`）。

### 环境变量

环境变量在 `build()` 中读取，**晚于**全部 builder 调用，因此会覆盖通过 builder 或
`withProperties` 设置的任何值。当应用需要完全掌控配置时（测试，或由其他框架接管配置），
用 `applyEnvironmentVariableOverrides(false)` 关闭。

| 变量 | 覆盖项 | 格式 |
|------|--------|------|
| `ORCHENG_GRPC_ADDRESS` | `grpcAddress` | 绝对 URL |
| `ORCHENG_INSECURE_CONNECTION` | `usePlaintext` | `true` / `false` |
| `ORCHENG_CA_CERTIFICATE_PATH` | `caCertificatePath` | 文件路径 |
| `ORCHENG_KEEP_ALIVE` | `keepAlive` | 毫秒 |
| `ORCHENG_OVERRIDE_AUTHORITY` | `overrideAuthority` | 字符串 |
| `ORCHENG_GATEWAY_DISCOVER` | `gatewayDiscover` | 毫秒 |
| `ORCHENG_GATEWAY_LOAD_QUERY` | `gatewayLoadQuery` | 毫秒 |
| `ORCHENG_DEFAULT_TENANT_ID` | `defaultTenantId` | 字符串 |
| `ORCHENG_DEFAULT_JOB_WORKER_TENANT_IDS` | `defaultJobWorkerTenantIds` | 逗号分隔 |
| `ORCHENG_CLIENT_LANGUAGE` | `language` | 语言标签 |
| `ORCHENG_CLIENT_USE_DEFAULT_RETRY_POLICY` | `useDefaultRetryPolicy` | `true` / `false` |
| `ORCHENG_CLIENT_WORKER_STREAM_ENABLED` | `defaultJobWorkerStreamEnabled` | `true` / `false` |

常量 `ORCHENG_REST_ADDRESS` 与 `ORCHENG_PREFER_REST` **已声明但 builder 不读取**——
设置它们对本客户端没有效果。

#### OAuth 环境变量

由 `OAuthCredentialsProviderBuilder`（以及自动创建的默认提供方）读取：

| 变量 | 说明 |
|------|------|
| `ORCHENG_CLIENT_ID` / `ORCHENG_CLIENT_SECRET` | 客户端凭据 |
| `ORCHENG_AUTHORIZATION_SERVER_URL` | token 端点 |
| `ORCHENG_TOKEN_AUDIENCE` | 请求的 audience |
| `ORCHENG_TOKEN_SCOPE` | 请求的 scope |
| `ORCHENG_TOKEN_RESOURCE` | 请求的 resource |
| `ORCHENG_SSL_CLIENT_KEYSTORE_PATH` | 客户端断言 keystore（路径） |
| `ORCHENG_SSL_CLIENT_KEYSTORE_SECRET` | keystore 密码 |
| `ORCHENG_SSL_CLIENT_KEYSTORE_KEY_SECRET` | key 密码 |
| `ORCHENG_SSL_CLIENT_TRUSTSTORE_PATH` | 访问授权服务器 TLS 用的 truststore |
| `ORCHENG_SSL_CLIENT_TRUSTSTORE_SECRET` | truststore 密码 |
| `ORCHENG_CLIENT_CONFIG_PATH` | 凭据缓存文件路径 |
| `ORCHENG_AUTH_CONNECT_TIMEOUT` / `ORCHENG_AUTH_READ_TIMEOUT` | 访问授权服务器的超时 |

## 使用须知

- **客户端线程安全**，应在应用内共享：每个应用创建一个实例，关闭时调用 `client.close()`，
  否则 job worker 会持续轮询。
- **gRPC 地址在启动时必须可达。** 通道启动时客户端会急切执行 gateway 发现；使用占位默认值
  会以 `Unable to discover any reachable gateway` 失败。
- **job worker** 通过 `client.newWorker().jobType("…").handler(handler).open()` 创建。
  handler 在共享的 job-worker 执行器（`numJobWorkerExecutionThreads`）上运行。
- **租户感知命令**可显式指定租户：`command.tenantId("acme")`。
- **错误**以 `ClientException` 子类抛出——命令被拒是 `ClientStatusException`，其 `status()`
  暴露引擎错误码；客户端内部故障是 `InternalClientException`。
- **常见陷阱**
  - 默认 gRPC 地址是占位值，务必显式设置 `grpcAddress`。
  - 默认请求超时（10 秒）对每个未自带超时的命令生效；慢命令需在其 command builder 上
    调用 `.requestTimeout(…)`。
  - `Properties` 键**不是** Spring Boot 的键，不要把 yaml 键抄进 properties 文件。
  - 自动 OAuth 提供方只在 `ORCHENG_CLIENT_ID` 与 `ORCHENG_CLIENT_SECRET` **同时**定义时
    才创建——只定义其中一个没有效果。
  - 关闭流式激活的空闲 job worker 每 `pollInterval` 轮询一次；worker 数量多而间隔小，
    会成倍放大 gateway 负载。

## 许可证

依据 Mozilla Public License, Version 2.0 使用（见 [LICENSE](../LICENSE)）。
