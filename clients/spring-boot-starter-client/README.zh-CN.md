# Orcheng Spring Boot Starter（`spring-boot-starter-client`）

[Orcheng Java 客户端](../client-java/README.zh-CN.md)的 Spring Boot 自动配置：从 `application.yml`
创建并管理 `OrchengClient` bean，接入 Actuator（健康检查、Micrometer 指标），并提供注解驱动的
job worker 与部署。

- 构件坐标：`com.anyilanxin.orcheng:orcheng-client-spring-boot-starter`
- 许可证：Mozilla Public License 2.0

```xml
<dependency>
  <groupId>com.anyilanxin.orcheng</groupId>
  <artifactId>orcheng-client-spring-boot-starter</artifactId>
  <version>${orcheng.version}</version>
</dependency>
```

## 快速开始

```java
@SpringBootApplication
public class Application {
  public static void main(String[] args) {
    SpringApplication.run(Application.class, args);
  }

  @JobWorker(type = "payment")
  public void handlePayment(final JobClient client, final ActivatedJob job) {
    // ... 处理业务 ...
    client.newCompleteCommand(job).send();
  }
}
```

```yaml
orcheng:
  client:
    grpc-address: http://localhost:24108
```

所需配置仅此而已：启动时创建 `OrchengClient` bean，被注解的方法注册为 `payment` 类型的 job worker。

## 配置手册

全部属性位于 `orcheng.client` 前缀下，可通过**任意** Spring Boot 配置源设置——`application.yml`、
profile、启动参数（`--orcheng.client.grpc-address=…`）、JVM 系统属性
（`-Dorcheng.client.grpc-address=…`）或环境变量。

### 环境变量写法（松绑定）

Spring Boot 把环境变量映射到属性键的规则是：点 → 下划线、**去掉连字符**、字母大写。

| 属性 | 环境变量 |
|------|---------|
| `orcheng.client.grpc-address` | `ORCHENG_CLIENT_GRPCADDRESS` |
| `orcheng.client.plaintext` | `ORCHENG_CLIENT_PLAINTEXT` |
| `orcheng.client.worker.defaults.max-jobs-active` | `ORCHENG_CLIENT_WORKER_DEFAULTS_MAXJOBSACTIVE` |
| `orcheng.client.worker.override.payment.timeout` | `ORCHENG_CLIENT_WORKER_OVERRIDE_PAYMENT_TIMEOUT` |

写成 `ORCHENG_CLIENT_GRPC_ADDRESS` 会绑定到**另一个**键 `orcheng.client.grpc.address`——该键不存在，
设置被静默忽略。

> 纯客户端的 `ORCHENG_GRPC_ADDRESS`、`ORCHENG_INSECURE_CONNECTION` 等变量在这条路径上**不被读取**：
> starter 通过自己的配置类构建客户端，跳过了 builder 的环境变量覆盖步骤。请使用上面的松绑定名称。

### 顶层属性

| 属性 | 默认值 | 说明 |
|------|--------|------|
| `orcheng.client.enabled` | `true` | 总开关。`false` 时不创建客户端 bean |
| `orcheng.client.grpc-address` | `https://0.0.0.0:24108` | gateway 的 gRPC 地址，必须是带 scheme 的绝对 URL。**默认值是占位地址——必须设置为可达地址** |
| `orcheng.client.plaintext` | _未设置_ | 连接安全模式。未设置：按 `grpc-address` 的 scheme 推导；`true` 强制明文，`false` 强制 TLS |
| `orcheng.client.ca-certificate-path` | _无_ | 根 CA 证书路径，替代默认信任库 |
| `orcheng.client.override-authority` | _无_ | 覆盖 TLS 虚拟托管 / 主机名校验使用的 authority，不改变实际连接的主机 |
| `orcheng.client.gateway-discover` | `10s` | 向集群刷新 gateway 列表的周期；通道启动时执行首次发现 |
| `orcheng.client.gateway-load-query` | `10s` | 轮询各 gateway 活跃连接数的周期（负载均衡）。为 `null` 时取 builder 默认值 |
| `orcheng.client.keep-alive` | `45s` | gRPC keep-alive PING 的间隔 |
| `orcheng.client.request-timeout` | `10s` | 请求超时；命令自带超时时以命令为准 |
| `orcheng.client.max-message-size` | `4 MB` | gRPC 入站消息最大体积（`DataSize`，如 `4MB`、`16MB`） |
| `orcheng.client.max-metadata-size` | `16 KB` | gRPC 入站元数据最大体积（`DataSize`） |
| `orcheng.client.execution-threads` | `1` | 全部 job worker 共享的线程池大小 |
| `orcheng.client.prefer-rest-over-grpc` | `false` | 两种协议都支持的操作优先走 REST |
| `orcheng.client.tenant-id` | `<default>` | 租户感知命令未显式指定租户时使用的租户标识 |
| `orcheng.client.language` | _无_ | 请求语言标签（`zh-CN`、`zh-TW`、`en`）；设置后每次 gRPC 调用携带 `x-orcheng-language` 头 |
| `orcheng.client.deployment.enabled` | `true` | 是否启用 `@Deployment` 注解处理 |

### 传输加密（明文或 TLS）

| `grpc-address` 的 scheme | 通道 |
|-------------------------|------|
| `http://…`              | 明文（无 TLS） |
| `https://…`            | TLS |

引擎 gRPC 端点**默认明文**（gateway `network.security` 出厂关闭），因此本地或开发环境的引擎
使用 `http://…` 地址。gateway 启用 TLS 后使用 `https://…`，必要时配置 `ca-certificate-path`
（私有 CA）或 `override-authority`（主机名校验）。

`orcheng.client.plaintext` 覆盖自动推导——三态标志：**未设置跟随地址 scheme**、`true` 强制明文、
`false` 强制 TLS。

### job worker

worker 默认值对每个 job worker（注解式或编程式）生效，除非被覆盖。

| 属性 | 默认值 | 说明 |
|------|--------|------|
| `orcheng.client.worker.defaults.type` | _无_ | 默认 job 类型 |
| `orcheng.client.worker.defaults.name` | `default` | worker 名称（指标、流式激活） |
| `orcheng.client.worker.defaults.timeout` | `5m` | job 超时：超时未完成的 job 重新变为可激活 |
| `orcheng.client.worker.defaults.max-jobs-active` | `32` | 每个 worker 同时激活的 job 上限 |
| `orcheng.client.worker.defaults.request-timeout` | `10s` | 激活调用的请求超时 |
| `orcheng.client.worker.defaults.poll-interval` | `100ms` | 非流式模式下的轮询间隔 |
| `orcheng.client.worker.defaults.auto-complete` | `true` | handler 正常返回后自动完成 job |
| `orcheng.client.worker.defaults.fetch-variables` | _全部_ | 随 job 一起拉取的变量名（列表） |
| `orcheng.client.worker.defaults.force-fetch-all-variables` | `false` | 即使设置了 `fetch-variables` 也拉取全部变量 |
| `orcheng.client.worker.defaults.enabled` | `true` | worker 激活开关 |
| `orcheng.client.worker.defaults.tenant-ids` | `[<default>]` | worker 订阅的租户（逗号分隔列表） |
| `orcheng.client.worker.defaults.stream-enabled` | `false` | 流式激活（`true`）或轮询（`false`） |
| `orcheng.client.worker.defaults.stream-timeout` | `1h` | 流保持打开多久后重新建立 |
| `orcheng.client.worker.defaults.max-retries` | `-1` | job 的最大重试次数（`-1` = 引擎默认） |

**按类型覆盖**——以 job 类型为键，叠加在默认值之上：

```yaml
orcheng:
  client:
    worker:
      defaults:
        max-jobs-active: 32
      override:
        payment:                 # job 类型
          max-jobs-active: 8
          timeout: 30s
          fetch-variables: [orderId, amount]
```

`defaults` 下可用的每个属性，在 `override.<type>` 下同样可用。

### 注解

**`@JobWorker`**——把被注解的方法注册为 job worker。属性与 worker 属性一一对应；未设置的值
（`-1`、`""`、`false`）回落到 `orcheng.client.worker.*`：

| 属性 | 说明 |
|------|------|
| `type`（必填） | 订阅的 job 类型 |
| `name` | worker 名称 |
| `timeout` | job 超时，单位**毫秒** |
| `maxJobsActive` | 同时激活的 job 上限 |
| `requestTimeout` | 激活请求超时，单位**毫秒** |
| `pollInterval` | 轮询间隔，单位**毫秒** |
| `fetchVariables` | 要拉取的变量名 |
| `fetchAllVariables` | 拉取全部变量 |
| `autoComplete`（默认 `true`） | 正常返回后自动完成 job |
| `enabled`（默认 `true`） | 是否打开该 worker |
| `tenantIds`（默认 `<default>`） | 订阅的租户 |
| `streamEnabled` | 流式激活（仅限 gRPC 连接） |
| `streamTimeout`（默认 `3600000`） | 流超时，单位**毫秒** |
| `maxRetries`（默认 `-1`） | job 的最大重试次数 |

方法参数按类型 / 注解解析，顺序与声明一致：

| 参数 | 注入内容 |
|------|---------|
| `ActivatedJob` | 被激活的 job |
| `JobClient` | 用于完成 / 失败 job 的客户端 |
| `@Variable(name = "orderId") String orderId` | 单个变量，转换为参数类型 |
| `@VariablesAsType Order order` | 全部变量映射到 POJO |
| `@CustomHeaders Map<String, String>` | job 的自定义请求头 |

> `@Variable` **默认可选**：变量缺失时注入 `null` 而不是让 job 失败。handler 缺少该变量就无法
> 处理时，请声明 `@Variable(name = "…", optional = false)`。

**`@Deployment(resources = …)`**（类级注解）——应用启动时部署列出的资源，受
`orcheng.client.deployment.enabled` 控制。资源字符串使用 Spring 资源写法，支持 Ant 风格
classpath 模式：

```java
@Deployment(resources = "classpath*:processes/**/*.bpmn")
@SpringBootApplication
public class Application { … }
```

### 认证

| 属性 | 默认值 | 说明 |
|------|--------|------|
| `orcheng.client.auth.method` | _未设置_ → 匿名 | `none`（或未设置）、`oidc` 或 `basic`。**本客户端未实现 `basic`**，配置它会以 `IllegalStateException` 启动失败——请用 `oidc`、`none` 或自定义 `CredentialsProvider` bean |
| `orcheng.client.auth.credentials-cache-path` | `~/.orcheng/credentials` | 缓存已获取 token 的文件 |
| `orcheng.client.auth.connect-timeout` | `5s` | 连接 OAuth 提供方的超时 |
| `orcheng.client.auth.read-timeout` | `5s` | 读取 OAuth 提供方响应的超时 |

未设置或 `none` 时匿名连接。`oidc` 根据以下属性构建 OAuth2 凭据提供方（客户端凭据模式，或基于
keystore 的客户端断言）：

| 属性 | 说明 |
|------|------|
| `orcheng.client.auth.client-id` | 客户端 ID |
| `orcheng.client.auth.client-secret` | 客户端密钥 |
| `orcheng.client.auth.token-url` | token 端点 |
| `orcheng.client.auth.audience` | 请求的 audience |
| `orcheng.client.auth.scope` | 请求的 scope |
| `orcheng.client.auth.resource` | 请求的 resource |
| `orcheng.client.auth.keystore-path` | 访问授权服务器 TLS 用的 keystore（仅在文件存在时应用） |
| `orcheng.client.auth.keystore-password` | keystore 密码 |
| `orcheng.client.auth.keystore-key-password` | key 密码 |
| `orcheng.client.auth.truststore-path` | 访问授权服务器 TLS 用的 truststore |
| `orcheng.client.auth.truststore-password` | truststore 密码 |

**客户端断言**（private-key JWT，嵌套于 `auth.client-assertion`）：`keystore-path`、
`keystore-password`、`keystore-key-alias`、`keystore-key-password`。

> 这条路径上的 OAuth 提供方在构建时**关闭**了环境变量覆盖：纯客户端的 `ORCHENG_CLIENT_ID`、
> `ORCHENG_AUTHORIZATION_SERVER_URL` 等变量在此不被读取。请通过上述属性配置认证。

### Actuator

| 功能 | 属性 | 说明 |
|------|------|------|
| 健康指标 | `management.health.orcheng.enabled`（默认 `true`） | 以 `orchengClient` 纳入 `/actuator/health` 的存活 / 就绪分组 |
| 指标 | —（存在 Micrometer 时始终开启） | 通过 `MeterRegistry` bean 记录客户端指标 |

把客户端纳入健康分组：

```yaml
management:
  endpoint:
    health:
      group:
        readiness:
          include: orchengClient
```

### 扩展客户端

| bean | 作用 |
|------|------|
| `CredentialsProvider` | 替换自动配置的认证 |
| `ClientInterceptor`（可有多个） | 加入 gRPC 通道 |
| `AuthorizationMetadataProvider` | 为每次请求提供授权元数据 |
| `AuthorizationTokenProvider` | 为每次请求提供 bearer token |
| `JobWorkerValueCustomizer` | 注册前对每个 job worker 做编程式定制 |
| `OrchengClientConfiguration` | 整体替换客户端配置 bean |

## 使用须知

- **gRPC 地址在启动时必须可达。** starter 创建 `OrchengClient` bean 时会急切执行 gateway 发现；
  使用占位默认值会以 `Unable to discover any reachable gateway` 启动失败。
- **时长**使用 Spring Boot 的 `Duration` 写法（`10s`、`5m`、`500ms`）；**体积**使用 `DataSize`
  写法（`4MB`、`16KB`）。
- **禁用客户端**（`orcheng.client.enabled=false`）：测试中，或只用引擎的模型 / DMN 模块、不应
  建立通道的应用。
- **属性键不要混用**：纯客户端的 `Properties` 键（如 `orcheng.client.gateway.grpc.address`）是
  *另一套*命名，在这里不生效——starter 读取的是上面表格中的键。
- **注解式 job worker** 运行在共享的 job-worker 执行器（`execution-threads`）上；阻塞式 handler
  会在其整个执行期间占用一个线程。

## 许可证

依据 Mozilla Public License, Version 2.0 使用（见 [LICENSE](../LICENSE)）。
