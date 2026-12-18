# orcheng-connectors 更改说明

[English](./CHANGES.md)

本目录的代码来源于 Camunda Connectors 仓库（connector SDK、运行时与开箱即用连接器）——凡未单独注明来源的内容均来自该仓库；来自其他项目的部分是例外，会在其所在目录单独附来源说明：

- 上游仓库：<https://github.com/camunda/connectors>
- 导入时的来源提交（含上游最后一次提交）：<https://github.com/camunda/connectors/commit/6bdd060a30968ce176bfaa15e55ab7f015fffbbb>
- 上游仓库的 fork 存档：<https://github.com/zxuanhong/connectors/commit/6bdd060a30968ce176bfaa15e55ab7f015fffbbb>

## 为什么 Fork

将项目导入本仓库一方面是为了日常维护方便，另一方面是为了后续可以自由修改与扩展——
按自身需要调整代码、加入自己的文件，而不受上游发布节奏的约束。

## 本仓库的更改

1. 导入时仅提取上游仓库根目录全部内容至本仓库 `connectors/` 目录：上游 Maven 工程结构
   （根 `pom.xml`、`parent/pom.xml`、Maven wrapper（`.mvn/`、`mvnw`）、`.github/` 工作流与
   QA 配置）原样保留；同时删除了所有 Camunda License 1.0 的文件。
2. 导入后的调整：文件协议头统一为标准 Apache 2.0 头并追加 anyilanxin 版权声明；删除了
   生成的 `element-templates/versioned/` 产物；统一代码风格；修正少量文档与版本引用。
3. **已裁剪为纯源码形态**：删除了上游 CI/QA（`.github/`、`.ci/`）、e2e 测试、上游文档、社区文件与
   Maven 根工程（根/parent `pom.xml`、Maven wrapper）；补充了 `LICENSE`、`licenses/`（Apache-2.0 /
   MPL-2.0）并更新了 `NOTICE`。
4. `connectors/` 仅作源码保留——不参与本仓库的 Gradle 统一构建，也不再以 Maven 构建（Maven 根工程已移除）。
5. **构建文件由 Maven 切换为 Gradle**：各模块目录均改为 `build.gradle`，依赖按原 `pom.xml` 翻译
   （内部 `io.camunda.connector` 构件映射为本地 `project(...)` 引用；版本取自本仓库 BOM 或按已删除的
   parent POM 显式锁定）；全部 `pom.xml` 已删除。`connectors/` 暂未纳入本仓库 Gradle 统一构建。
6. **目录更名为 `connector/` 并重新导入 HTTP 连接器族**：源码目录由 `connectors/` 更名为 `connector/`；
   重新导入上游 `http/http-base` 与 `http/rest`（`connector-http-json`）并配好 Gradle 构建文件
   （上游同级的 `polling`、`graphql` 模块未导入）。element-template-generator 各模块（`http-dsl`、
   `openapi-parser`、`postman-collections-parser`）原先指向外部的 `connector-http-base` 引用改为本地
   `:connector:connector-commons:http-base` 工程。
7. **`connectors/` 更名为 `connectos`**：连接器实现目录现为
   `connectos`——按方向（bound）组织的连接器实现集，与 connector-standards
   规范的模块命名（`xxx-inbound-connector` / `xxx-outbound-connector` /
   `xxx-inbound-outbound-connector`）呼应；`settings.gradle` 与 runtime-bundle 构建文件同步，
   Gradle 工程路径为 `:connector:connector-bounds:<模块>`。
8. **修复 runtime bundle 的连接器聚合**：`connector-runtime-bundle/build.gradle` 的聚合循环自
   Maven→Gradle 迁移起从未命中——工程引用被拼成 `:connector:connector:${name}` 且以 Groovy
   GString 与工程清单比较（GString 与 String 恒不等），bundle 从未真正携带连接器实现。现直接
   聚合全部 connector-bounds 模块（发布 POM 已验证）。

9. **element-template 生成器以 Maven 与 Gradle 双插件形态对外发布**（面向第三方连接器工程）：
   `maven-plugin` 模块随包附带手写的 `META-INF/maven/plugin.xml` 描述符（goal
   `generate-templates`，绑定 `process-classes` 阶段，坐标经构建期 token 模板注入——本仓不
   经 Maven 工具链生成描述符）；`gradle-plugin` 模块新增插件实现（插件 id
   `com.anyilanxin.kunpeng.element-template`，`elementTemplate` 扩展，显式执行任务
   `generateElementTemplates`；生成器运行时经插件自身发布坐标解析，版本在构建期烘焙进 jar），
   并额外发布 POM-only 的 plugin marker 制品（`<插件id>:<插件id>.gradle.plugin`）。两个插件均
   以最小外部 Maven / Gradle 工程实测验证，产物逐字节一致。发布构件集按插件 POM 传递依赖取
   闭包：`element-template-generator` 四模块（annotations、generator-core、maven-plugin、
   gradle-plugin）与 `connector-sdk:core`、`connector-commons:connector-object-mapper`、
   `connector-commons:connector-utils`、`connector-runtime:connector-feel`；上述模块声明
   `licenseType = 'apache'`（构建发布插件相应增补了 `apache` 分支，使 POM 协议声明与
   Apache 2.0 源码头一致）。对外接入指南见 `docs/element-template-generation.md`。

10. **全树包名前缀统一为 `com.anyilanxin.connector`** 并修整版权头：原 fork 层 `io.camunda.*`
   包（connector SDK、commons、runtime、element-template-generator，660+ 文件）与连接器实现包
   （`com.anyilanxin.kunpeng.connector.*`）统一收敛到单一前缀 `com.anyilanxin.connector.*`；
   物理目录、`META-INF/services` 文件名与内容、Gradle 插件描述符（`implementation-class`、
   runner `MAIN_CLASS`）、maven-plugin 描述符（`plugin.xml` 的 implementation/type）、Spring
   自动配置注册、bean validation 约束定义与树内 README 同步跟进。对外契约（连接器 type、
   element-template id）零触碰。版权头按来源如实修正：上游文件本身带
   camunda 版权行的保留该行并在其后追加 anyilanxin 行（共 29 个，含 rest 与 http-base 中此前
   一直漏加 anyilanxin 行的文件）；上游文件无版权头的（camunda-community-hub 社区贡献者代码）
   第一行写 `Copyright camunda-community-hub contributors`——**并非 camunda services GmbH 的
   代码**；原本完全无头的文件补完整 Apache 2.0 头。

11. **连接器 id/type 契约统一迁移到 `com.anyilanxin.connector` 命名空间，入站连接器模板改为注解生成**：
    connector-bounds 四模块的 element-template id 与运行时 type 全部改挂
    `com.anyilanxin.connector` 前缀（script `com.anyilanxin.connector:script-connector`、rest
    `com.anyilanxin.connector:http-json-v2` / `com.anyilanxin.connector:http-json:1`、email-watch
    `com.anyilanxin.connector:emailwatchserviceinbound:1`、file-watch
    `com.anyilanxin.connector:watchserviceinbound:1`），生成模板、versioned 历史快照与 hybrid 变体同步再生成。
    两个入站连接器的函数类补全了 `@ElementTemplate` 注解、属性类改造为带 `@TemplateProperty` 的 record 并
    以包装 record 适配 `inbound.*` 绑定约定——start/intermediate 模板改由 `kunpeng.element-template`
    Gradle 插件生成（含生成器自动派生的 activation、correlation 与输出映射分组），不再手写维护 JSON；
    运行时 `bindProperties` 经包装 record 解包。生成器产出的属性绑定类型同步迁移到 `kunpeng:`
    命名空间（`kunpeng:input`、`kunpeng:taskHeader`、`kunpeng:taskDefinition`、`kunpeng:property`、
    `kunpeng:linkedResource` 与消息订阅形态 `bpmn:Message#kunpeng:subscription#property`——绑定
    record 由 `ZeebeXxx` 更名 `KunpengXxx`）；所有生成模板（当前版、hybrid 与 versioned 快照）的
    `$schema` 引用改指 `@kunpeng-io/element-templates-json-schema` 包
    （`https://unpkg.com/@kunpeng-io/element-templates-json-schema/resources/schema.json`），
    validator 钉住该包版本（默认 `2026.11.1`，环境变量覆盖更名 `KUNPENG_TEMPLATE_SCHEMA_URL`），
    其绑定形态与版本一致性规则同步匹配 `kunpeng:` 绑定类型。

12. **运行时 starter 对齐引擎客户端并剥除 SaaS/cloud 残留**：健康指示器 override bean 更名
    `kunpengClientHealthIndicator`（旧 `zeebeClient` 名已对不上 client starter 的
    `@ConditionalOnMissingBean`，override 静默失效）；secret provider 条件键统一
    `kunpeng.connector.secretprovider.*`（此前条件键仍读 `camunda.` 前缀而 `@Value` 已是
    `kunpeng.`，开关配置不生效）；删除 SaaS 模式 `ClientMode`/`mode` 属性与 Console secret
    provider 全链（两 bean、六个类、测试与 `kunpeng.connector.secretprovider.console.*` 元数据）——
    本引擎无 SaaS console；运行时其余 `camunda.connector.*` 属性键（实例转发、broker 监控、
    hostname、虚拟线程）连同测试一并迁到 `kunpeng.connector.*`。starter（main+test）与运行时
    application 的 `application.properties` 转为 `application.yml`（健康组指向 `kunpengClient`）；
    文档与模板中的默认客户端接入地址改为引擎真实 gRPC 端口 `127.0.0.1:24108`（非上游 26500）。
    文档全面修正：运行时树/starter/application 三份 README 按本引擎重写（去上游 bundle/Docker/SaaS
    链接与死配置表、坐标换 `com.anyilanxin.kunpeng`），SDK/生成器 README 定点纠错，新增树级双语
    `connector/README(.zh-CN).md` 说明目录结构。

13. **运行时应用清除云日志残留**：删除 `logback-spring.xml`——其唯一的非默认分支是
    `connectors.log.appender=stackdriver` 门控的 GCP Stackdriver JSON 输出；删掉后应用走
    Spring Boot 标准控制台日志（与原默认分支产物一致）。`connector-runtime-application/
    build.gradle` 同步移除 `com.google.cloud:spring-cloud-gcp-logging` 与
    `org.codehaus.janino`（后者只服务于 logback 条件求值）。

14. **目录重构与 template-generator 插件 id（2026-12-11）**：连接器实现目录
    `connector-bounds/` → `connector/connectors/`；可运行应用挪到新目录 `connector/apps/`
    （`connector-runtime-application` 与新模块 `connector-bundle-application`）；模板工具链
    目录更名 `element-template-generator/` → `template-generator/`（模块 description 同步）；
    聚合制品模块 `connector-runtime-bundle` 删除（由 bundle application 取代）。插件 id 随新
    命名：仓内 buildSrc 插件 `kunpeng.element-template` 改名 `template-generator`，对外发布的
    Gradle 插件 id 改为 `com.anyilanxin.connector.template-generator`（marker 坐标随 id；主构件
    坐标 `com.anyilanxin.kunpeng:kunpeng-connector-element-template-gradle-plugin` 不变）；
    buildSrc 默认生成器工程路径指向 `:connector:template-generator:gradle-plugin`。

15. **`connector-bundle-application` 修复为聚合启动器**：该模块原由 runtime application 的
    拷贝拼成——description 与产物名写着 "Connector Runtime Application"，archive 名与 runtime
    application 的 `kunpeng-connector-runtime-application` 冲突。现改用 Spring Boot 插件，产出
    可执行 boot jar `kunpeng-connector-bundle-application-<版本>.jar`，聚合运行时 starter 与
    `connector/connectors/` 下全部连接器模块；`HealthCheckCommand` 迁入
    `com.anyilanxin.connector.bundle.healthcheck` 包并换本项目自有版权头；Dockerfile 按
    Gradle 构建产物重写（`build/libs/*.jar`、自家 main/健康检查类名、`connector` 用户组、去
    上游 Maven Central 下载注释与客户端环境变量残留），保留 `/opt/custom` 类路径挂载入口；
    删除上游 `example/` 目录；README 改写为聚合启动器说明（主类、boot jar、Docker 运行、
    端点与许可）。

16. **启动器目录更名（2026-12-12）**：`connector/apps/` 更名 `connector/application/`，与引擎的
    `engine/application/` 统一；两个启动器模块名不变，Gradle 工程路径变为
    `:connector:application:connector-runtime-application` 与
    `:connector:application:connector-bundle-application`。

## 版权与许可注意事项

- 上游项目以 Apache 2.0 协议发布。文件协议头已在原有版权之上追加了 anyilanxin 版权声明，
   请勿修改或删除。
- 新增文件的适用协议以各文件自身的 license header 与版权声明为准。
17. **工程路径去重与 fork 时代文档欠账清理（2026-12-13）**：连接器分组目录更名为 `sdk/`、`commons/`、`runtime/`
   （组内模块名不变——Gradle 以 group+name 标识工程，模块名必须全局唯一且自描述；若收敛为裸 `core`/`utils` 这类名字会跨组撞名并被冲突消解统一，任务图自环），两个启动器更名为
   `connector/application/runtime` 与 `connector/application/bundle`。随附清理：两个 Spring Boot starter 统一为
   `orcheng-connector-spring-boot-starter` / `orcheng-client-spring-boot-starter` 坐标；运行时应用的 Dockerfile
   按构建产物路径对齐 bundle 形态（去掉 Maven `target/`、`camunda` 用户、io.camunda 健康检查类与 sonatype 下载注释）；
   `example/` 目录改写为本仓镜像上的自包含打包示例。全树 README 欠账修复：指向 `apps/`、`pom.xml`、上游 `io/camunda`
   源码路径与上游兄弟连接器目录的死链或修正或移除，Maven 命令改 Gradle，REST 连接器仅 Camunda SaaS 可用的代理机制章节删除（fork 无代理模式）。


18. **本仓首个从零编写的连接器（2026-12-13）**：`connectors/dingtalk-outbound-connector`
   通过钉钉群机器人 webhook API 发送消息（text / markdown / link 三种消息类型、`at` @人段、
   `HmacSHA256` 加签安全设置）。全新实现、无上游来源；契约 id
   `com.anyilanxin.connector:dingtalk-message`（version 1），制品
   `orcheng-dingtalk-outbound-connector`，Apache 2.0，零外部依赖（JDK `HttpClient` +
   运行时供给的 `tools.jackson`）。详见其
   [CHANGES.zh-CN.md](connectors/dingtalk-outbound-connector/CHANGES.zh-CN.md)。

19. **对外 Gradle 插件 id 归入仓库 group 命名空间（2026-12-18）**：对外发布的
   template-generator 插件 id 由 `com.anyilanxin.connector.template-generator` 改为
   `com.anyilanxin.orcheng.template-generator`，插件 marker 随 id：
   `com.anyilanxin.orcheng.template-generator:com.anyilanxin.orcheng.template-generator.gradle.plugin`。
   marker 的 group 按 Gradle 插件解析约定恒等于插件 id（所有 plugins-DSL marker 同形态），
   无法字面等于仓库 group——但插件 id 已同其余发布坐标一样落在 `com.anyilanxin.orcheng.*` 之下：
   主构件 `com.anyilanxin.orcheng:orcheng-connector-element-template-gradle-plugin` 与 Maven
   mojo `com.anyilanxin.orcheng:orcheng-connector-element-template-maven-plugin` 本就如此、
   保持不变。旧坐标下已发布的 `2026.12.1-alpha3` marker 留存于私仓，由 `2026.12.1-alpha4` 取代。

20. **源码头与发布 POM 的协议对齐（2026-12-18）**：connector 树改为按文件定协议——
   上游文件保留其原始协议（绝大多数 Apache-2.0，含 Camunda 授予措辞变体，以及
   `http-base` 中少量残留的专有许可头），自研文件（单行 anyilanxin 版权：钉钉连接器、
   runtime/bundle 应用辅助类、gradle-plugin，及 connector-feel / connector-runtime-core
   的零星文件）一律 MPL-2.0 头——共转换 17 个头。全部发布模块按实际构成设
   `licenseType`：纯上游模块声明 Apache-2.0；混合模块（connector-feel、
   connector-runtime-core、connector-runtime-spring、template-generator gradle-plugin）
   声明 Apache-2.0 + MPL-2.0；纯自研的钉钉连接器声明 MPL-2.0。此前多数模块落进
   构建插件 AGPL-3.0 默认值、声明了错误协议。同日引擎侧：protocol 接口模块统一
   MPL-2.0、impl 模块统一 AGPL-3.0，broker-client / bpmn-execution 统一 AGPL-3.0，
   关系库 sink 统一 MPL-2.0，两个 BOM 补上 POM 协议块。

21. **删除协议冲突模块（2026-12-18）**：整体删除 `connector/commons/http-base`——其全部
   文件来自上游 Camunda License 1.0 专有许可代码（"Licensed under a proprietary
   license" 头），不能出现在本仓 Apache/MPL 发布面；若保留该模块，等于按 Apache-2.0
   的 POM 声明发布专有许可代码。`template-generator/http-dsl`、`openapi-parser`、
   `postman-collections-parser` 的依赖声明一并删除——三者源码引用了 `http.base` 类型，
   在下一笔变更以自研实现替换这些引用前暂时无法编译（预期中间态）。
   `rest-outbound-connector` 暂时移出构建（其 build.gradle 随模块一并删除，
   Gradle 模块发现与 bundle 聚合自动跳过）；下一笔变更将以自研 HTTP 客户端实现将其
   恢复，element-template 契约（`com.anyilanxin.connector:http-json-v2`）保持不变。
22. **http-base 删除后的 HTTP 域整体收拢（2026-12-18）**：`rest-outbound-connector`
   以自研执行层回归构建，element-template 契约不变
   （`com.anyilanxin.connector:http-json-v2`，再生成产物语义一致）。模板契约模型收进
   `http-client`：`HttpConnectorRequest`（认证判别式与各子型条件属性就地挂注解）与
   `HttpConnectorResult`（`@DataExample` 示例响应供 resultExpression tooltip）；
   `HttpExecutor` 是基于 Apache HttpClient 5 的新执行门面（不涉及任何 `http-base`
   类型）。认证 record 按 Upstream 行为基线补回 jakarta 校验注解（`@Valid` 级联、
   `@NotEmpty`）。URL 编码工具重写为按段 RFC 3986 编码器（各段解码-重判；裸 `+` 恒
   编码——query 出 `%20`、path 出 `%2B`）。两个 SSRF 防护模块
   （`host-ip-validator`、`host-ip-validator-annotation`）并入 `http-client` 的
   `http.client.hostvalidator` 包（与模块命名空间对齐，头为 Apache 2.0），原独立
   Gradle 模块删除；
   `http-client` 发布 POM 协议变为 `Apache-2.0, MPL-2.0`（上游 Apache 文件加自研
   MPL 文件）。google-http-client 依赖（仅被一个类使用）与无使用的 JDK HttpClient
   proxy 残支一并删除，HTTP 栈收敛为仅 Apache HttpClient 5。文件与方法命名刻意避开
   被删除专有模块的镜像。
