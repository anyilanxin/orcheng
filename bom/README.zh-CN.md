# BOM（物料清单）

[English](README.md) | 简体中文

Orcheng 技术栈的 Gradle `java-platform` 物料清单：一个消费面一份 BOM，
各自携带一致且经过验证的版本集合。

| 模块 | 构件 | 管理的版本范围 | POM 协议 |
|------|------|---------------|----------|
| `bom/` | `orcheng-bom` | 对外消费面：客户端 SDK 线（`orcheng-client`、`orcheng-client-spring-boot-starter`）+ 引擎对外契约模块（sink API、protocol、BPMN common），叠加有界的 `io.grpc:grpc-bom` 平台 | Apache-2.0 + MPL-2.0（约束的模块横跨两协议） |
| `dependency/` | `orcheng-dependency-bom` | 仓内构建对齐：仓库构建所依赖的全部第三方版本（spring、grpc、jackson、rocksdb、aeron、测试栈……） | AGPL-3.0 |

用法（Maven）——外部消费者导入 `orcheng-bom`：

```xml
<dependencyManagement>
  <dependencies>
    <dependency>
      <groupId>com.anyilanxin.orcheng</groupId>
      <artifactId>orcheng-bom</artifactId>
      <version>${orcheng.version}</version>
      <type>pom</type>
      <scope>import</scope>
    </dependency>
  </dependencies>
</dependencyManagement>
```

用法（Gradle）：

```groovy
implementation platform("com.anyilanxin.orcheng:orcheng-bom:${orchengVersion}")
```

`orcheng-dependency-bom` 是仓库自身的版本对齐，不供外部导入；
外部消费者的 spring/jackson/mybatis 栈自行管理。

原 `orcheng-client-sdk-bom` 与 `orcheng-connector-sdk-bom` 已收拢为
`orcheng-bom`——请改为引用这一份 BOM。

## 许可

多许可仓库——见顶层 [licenses](../licenses/) 目录。
