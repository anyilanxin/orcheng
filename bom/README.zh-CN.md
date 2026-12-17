# BOM（物料清单）

[English](README.md) | 简体中文

Orcheng 技术栈的 Gradle `java-platform` 物料清单。按你的消费面导入对应的一份，
即可获得一致且经过验证的版本集合。

| 模块 | 构件 | 管理的版本范围 |
|------|------|---------------|
| `dependency/` | `orcheng-dependency-bom` | 全部引擎 / 客户端 / 连接器构件及其第三方依赖 |
| `client-sdk/` | `orcheng-client-sdk-bom` | 客户端 SDK 线（`orcheng-client`、`orcheng-client-spring-boot-starter`） |
| `connector-sdk/` | `orcheng-connector-sdk-bom` | 连接器 SDK 线（runtime、SDK 模块、开箱连接器） |

用法（Maven）：

```xml
<dependencyManagement>
  <dependencies>
    <dependency>
      <groupId>com.anyilanxin.orcheng</groupId>
      <artifactId>orcheng-dependency-bom</artifactId>
      <version>${orcheng.version}</version>
      <type>pom</type>
      <scope>import</scope>
    </dependency>
  </dependencies>
</dependencyManagement>
```

用法（Gradle）：

```groovy
implementation platform("com.anyilanxin.orcheng:orcheng-dependency-bom:${orchengVersion}")
```

## 许可

多许可仓库——见顶层 [licenses](../licenses/) 目录。
