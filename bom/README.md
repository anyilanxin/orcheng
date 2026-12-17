# BOMs

English | [简体中文](README.zh-CN.md)

Gradle `java-platform` bills of materials for the Orcheng stack. Import the one matching
your consumption face to get a consistent, tested set of versions.

| Module | Artifact | Curates versions for |
|--------|----------|----------------------|
| `dependency/` | `orcheng-dependency-bom` | All engine/client/connector artifacts plus their third-party dependencies |
| `client-sdk/` | `orcheng-client-sdk-bom` | The client SDK line (`orcheng-client`, `orcheng-client-spring-boot-starter`) |
| `connector-sdk/` | `orcheng-connector-sdk-bom` | The connector SDK line (runtime, SDK modules, out-of-the-box connectors) |

Usage (Maven):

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

Usage (Gradle):

```groovy
implementation platform("com.anyilanxin.orcheng:orcheng-dependency-bom:${orchengVersion}")
```

## License

Multi-licensed — see the top-level [licenses](../licenses/) directory.
