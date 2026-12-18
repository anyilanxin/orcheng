# BOMs

English | [简体中文](README.zh-CN.md)

Gradle `java-platform` bills of materials for the Orcheng stack: one BOM per consumption
face, each carrying a consistent, tested set of versions.

| Module | Artifact | Curates versions for | POM license |
|--------|----------|----------------------|-------------|
| `bom/` | `orcheng-bom` | The external consumption face: the client SDK line (`orcheng-client`, `orcheng-client-spring-boot-starter`) plus the engine's client-facing contract modules (sink API, protocol, BPMN common), on top of the bounded `io.grpc:grpc-bom` platform | Apache-2.0 + MPL-2.0 (the curated modules span both) |
| `dependency/` | `orcheng-dependency-bom` | Internal build alignment: every third-party version the repository builds against (spring, grpc, jackson, rocksdb, aeron, test stack, …) | AGPL-3.0 |

Usage (Maven) — external consumers import `orcheng-bom`:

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

Usage (Gradle):

```groovy
implementation platform("com.anyilanxin.orcheng:orcheng-bom:${orchengVersion}")
```

`orcheng-dependency-bom` is the repository's own version alignment and is not meant for
external import; consumers manage their spring/jackson/mybatis stacks themselves.

The former `orcheng-client-sdk-bom` and `orcheng-connector-sdk-bom` were consolidated
into `orcheng-bom` — reference the single BOM instead.

## License

Multi-licensed — see the top-level [licenses](../licenses/) directory.
