# Script Connector

[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)

A connector to evaluate scripts (i.e. script tasks) that are not written in FEEL. Scripts are
useful for prototyping, to do (simple) calculations, or creating/modifying variables.

## Usage

### Connector

The connector provides an [element template](element-templates/script-connector.json) that can
be used to configure it.

### Script languages

Available script languages are by default:

* [javascript](https://www.graalvm.org/) (GraalVM JS)
* [groovy](http://groovy-lang.org/)
* [mustache](http://mustache.github.io/mustache.5.html)
* [kotlin](https://kotlinlang.org/)

To register new script languages, you can use the `ScriptEngineFactory` to register any
JSR-223 compliant script engine.

If you want to provide a non-compliant implementation, you can use the
[`ScriptEvaluatorExtension`](src/main/java/com/anyilanxin/connector/script/spi/ScriptEvaluatorExtension.java)
SPI.

To register custom file extensions, you can use the
[`LanguageProviderExtension`](src/main/java/com/anyilanxin/connector/script/spi/LanguageProviderExtension.java)
SPI.

Configuration follows the [element template](element-templates/script-connector.json): the
worker registers for the type bound by `orcheng:taskDefinition` (default `script`), the script
itself (`script.language` / `script.embedded` / `script.resource`) is provided through the
`orcheng:input` bindings, and `resultVariable` / `resultExpression` / `errorExpression` are
`orcheng:taskHeader` bindings.

## Install

The connector ships as a jar (`orcheng-script-outbound-connector`) that joins a connector
runtime — either the runtime application with this jar on the classpath, or the bundle
application that aggregates every out-of-the-box connector:

```bash
./gradlew :connector:connectors:script-outbound-connector:jar
java -cp 'orcheng-connector-runtime-application-VERSION.jar:build/libs/orcheng-script-outbound-connector-VERSION.jar' \
    com.anyilanxin.connector.runtime.app.ConnectorRuntimeApplication
```

See the [runtime README](../../runtime/README.md) for the classpath approach and the
[bundle application](../../application/bundle) for the build-managed alternative.

## License

Use under terms of the [Apache License, Version 2.0](http://www.apache.org/licenses/LICENSE-2.0)
