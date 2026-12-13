# DingTalk Message Connector

[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)

A connector to send messages to a DingTalk group chat robot through its webhook API. It supports
the `text`, `markdown` and `link` message types and the `at` section (mentioning members by
mobile number / user id, or @everyone) for text and markdown messages.

## Usage

### Connector

The connector provides an [element template](element-templates/dingtalk-message-connector.json)
that can be used to configure it. Configuration follows the template: the worker registers for
the type bound by `orcheng:taskDefinition`
(`com.anyilanxin.connector:dingtalk-message:1`), the robot webhook and optional signing secret
(`authentication.webhook` / `authentication.secret`), the message
(`message.type` plus `message.content` / `message.title` / `message.text` /
`message.picUrl` / `message.messageUrl`) and the mentions (`at.atMobiles` / `at.atUserIds` /
`at.isAtAll`) are provided through `orcheng:input` bindings, and `resultVariable` /
`resultExpression` / `errorExpression` are `orcheng:taskHeader` bindings.

Webhook and secret values may reference secrets (e.g. `secrets.MY_WEBHOOK` /
`secrets.MY_SECRET`) — they are resolved by the connector runtime's secret provider before
binding, so the values never appear in the process definition.

### Robot security settings

- **Sign-based security**: fill in the `secret` input; each request is signed
  (`HmacSHA256` of `timestamp\nsecret`, Base64, URL-encoded) and the `timestamp`/`sign` query
  parameters are appended automatically.
- **Custom keyword / IP whitelist**: no client-side handling required; leave `secret` empty.

Note the robot webhook limits each robot to 20 messages per minute — exceeding it returns a
non-zero `errcode`, which the connector raises as a `ConnectorException` (`dingtalk:<errcode>`)
so the engine's job retry semantics apply.

## Install

The connector ships as a jar (`orcheng-dingtalk-outbound-connector`) that joins a connector
runtime — either the runtime application with this jar on the classpath, or the bundle
application that aggregates every out-of-the-box connector:

```bash
./gradlew :connector:connectors:dingtalk-outbound-connector:jar
java -cp 'orcheng-connector-runtime-application-VERSION.jar:build/libs/orcheng-dingtalk-outbound-connector-VERSION.jar' \
    com.anyilanxin.connector.runtime.app.ConnectorRuntimeApplication
```

See the [runtime README](../../runtime/README.md) for the classpath approach and the
[bundle application](../../application/bundle) for the build-managed alternative.

## License

Use under terms of the [Apache License, Version 2.0](http://www.apache.org/licenses/LICENSE-2.0)
