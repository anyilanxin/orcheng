# orcheng-dingtalk-outbound-connector 变更说明

[English](./CHANGES.md)

本目录为**本仓全新编写的新实现**——没有上游来源。新增目的：通过钉钉群自定义机器人的
webhook API 向群聊发送消息。

## 范围

- 模块 `connectors/dingtalk-outbound-connector`（Gradle 工程
  `:connector:connectors:dingtalk-outbound-connector`），制品
  `orcheng-dingtalk-outbound-connector`，Apache 2.0。
- 连接器契约：`@OutboundConnector` type / `@ElementTemplate` id
  `com.anyilanxin.connector:dingtalk-message`，version 1。
- 函数类 `com.anyilanxin.connector.dingtalk.outbound.DingTalkOutboundFunction`，经
  `META-INF/services` 注册；支撑类在基础包 `com.anyilanxin.connector.dingtalk`
  （`DingTalkConnectorInput`、`DingTalkMessageSender`、`DingTalkSigner`、`DingTalkResponse`）。
- 消息类型：`text`、`markdown`、`link`（机器人 webhook API 支持的形态）；`at` 段
  （atMobiles / atUserIds / isAtAll）作用于 text 与 markdown。
- 安全设置：加签机器人通过可选的 `secret` 输入支持（`timestamp\nsecret` 做 HmacSHA256 →
  Base64 → URL 编码，追加 `&timestamp=…&sign=…`）；自定义关键词与 IP 白名单机器人无需额外
  处理。webhook 与 secret 取值可引用密钥（如 `secrets.MY_WEBHOOK`）——绑定前由连接器运行时
  的 secret provider 解析。
- element 模板由 `template-generator` Gradle 插件生成
  （`element-templates/dingtalk-message-connector.json`）；`Link` 子类型使用
  `linkTitle`/`linkText` 模板属性 id 以在 sealed 消息层级内保持唯一（绑定仍为
  `message.title` / `message.text`）。
- 零外部依赖：HTTP 走 JDK `HttpClient`，JSON 走运行时供给的 `tools.jackson`（compileOnly）。

## 测试

- `DingTalkSignerTest` —— 加签算法黄金向量与确定性。
- `DingTalkConnectorInputTest` —— 变量绑定反序列化（判别字段、at 段、未知属性）。
- `DingTalkMessageSenderTest` —— 请求形态、加签 query、错误码映射（本地 HTTP 桩）。

## 2026-12-13：图标更换

占位闪电图标更换为钉钉风格图形（`#59ADF8`）；element 模板已随新内嵌图标重新生成。
