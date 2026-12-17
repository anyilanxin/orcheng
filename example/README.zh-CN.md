# 示例应用（Example）

[English](README.md) | 简体中文

跨模块示例应用，经 [`spring-boot-starter-client`](../clients/spring-boot-starter-client/README.zh-CN.md)
接入引擎：一个 OAuth2 形态的授权服务（对应引擎的操作者授权体系），同时演示客户端能力——
流程实例、变量、消息、用户任务。`docs/bpmn/` 放有可部署运行的示例流程图。

## 一、注意事项

1. 在 linux 中部署需要安装字体库：yum -y install fontconfig && fc-cache --force，否则图片验证码生成会报错。

oauth2 脚本：

https://github.com/spring-projects/spring-security-oauth/blob/main/spring-security-oauth2/src/test/resources/schema.sql
