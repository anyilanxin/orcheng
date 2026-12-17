# Example Application

English | [简体中文](README.zh-CN.md)

A cross-module example application wired against the engine through the
[`spring-boot-starter-client`](../clients/spring-boot-starter-client/README.md): an
OAuth2-style authorization service (the engine's operator-authorization counterpart) that
also demonstrates the client surface — process instances, variables, messages, user tasks.
`docs/bpmn/` holds sample diagrams to deploy and run.

## Notes

1. Deploying on Linux requires font libraries for the image captcha:
   `yum -y install fontconfig && fc-cache --force` — otherwise captcha generation fails.

OAuth2 schema script:

https://github.com/spring-projects/spring-security-oauth/blob/main/spring-security-oauth2/src/test/resources/schema.sql
