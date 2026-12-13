/*
 * Copyright © 2026 anyilanxin zxh (anyilanxin@aliyun.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.anyilanxin.connector.dingtalk;

import static org.assertj.core.api.Assertions.assertThat;

import com.anyilanxin.connector.dingtalk.DingTalkConnectorInput.At;
import com.anyilanxin.connector.dingtalk.DingTalkConnectorInput.DingTalkAuthentication;
import com.anyilanxin.connector.dingtalk.DingTalkConnectorInput.Message;
import java.util.List;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/** Verifies the input model deserialization used by the variable binding path. */
class DingTalkConnectorInputTest {

  private final JsonMapper jsonMapper = JsonMapper.builder().build();

  @Test
  void bindsMarkdownMessageWithAtAndIgnoresUnknownProperties() {
    final DingTalkConnectorInput input =
        jsonMapper.readValue(
            """
            {
              "authentication": {
                "webhook": "https://oapi.dingtalk.com/robot/send?access_token=token",
                "secret": "SEC123"
              },
              "message": {"type": "markdown", "title": "deploy", "text": "# deployed"},
              "at": {"atMobiles": ["13800138000"], "isAtAll": true},
              "unknownField": "ignored"
            }
            """,
            DingTalkConnectorInput.class);

    assertThat(input.authentication())
        .isEqualTo(
            new DingTalkAuthentication(
                "https://oapi.dingtalk.com/robot/send?access_token=token", "SEC123"));
    assertThat(input.message()).isEqualTo(new Message.Markdown("deploy", "# deployed"));
    assertThat(input.at())
        .isEqualTo(new At(List.of("13800138000"), null, true));
  }

  @Test
  void bindsTextMessageWithoutAt() {
    final DingTalkConnectorInput input =
        jsonMapper.readValue(
            """
            {
              "authentication": {"webhook": "https://oapi.dingtalk.com/robot/send?access_token=x"},
              "message": {"type": "text", "content": "hello"}
            }
            """,
            DingTalkConnectorInput.class);

    assertThat(input.authentication().secret()).isNull();
    assertThat(input.message()).isEqualTo(new Message.Text("hello"));
    assertThat(input.at()).isNull();
  }

  @Test
  void bindsLinkMessage() {
    final DingTalkConnectorInput input =
        jsonMapper.readValue(
            """
            {
              "authentication": {"webhook": "https://oapi.dingtalk.com/robot/send?access_token=x"},
              "message": {
                "type": "link",
                "title": "release",
                "text": "published",
                "picUrl": "https://example.com/p.png",
                "messageUrl": "https://example.com/release"
              }
            }
            """,
            DingTalkConnectorInput.class);

    assertThat(input.message())
        .isEqualTo(
            new Message.Link(
                "release", "published", "https://example.com/p.png", "https://example.com/release"));
  }
}
