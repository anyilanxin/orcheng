/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * Software distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.anyilanxin.connector.dingtalk;

import com.anyilanxin.connector.generator.java.annotation.FeelMode;
import com.anyilanxin.connector.generator.java.annotation.TemplateDiscriminatorProperty;
import com.anyilanxin.connector.generator.java.annotation.TemplateProperty;
import com.anyilanxin.connector.http.client.hostvalidator.VerifiedHost;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.util.List;

@JsonIgnoreProperties(ignoreUnknown = true)
public record DingTalkConnectorInput(
    @TemplateProperty(
            label = "DingTalk robot",
            description = "Webhook address of the group chat robot and its optional signing secret")
        @NotNull @Valid DingTalkAuthentication authentication,
    @TemplateProperty(label = "Message", description = "The message to send to the group")
        @NotNull @Valid Message message,
    @TemplateProperty(
            label = "At",
            description =
                "Mention specific users in text/markdown messages (ignored for link messages)")
        @Valid At at) {

  public record DingTalkAuthentication(
      @TemplateProperty(
              group = "authentication",
              label = "Webhook address",
              feel = FeelMode.optional,
              constraints = @TemplateProperty.PropertyConstraints(notEmpty = true),
              description =
                  "Full robot webhook address "
                      + "(https://oapi.dingtalk.com/robot/send?access_token=...); "
                      + "secret values can be referenced as secrets.MY_WEBHOOK")
          @NotBlank @VerifiedHost(isUri = true)
          String webhook,
      @TemplateProperty(
              group = "authentication",
              label = "Signing secret",
              feel = FeelMode.optional,
              description =
                  "The signing secret of robots using sign-based security; leave empty when the "
                      + "robot uses keyword or IP-whitelist security instead")
          String secret) {}

  @JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
  @JsonSubTypes({
    @JsonSubTypes.Type(value = Message.Text.class, name = Message.Text.TYPE),
    @JsonSubTypes.Type(value = Message.Markdown.class, name = Message.Markdown.TYPE),
    @JsonSubTypes.Type(value = Message.Link.class, name = Message.Link.TYPE)
  })
  @TemplateDiscriminatorProperty(
      label = "Message type",
      group = "message",
      name = "type",
      defaultValue = Message.Text.TYPE,
      description = "The kind of message to send")
  public sealed interface Message {
    record Text(
        @TemplateProperty(
                group = "message",
                label = "Content",
                constraints = @TemplateProperty.PropertyConstraints(notEmpty = true),
                description = "The message content; may reference process variables via FEEL")
            @NotBlank String content)
        implements Message {
      static final String TYPE = "text";
    }

    record Markdown(
        @TemplateProperty(
                group = "message",
                label = "Title",
                constraints = @TemplateProperty.PropertyConstraints(notEmpty = true),
                description = "The notification title shown in the session list")
            @NotBlank String title,
        @TemplateProperty(
                group = "message",
                label = "Markdown text",
                type = TemplateProperty.PropertyType.Text,
                constraints = @TemplateProperty.PropertyConstraints(notEmpty = true),
                description = "The markdown body of the message")
            @NotBlank String text)
        implements Message {
      static final String TYPE = "markdown";
    }

    record Link(
        // distinct template ids: Link shares the title/text field names with Markdown, and the
        // generator requires unique property ids across the subtypes of a sealed hierarchy
        @TemplateProperty(
                id = "linkTitle",
                group = "message",
                label = "Title",
                constraints = @TemplateProperty.PropertyConstraints(notEmpty = true),
                description = "The message title")
            @NotBlank String title,
        @TemplateProperty(
                id = "linkText",
                group = "message",
                label = "Text",
                constraints = @TemplateProperty.PropertyConstraints(notEmpty = true),
                description = "The message summary")
            @NotBlank String text,
        @TemplateProperty(
                group = "message",
                label = "Picture URL",
                feel = FeelMode.optional,
                description = "Optional picture shown with the message")
            String picUrl,
        @TemplateProperty(
                group = "message",
                label = "Message URL",
                feel = FeelMode.optional,
                description = "The address opened when the message is clicked")
            String messageUrl)
        implements Message {
      static final String TYPE = "link";
    }
  }

  public record At(
      @TemplateProperty(
              group = "at",
              label = "Mentioned mobile numbers",
              feel = FeelMode.optional,
              description = "Mobile numbers of users to mention")
          List<String> atMobiles,
      @TemplateProperty(
              group = "at",
              label = "Mentioned user ids",
              feel = FeelMode.optional,
              description = "DingTalk user ids of users to mention")
          List<String> atUserIds,
      @TemplateProperty(
              group = "at",
              label = "Mention everyone",
              description = "Mention all members of the group (@everyone)")
          Boolean isAtAll) {}
}
