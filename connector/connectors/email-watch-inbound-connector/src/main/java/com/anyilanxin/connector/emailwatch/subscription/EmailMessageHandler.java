/*
 * Copyright camunda-community-hub contributors
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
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
package com.anyilanxin.connector.emailwatch.subscription;

import jakarta.mail.BodyPart;
import jakarta.mail.Message;
import jakarta.mail.MessagingException;
import jakarta.mail.Multipart;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class EmailMessageHandler {
  private static final Logger LOG = LoggerFactory.getLogger(EmailMessageHandler.class);

  public static void parseEmailAndSendtoCamunda(
      Message message, Consumer<EmailWatchServiceSubscriptionEvent> callback) {
    final EmailWatchServiceSubscriptionEvent ewsse;
    try {
      LOG.debug("From {}", Arrays.toString(message.getFrom()));
      LOG.debug("Reply to {}", Arrays.toString(message.getReplyTo()));
      LOG.debug("Subject {}", message.getSubject());

      Object[] emailBody = null;

      Object content = message.getContent();
      if (content instanceof String) {
        emailBody = new Object[] {content};
      } else if (content instanceof Multipart multiPart) {
        List<Object> parts = new ArrayList<>();

        for (int i = 0; i < multiPart.getCount(); i++) {
          BodyPart bodyPart = multiPart.getBodyPart(i);
          if (bodyPart.isMimeType("text/plain")) {
            parts.add(bodyPart.getContent());
          }

          if (bodyPart.isMimeType("multipart/alternative")) {
            Multipart subMulti = (Multipart) bodyPart.getContent();
            for (int z = 0; z < subMulti.getCount(); z++) {
              BodyPart subMultiBodyPart = subMulti.getBodyPart(z);
              if (subMultiBodyPart.isMimeType("text/plain")) {
                parts.add(subMultiBodyPart.getContent());
              }
            }
          }
        }
        emailBody = parts.toArray(Object[]::new);
      }

      ewsse =
          new EmailWatchServiceSubscriptionEvent(
              message.getFrom(), message.getReplyTo(), message.getSubject(), emailBody);
    } catch (MessagingException | IOException e) {
      LOG.error("Failed to parse email message", e);
      throw new IllegalStateException("Failed to parse email message", e);
    }

    try {
      callback.accept(ewsse);
    } catch (RuntimeException e) {
      LOG.error("Failed to correlate email event", e);
      throw e;
    }
  }
}
