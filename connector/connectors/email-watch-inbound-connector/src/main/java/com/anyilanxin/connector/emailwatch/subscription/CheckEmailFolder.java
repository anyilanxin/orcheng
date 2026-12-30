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

import jakarta.mail.*;
import jakarta.mail.search.FlagTerm;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class CheckEmailFolder {

  private static final Logger LOG = LoggerFactory.getLogger(CheckEmailFolder.class);

  public static void searchForUnreadEmails(
      Folder imapFolder, Consumer<EmailWatchServiceSubscriptionEvent> callback) {
    try {
      Message[] messages = imapFolder.search(new FlagTerm(new Flags(Flags.Flag.SEEN), false));
      List<Message> processed = new ArrayList<>(messages.length);
      // Process each unseen email; only mark SEEN if correlation succeeds
      for (Message message : messages) {
        try {
          LOG.info(
              "New unread email on connector startup: {} from {}",
              message.getSubject(),
              Arrays.toString(message.getFrom()));
          EmailMessageHandler.parseEmailAndSendtoCamunda(message, callback);
          processed.add(message);
        } catch (Exception e) {
          LOG.error(
              "Failed to correlate unread email on startup; leaving message UNSEEN for retry", e);
        }
      }

      if (!processed.isEmpty()) {
        // mark correlated emails as seen so they will not be picked up twice
        imapFolder.setFlags(processed.toArray(Message[]::new), new Flags(Flags.Flag.SEEN), true);
      }
    } catch (Exception e) {
      LOG.error("Error searching unread emails in folder {}", imapFolder, e);
    }
  }
}
