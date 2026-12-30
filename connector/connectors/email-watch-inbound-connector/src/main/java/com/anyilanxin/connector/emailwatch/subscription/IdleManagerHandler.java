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
import jakarta.mail.event.MessageCountAdapter;
import jakarta.mail.event.MessageCountEvent;
import jakarta.mail.event.MessageCountListener;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import org.eclipse.angus.mail.imap.IdleManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class IdleManagerHandler implements Runnable {

  private static final Logger LOG = LoggerFactory.getLogger(IdleManagerHandler.class);
  private final IdleManager idleManager;
  private final Folder imapFolder;
  private final Consumer<EmailWatchServiceSubscriptionEvent> callback;
  private final MessageCountListener listener;
  private boolean attached;

  public IdleManagerHandler(
      IdleManager idleManager,
      Folder imapFolder,
      Consumer<EmailWatchServiceSubscriptionEvent> callback) {
    this.idleManager = idleManager;
    this.imapFolder = imapFolder;
    this.callback = callback;
    this.listener =
        new MessageCountAdapter() {
          @Override
          public void messagesAdded(MessageCountEvent ev) {
            Folder folder = (Folder) ev.getSource();
            Message[] msgs = ev.getMessages();
            LOG.info("Email(s) received in folder: {} with {} new message(s)", folder, msgs.length);

            List<Message> processed = new ArrayList<>(msgs.length);
            for (Message message : msgs) {
              try {
                EmailMessageHandler.parseEmailAndSendtoCamunda(message, callback);
                processed.add(message);
              } catch (Exception e) {
                LOG.error("Failed to correlate email message; leaving message UNSEEN for retry", e);
              }
            }

            try {
              if (!processed.isEmpty()) {
                folder.setFlags(
                    processed.toArray(Message[]::new), new Flags(Flags.Flag.SEEN), true);
              }
              idleManager.watch(folder); // keep watching for new messages
            } catch (MessagingException mex) {
              LOG.error("Error updating message flags or starting new watch", mex);
            }
          }
        };
  }

  public synchronized void attach() {
    if (!attached) {
      imapFolder.addMessageCountListener(listener);
      attached = true;
    }
  }

  public synchronized void detach() {
    if (attached) {
      imapFolder.removeMessageCountListener(listener);
      attached = false;
    }
  }

  MessageCountListener getListener() {
    return listener;
  }

  @Override
  public void run() {
    LOG.info("Start long poll cycle");
    attach();
    try {
      idleManager.watch(imapFolder);
    } catch (MessagingException e) {
      LOG.error("Error starting IMAP IdleManager watch on folder {}", imapFolder, e);
      detach();
      throw new IllegalStateException("Failed to watch IMAP folder", e);
    }
  }
}
