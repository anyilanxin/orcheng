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
import java.util.Properties;
import java.util.concurrent.*;
import java.util.function.Consumer;
import org.eclipse.angus.mail.imap.IdleManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class EmailWatchServiceSubscription {
  private static final Logger LOG = LoggerFactory.getLogger(EmailWatchServiceSubscription.class);
  private final String username;
  private final String password;
  private final String url;
  private final String port;
  private final String timeout;
  private final String folder;
  private final String pollingInterval;
  private final Consumer<EmailWatchServiceSubscriptionEvent> callback;
  private volatile boolean running;
  private volatile Store store;
  private volatile Folder imapFolder;
  private volatile Session session;
  private volatile IdleManager idleManager;
  private volatile ExecutorService idleExecutor;

  public EmailWatchServiceSubscription(
      String username,
      String password,
      String url,
      String port,
      String timeout,
      String folder,
      String pollingInterval,
      Consumer<EmailWatchServiceSubscriptionEvent> callback) {
    this.username = username;
    this.password = password;
    this.url = url;
    this.port = port;
    this.timeout = timeout;
    this.folder = folder;
    this.pollingInterval = pollingInterval;
    this.callback = callback;
  }

  public void start() {
    LOG.info("Activating EmailWatchService subscription");
    running = true;
    try {
      Properties props = new Properties();
      props.setProperty("mail.store.protocol", "imaps");
      props.setProperty("mail.imaps.host", url);
      props.setProperty("mail.imaps.port", port);
      props.setProperty("mail.imaps.connectiontimeout", timeout);
      props.setProperty("mail.imaps.usesocketchannels", "true");

      session = Session.getInstance(props);
      store = session.getStore();
      store.connect(username, password);

      imapFolder = store.getFolder(folder);
      imapFolder.open(Folder.READ_WRITE);
      CheckEmailFolder.searchForUnreadEmails(imapFolder, callback);

      long pollMillis = Math.max(1000L, Long.parseLong(pollingInterval) * 1000L);
      idleExecutor = Executors.newSingleThreadExecutor();
      while (running && !Thread.currentThread().isInterrupted()) {
        if (!imapFolder.isOpen()) {
          imapFolder.open(Folder.READ_WRITE);
        }
        idleManager = new IdleManager(session, idleExecutor);
        IdleManagerHandler imapmh = new IdleManagerHandler(idleManager, imapFolder, callback);
        imapmh.run();
        Thread.sleep(pollMillis);
        if (idleManager != null) {
          idleManager.stop();
          idleManager = null;
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      LOG.debug("Email watcher interrupted");
    } catch (Exception e) {
      LOG.error("EmailWatchService subscription failed", e);
    } finally {
      running = false;
      closeResources();
    }
  }

  public void stop() {
    LOG.info("Deactivating email watch service");
    running = false;
    closeResources();
  }

  private void closeResources() {
    IdleManager im = this.idleManager;
    this.idleManager = null;
    if (im != null) {
      try {
        im.stop();
      } catch (Exception e) {
        LOG.debug("Error stopping IdleManager", e);
      }
    }
    ExecutorService es = this.idleExecutor;
    this.idleExecutor = null;
    if (es != null) {
      es.shutdownNow();
    }
    Folder f = this.imapFolder;
    this.imapFolder = null;
    if (f != null && f.isOpen()) {
      try {
        f.close(false);
      } catch (Exception e) {
        LOG.debug("Error closing IMAP folder", e);
      }
    }
    Store s = this.store;
    this.store = null;
    if (s != null && s.isConnected()) {
      try {
        s.close();
      } catch (Exception e) {
        LOG.debug("Error closing mail store", e);
      }
    }
  }
}
