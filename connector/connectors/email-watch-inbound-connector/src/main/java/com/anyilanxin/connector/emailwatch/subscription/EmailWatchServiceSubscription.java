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

import com.anyilanxin.connector.http.client.hostvalidator.HostDeniedException;
import com.anyilanxin.connector.http.client.hostvalidator.HostIpValidator;
import com.anyilanxin.connector.http.client.hostvalidator.HostIpValidatorConfigHolder;
import com.anyilanxin.connector.http.client.hostvalidator.VerifiedHostValidator;
import jakarta.mail.*;
import java.io.IOException;
import java.net.UnknownHostException;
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
  private final VerifiedHostValidator.Config hostValidatorConfigOverride;
  private volatile boolean running;
  private volatile Store store;
  private volatile Folder imapFolder;
  private volatile Session session;
  private volatile IdleManager idleManager;
  private volatile IdleManagerHandler idleManagerHandler;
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
    this(username, password, url, port, timeout, folder, pollingInterval, callback, null);
  }

  public EmailWatchServiceSubscription(
      String username,
      String password,
      String url,
      String port,
      String timeout,
      String folder,
      String pollingInterval,
      Consumer<EmailWatchServiceSubscriptionEvent> callback,
      VerifiedHostValidator.Config hostValidatorConfigOverride) {
    this.username = username;
    this.password = password;
    this.url = url;
    this.port = port;
    this.timeout = timeout;
    this.folder = folder;
    this.pollingInterval = pollingInterval;
    this.callback = callback;
    this.hostValidatorConfigOverride = hostValidatorConfigOverride;
  }

  public void start() {
    LOG.info("Activating EmailWatchService subscription");
    validateImapHost();
    running = true;
    try {
      Properties props = buildMailProperties();

      session = Session.getInstance(props);
      store = session.getStore();
      store.connect(username, password);

      imapFolder = store.getFolder(folder);
      imapFolder.open(Folder.READ_WRITE);
      CheckEmailFolder.searchForUnreadEmails(imapFolder, callback);

      long pollMillis = Math.max(1000L, Long.parseLong(pollingInterval) * 1000L);
      idleExecutor = Executors.newSingleThreadExecutor();
      while (running && !Thread.currentThread().isInterrupted()) {
        ensureIdleWatch(() -> new IdleManager(session, idleExecutor));
        Thread.sleep(pollMillis);
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      LOG.debug("Email watcher interrupted");
    } catch (HostDeniedException e) {
      throw e;
    } catch (Exception e) {
      LOG.error("EmailWatchService subscription failed", e);
    } finally {
      running = false;
      closeResources();
    }
  }

  Properties buildMailProperties() {
    Properties props = new Properties();
    props.setProperty("mail.store.protocol", "imaps");
    props.setProperty("mail.imaps.host", url);
    props.setProperty("mail.imaps.port", port);
    props.setProperty("mail.imaps.connectiontimeout", timeout);
    props.setProperty("mail.imaps.timeout", timeout);
    props.setProperty("mail.imaps.writetimeout", timeout);
    props.setProperty("mail.imaps.usesocketchannels", "true");
    return props;
  }

  void validateImapHost() {
    final VerifiedHostValidator.Config config =
        hostValidatorConfigOverride != null
            ? hostValidatorConfigOverride
            : HostIpValidatorConfigHolder.get();
    if (config != null && config.enabled()) {
      if (url == null || url.isBlank()) {
        throw new IllegalArgumentException("IMAP host must not be null or blank");
      }
      try {
        HostIpValidator.validate(
            url.trim(),
            config.allowRanges(),
            config.denyRanges(),
            config.unsafeAllowPrivateRanges(),
            config.allowLoopback());
      } catch (HostDeniedException e) {
        throw e;
      } catch (UnknownHostException e) {
        throw new IllegalStateException("Could not resolve IMAP host: " + url, e);
      }
    }
  }

  /**
   * Ensures the open {@link Folder} has a single active {@link IdleManager} and at most one
   * registered {@link jakarta.mail.event.MessageCountListener}. Reuses the existing manager/handler
   * across poll cycles and detaches the previous listener before recreating on reconnect/restart.
   */
  synchronized void ensureIdleWatch(IdleManagerFactory idleManagerFactory)
      throws MessagingException, IOException {
    Folder currentFolder = this.imapFolder;
    if (currentFolder == null) {
      return;
    }
    boolean folderReopened = false;
    if (!currentFolder.isOpen()) {
      currentFolder.open(Folder.READ_WRITE);
      folderReopened = true;
    }
    if (!folderReopened
        && idleManager != null
        && idleManager.isRunning()
        && idleManagerHandler != null) {
      return;
    }
    detachAndStopIdleManager();
    IdleManager newManager = idleManagerFactory.create();
    IdleManagerHandler newHandler = new IdleManagerHandler(newManager, currentFolder, callback);
    this.idleManager = newManager;
    this.idleManagerHandler = newHandler;
    newHandler.run();
  }

  void setImapFolderForTest(Folder folder) {
    this.imapFolder = folder;
  }

  public void stop() {
    LOG.info("Deactivating email watch service");
    running = false;
    closeResources();
  }

  private synchronized void detachAndStopIdleManager() {
    IdleManagerHandler handler = this.idleManagerHandler;
    this.idleManagerHandler = null;
    if (handler != null) {
      try {
        handler.detach();
      } catch (Exception e) {
        LOG.debug("Error detaching IdleManagerHandler listener", e);
      }
    }
    IdleManager im = this.idleManager;
    this.idleManager = null;
    if (im != null) {
      try {
        im.stop();
      } catch (Exception e) {
        LOG.debug("Error stopping IdleManager", e);
      }
    }
  }

  private void closeResources() {
    detachAndStopIdleManager();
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

  @FunctionalInterface
  interface IdleManagerFactory {
    IdleManager create() throws IOException;
  }
}
