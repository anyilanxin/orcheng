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
package com.anyilanxin.connector.filewatch.subscription;

import java.nio.file.*;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class WatchServiceSubscription {

  private static final Logger LOG = LoggerFactory.getLogger(WatchServiceSubscription.class);
  private final String eventToMonitor;
  private final String directory;
  private final String pollingInterval;
  private final Consumer<WatchServiceSubscriptionEvent> callback;
  private volatile boolean running;
  private volatile WatchService watchService;

  public WatchServiceSubscription(
      String eventToMonitor,
      String directory,
      String pollingInterval,
      Consumer<WatchServiceSubscriptionEvent> callback) {
    this.eventToMonitor = eventToMonitor;
    this.directory = directory;
    this.pollingInterval = pollingInterval;
    this.callback = callback;
  }

  public void start() {
    LOG.info("Activating WatcherService subscription");
    running = true;
    try (WatchService ws = FileSystems.getDefault().newWatchService()) {
      this.watchService = ws;
      Path path = Paths.get(directory);
      path.register(
          ws,
          new WatchEvent.Kind[] {
            StandardWatchEventKinds.ENTRY_DELETE,
            StandardWatchEventKinds.ENTRY_CREATE,
            StandardWatchEventKinds.ENTRY_MODIFY
          });

      long pollSeconds = Math.max(1L, Long.parseLong(pollingInterval));
      while (running && !Thread.currentThread().isInterrupted()) {
        WatchKey watchKey = ws.poll(pollSeconds, TimeUnit.SECONDS);
        if (watchKey != null) {
          for (WatchEvent<?> event : watchKey.pollEvents()) {
            LOG.info(
                "Event kind : {} - File : {} event to monitor: {}",
                event.kind(),
                event.context(),
                eventToMonitor);
            if (event.kind().toString().equals(eventToMonitor)) {
              WatchServiceSubscriptionEvent wsse =
                  new WatchServiceSubscriptionEvent(
                      eventToMonitor, directory, event.context().toString());
              callback.accept(wsse);
            }
          }
          if (!watchKey.reset()) {
            break;
          }
        }
      }
    } catch (ClosedWatchServiceException | InterruptedException e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      LOG.debug("File watcher stopped");
    } catch (Exception e) {
      LOG.error("Problem with file-watch connector", e);
    } finally {
      running = false;
      this.watchService = null;
    }
  }

  public void stop() {
    LOG.info("Deactivating file watcher service");
    running = false;
    WatchService ws = this.watchService;
    if (ws != null) {
      try {
        ws.close();
      } catch (Exception e) {
        LOG.debug("Error closing watch service", e);
      }
    }
  }
}
