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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.connector.http.client.hostvalidator.HostDeniedException;
import com.anyilanxin.connector.http.client.hostvalidator.VerifiedHostValidator;
import jakarta.mail.Address;
import jakarta.mail.Flags;
import jakarta.mail.Folder;
import jakarta.mail.Message;
import jakarta.mail.event.MessageCountEvent;
import jakarta.mail.event.MessageCountListener;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.eclipse.angus.mail.imap.IdleManager;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class EmailWatchServiceSubscriptionTest {

  @Test
  void listenerCountStaysOneAcrossPollCyclesAndDropsToZeroOnStop() throws Exception {
    final List<MessageCountListener> registeredListeners = new ArrayList<>();
    final Folder folder = mock(Folder.class);
    when(folder.isOpen()).thenReturn(true);
    doAnswer(
            inv -> {
              registeredListeners.add(inv.getArgument(0));
              return null;
            })
        .when(folder)
        .addMessageCountListener(any(MessageCountListener.class));
    doAnswer(
            inv -> {
              registeredListeners.remove(inv.getArgument(0));
              return null;
            })
        .when(folder)
        .removeMessageCountListener(any(MessageCountListener.class));

    final AtomicBoolean firstRunning = new AtomicBoolean(true);
    final IdleManager firstManager = mock(IdleManager.class);
    when(firstManager.isRunning()).thenAnswer(inv -> firstRunning.get());
    final IdleManager secondManager = mock(IdleManager.class);
    when(secondManager.isRunning()).thenReturn(true);

    final AtomicInteger createdManagers = new AtomicInteger();
    final EmailWatchServiceSubscription subscription =
        new EmailWatchServiceSubscription(
            "user", "pass", "imap.example.com", "993", "5000", "INBOX", "5", event -> {});
    subscription.setImapFolderForTest(folder);

    // 5 consecutive healthy poll cycles reuse the single IdleManager and single listener
    for (int i = 0; i < 5; i++) {
      subscription.ensureIdleWatch(
          () -> createdManagers.incrementAndGet() == 1 ? firstManager : secondManager);
    }
    assertThat(createdManagers.get()).isEqualTo(1);
    assertThat(registeredListeners).hasSize(1);
    verify(firstManager, times(1)).watch(folder);

    // If IdleManager stops running, old listener is removed before attaching replacement -> still 1
    firstRunning.set(false);
    subscription.ensureIdleWatch(
        () -> createdManagers.incrementAndGet() == 1 ? firstManager : secondManager);
    assertThat(createdManagers.get()).isEqualTo(2);
    assertThat(registeredListeners).hasSize(1);
    verify(firstManager, times(1)).stop();
    verify(secondManager, times(1)).watch(folder);

    // Stopping subscription removes the listener and stops the active IdleManager
    subscription.stop();
    assertThat(registeredListeners).isEmpty();
    verify(secondManager, times(1)).stop();
  }

  @Test
  void failedCorrelationPropagatesAndDoesNotMarkMessageSeen() throws Exception {
    final Folder folder = mock(Folder.class);
    final IdleManager idleManager = mock(IdleManager.class);
    final Message failingMessage = stubMessage("failing-subject", "failing-body");
    final Message succeedingMessage = stubMessage("ok-subject", "ok-body");

    // 1. Direct EmailMessageHandler call must propagate correlation exception (no swallowing)
    assertThatThrownBy(
            () ->
                EmailMessageHandler.parseEmailAndSendtoCamunda(
                    failingMessage,
                    event -> {
                      throw new RuntimeException("correlation boom");
                    }))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("correlation boom");

    // 2. IdleManagerHandler must NOT mark failing message SEEN, while marking succeeding message SEEN
    final IdleManagerHandler handler =
        new IdleManagerHandler(
            idleManager,
            folder,
            event -> {
              if ("failing-subject".equals(event.getSubject())) {
                throw new RuntimeException("correlation failed");
              }
            });
    handler.run();

    final MessageCountListener listener = handler.getListener();

    // Case A: only failing message -> setFlags must NEVER be called
    listener.messagesAdded(
        new MessageCountEvent(folder, MessageCountEvent.ADDED, false, new Message[] {failingMessage}));
    verify(folder, never()).setFlags(any(Message[].class), any(Flags.class), eq(true));
    verify(idleManager, times(2)).watch(folder);

    // Case B: mixed failing + succeeding -> only succeeding message is marked SEEN
    listener.messagesAdded(
        new MessageCountEvent(
            folder,
            MessageCountEvent.ADDED,
            false,
            new Message[] {failingMessage, succeedingMessage}));
    final ArgumentCaptor<Message[]> flaggedCaptor = ArgumentCaptor.forClass(Message[].class);
    verify(folder, times(1))
        .setFlags(flaggedCaptor.capture(), eq(new Flags(Flags.Flag.SEEN)), eq(true));
    assertThat(flaggedCaptor.getValue()).containsExactly(succeedingMessage);
  }

  @Test
  void configuresAllImapTimeoutsAndEnforcesHostValidation() {
    final VerifiedHostValidator.Config strictConfig =
        new VerifiedHostValidator.Config(true, List.of(), List.of(), false, false);

    final EmailWatchServiceSubscription subscription =
        new EmailWatchServiceSubscription(
            "user",
            "pass",
            "127.0.0.1",
            "993",
            "15000",
            "INBOX",
            "10",
            event -> {},
            strictConfig);

    final Properties props = subscription.buildMailProperties();
    assertThat(props.getProperty("mail.imaps.connectiontimeout")).isEqualTo("15000");
    assertThat(props.getProperty("mail.imaps.timeout")).isEqualTo("15000");
    assertThat(props.getProperty("mail.imaps.writetimeout")).isEqualTo("15000");

    assertThatThrownBy(subscription::start).isInstanceOf(HostDeniedException.class);
  }

  private static Message stubMessage(String subject, String body) throws Exception {
    final Message msg = mock(Message.class);
    when(msg.getFrom()).thenReturn(new Address[0]);
    when(msg.getReplyTo()).thenReturn(new Address[0]);
    when(msg.getSubject()).thenReturn(subject);
    when(msg.getContent()).thenReturn(body);
    return msg;
  }
}
