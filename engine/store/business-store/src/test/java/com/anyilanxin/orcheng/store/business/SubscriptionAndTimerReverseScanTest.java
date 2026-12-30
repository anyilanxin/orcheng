/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.store.business;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.message.MessageSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.signal.SignalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.timer.TimerEventRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.timer.TimerElementType;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.rocksdb.DefaultRocksdbFactory;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * 消息订阅、信号订阅、定时器三域 6 个列族逆序游标遍历测试（真实 RocksDB）： 验证列族隔离、ID 严格降序、排他游标、回调提前终止与空表安全。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
class SubscriptionAndTimerReverseScanTest {
  @TempDir Path tempDir;

  private KvStore db;

  @AfterEach
  void tearDown() throws Exception {
    if (db != null) {
      db.close();
      db = null;
    }
  }

  @Test
  void messageEventRepositoryReverseScansShouldBeIsolatedOrderedAndExclusive() {
    final var repo = repository().messageEventRepository();

    // 空表无异常
    final List<Long> empty = new ArrayList<>();
    repo.whileStartRecordReverse(0, (id, _) -> empty.add(id));
    repo.whileActivityRecordReverse(0, (id, _) -> empty.add(id));
    assertTrue(empty.isEmpty());

    // 交错写入 start(47) 与 activity(105) 两表
    repo.save(10L, message(10L, MessageSubscriptionType.PROCESS_START_EVENT, "s-10"));
    repo.save(20L, message(20L, MessageSubscriptionType.ACTIVITY, "a-20"));
    repo.save(30L, message(30L, MessageSubscriptionType.PROCESS_START_EVENT, "s-30"));
    repo.save(40L, message(40L, MessageSubscriptionType.BOUNDARY_EVENT, "a-40"));
    repo.save(50L, message(50L, MessageSubscriptionType.PROCESS_START_EVENT, "s-50"));

    // 全量降序与隔离
    final List<Long> startIds = new ArrayList<>();
    repo.whileStartRecordReverse(0, (id, _) -> startIds.add(id));
    assertEquals(List.of(50L, 30L, 10L), startIds);

    final List<Long> activityIds = new ArrayList<>();
    repo.whileActivityRecordReverse(0, (id, _) -> activityIds.add(id));
    assertEquals(List.of(40L, 20L), activityIds);

    // 排他游标（不含边界自身）
    final List<Long> startAfter50 = new ArrayList<>();
    repo.whileStartRecordReverse(50L, (id, _) -> startAfter50.add(id));
    assertEquals(List.of(30L, 10L), startAfter50);

    final List<Long> activityAfter40 = new ArrayList<>();
    repo.whileActivityRecordReverse(40L, (id, _) -> activityAfter40.add(id));
    assertEquals(List.of(20L), activityAfter40);

    // 提前中断
    final List<Long> stopped = new ArrayList<>();
    repo.whileStartRecordReverse(
        0,
        (id, _) -> {
          stopped.add(id);
          return false;
        });
    assertEquals(List.of(50L), stopped);
  }

  @Test
  void signalEventRepositoryReverseScansShouldBeIsolatedOrderedAndExclusive() {
    final var repo = repository().signalEventRepository();

    final List<Long> empty = new ArrayList<>();
    repo.whileStartRecordReverse(0, (id, _) -> empty.add(id));
    repo.whileActivityRecordReverse(0, (id, _) -> empty.add(id));
    assertTrue(empty.isEmpty());

    repo.save(11L, signal(11L, SignalSubscriptionType.PROCESS_START_EVENT, "s-11"));
    repo.save(22L, signal(22L, SignalSubscriptionType.ACTIVITY, "a-22"));
    repo.save(33L, signal(33L, SignalSubscriptionType.PROCESS_START_EVENT, "s-33"));
    repo.save(44L, signal(44L, SignalSubscriptionType.BOUNDARY_EVENT, "a-44"));
    repo.save(55L, signal(55L, SignalSubscriptionType.PROCESS_START_EVENT, "s-55"));

    final List<Long> startIds = new ArrayList<>();
    repo.whileStartRecordReverse(0, (id, _) -> startIds.add(id));
    assertEquals(List.of(55L, 33L, 11L), startIds);

    final List<Long> activityIds = new ArrayList<>();
    repo.whileActivityRecordReverse(0, (id, _) -> activityIds.add(id));
    assertEquals(List.of(44L, 22L), activityIds);

    final List<Long> startAfter55 = new ArrayList<>();
    repo.whileStartRecordReverse(55L, (id, _) -> startAfter55.add(id));
    assertEquals(List.of(33L, 11L), startAfter55);

    final List<Long> activityAfter44 = new ArrayList<>();
    repo.whileActivityRecordReverse(44L, (id, _) -> activityAfter44.add(id));
    assertEquals(List.of(22L), activityAfter44);

    final List<Long> stopped = new ArrayList<>();
    repo.whileActivityRecordReverse(
        0,
        (id, _) -> {
          stopped.add(id);
          return false;
        });
    assertEquals(List.of(44L), stopped);
  }

  @Test
  void timerEventRepositoryReverseScansShouldBeIsolatedOrderedAndExclusive() {
    final var repo = repository().timerEventRepository();

    final List<Long> empty = new ArrayList<>();
    repo.whileStartRecordReverse(0, (id, _) -> empty.add(id));
    repo.whileActivityRecordReverse(0, (id, _) -> empty.add(id));
    assertTrue(empty.isEmpty());

    repo.save(100L, timer(100L, TimerElementType.PROCESS_START_EVENT));
    repo.save(200L, timer(200L, TimerElementType.ACTIVITY));
    repo.save(300L, timer(300L, TimerElementType.PROCESS_START_EVENT));
    repo.save(400L, timer(400L, TimerElementType.BOUNDARY_EVENT));
    repo.save(500L, timer(500L, TimerElementType.PROCESS_START_EVENT));

    final List<Long> startIds = new ArrayList<>();
    repo.whileStartRecordReverse(0, (id, _) -> startIds.add(id));
    assertEquals(List.of(500L, 300L, 100L), startIds);

    final List<Long> activityIds = new ArrayList<>();
    repo.whileActivityRecordReverse(0, (id, _) -> activityIds.add(id));
    assertEquals(List.of(400L, 200L), activityIds);

    final List<Long> startAfter500 = new ArrayList<>();
    repo.whileStartRecordReverse(500L, (id, _) -> startAfter500.add(id));
    assertEquals(List.of(300L, 100L), startAfter500);

    final List<Long> activityAfter400 = new ArrayList<>();
    repo.whileActivityRecordReverse(400L, (id, _) -> activityAfter400.add(id));
    assertEquals(List.of(200L), activityAfter400);

    final List<Long> stopped = new ArrayList<>();
    repo.whileStartRecordReverse(
        0,
        (id, _) -> {
          stopped.add(id);
          return false;
        });
    assertEquals(List.of(500L), stopped);
  }

  private RocksdbBusinessRepository repository() {
    if (db == null) {
      db =
          new DefaultRocksdbFactory()
              .createDb(
                  tempDir.resolve("live").toString(),
                  new SimpleMeterRegistry(),
                  0,
                  new RocksdbConfiguration(),
                  BusinessRepositoryColumnFamilies.DEFAULT);
    }
    return new RocksdbBusinessRepository(null, db, null, new SimpleMeterRegistry());
  }

  private static MessageSubscriptionRecord message(
      final long id, final MessageSubscriptionType type, final String name) {
    return new MessageSubscriptionRecord()
        .setMessageSubscriptionId(id)
        .setMessageType(type)
        .setMessageName(name)
        .setProcessDefinitionKey("proc-a")
        .setTenantId("default");
  }

  private static SignalSubscriptionRecord signal(
      final long id, final SignalSubscriptionType type, final String name) {
    return new SignalSubscriptionRecord()
        .setSignalSubscriptionId(id)
        .setSignalType(type)
        .setSignalName(name)
        .setProcessDefinitionKey("proc-a")
        .setTenantId("default");
  }

  private static TimerEventRecord timer(final long id, final TimerElementType type) {
    return new TimerEventRecord()
        .setTimerId(id)
        .setTimerElementType(type)
        .setDueDate(1_000L + id)
        .setProcessDefinitionKey("proc-a")
        .setTenantId("default");
  }
}
