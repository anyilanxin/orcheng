/*
 * Copyright © 2026 anyilanxin zxh(anyilanxin@aliyun.com)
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

import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.timer.TimerEventRecord;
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

/** 定时器到期扫描快路径测试：在主表点查前通过 {@code shouldStopBeforeRead} 停头并保留到期时间。 */
class TimerEventRepositoryTest {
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
  void shouldStopBeforeVisitingAndPreserveDueDateWhenPredicateMatches() {
    final var repo = repository().timerEventRepository();
    save(repo, 1L, 900L);
    save(repo, 2L, 950L);
    save(repo, 3L, 2_000L);

    final List<Long> checked = new ArrayList<>();
    final List<Long> visited = new ArrayList<>();
    final long nextDueAfterHeadStop =
        repo.processTimersWithDueDateBefore(
            1_000L,
            id -> {
              checked.add(id);
              return id == 1L;
            },
            record -> {
              visited.add(record.getTimerId());
              return true;
            });

    assertEquals(900L, nextDueAfterHeadStop);
    assertEquals(List.of(1L), checked);
    assertEquals(List.of(), visited);

    checked.clear();
    visited.clear();
    final long nextDueAfterSecondStop =
        repo.processTimersWithDueDateBefore(
            1_000L,
            id -> {
              checked.add(id);
              return id == 2L;
            },
            record -> {
              visited.add(record.getTimerId());
              return true;
            });

    assertEquals(950L, nextDueAfterSecondStop);
    assertEquals(List.of(1L, 2L), checked);
    assertEquals(List.of(1L), visited);
  }

  @Test
  void shouldSkipPredicateForFutureTimersAndReturnNextDueDate() {
    final var repo = repository().timerEventRepository();
    save(repo, 1L, 900L);
    save(repo, 2L, 2_000L);

    final List<Long> checked = new ArrayList<>();
    final List<Long> visited = new ArrayList<>();
    final long nextDue =
        repo.processTimersWithDueDateBefore(
            1_000L,
            id -> {
              checked.add(id);
              return false;
            },
            record -> {
              visited.add(record.getTimerId());
              return true;
            });

    assertEquals(2_000L, nextDue);
    assertEquals(List.of(1L), checked);
    assertEquals(List.of(1L), visited);
  }

  @Test
  void shouldSeekFromStartDueDateInclusivelyAndSkipEarlierEntries() {
    final var repo = repository().timerEventRepository();
    save(repo, 1L, 900L);
    save(repo, 2L, 950L);
    save(repo, 3L, 950L);
    save(repo, 4L, 2_000L);

    final List<Long> visited = new ArrayList<>();
    final long nextDue =
        repo.processTimersWithDueDateBefore(
            1_000L,
            950L,
            _ -> false,
            record -> {
              visited.add(record.getTimerId());
              return true;
            });

    // startDueDate=950 直接跳过 900，且同到期时间 950 的全部 timerId 均被包含
    assertEquals(2_000L, nextDue);
    assertEquals(List.of(2L, 3L), visited);

    // startDueDate < 0 回退为从列族最头部扫描
    visited.clear();
    final long fullScanNext =
        repo.processTimersWithDueDateBefore(
            1_000L,
            -1L,
            _ -> false,
            record -> {
              visited.add(record.getTimerId());
              return true;
            });
    assertEquals(2_000L, fullScanNext);
    assertEquals(List.of(1L, 2L, 3L), visited);
  }

  @Test
  void shouldScanDueDateIndexWithoutDeserializingAndPreserveTenantId() {
    final var repo = repository().timerEventRepository();
    repo.save(
        10L,
        new TimerEventRecord()
            .setTimerId(10L)
            .setDueDate(500L)
            .setProcessDefinitionKey("proc-tenant")
            .setTimerElementType(TimerElementType.ACTIVITY)
            .setActivityInstanceId(100L)
            .setTenantId("tenant-a"));
    save(repo, 11L, 600L);
    save(repo, 12L, 1_500L);

    // 验证 TimerEntity.wrap/unwrap 完整保留 tenantId
    assertEquals("tenant-a", repo.query(10L).getTenantId());

    final List<String> seen = new ArrayList<>();
    final long nextAfterUpperBound =
        repo.scanDueDateIndex(
            1_000L,
            500L,
            (dueDate, timerId) -> {
              seen.add(timerId + "@" + dueDate);
              return true;
            });
    assertEquals(List.of("10@500", "11@600"), seen);
    assertEquals(1_500L, nextAfterUpperBound);

    seen.clear();
    final long stoppedAt =
        repo.scanDueDateIndex(
            2_000L,
            -1L,
            (dueDate, timerId) -> {
              if (timerId == 11L) {
                return false;
              }
              seen.add(timerId + "@" + dueDate);
              return true;
            });
    assertEquals(List.of("10@500"), seen);
    assertEquals(600L, stoppedAt);

    final long exhausted = repo.scanDueDateIndex(2_000L, 1_500L, (_, _) -> true);
    assertEquals(-1L, exhausted);
  }

  private void save(
      final com.anyilanxin.orcheng.store.business.modules.timer.MutableTimerEventRepository repo,
      final long timerId,
      final long dueDate) {
    repo.save(
        timerId,
        new TimerEventRecord()
            .setTimerId(timerId)
            .setDueDate(dueDate)
            .setProcessDefinitionKey("proc-timer")
            .setTimerElementType(TimerElementType.ACTIVITY)
            .setActivityInstanceId(timerId * 10));
  }

  private RocksdbBusinessRepository repository() {
    db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("live").toString(),
                new SimpleMeterRegistry(),
                0,
                new RocksdbConfiguration(),
                BusinessRepositoryColumnFamilies.DEFAULT);
    return new RocksdbBusinessRepository(null, db, null, new SimpleMeterRegistry());
  }
}
