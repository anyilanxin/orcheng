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
package com.anyilanxin.orcheng.utils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/** {@link AtomicUtil#replace} 并发语义与回滚行为回归测试。 */
class AtomicUtilTest {

  @Test
  void shouldNotRollbackWhenReplacerReturnsEmptyUnderConcurrentUpdate() {
    final var initial = new Object();
    final var concurrent = new Object();
    final var ref = new AtomicReference<>(initial);
    final var rolledBack = new ArrayList<>();

    final var replaced =
        AtomicUtil.replace(
            ref,
            current -> {
              // 模拟并发线程在读与 CAS 之间更新了引用
              ref.set(concurrent);
              return Optional.empty();
            },
            rolledBack::add);

    assertNull(replaced);
    assertSame(concurrent, ref.get());
    assertTrue(rolledBack.isEmpty(), "未创建新值时绝不得调用 rollback");
  }

  @Test
  void shouldNotRollbackWhenReplacerReturnsSameInstanceUnderConcurrentUpdate() {
    final var initial = new Object();
    final var concurrent = new Object();
    final var ref = new AtomicReference<>(initial);
    final var rolledBack = new ArrayList<>();

    final var replaced =
        AtomicUtil.replace(
            ref,
            current -> {
              ref.set(concurrent);
              return Optional.of(current);
            },
            rolledBack::add);

    assertNull(replaced);
    assertSame(concurrent, ref.get());
    assertTrue(rolledBack.isEmpty());
  }

  @Test
  void shouldRollbackOnlyRejectedCandidateAndRetryUntilCasSucceeds() {
    final var initial = new Object();
    final var concurrent = new Object();
    final var rejected = new Object();
    final var winner = new Object();
    final var ref = new AtomicReference<>(initial);
    final var racedOnce = new AtomicBoolean(false);
    final List<Object> rolledBack = new ArrayList<>();

    final var replaced =
        AtomicUtil.replace(
            ref,
            current -> {
              if (racedOnce.compareAndSet(false, true)) {
                ref.set(concurrent);
                return Optional.of(rejected);
              }
              return Optional.of(winner);
            },
            rolledBack::add);

    assertSame(concurrent, replaced);
    assertSame(winner, ref.get());
    assertEquals(List.of(rejected), rolledBack);
  }
}
