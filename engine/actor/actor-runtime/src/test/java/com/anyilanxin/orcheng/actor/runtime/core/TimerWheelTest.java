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
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.actor.runtime.core;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * 近轮远堆混合容器的不变量：随机入容器 / 摘除 / 推进触发与参照堆逐一对齐——触发集合恰为 deadline ≤ now
 * 的存活槽位（不提前、不遗漏），nextDeadline 恒等于参照堆顶；时间线跨近窗回绕与远期降轮。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
@DisplayName("定时轮（近轮远堆）")
class TimerWheelTest {

  @Test
  @DisplayName("随机操作后推进触发的集合与顺序不变量始终与参照堆一致")
  void randomOperationsMatchReferenceHeap() {
    final Random random = new Random(20261217);
    for (int round = 0; round < 10; round++) {
      final TimerWheel wheel = new TimerWheel();
      final var reference =
          new java.util.PriorityQueue<TimerSlot>(
              Comparator.comparingLong(TimerSlot::getDeadlineMillis)
                  .thenComparingLong(TimerSlot::getSequence));
      final List<TimerSlot> live = new ArrayList<>();
      final List<TimerSlot> gone = new ArrayList<>();
      long sequence = 0;
      // 起点取非对齐值，覆盖桶回绕；deadline 混布近窗（<512ms）与远窗（最长 100s）
      long simNow = 100_000L + random.nextInt(512);
      wheel.drainExpired(simNow, slot -> {});

      final int operations = 6_000;
      for (int op = 0; op < operations; op++) {
        final int choice = random.nextInt(100);
        if (live.isEmpty() || choice < 45) {
          final var slot = new TimerSlot(() -> {});
          final long deadline = simNow + random.nextInt(100_000);
          slot.setDeadlineMillis(deadline, sequence++);
          wheel.offer(slot);
          reference.add(slot);
          live.add(slot);
        } else if (choice < 70) {
          final var victim = live.remove(random.nextInt(live.size()));
          // 模拟真实取消两步：置标志 + 摘链
          victim.cancel();
          wheel.remove(victim);
          reference.remove(victim);
          gone.add(victim);
        } else {
          // 推进时钟：小步（多数）与大跨度（跨回绕/跨远期降轮）混合
          simNow += random.nextInt(10) < 8 ? random.nextInt(50) : 513 + random.nextInt(90_000);
          final var fired = new ArrayList<TimerSlot>();
          wheel.drainExpired(simNow, fired::add);
          // 参照：存活且 deadline ≤ simNow 的应恰为触发集（顺序无关）
          final var expected = new ArrayList<TimerSlot>();
          while (!reference.isEmpty() && reference.peek().getDeadlineMillis() <= simNow) {
            expected.add(reference.poll());
          }
          live.removeAll(expected);
          assertThat(fired)
              .as("触发集合恰为已到期存活槽位（round=%d op=%d now=%d）", round, op, simNow)
              .containsExactlyInAnyOrderElementsOf(expected);
          // nextDeadline 恒等于参照堆顶
          final long expectNext =
              reference.isEmpty() ? Long.MAX_VALUE : reference.peek().getDeadlineMillis();
          assertThat(wheel.nextDeadline())
              .as("nextDeadline 与参照堆顶一致（round=%d op=%d）", round, op)
              .isEqualTo(expectNext);
          assertThat(wheel.size()).isEqualTo(reference.size());
        }
        if (!gone.isEmpty() && random.nextInt(4) == 0) {
          // 重复摘除已出容器的槽位：幂等无副作用
          final int before = wheel.size();
          wheel.remove(gone.get(random.nextInt(gone.size())));
          assertThat(wheel.size()).as("重复摘除不改变容器").isEqualTo(before);
        }
      }
      // 终局推进到无穷远：全部触发、容器清空
      final var fired = new ArrayList<TimerSlot>();
      wheel.drainExpired(Long.MAX_VALUE / 2, fired::add);
      assertThat(fired).containsExactlyInAnyOrderElementsOf(reference);
      assertThat(wheel.isEmpty()).isTrue();
      assertThat(wheel.nextDeadline()).isEqualTo(Long.MAX_VALUE);
    }
  }

  @Test
  @DisplayName("同桶 FIFO：同 deadline 的槽位按入桶顺序触发")
  void sameDeadlineFiresInInsertionOrder() {
    final TimerWheel wheel = new TimerWheel();
    wheel.drainExpired(1_000L, slot -> {});
    final var order = new ArrayList<Long>();
    for (int i = 0; i < 100; i++) {
      final var slot = new TimerSlot(() -> {});
      slot.setDeadlineMillis(2_000L, i);
      wheel.offer(slot);
      order.add((long) i);
    }
    final var fired = new ArrayList<TimerSlot>();
    wheel.drainExpired(2_000L, fired::add);
    assertThat(fired).map(TimerSlot::getSequence).containsExactlyElementsOf(order);
  }

  @Test
  @DisplayName("远期槽位跨近窗降轮：到期前 nextDeadline 精确、推进触发不遗漏")
  void deferredSlotsDemoteIntoNearWheel() {
    final TimerWheel wheel = new TimerWheel();
    wheel.drainExpired(10_000L, slot -> {});
    // 远窗（>512ms）三个不同 deadline
    final var far1 = new TimerSlot(() -> {});
    far1.setDeadlineMillis(10_000L + 5_000, 0);
    final var far2 = new TimerSlot(() -> {});
    far2.setDeadlineMillis(10_000L + 600, 1);
    final var near = new TimerSlot(() -> {});
    near.setDeadlineMillis(10_000L + 100, 2);
    wheel.offer(far1);
    wheel.offer(far2);
    wheel.offer(near);

    assertThat(wheel.nextDeadline()).isEqualTo(10_100L);
    // 推进 5ms：无触发
    var fired = new ArrayList<TimerSlot>();
    wheel.drainExpired(10_005L, fired::add);
    assertThat(fired).isEmpty();
    assertThat(wheel.nextDeadline()).isEqualTo(10_100L);
    // 推进过 near：只触发 near
    wheel.drainExpired(10_100L, fired::add);
    assertThat(fired).containsExactly(near);
    // far2 已降入近窗，nextDeadline 精确
    assertThat(wheel.nextDeadline()).isEqualTo(10_600L);
    // 大跨度一次推进到底：远期全部触发
    fired = new ArrayList<TimerSlot>();
    wheel.drainExpired(10_000L + 6_000, fired::add);
    assertThat(fired).containsExactlyInAnyOrder(far1, far2);
    assertThat(wheel.isEmpty()).isTrue();
  }

  @Test
  @DisplayName("已过期 deadline 入容器后立即 drain 触发（不滞留）")
  void expiredOfferFiresOnNextDrain() {
    final TimerWheel wheel = new TimerWheel();
    wheel.drainExpired(5_000L, slot -> {});
    final var slot = new TimerSlot(() -> {});
    slot.setDeadlineMillis(4_000L, 0);
    wheel.offer(slot);
    final var fired = new ArrayList<TimerSlot>();
    wheel.drainExpired(5_001L, fired::add);
    assertThat(fired).containsExactly(slot);
  }
}
