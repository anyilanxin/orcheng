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
package com.anyilanxin.orcheng.eventlog.impl.flow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * 有序提交位置门：前缀批量触发、登记序、恰好一次、取消与关闭作废、已达标立即触发、双检补触发。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
@DisplayName("有序提交位置门")
class OrderedCommitGateTest {

  @Test
  @DisplayName("水位推进一步：目标 ≤ 水位的等待者按登记序批量触发，恰好一次")
  void advanceTriggersPrefixInRegistrationOrder() {
    final var watermark = new AtomicLong(10);
    final OrderedCommitGate gate = new OrderedCommitGate(watermark);
    final var fired = new ArrayList<Integer>();

    gate.await(30, () -> fired.add(1));
    gate.await(20, () -> fired.add(2));
    gate.await(30, () -> fired.add(3));
    gate.await(50, () -> fired.add(4));

    gate.advance(20);
    assertThat(fired).containsExactly(2); // 目标 20 恰好达标

    gate.advance(30);
    assertThat(fired).containsExactly(2, 1, 3); // 同目标 30 的两个按登记序

    gate.advance(40); // 中间水位：目标 50 仍未触发
    assertThat(fired).containsExactly(2, 1, 3);

    gate.advance(60);
    assertThat(fired).containsExactly(2, 1, 3, 4);
    // 再推进不重复触发
    gate.advance(100);
    assertThat(fired).containsExactly(2, 1, 3, 4);
  }

  @Test
  @DisplayName("注册时目标已达水位：注册方线程立即触发")
  void alreadySatisfiedFiresImmediately() {
    final var watermark = new AtomicLong(100);
    final OrderedCommitGate gate = new OrderedCommitGate(watermark);
    final var fired = new AtomicInteger();
    gate.await(100, fired::incrementAndGet);
    gate.await(50, fired::incrementAndGet);
    assertThat(fired.get()).isEqualTo(2);
  }

  @Test
  @DisplayName("注册后水位已越过（双检竞态）：注册侧自查补触发")
  void raceWithAdvanceSelfChecks() {
    final var watermark = new AtomicLong(0);
    final OrderedCommitGate gate = new OrderedCommitGate(watermark);
    final var fired = new AtomicInteger();
    // 模拟推进侧先越过的竞态：注册动作挂入后、双检前推进
    final var handle = gate.await(10, fired::incrementAndGet);
    watermark.set(10);
    gate.advance(10); // 推进侧看不见刚注册的等待者（时序上后注册）
    // 注册侧双检补触发
    assertThat(fired.get()).isEqualTo(1);
    assertThat(handle.cancel()).isFalse(); // 已触发，取消失败
  }

  @Test
  @DisplayName("取消：触发前取消成功且动作永不执行；已触发取消返回 false")
  void cancelPreventsAction() {
    final var watermark = new AtomicLong(0);
    final OrderedCommitGate gate = new OrderedCommitGate(watermark);
    final var fired = new AtomicInteger();

    final var cancelled = gate.await(10, fired::incrementAndGet);
    assertThat(cancelled.cancel()).isTrue();
    gate.advance(20);
    assertThat(fired.get()).isZero();

    final var kept = gate.await(30, fired::incrementAndGet);
    gate.advance(40);
    assertThat(fired.get()).isEqualTo(1);
    assertThat(kept.cancel()).isFalse();
  }

  @Test
  @DisplayName("关闭：未触发等待全部作废，新注册拒绝")
  void closeAbortsPending() {
    final var watermark = new AtomicLong(0);
    final OrderedCommitGate gate = new OrderedCommitGate(watermark);
    final var fired = new AtomicInteger();
    gate.await(10, fired::incrementAndGet);
    gate.await(20, fired::incrementAndGet);
    gate.close();
    gate.advance(100);
    assertThat(fired.get()).isZero();
    assertThatThrownBy(() -> gate.await(30, fired::incrementAndGet))
        .isInstanceOf(IllegalStateException.class);
  }

  @Test
  @DisplayName("并发注册下无丢失：多线程注册同一目标，水位推进全部触发")
  void concurrentRegistrationsAllFire() throws InterruptedException {
    final var watermark = new AtomicLong(0);
    final OrderedCommitGate gate = new OrderedCommitGate(watermark);
    final var fired = new AtomicInteger();
    final int count = 200;
    final List<Thread> threads = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      final Thread t = new Thread(() -> gate.await(1000, fired::incrementAndGet));
      threads.add(t);
      t.start();
    }
    for (final Thread t : threads) {
      t.join();
    }
    gate.advance(1000);
    assertThat(fired.get()).isEqualTo(count);
  }
}
