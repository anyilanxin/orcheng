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

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

/**
 * 侵入式无界 Vyukov MPSC 信箱队列（借鉴 Akka/Pekko {@code AbstractNodeQueue} 思路）。
 *
 * <p>直接复用 {@link MailboxNode}（{@link FutureEnvelope} / {@link ActorEnvelope}）上的 {@code mpscNext}
 * 链接字段，外部每次投递零外包装 {@code Node} 分配且与 future 单对象融合，仍保持 wait-free 入队（单次 {@code getAndSet} + release
 * 写）与零 CAS 出队。
 *
 * <p>通过继承链做 64B 缓存行填充，隔离多生产者高频 {@code XCHG} 的 {@code tail} 与单消费者读写的 {@code head}，避免 HotSpot
 * 字段重排导致的伪共享。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
abstract class IntrusiveEnvelopeQueuePad0 {
  @SuppressWarnings("unused")
  long p00, p01, p02, p03, p04, p05, p06, p07;
}

abstract class IntrusiveEnvelopeQueueTail extends IntrusiveEnvelopeQueuePad0 {
  @SuppressWarnings("unused")
  volatile MailboxNode tail;
}

abstract class IntrusiveEnvelopeQueuePad1 extends IntrusiveEnvelopeQueueTail {
  @SuppressWarnings("unused")
  long p10, p11, p12, p13, p14, p15, p16, p17;
}

abstract class IntrusiveEnvelopeQueueHead extends IntrusiveEnvelopeQueuePad1 {
  @SuppressWarnings("unused")
  volatile MailboxNode head;
}

final class IntrusiveEnvelopeQueue extends IntrusiveEnvelopeQueueHead {

  @SuppressWarnings("unused")
  long p20, p21, p22, p23, p24, p25, p26, p27;

  private static final VarHandle TAIL;
  private static final VarHandle HEAD;

  static {
    try {
      final MethodHandles.Lookup lookup = MethodHandles.lookup();
      TAIL = lookup.findVarHandle(IntrusiveEnvelopeQueueTail.class, "tail", MailboxNode.class);
      HEAD = lookup.findVarHandle(IntrusiveEnvelopeQueueHead.class, "head", MailboxNode.class);
    } catch (final ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  IntrusiveEnvelopeQueue() {
    final ActorEnvelope stub = new ActorEnvelope();
    stub.markExternal();
    TAIL.setOpaque(this, stub);
    HEAD.setOpaque(this, stub);
  }

  /** 多生产者 wait-free 入队：零节点包装分配。 */
  void offer(final MailboxNode node) {
    node.markExternal();
    node.setMpscNextOpaque(null);
    final MailboxNode prev = (MailboxNode) TAIL.getAndSet(this, node);
    prev.setMpscNextRelease(node);
  }

  /**
   * 单消费者出队：返回的 {@code next} 同时晋升为新哨兵 {@code head}，调用方消费完后须仅清空业务载荷（{@link
   * MailboxNode#clearPayload()}），不得放回对象池覆写 {@code mpscNext}。
   */
  MailboxNode poll() {
    final MailboxNode currentHead = (MailboxNode) HEAD.getOpaque(this);
    final MailboxNode next = currentHead.getMpscNextAcquire();
    if (next != null) {
      currentHead.setMpscNextOpaque(null);
      HEAD.setRelease(this, next);
      return next;
    }
    return null;
  }

  /** 判空：同时检测 Vyukov 生产间隙（{@code head != tail} 但 {@code head.next} 尚未链接），防止收尾漏判。 */
  boolean isEmpty() {
    final MailboxNode currentHead = (MailboxNode) HEAD.getAcquire(this);
    return currentHead.getMpscNextAcquire() == null && currentHead == TAIL.getAcquire(this);
  }
}
