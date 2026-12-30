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

import com.anyilanxin.orcheng.actor.runtime.future.ActorFuture;
import java.util.concurrent.Callable;

/**
 * 侵入式 MPSC 信箱节点统一契约（双态实现：{@link FutureEnvelope} 单对象融合任务与 future；{@link ActorEnvelope}
 * 承载无返回值提交、fastLane 池化复用与订阅执行）。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
interface MailboxNode {

  MailboxNode getMpscNextAcquire();

  void setMpscNextRelease(MailboxNode next);

  void setMpscNextOpaque(MailboxNode next);

  void markExternal();

  boolean isExternal();

  ActorEnvelope.Kind getKind();

  Runnable getAction();

  Callable<?> getCallable();

  <T> ActorFuture<T> getFuture();

  SubscriptionSlot getSlot();

  void clearPayload();
}
