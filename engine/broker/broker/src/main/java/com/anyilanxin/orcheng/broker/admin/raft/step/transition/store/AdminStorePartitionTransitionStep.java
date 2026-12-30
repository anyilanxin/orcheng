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
package com.anyilanxin.orcheng.broker.admin.raft.step.transition.store;

import com.anyilanxin.orcheng.actor.runtime.ConcurrencyControl;
import com.anyilanxin.orcheng.actor.runtime.future.ActorFuture;
import com.anyilanxin.orcheng.broker.admin.raft.step.transition.AdminTransitionContent;
import com.anyilanxin.orcheng.cluster.business.step.transition.TransitionStep;

/**
 * 管理面 SQLite 状态库分区迁移步骤：leader/follower 角色恢复开库，inactive 关库弃置 runtime。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public final class AdminStorePartitionTransitionStep
    implements TransitionStep<AdminTransitionContent> {

  @Override
  public String getName() {
    return "Admin Store Partition Transition";
  }

  @Override
  public ActorFuture<Void> onLeader(final AdminTransitionContent context, final long currentTerm) {
    return recoverStore(context);
  }

  @Override
  public ActorFuture<Void> onFollower(
      final AdminTransitionContent context, final long currentTerm) {
    return recoverStore(context);
  }

  @Override
  public ActorFuture<Void> onInactive(
      final AdminTransitionContent context, final long currentTerm) {
    final ConcurrencyControl concurrencyControl = context.getConcurrencyControl();
    final ActorFuture<Void> future = concurrencyControl.createFuture();
    concurrencyControl.run(
        () -> {
          context.getSnapshotProvider().close();
          context.setStore(null);
          future.complete(null);
        });
    return future;
  }

  private ActorFuture<Void> recoverStore(final AdminTransitionContent context) {
    final ConcurrencyControl concurrencyControl = context.getConcurrencyControl();
    final ActorFuture<Void> future = concurrencyControl.createFuture();
    if (context.getStore() == null) {
      context
          .getSnapshotProvider()
          .recover()
          .onComplete(
              (store, error) -> {
                if (error != null) {
                  future.completeExceptionally(
                      new IllegalStateException("recover failed: " + error.getMessage()));
                } else {
                  context.setStore(store);
                  future.complete(null);
                }
              });
    } else {
      future.complete(null);
    }
    return future;
  }
}
