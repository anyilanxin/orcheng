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
package com.anyilanxin.orcheng.broker.business.raft.step.transition.rocksdb;

import com.anyilanxin.orcheng.actor.runtime.ConcurrencyControl;
import com.anyilanxin.orcheng.actor.runtime.future.ActorFuture;
import com.anyilanxin.orcheng.broker.business.raft.BusinessRaftSnapshotProvider;
import com.anyilanxin.orcheng.broker.business.raft.step.transition.BusinessTransitionContent;
import com.anyilanxin.orcheng.cluster.business.step.transition.TransitionStep;
import com.anyilanxin.orcheng.cluster.raft.snapshot.constructable.RaftSnapshotProvider;
import com.anyilanxin.orcheng.store.business.RocksdbBusinessRepositoryFactory;
import com.anyilanxin.orcheng.store.business.core.KvStore;

/**
 * 业务面 RocksDB 分区迁移步骤。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class RocksdbPartitionTransitionStep
    implements TransitionStep<BusinessTransitionContent> {

  @Override
  public String getName() {
    return "Business Rocksdb Partition Transition";
  }

  @Override
  public ActorFuture<Void> onLeader(
      final BusinessTransitionContent context, final long currentTerm) {
    final ConcurrencyControl concurrencyControl = context.getConcurrencyControl();
    final ActorFuture<Void> future = concurrencyControl.createFuture();
    recoverDb(context, future);
    return future;
  }

  @Override
  public ActorFuture<Void> onFollower(
      final BusinessTransitionContent context, final long currentTerm) {
    final ConcurrencyControl concurrencyControl = context.getConcurrencyControl();
    final ActorFuture<Void> future = concurrencyControl.createFuture();
    recoverDb(context, future);
    return future;
  }

  @Override
  public ActorFuture<Void> onInactive(
      final BusinessTransitionContent context, final long currentTerm) {
    final RaftSnapshotProvider<KvStore> snapshotProvider = context.getSnapshotProvider();
    final ConcurrencyControl concurrencyControl = context.getConcurrencyControl();
    final ActorFuture<Void> future = concurrencyControl.createFuture();
    concurrencyControl.run(
        () -> {
          if (snapshotProvider instanceof BusinessRaftSnapshotProvider businessProvider) {
            businessProvider
                .closeAsync()
                .onComplete(
                    (_, throwable) -> {
                      context.setRocksdb(null);
                      context.setRepositoryFactory(null);
                      if (throwable != null) {
                        future.completeExceptionally(throwable);
                      } else {
                        future.complete(null);
                      }
                    });
          } else {
            snapshotProvider.close();
            context.setRocksdb(null);
            context.setRepositoryFactory(null);
            future.complete(null);
          }
        });
    return future;
  }

  private void recoverDb(
      final BusinessTransitionContent context, final ActorFuture<Void> transitionFuture) {
    final ActorFuture<KvStore> recoverFuture;
    if (context.getRocksdb() == null) {
      recoverFuture = context.getSnapshotProvider().recover();
      recoverFuture.onComplete(
          (db, error) -> {
            if (error != null) {
              transitionFuture.completeExceptionally(
                  new IllegalStateException("recover failed: " + error.getMessage()));
            } else {
              context.setRocksdb(db);
              final RocksdbBusinessRepositoryFactory repositoryFactory =
                  new RocksdbBusinessRepositoryFactory(
                      db,
                      context.getRaftPartitionShards(),
                      context.getBeanFactory(),
                      context.getMeterRegistry());
              context.setRepositoryFactory(repositoryFactory);
              // 拆分镜像拍摄要遍历业务仓库（数据手术窗口内库静止），provider 晚绑定仓库供应
              context
                  .getSnapshotProvider()
                  .setBusinessRepositorySupplier(repositoryFactory::create);
              transitionFuture.complete(null);
            }
          });
    } else {
      transitionFuture.complete(null);
    }
  }
}
