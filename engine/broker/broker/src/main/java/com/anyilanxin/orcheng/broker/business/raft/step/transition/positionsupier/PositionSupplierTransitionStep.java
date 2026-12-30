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
package com.anyilanxin.orcheng.broker.business.raft.step.transition.positionsupier;

import com.anyilanxin.orcheng.actor.runtime.ConcurrencyControl;
import com.anyilanxin.orcheng.actor.runtime.future.ActorFuture;
import com.anyilanxin.orcheng.broker.business.raft.step.transition.BusinessTransitionContent;
import com.anyilanxin.orcheng.broker.commandapi.CommandApiServiceImpl;
import com.anyilanxin.orcheng.cluster.business.step.transition.TransitionStep;
import com.anyilanxin.orcheng.sink.runtime.SinkService;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.position.ImmutableProcessedPositionRepository;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 引擎分区 transition 步骤：leader 时构建引擎状态机（消费事件日志、驱动流程/job 状态迁移）并提交 actor 调度； 同时把 job
 * 流推送端口注入引擎（有流推送/无流广播，见 {@code JobDeliveryPort}），并向推送失败回退处理器登记本分区日志写入器 （WITHDRAW 回退命令直写本分区日志）。非
 * leader 角色关闭引擎并摘除写入器。
 *
 * <p>线程/一致性：引擎构建在 transition 流程内串行完成；分区写入器登记/摘除与 leader 角色同步，易主后旧写入器自然失效。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class PositionSupplierTransitionStep
    implements TransitionStep<BusinessTransitionContent> {
  private static final Logger LOG = LoggerFactory.getLogger(PositionSupplierTransitionStep.class);

  @Override
  public String getName() {
    return "Business Position Supplier Transition";
  }

  @Override
  public ActorFuture<Void> onLeader(
      final BusinessTransitionContent context, final long currentTerm) {
    return start(context);
  }

  @Override
  public ActorFuture<Void> onFollower(
      final BusinessTransitionContent context, final long currentTerm) {
    return start(context);
  }

  @Override
  public ActorFuture<Void> onInactive(
      final BusinessTransitionContent context, final long currentTerm) {
    final ConcurrencyControl concurrencyControl = context.getConcurrencyControl();
    final ActorFuture<Void> future = concurrencyControl.createFuture();
    concurrencyControl.run(() -> {
      // 清理捕获旧 RocksDB 仓储的 supplier，防止关库后快照/压缩线程触碰已关闭数据库
      context.getSnapshotProvider().setProcessPositionSupplier(() -> -1L);
      context.getSnapshotProvider().setSinkPositionSupplier(() -> -1L);
      context.getSnapshotProvider().setHasSinksSupplier(() -> false);
      final CommandApiServiceImpl commandApiService = context.getCommandApiService();
      if (commandApiService != null) {
        commandApiService.bindSinkPositionSupplier(context.getRaftPartitionId().id(), null);
      }
      future.complete(null);
    });
    return future;
  }

  private ActorFuture<Void> start(final BusinessTransitionContent context) {
    final ConcurrencyControl concurrencyControl = context.getConcurrencyControl();
    final ActorFuture<Void> future = concurrencyControl.createFuture();
    concurrencyControl.run(() -> {
      final BusinessRepository businessRepository = context.getRepositoryFactory().create();
      final ImmutableProcessedPositionRepository positionRepository =
          businessRepository.processedPositionRepository();
      // 通过 SinkService 维护的 volatile 快照无锁读取，消除快照/背压/监控三线程共享非线程安全 SinkRepository
      final LongSupplier lowestSinkPositionSupplier =
          () -> {
            final SinkService sinkService = context.getSinkService();
            return sinkService != null ? sinkService.getLowestSinkPositionSnapshot() : -1L;
          };
      context
          .getSnapshotProvider()
          .setProcessPositionSupplier(positionRepository::getLastSuccessfulProcessedRecordPosition);
      context.getSnapshotProvider().setSinkPositionSupplier(lowestSinkPositionSupplier::getAsLong);
      context
          .getSnapshotProvider()
          .setHasSinksSupplier(() -> {
            final SinkService sinkService = context.getSinkService();
            return sinkService != null && sinkService.hasSinksSnapshot();
          });
      // sink 滞后背压闸门信号源同源晚绑定（commandapi 闸门在本步骤之前创建，此处统一绑定无锁快照源）
      final CommandApiServiceImpl commandApiService = context.getCommandApiService();
      if (commandApiService != null) {
        commandApiService.bindSinkPositionSupplier(
            context.getRaftPartitionId().id(), lowestSinkPositionSupplier);
      }
      future.complete(null);
    });
    return future;
  }
}
