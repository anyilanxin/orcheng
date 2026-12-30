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
package com.anyilanxin.orcheng.cluster.business.step.transition;

import com.anyilanxin.orcheng.actor.runtime.Actor;
import com.anyilanxin.orcheng.actor.runtime.future.ActorFuture;
import com.anyilanxin.orcheng.cluster.raft.RaftRoleStateListener;
import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartition;
import com.anyilanxin.orcheng.cluster.utils.health.FailureListener;
import com.anyilanxin.orcheng.cluster.utils.health.HealthMonitorable;
import com.anyilanxin.orcheng.cluster.utils.health.HealthReport;
import java.time.Instant;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 分区角色切换入口组件：以 Actor 方式运行，监听 Raft 分区的角色状态变化并驱动角色切换服务执行相应切换。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class PartitionTransition<CONTENT extends TransitionContent> extends Actor
    implements RaftRoleStateListener, HealthMonitorable {
  private static final Logger LOG = LoggerFactory.getLogger(PartitionTransition.class);

  private final PartitionTransitionService<CONTENT> transitionService;
  private final RaftPartition raftPartition;
  private final CONTENT transitionContent;
  private final AtomicBoolean started = new AtomicBoolean(false);
  private final Set<FailureListener> failureListeners = new CopyOnWriteArraySet<>();
  private volatile HealthReport health = HealthReport.healthy(this);

  public PartitionTransition(
      final PartitionTransitionService<CONTENT> transitionService,
      final RaftPartition raftPartition,
      final CONTENT transitionContent) {
    this.transitionService = transitionService;
    this.raftPartition = raftPartition;
    this.transitionContent = transitionContent;
    transitionContent.setConcurrencyControl(actor);
    transitionService.setConcurrencyControl(actor);
  }

  /** 转换期内容（引擎服务/事件日志/仓储工厂等运行时句柄的持有处） */
  public CONTENT content() {
    return transitionContent;
  }

  @Override
  public String componentName() {
    return "PartitionTransition-" + raftPartition.id().id();
  }

  @Override
  public HealthReport getHealthReport() {
    return health;
  }

  @Override
  public void addFailureListener(final FailureListener failureListener) {
    failureListeners.add(failureListener);
  }

  @Override
  public void removeFailureListener(final FailureListener failureListener) {
    failureListeners.remove(failureListener);
  }

  public ActorFuture<Void> start() {
    final ActorFuture<Void> future = actor.createFuture();
    actor.submit(
        () -> {
          raftPartition.addRoleStateListener(this);
          transitionService.updateTransitionContext(transitionContent);
          started.set(true);
          // addRoleStateListener 注册即回调当前角色，首任角色的转变由此触发，无需补跑
          future.complete(null);
        });
    return future;
  }

  public ActorFuture<Void> stop() {
    final ActorFuture<Void> future = actor.createFuture();
    actor.submit(
        () -> {
          // 先落角色门，停机期间 raft 仍在触发角色回调时不再排入新切换
          started.set(false);
          // 关机权威路径：先驱动一次 TO_INACTIVE 逐层关闭角色态服务（引擎车道排空→仓储→RocksDB），
          // 完成后再摘监听。若只等在途切换，角色态服务从不关闭，仍在排期的定时任务会撞上后续关库
          transitionService
              .toInactive(transitionContent.getCurrentTerm())
              .onComplete(
                  (_, throwable) -> {
                    raftPartition.removeRoleStateListener(this);
                    if (throwable != null) {
                      reportTransitionFailure(
                          "INACTIVE", transitionContent.getCurrentTerm(), throwable);
                      future.completeExceptionally(throwable);
                    } else {
                      future.complete(null);
                    }
                  });
        });
    return future;
  }

  @Override
  public void onLeader(final long currentTerm) {
    actor.run(
        () -> {
          if (started.get()) {
            observeTransition("LEADER", currentTerm, transitionService.toLeader(currentTerm));
          }
        });
  }

  @Override
  public void onFollower(final long currentTerm) {
    actor.run(
        () -> {
          if (started.get()) {
            observeTransition("FOLLOWER", currentTerm, transitionService.toFollower(currentTerm));
          }
        });
  }

  @Override
  public void onInactive(final long currentTerm) {
    actor.run(
        () -> {
          if (started.get()) {
            observeTransition("INACTIVE", currentTerm, transitionService.toInactive(currentTerm));
          }
        });
  }

  private void observeTransition(
      final String targetRole, final long term, final ActorFuture<Void> transitionFuture) {
    transitionFuture.onComplete(
        (_, error) -> {
          if (error != null) {
            reportTransitionFailure(targetRole, term, error);
          } else if (!health.isHealthy()) {
            health = HealthReport.healthy(this);
            failureListeners.forEach(l -> l.onRecovered(health));
          }
        });
  }

  private void reportTransitionFailure(
      final String targetRole, final long term, final Throwable error) {
    LOG.error(
        "Partition {} transition to {} in term {} failed",
        raftPartition.id(),
        targetRole,
        term,
        error);
    health = HealthReport.unhealthy(this).withIssue(error, Instant.now());
    failureListeners.forEach(l -> l.onFailure(health));
  }
}
