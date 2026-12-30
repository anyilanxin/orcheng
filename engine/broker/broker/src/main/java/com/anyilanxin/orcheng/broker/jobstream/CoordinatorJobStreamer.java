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
package com.anyilanxin.orcheng.broker.jobstream;

import com.anyilanxin.orcheng.broker.client.jobstream.JobStreamCoordinator;
import com.anyilanxin.orcheng.broker.client.jobstream.JobStreamCoordinator.PushPoint;
import com.anyilanxin.orcheng.broker.client.jobstream.JobStreamMessages.StreamPush;
import com.anyilanxin.orcheng.cluster.cluster.messaging.ClusterEventService;
import com.anyilanxin.orcheng.engine.bpmn.JobDeliveryPort;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.job.JobRecord;
import java.util.List;
import java.util.Optional;

/**
 * 引擎侧投递端口的 broker 实现：协调器单游标轮转选点（含租户过滤、熔断与失败流排除）并投递；无通道时节流宣告该类型可消费（唤醒网关挂起的长轮询）。
 *
 * <p>无状态适配器，单实例跨分区共享；送达失败回退由协调器的 failureHandler 承担（见 {@link PushFailureFallback}），本类不感知。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class CoordinatorJobStreamer implements JobDeliveryPort {
  private final JobStreamCoordinator coordinator;
  private final ClusterEventService eventService;

  public CoordinatorJobStreamer(
      final JobStreamCoordinator coordinator, final ClusterEventService eventService) {
    this.coordinator = coordinator;
    this.eventService = eventService;
  }

  @Override
  public void announceAvailable(final String jobType) {
    coordinator.announceAvailable(jobType, eventService);
  }

  @Override
  public Optional<DeliveryChannel> pickStream(
      final long jobKey, final String jobType, final String tenantId) {
    return coordinator
        .select(jobKey, jobType, tenantId)
        .map(point -> new PointChannel(coordinator, point));
  }

  /** 绑定一次选定结果（网关 + 会话 ID + worker + 变量偏好）：事件落 lockOwner 与推送载荷共用同一归属 */
  private record PointChannel(JobStreamCoordinator coordinator, PushPoint point)
      implements DeliveryChannel {

    @Override
    public String worker() {
      return point.worker();
    }

    @Override
    public long timeoutMillis() {
      return point.timeoutMillis();
    }

    @Override
    public List<String> fetchVariables() {
      return point.fetchVariables();
    }

    @Override
    public void push(
        final long jobKey, final int partitionId, final long deadline, final JobRecord record) {
      coordinator.enqueue(
          point.gatewayMemberId(),
          new StreamPush(point.sessionId(), point.worker(), jobKey, partitionId, deadline, record));
    }
  }
}
