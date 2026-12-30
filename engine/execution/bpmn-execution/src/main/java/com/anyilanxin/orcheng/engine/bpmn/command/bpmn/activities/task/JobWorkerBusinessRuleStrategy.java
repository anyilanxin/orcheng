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
package com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.task;

import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnBusinessRuleTask;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ActivityInstanceBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.CatchEventBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.IncidentBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.JobBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.utils.Either;

/**
 * JobWorker 业务规则任务执行策略（兼容 {@code orcheng:taskDefinition} 扩展）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
final class JobWorkerBusinessRuleStrategy implements BusinessRuleTaskStrategy {
  private final ActivityInstanceBehavior activityInstanceBehavior;
  private final CatchEventBehavior catchEventBehavior;
  private final JobBehavior jobBehavior;
  private final IncidentBehavior incidentBehavior;

  JobWorkerBusinessRuleStrategy(final LogEventWriter writer) {
    final Behavior behavior = writer.behavior();
    this.activityInstanceBehavior = behavior.activityInstanceBehavior();
    this.catchEventBehavior = behavior.catchEvent();
    this.jobBehavior = behavior.jobBehavior();
    this.incidentBehavior = behavior.incidentBehavior();
  }

  @Override
  public void execute(final BpmnBusinessRuleTask element, final ActivityContent activityContext) {
    final Either<String, Boolean> boundary =
        catchEventBehavior.subscribeBoundaryEvent(element.getBoundaryEvents(), activityContext);
    if (boundary.isLeft()) {
      incidentBehavior.createActivityIncident(
          activityContext, ActivityInstanceLifeCycle.ACTIVATED, boundary.getLeft());
      return;
    }
    final Either<String, Boolean> activityJob =
        jobBehavior.createActivityJob(element.getJobProperties(), activityContext);
    if (activityJob.isLeft()) {
      catchEventBehavior.unsubscribeEvent(activityContext);
      incidentBehavior.createActivityIncident(
          activityContext, ActivityInstanceLifeCycle.ACTIVATED, activityJob.getLeft());
      return;
    }
    activityInstanceBehavior.onActivated(element, activityContext);
  }
}
