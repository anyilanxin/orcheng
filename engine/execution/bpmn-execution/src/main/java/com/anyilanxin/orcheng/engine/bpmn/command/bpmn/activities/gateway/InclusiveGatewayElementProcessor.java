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
package com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.gateway;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.*;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.*;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.BpmnActivityElementProcessor;
import com.anyilanxin.orcheng.engine.script.ScriptContext;
import com.anyilanxin.orcheng.engine.script.ScriptExpression;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.activityinstance.ImmutableActivityInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.ImmutableBpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.record.ProcessDefinitionRuntime;
import com.anyilanxin.orcheng.structpack.util.BufferUtil;
import com.anyilanxin.orcheng.utils.Either;
import java.util.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 包容网关元素处理器。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class InclusiveGatewayElementProcessor
    implements BpmnActivityElementProcessor<BpmnBranchingGateway> {
  private static final Logger LOG = LoggerFactory.getLogger(InclusiveGatewayElementProcessor.class);
  private final LogEventWriter writer;
  private final BatchBehavior batchBehavior;
  private final SequenceFlowBehavior sequenceFlowBehavior;
  private final ActivityInstanceBehavior activityInstanceBehavior;
  private final VariableBehavior variableBehavior;
  private final InputOutputBehavior inputOutputBehavior;
  private final ImmutableActivityInstanceRepository activityInstance;
  private final ImmutableBpmnResourceRepository bpmnResource;
  private final IncidentBehavior incidentBehavior;

  public InclusiveGatewayElementProcessor(final LogEventWriter writer) {
    this.writer = writer;
    final Behavior behavior = writer.behavior();
    sequenceFlowBehavior = behavior.sequenceFlowBehavior();
    activityInstanceBehavior = behavior.activityInstanceBehavior();
    variableBehavior = behavior.variableBehavior();
    batchBehavior = behavior.batchBehavior();
    inputOutputBehavior = behavior.inputOutputBehavior();
    final ImmutableBusinessRepository repository = writer.getRepository();
    activityInstance = repository.instanceRepository();
    bpmnResource = repository.bpmnResourceRepository();
    incidentBehavior = behavior.incidentBehavior();
  }

  @Override
  public BpmnElementType getElementType() {
    return BpmnElementType.INCLUSIVE_GATEWAY;
  }

  @Override
  public Class<BpmnBranchingGateway> getType() {
    return BpmnBranchingGateway.class;
  }

  @Override
  public void onActivating(
      final BpmnBranchingGateway element, final ActivityContent activityContext) {
    final var activityInput = inputOutputBehavior.createActivityInput(element, activityContext);
    if (activityInput.isLeft()) {
      return;
    }
    final ActivityInstanceRecord value = activityContext.getValue();
    value.setStartTime(writer.millis());
    activityInstanceBehavior.onActivating(element, activityContext);
  }

  @Override
  public void onActivated(
      final BpmnBranchingGateway element, final ActivityContent activityContext) {
    activityInstanceBehavior.onActivated(element, activityContext);
    if (element.getIncoming().size() > 1) {
      final int waitToGatewayNum = getWaitToGatewayNum(activityContext.getValue(), element.getId());
      if (waitToGatewayNum > 0) {
        return;
      }
    }
    final long parentActivityInstanceId = activityContext.getParentActivityInstanceId();
    final List<Long> activityIds =
        activityInstance.getActivityByProcessInstanceIdAndActivityDefinitionKey(
            activityContext.getProcessInstanceId(), activityContext.getActivityDefinitionKey());
    final List<ActivityInstanceRecord> joined = new ArrayList<>();
    for (final Long id : activityIds) {
      final ActivityInstanceRecord rec = activityInstance.getRecord(id);
      if (rec != null
          && rec.getParentActivityInstanceId() == parentActivityInstanceId
          && rec.getLifeCycle() == ActivityInstanceLifeCycle.ACTIVATED) {
        joined.add(rec.copy());
      }
    }
    for (final ActivityInstanceRecord rec : joined) {
      activityInstanceBehavior.toCompleting(activityContext.updateValue(rec));
    }
  }

  @Override
  public void onCompleting(
      final BpmnBranchingGateway element, final ActivityContent activityContext) {
    final ActivityInstanceRecord value = activityContext.getValue();
    value.setEndTime(writer.millis());
    activityInstanceBehavior.onCompleting(element, activityContext);
  }

  @Override
  public void onCompleted(
      final BpmnBranchingGateway element, final ActivityContent activityContext) {
    final long parentActivityInstanceId = activityContext.getParentActivityInstanceId();
    final List<Long> activityIds =
        activityInstance.getActivityByProcessInstanceIdAndActivityDefinitionKey(
            activityContext.getProcessInstanceId(), activityContext.getActivityDefinitionKey());
    int activeInScope = 0;
    for (final Long id : activityIds) {
      final ActivityInstanceRecord rec = activityInstance.getRecord(id);
      if (rec != null && rec.getParentActivityInstanceId() == parentActivityInstanceId) {
        activeInScope++;
      }
    }
    if (activeInScope == 1) {
      final var activityOutput = inputOutputBehavior.createActivityOutput(element, activityContext);
      if (activityOutput.isLeft()) {
        return;
      }
      final BpmnSequenceFlow defaultFlow = element.getDefaultFlow();
      final List<BpmnSequenceFlow> outgoing = element.getOutgoing();
      final List<BpmnSequenceFlow> successFlow = new ArrayList<>();
      if (!outgoing.isEmpty()) {
        final List<BpmnSequenceFlow> unconditionalFlows = new ArrayList<>();
        final ScriptContext scriptContext = variableBehavior.scriptContext(activityContext);
        for (final BpmnSequenceFlow sequenceFlow : outgoing) {
          if (sequenceFlow == defaultFlow) {
            continue;
          }
          if (sequenceFlow.isConditional()) {
            final ScriptExpression condition = sequenceFlow.getCondition();
            final Either<String, Boolean> result = condition.evaluateBoolean(scriptContext);
            if (result.isLeft()) {
              LOG.error(
                  "Inclusive gateway {} condition evaluation failed: {}",
                  element.getId(),
                  result.getLeft());
              incidentBehavior.createActivityIncident(
                  activityContext, ActivityInstanceLifeCycle.COMPLETED, result.getLeft());
              return;
            }
            if (Boolean.TRUE.equals(result.get())) {
              successFlow.add(sequenceFlow);
            }
          } else {
            unconditionalFlows.add(sequenceFlow);
          }
        }
        successFlow.addAll(unconditionalFlows);
        if (successFlow.isEmpty()) {
          if (defaultFlow == null) {
            LOG.error("Inclusive gateway {} not out flow", element.getId());
            incidentBehavior.createActivityIncident(
                activityContext,
                ActivityInstanceLifeCycle.COMPLETED,
                "Inclusive gateway "
                    + activityContext.getActivityDefinitionKey()
                    + " not out flow");
            return;
          }
          successFlow.add(defaultFlow);
        }
      }
      if (!successFlow.isEmpty()) {
        final List<ActivityInstanceRecord> allFlows = new ArrayList<>();
        for (final BpmnSequenceFlow sequenceFlow : successFlow) {
          final ActivityInstanceRecord taking =
              sequenceFlowBehavior.toTaking(sequenceFlow, activityContext);
          allFlows.add(taking);
        }
        activityInstanceBehavior.onCompleted(activityContext);
        variableBehavior.variableHistory(activityContext);
        for (final ActivityInstanceRecord instanceRecord : allFlows) {
          writer.addCommand(
              instanceRecord.getActivityInstanceId(),
              ActivityInstanceLifeCycle.TAKING,
              activityContext.getRequestId(),
              instanceRecord);
        }
        return;
      }
      activityInstanceBehavior.onCompleted(activityContext);
      variableBehavior.variableHistory(activityContext);
      activityInstanceBehavior.tryToParentCompleting(element, activityContext);
      return;
    }
    activityInstanceBehavior.onCompleted(activityContext);
    variableBehavior.variableHistory(activityContext);
  }

  @Override
  public void onTerminating(
      final BpmnBranchingGateway element, final ActivityContent activityContext) {
    activityInstanceBehavior.onTerminating(activityContext);
    activityInstanceBehavior.toTerminated(activityContext);
  }

  @Override
  public void onTerminated(
      final BpmnBranchingGateway element, final ActivityContent activityContext) {
    activityInstanceBehavior.onTerminated(activityContext);
    if (activityContext.getBatchOperationReference() > 0) {
      batchBehavior.handleTerminatedBatchReference(activityContext);
    } else {
      activityInstanceBehavior.tryParentTerminating(activityContext);
    }
    variableBehavior.variableHistory(activityContext);
  }

  public int getWaitToGatewayNum(
      final ActivityInstanceRecord value, final String currentGatewayActivityDefinitionKey) {
    return countWaitingToGateway(
        activityInstance, bpmnResource, value, currentGatewayActivityDefinitionKey);
  }

  /** 静态可达性计数：供包容网关汇聚与异路径结束后的重评估复用。 */
  public static int countWaitingToGateway(
      final ImmutableActivityInstanceRepository activityInstance,
      final ImmutableBpmnResourceRepository bpmnResource,
      final ActivityInstanceRecord value,
      final String currentGatewayActivityDefinitionKey) {
    final ProcessDefinitionRuntime runtime =
        bpmnResource.getRuntime(value.getProcessDefinitionId());
    final BpmnProcess executableProcess = runtime.executableProcess();
    final Map<String, BpmnFlowElement> rawElements = new HashMap<>();
    for (final BpmnFlowElement el : executableProcess.getFlowElements()) {
      rawElements.put(el.getId(), el);
    }
    final long parentActivityInstanceId = value.getParentActivityInstanceId();
    final List<String> pendingDefKeys = new ArrayList<>();
    activityInstance.getChildRecord(
        parentActivityInstanceId,
        -1,
        activityInstanceRecord -> {
          final String defKey =
              BufferUtil.bufferAsString(activityInstanceRecord.getActivityDefinitionKeyBuffer());
          if (!Objects.equals(defKey, currentGatewayActivityDefinitionKey)) {
            pendingDefKeys.add(defKey);
            return true;
          }
          return false;
        });
    int num = 0;
    for (final String defKey : pendingDefKeys) {
      if (canToGateway(rawElements, defKey, currentGatewayActivityDefinitionKey, new HashSet<>())) {
        num++;
      }
    }
    return num;
  }

  private static boolean canToGateway(
      final Map<String, BpmnFlowElement> rawElements,
      final String currentDefinitionKey,
      final String gatewayDefinitionKey,
      final Set<String> visited) {
    if (currentDefinitionKey.equals(gatewayDefinitionKey)) {
      return true;
    }
    if (!visited.add(currentDefinitionKey)) {
      return false;
    }
    // 使用未解包的原始元素映射，保留 BpmnMultiInstanceBody 的出边与边界事件
    final BpmnFlowElement elementById = rawElements.get(currentDefinitionKey);
    if (elementById instanceof final BpmnFlowNode flowNode) {
      for (final BpmnSequenceFlow executableSequenceFlow : flowNode.getOutgoing()) {
        if (canToGateway(
            rawElements, executableSequenceFlow.getId(), gatewayDefinitionKey, visited)) {
          return true;
        }
      }
      if (elementById instanceof final BpmnActivity activity
          && activity.getBoundaryEvents() != null) {
        for (final BpmnBoundaryEvent boundary : activity.getBoundaryEvents()) {
          if (canToGateway(rawElements, boundary.getId(), gatewayDefinitionKey, visited)) {
            return true;
          }
        }
      }
    } else if (elementById instanceof final BpmnSequenceFlow sequenceFlow) {
      final BpmnFlowNode target = sequenceFlow.getTarget();
      return canToGateway(rawElements, target.getId(), gatewayDefinitionKey, visited);
    }
    return false;
  }
}
