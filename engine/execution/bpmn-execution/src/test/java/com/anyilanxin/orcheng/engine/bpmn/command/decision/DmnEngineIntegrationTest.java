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
package com.anyilanxin.orcheng.engine.bpmn.command.decision;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.bpm.model.bpmn.instance.orcheng.OrchengBindingType;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnBusinessRuleTask;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnJobProperties;
import com.anyilanxin.orcheng.bpm.parse.dmn.DmnFactory;
import com.anyilanxin.orcheng.bpm.parse.dmn.DmnValidator;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.DmnDecisionRequirementsGraph;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.ActivityInstanceBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.CatchEventBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.DistributeParallelBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.IncidentBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.JobBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.VariableBehavior;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.ActivityContent;
import com.anyilanxin.orcheng.engine.bpmn.command.bpmn.activities.task.BusinessRuleTaskElementProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.deployment.processor.DeploymentCreateProcessor;
import com.anyilanxin.orcheng.engine.bpmn.command.deployment.processor.DeploymentDeleteProcessor;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.decision.DecisionEvaluateApiProcessor;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.decision.DecisionEvaluationAuditSupport;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.deployment.processor.DeploymentDeleteApiProcessor;
import com.anyilanxin.orcheng.engine.dmn.DmnEngine;
import com.anyilanxin.orcheng.engine.dmn.DmnEvaluationOutcome;
import com.anyilanxin.orcheng.engine.dmn.EvaluatedDecisionTrace;
import com.anyilanxin.orcheng.engine.dmn.exception.DmnEvaluationException;
import com.anyilanxin.orcheng.engine.dmn.exception.DmnHitPolicyException;
import com.anyilanxin.orcheng.engine.script.ScriptExpression;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.decision.DecisionEvaluationRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DecisionDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DecisionRequirementDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DeploymentRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ProcessDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ResourceDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.decision.DecisionEvaluateRequestRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.decision.DecisionEvaluateResponseRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.deployment.create.DeploymentCreateResponseRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.deployment.delete.DeploymentDeleteRequestRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.deployment.delete.DeploymentDeleteResponseRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.decision.DecisionEvaluationLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.decision.DecisionEvaluationRecordValue;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.DecisionDefinitionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.DecisionRequirementDefinitionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.DeploymentLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.ResourceDefinitionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.decision.CommandApiDecisionValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.deployment.CommandApiDeploymentValueLifeCycle;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.ImmutableBpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.deployment.ImmutableDeploymentRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource.ImmutableDmnResourceRepository;
import com.anyilanxin.orcheng.utils.Either;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;

/**
 * DMN 引擎接入（Stream B）单元测试：覆盖 DMN 部署元数据透传/级联删除、`BusinessRuleTask` 双策略与三种绑定、`EvaluateDecision`
 * 持久化审计及有界防护。
 */
class DmnEngineIntegrationTest {
  private static final long REQ_ID = 1001L;
  private static final long DEPLOYMENT_ID = 2001L;
  private static final long DRD_ID = 3001L;
  private static final long DECISION_ID = 4001L;
  private static final long EVAL_ID = 5001L;
  private static final long PROC_DEF_ID = 6001L;
  private static final long PROC_INST_ID = 7001L;
  private static final long ACT_INST_ID = 8001L;
  private static final String TENANT = "tenant-a";

  private static final String SIMPLE_DMN =
      """
      <?xml version="1.0" encoding="UTF-8"?>
      <definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/"
                   xmlns:orcheng="http://anyilanxin.com/orcheng/schema/dmn/1.0"
                   id="drd_discount" name="Discount DRD"
                   namespace="http://anyilanxin.com/dmn/test">
        <decision id="discount" name="Discount"
                  orcheng:versionTag="v1.0" orcheng:historyTimeToLive="30">
          <decisionTable id="dt_1" hitPolicy="FIRST">
            <input id="in_1" label="Amount">
              <inputExpression id="ie_1" typeRef="number">
                <text>amount</text>
              </inputExpression>
            </input>
            <output id="out_1" label="Rate" name="rate" typeRef="number"/>
            <rule id="r_1">
              <inputEntry id="ie_r1"><text>&gt;= 100</text></inputEntry>
              <outputEntry id="oe_r1"><text>0.1</text></outputEntry>
            </rule>
          </decisionTable>
        </decision>
      </definitions>
      """;

  private LogEventWriter writer;
  private Behavior behavior;
  private ImmutableBusinessRepository repository;
  private ImmutableDmnResourceRepository dmnResource;
  private ImmutableBpmnResourceRepository bpmnResource;
  private ImmutableDeploymentRepository deploymentRepo;
  private DmnEngine dmnEngine;
  private ActivityInstanceBehavior activityInstanceBehavior;
  private CatchEventBehavior catchEventBehavior;
  private IncidentBehavior incidentBehavior;
  private VariableBehavior variableBehavior;
  private JobBehavior jobBehavior;
  private DistributeParallelBehavior distributeParallelBehavior;

  @BeforeEach
  void setUp() {
    writer = mock(LogEventWriter.class, RETURNS_DEEP_STUBS);
    behavior = mock(Behavior.class, RETURNS_DEEP_STUBS);
    repository = mock(ImmutableBusinessRepository.class, RETURNS_DEEP_STUBS);
    dmnResource = mock(ImmutableDmnResourceRepository.class);
    bpmnResource = mock(ImmutableBpmnResourceRepository.class);
    deploymentRepo = mock(ImmutableDeploymentRepository.class);
    dmnEngine = mock(DmnEngine.class);
    activityInstanceBehavior = mock(ActivityInstanceBehavior.class);
    catchEventBehavior = mock(CatchEventBehavior.class);
    incidentBehavior = mock(IncidentBehavior.class);
    variableBehavior = mock(VariableBehavior.class);
    jobBehavior = mock(JobBehavior.class);
    distributeParallelBehavior = mock(DistributeParallelBehavior.class);

    final var beanFactory = new DefaultListableBeanFactory();
    when(writer.behavior()).thenReturn(behavior);
    when(writer.getRepository()).thenReturn(repository);
    when(writer.getDmnEngine()).thenReturn(dmnEngine);
    when(writer.getDmnTransformer()).thenReturn(DmnFactory.createTransformer(beanFactory));
    when(writer.getDmnValidator()).thenReturn(new DmnValidator());
    when(writer.millis()).thenReturn(1_700_000_000_000L);
    when(writer.getShardId()).thenReturn(1);
    when(writer.nextKey(anyInt())).thenReturn(EVAL_ID);
    when(writer.nextShardKey(anyLong())).thenReturn(EVAL_ID);

    when(repository.dmnResourceRepository()).thenReturn(dmnResource);
    when(repository.bpmnResourceRepository()).thenReturn(bpmnResource);
    when(repository.deploymentRepository()).thenReturn(deploymentRepo);

    when(behavior.activityInstanceBehavior()).thenReturn(activityInstanceBehavior);
    when(behavior.catchEvent()).thenReturn(catchEventBehavior);
    when(behavior.incidentBehavior()).thenReturn(incidentBehavior);
    when(behavior.variableBehavior()).thenReturn(variableBehavior);
    when(behavior.jobBehavior()).thenReturn(jobBehavior);
    when(behavior.distributeParallelBehavior()).thenReturn(distributeParallelBehavior);

    when(catchEventBehavior.subscribeBoundaryEvent(any(), any())).thenReturn(Either.right(true));
  }

  @Test
  void deployDmnPropagatesVersionTagHistoryTtlAndResourceName() {
    when(dmnResource.getDecisionRequirementVersion("drd_discount", TENANT)).thenReturn(1);
    when(dmnResource.getDecisionVersion("discount", TENANT)).thenReturn(2);
    when(writer.nextGlobalKey()).thenReturn(9001L, DRD_ID, DECISION_ID);

    final DeploymentRecord deployment =
        new DeploymentRecord()
            .setDeploymentId(DEPLOYMENT_ID)
            .setDeploymentName("dmn-pkg")
            .setTenantId(TENANT);
    deployment
        .resourceDefinitions()
        .add()
        .setResourceDefinitionName("discount.dmn")
        .setResource(SIMPLE_DMN.getBytes(StandardCharsets.UTF_8))
        .setTenantId(TENANT);

    final BusinessLogRecord<DeploymentRecord> log = mockLog(DeploymentLifeCycle.CREATE, deployment);
    new DeploymentCreateProcessor(writer).processRecordNew(log);

    final ArgumentCaptor<DecisionDefinitionRecord> decCaptor =
        ArgumentCaptor.forClass(DecisionDefinitionRecord.class);
    verify(writer)
        .addEvent(
            eq(DECISION_ID),
            eq(DecisionDefinitionLifeCycle.CREATED),
            eq(REQ_ID),
            decCaptor.capture());
    assertEquals("v1.0", decCaptor.getValue().getVersionTag());
    assertEquals(30, decCaptor.getValue().getHistoryTimeToLive());
    assertEquals(2, decCaptor.getValue().getDecisionDefinitionVersion());
    assertEquals("discount.dmn", decCaptor.getValue().getResourceDefinitionName());

    final ArgumentCaptor<DeploymentCreateResponseRecord> respCaptor =
        ArgumentCaptor.forClass(DeploymentCreateResponseRecord.class);
    verify(writer)
        .adResponse(
            eq(CommandApiDeploymentValueLifeCycle.CREATE_RESPONSE),
            eq(REQ_ID),
            respCaptor.capture());
    final DeploymentCreateResponseRecord resp = respCaptor.getValue();
    assertEquals(1, resp.getDecisionDefinitions().size());
    assertEquals("v1.0", resp.getDecisionDefinitions().get(0).getVersionTag());
    assertEquals(30, resp.getDecisionDefinitions().get(0).getHistoryTimeToLive());
    assertEquals("discount.dmn", resp.getDecisionDefinitions().get(0).getResourceDefinitionName());
    assertEquals(1, resp.getDecisionRequirementDefinitions().size());
    assertEquals(
        "discount.dmn",
        resp.getDecisionRequirementDefinitions().get(0).getResourceDefinitionName());
  }

  @Test
  void deleteDeploymentApiChecksExistenceAndDispatchesDeleteCommand() {
    final DeploymentDeleteApiProcessor apiProcessor = new DeploymentDeleteApiProcessor(writer);

    final DeploymentDeleteRequestRecord missingReq =
        (DeploymentDeleteRequestRecord)
            new DeploymentDeleteRequestRecord().setDeploymentId(9999L);
    when(deploymentRepo.get(9999L, "")).thenReturn(null);
    apiProcessor.processRecord(mockLog(CommandApiDeploymentValueLifeCycle.DELETE_REQUEST, missingReq));
    verify(writer).adErrorResponse(eq(REQ_ID), eq(-1), anyString());

    final DeploymentRecord existing = new DeploymentRecord().setDeploymentId(DEPLOYMENT_ID);
    final DeploymentDeleteRequestRecord okReq =
        (DeploymentDeleteRequestRecord)
            new DeploymentDeleteRequestRecord().setDeploymentId(DEPLOYMENT_ID);
    when(deploymentRepo.get(DEPLOYMENT_ID, "")).thenReturn(existing);
    apiProcessor.processRecord(mockLog(CommandApiDeploymentValueLifeCycle.DELETE_REQUEST, okReq));
    verify(writer).addCommand(eq(DEPLOYMENT_ID), eq(DeploymentLifeCycle.DELETE), eq(REQ_ID), eq(existing));
  }

  @Test
  void deleteDeploymentProcessorCascadesDmnForLocalAndDistribute() {
    final DeploymentRecord deployment = new DeploymentRecord().setDeploymentId(DEPLOYMENT_ID);
    deployment
        .decisionDefinitions()
        .add()
        .setDecisionDefinitionId(DECISION_ID)
        .setDecisionDefinitionKey("discount");
    deployment
        .decisionRequirementDefinitions()
        .add()
        .setDecisionRequirementDefinitionId(DRD_ID)
        .setDecisionRequirementDefinitionKey("drd_discount");
    deployment
        .resourceDefinitions()
        .add()
        .setResourceDefinitionId(9001L)
        .setResourceDefinitionName("discount.dmn");

    final DeploymentDeleteProcessor processor = new DeploymentDeleteProcessor(writer);
    processor.processRecord(mockLog(DeploymentLifeCycle.DELETE, deployment));

    verify(writer)
        .addEvent(
            eq(DECISION_ID), eq(DecisionDefinitionLifeCycle.DELETED), eq(REQ_ID), any());
    verify(writer)
        .addEvent(
            eq(DRD_ID), eq(DecisionRequirementDefinitionLifeCycle.DELETED), eq(REQ_ID), any());
    verify(writer)
        .addEvent(eq(9001L), eq(ResourceDefinitionLifeCycle.DELETED), eq(REQ_ID), any());
    verify(writer)
        .addEvent(eq(DEPLOYMENT_ID), eq(DeploymentLifeCycle.DELETED), eq(REQ_ID), eq(deployment));
    verify(writer)
        .adResponse(
            eq(CommandApiDeploymentValueLifeCycle.DELETE_RESPONSE),
            eq(REQ_ID),
            any(DeploymentDeleteResponseRecord.class));
    verify(distributeParallelBehavior)
        .addDistributeParallel(
            eq(DEPLOYMENT_ID),
            eq(DeploymentLifeCycle.DELETED_DISTRIBUTE),
            eq(DeploymentLifeCycle.DELETE_DISTRIBUTE_AFTER),
            eq(REQ_ID),
            eq(deployment));

    processor.processRecord(mockLog(DeploymentLifeCycle.DELETED_DISTRIBUTE, deployment));
    verify(writer)
        .addEvent(
            eq(DECISION_ID),
            eq(DecisionDefinitionLifeCycle.DELETED_DISTRIBUTE),
            eq(REQ_ID),
            any());
    verify(writer)
        .addEvent(
            eq(DRD_ID),
            eq(DecisionRequirementDefinitionLifeCycle.DELETED_DISTRIBUTE),
            eq(REQ_ID),
            any());
    verify(writer)
        .addEvent(
            eq(9001L), eq(ResourceDefinitionLifeCycle.DELETED_DISTRIBUTE), eq(REQ_ID), any());
    verify(writer)
        .addEvent(
            eq(DEPLOYMENT_ID),
            eq(DeploymentLifeCycle.DELETED_DISTRIBUTE),
            eq(REQ_ID),
            eq(deployment));
    verify(distributeParallelBehavior).distributeParallelAck(any());
  }

  @Test
  void businessRuleTaskSupportsLatestDeploymentVersionTagAndNullOutput() {
    final DecisionDefinitionRecord def = decisionDef();
    final DmnDecisionRequirementsGraph drg = mock(DmnDecisionRequirementsGraph.class);
    when(dmnResource.getRuntime(DRD_ID)).thenReturn(drg);
    when(variableBehavior.getVariable(PROC_INST_ID, ACT_INST_ID))
        .thenReturn(Map.of("amount", 150));

    final DmnEvaluationOutcome nullOutcome =
        new DmnEvaluationOutcome("discount", "Discount", "FIRST", null, null, List.of(), false);
    when(dmnEngine.evaluateDecisionWithTrace(eq(drg), eq("discount"), any()))
        .thenReturn(nullOutcome);

    // 1) latest + null result preserved
    final BusinessRuleTaskElementProcessor processor = new BusinessRuleTaskElementProcessor(writer);
    when(dmnResource.getLatestDecisionByKey(TENANT, "discount")).thenReturn(def);
    processor.onActivated(dmnTask(OrchengBindingType.latest, null), activityContent());
    verify(variableBehavior)
        .variableUpdate(any(), eq(java.util.Collections.singletonMap("rate", null)));
    verify(activityInstanceBehavior).toCompleting(any());

    // 2) deployment binding
    when(bpmnResource.get(PROC_DEF_ID))
        .thenReturn(new ProcessDefinitionRecord().setDeploymentId(DEPLOYMENT_ID));
    when(dmnResource.getDecisionByDeploymentAndKey(DEPLOYMENT_ID, "discount")).thenReturn(def);
    processor.onActivated(dmnTask(OrchengBindingType.deployment, null), activityContent());
    verify(dmnResource).getDecisionByDeploymentAndKey(DEPLOYMENT_ID, "discount");

    // 3) versionTag binding
    when(dmnResource.getDecisionByKeyAndVersionTag(TENANT, "discount", "v1.0")).thenReturn(def);
    processor.onActivated(dmnTask(OrchengBindingType.versionTag, "v1.0"), activityContent());
    verify(dmnResource).getDecisionByKeyAndVersionTag(TENANT, "discount", "v1.0");
  }

  @Test
  void businessRuleTaskCreatesIncidentAndFailedAuditOnEvaluationFailure() {
    final DecisionDefinitionRecord def = decisionDef();
    final DmnDecisionRequirementsGraph drg = mock(DmnDecisionRequirementsGraph.class);
    when(dmnResource.getLatestDecisionByKey(TENANT, "discount")).thenReturn(def);
    when(dmnResource.getRuntime(DRD_ID)).thenReturn(drg);
    when(dmnEngine.evaluateDecisionWithTrace(eq(drg), eq("discount"), any()))
        .thenThrow(new DmnEvaluationException("upstream_decision", "invalid input value"));

    new BusinessRuleTaskElementProcessor(writer)
        .onActivated(dmnTask(OrchengBindingType.latest, null), activityContent());

    final ArgumentCaptor<DecisionEvaluationRecord> eventCaptor =
        ArgumentCaptor.forClass(DecisionEvaluationRecord.class);
    verify(writer)
        .addEvent(
            eq(EVAL_ID), eq(DecisionEvaluationLifeCycle.FAILED), eq(REQ_ID), eventCaptor.capture());
    assertEquals("upstream_decision", eventCaptor.getValue().getFailedDecisionKey());
    assertEquals("FAILED", eventCaptor.getValue().getState());
    assertEquals(PROC_INST_ID, eventCaptor.getValue().getProcessInstanceId());
    verify(catchEventBehavior, never()).unsubscribeEvent(any());
    verify(incidentBehavior)
        .createActivityIncident(any(), eq(ActivityInstanceLifeCycle.ACTIVATED), anyString());
    verify(activityInstanceBehavior, never()).toCompleting(any());
  }

  @Test
  void businessRuleTaskDispatchesJobWorkerStrategy() {
    final BpmnBusinessRuleTask jobTask = new BpmnBusinessRuleTask("brt_job");
    jobTask.setJobProperties(new BpmnJobProperties());
    when(jobBehavior.createActivityJob(any(), any())).thenReturn(Either.right(true));

    new BusinessRuleTaskElementProcessor(writer).onActivated(jobTask, activityContent());

    verify(jobBehavior).createActivityJob(eq(jobTask.getJobProperties()), any());
    verify(activityInstanceBehavior).onActivated(eq(jobTask), any());
    verify(dmnEngine, never()).evaluateDecisionWithTrace(any(), anyString(), any());
  }

  @Test
  void evaluateDecisionApiPersistsAuditAndHandlesNotFoundAndFailure() {
    final DecisionEvaluateApiProcessor api = new DecisionEvaluateApiProcessor(writer);

    // 1) missing decision -> adErrorResponse
    final DecisionEvaluateRequestRecord missing =
        new DecisionEvaluateRequestRecord()
            .setDecisionDefinitionKey("missing")
            .setTenantId(TENANT);
    when(dmnResource.getLatestDecisionByKey(TENANT, "missing")).thenReturn(null);
    api.processRecord(mockLog(CommandApiDecisionValueLifeCycle.EVALUATE_REQUEST, missing));
    verify(writer).adErrorResponse(eq(REQ_ID), eq(-1), anyString());

    // 2) success -> EVALUATED event + response
    final DecisionDefinitionRecord def = decisionDef();
    final DmnDecisionRequirementsGraph drg = mock(DmnDecisionRequirementsGraph.class);
    when(dmnResource.getDecisionByKeyAndVersion(TENANT, "discount", 1)).thenReturn(def);
    when(dmnResource.getRuntime(DRD_ID)).thenReturn(drg);
    when(dmnEngine.evaluateDecisionWithTrace(eq(drg), eq("discount"), any()))
        .thenReturn(
            new DmnEvaluationOutcome("discount", "Discount", "FIRST", null, 0.1, List.of(), false));

    final DecisionEvaluateRequestRecord okReq =
        new DecisionEvaluateRequestRecord()
            .setDecisionDefinitionKey("discount")
            .setVersion(1)
            .setTenantId(TENANT)
            .setVariables(Map.of("amount", 200));
    api.processRecord(mockLog(CommandApiDecisionValueLifeCycle.EVALUATE_REQUEST, okReq));

    verify(writer)
        .addEvent(
            eq(EVAL_ID),
            eq(DecisionEvaluationLifeCycle.EVALUATED),
            eq(REQ_ID),
            any(DecisionEvaluationRecord.class));
    final ArgumentCaptor<DecisionEvaluateResponseRecord> respCaptor =
        ArgumentCaptor.forClass(DecisionEvaluateResponseRecord.class);
    verify(writer)
        .adResponse(
            eq(CommandApiDecisionValueLifeCycle.EVALUATE_RESPONSE),
            eq(REQ_ID),
            respCaptor.capture());
    assertEquals("0.1", respCaptor.getValue().getDecisionOutputJson());
    assertFalse(respCaptor.getValue().isTraceTruncated());

    // 3) >1MB output -> FAILED event with truncated failure message
    final String huge = "x".repeat(DecisionEvaluationRecordValue.MAX_OUTPUT_JSON_BYTES + 10);
    when(dmnEngine.evaluateDecisionWithTrace(eq(drg), eq("discount"), any()))
        .thenReturn(
            new DmnEvaluationOutcome(
                "discount", "Discount", "FIRST", null, huge, List.of(), false));
    api.processRecord(mockLog(CommandApiDecisionValueLifeCycle.EVALUATE_REQUEST, okReq));
    final ArgumentCaptor<DecisionEvaluationRecord> failCaptor =
        ArgumentCaptor.forClass(DecisionEvaluationRecord.class);
    verify(writer)
        .addEvent(
            eq(EVAL_ID),
            eq(DecisionEvaluationLifeCycle.FAILED),
            eq(REQ_ID),
            failCaptor.capture());
    assertTrue(failCaptor.getValue().getEvaluationFailureMessage().contains("exceeds"));
  }

  @Test
  void traceSerializationTruncatesWhenOver256Kb() {
    final List<EvaluatedDecisionTrace> traces = new ArrayList<>();
    final String payload = "a".repeat(50_000);
    for (int i = 0; i < 8; i++) {
      traces.add(
          new EvaluatedDecisionTrace(
              "d_" + i, "Decision " + i, "DECISION_TABLE", "FIRST", payload, List.of(), List.of()));
    }
    final var bounded = DecisionEvaluationAuditSupport.serializeTraceBounded(traces, false);
    assertTrue(bounded.truncated());
    assertTrue(
        bounded.json().getBytes(StandardCharsets.UTF_8).length
            <= DecisionEvaluationRecordValue.MAX_TRACE_JSON_BYTES);
    assertNotNull(bounded.json());
  }

  @Test
  void failureMessageTruncatedAt4096Chars() {
    final String longMsg = "e".repeat(5000);
    final String truncated = DecisionEvaluationAuditSupport.truncateFailureMessage(longMsg);
    assertEquals(DecisionEvaluationRecordValue.MAX_FAILURE_MESSAGE_CHARS, truncated.length());
    assertEquals("", DecisionEvaluationAuditSupport.truncateFailureMessage(null));
  }

  @Test
  void evaluateDecisionApiRejectsCrossTenantById() {
    final DecisionEvaluateApiProcessor api = new DecisionEvaluateApiProcessor(writer);
    final DecisionDefinitionRecord otherTenantDef =
        decisionDef().setTenantId("tenant-other");
    when(dmnResource.getDecision(DECISION_ID)).thenReturn(otherTenantDef);

    final DecisionEvaluateRequestRecord req =
        new DecisionEvaluateRequestRecord()
            .setDecisionDefinitionId(DECISION_ID)
            .setTenantId(TENANT);
    api.processRecord(mockLog(CommandApiDecisionValueLifeCycle.EVALUATE_REQUEST, req));

    verify(writer).adErrorResponse(eq(REQ_ID), eq(-1), anyString());
    verify(dmnEngine, never()).evaluateDecisionWithTrace(any(), anyString(), any());
  }

  @Test
  void evaluateDecisionApiCapturesHitPolicyExceptionAsFailedAudit() {
    final DecisionEvaluateApiProcessor api = new DecisionEvaluateApiProcessor(writer);
    final DecisionDefinitionRecord def = decisionDef();
    final DmnDecisionRequirementsGraph drg = mock(DmnDecisionRequirementsGraph.class);
    when(dmnResource.getDecision(DECISION_ID)).thenReturn(def);
    when(dmnResource.getRuntime(DRD_ID)).thenReturn(drg);
    when(dmnEngine.evaluateDecisionWithTrace(eq(drg), eq("discount"), any()))
        .thenThrow(new DmnHitPolicyException("Hit policy UNIQUE violated: 2 rules matched"));

    final DecisionEvaluateRequestRecord req =
        new DecisionEvaluateRequestRecord()
            .setDecisionDefinitionId(DECISION_ID)
            .setTenantId(TENANT);
    api.processRecord(mockLog(CommandApiDecisionValueLifeCycle.EVALUATE_REQUEST, req));

    final ArgumentCaptor<DecisionEvaluationRecord> failCaptor =
        ArgumentCaptor.forClass(DecisionEvaluationRecord.class);
    verify(writer)
        .addEvent(
            eq(EVAL_ID),
            eq(DecisionEvaluationLifeCycle.FAILED),
            eq(REQ_ID),
            failCaptor.capture());
    assertEquals("discount", failCaptor.getValue().getFailedDecisionKey());
    assertTrue(failCaptor.getValue().getEvaluationFailureMessage().contains("UNIQUE"));
    final ArgumentCaptor<DecisionEvaluateResponseRecord> respCaptor =
        ArgumentCaptor.forClass(DecisionEvaluateResponseRecord.class);
    verify(writer)
        .adResponse(
            eq(CommandApiDecisionValueLifeCycle.EVALUATE_RESPONSE),
            eq(REQ_ID),
            respCaptor.capture());
    assertEquals("discount", respCaptor.getValue().getFailedDecisionKey());
    assertTrue(respCaptor.getValue().getFailureMessage().contains("UNIQUE"));
  }

  private BpmnBusinessRuleTask dmnTask(
      final OrchengBindingType bindingType, final String versionTag) {
    final BpmnBusinessRuleTask task = new BpmnBusinessRuleTask("brt_dmn");
    final ScriptExpression expr = mock(ScriptExpression.class);
    when(expr.evaluateString(any())).thenReturn(Either.right("discount"));
    when(expr.getSourceText()).thenReturn("discount");
    task.setDecisionId(expr);
    task.setBindingType(bindingType);
    task.setVersionTag(versionTag);
    task.setResultVariable("rate");
    return task;
  }

  private ActivityContent activityContent() {
    final ActivityInstanceRecord rec =
        new ActivityInstanceRecord()
            .setProcessDefinitionId(PROC_DEF_ID)
            .setProcessDefinitionKey("order_proc")
            .setProcessInstanceId(PROC_INST_ID)
            .setActivityInstanceId(ACT_INST_ID)
            .setActivityDefinitionKey("brt_dmn")
            .setTenantId(TENANT);
    return new ActivityContent(rec, REQ_ID, -1L, -1L);
  }

  private DecisionDefinitionRecord decisionDef() {
    return new DecisionDefinitionRecord()
        .setDecisionDefinitionId(DECISION_ID)
        .setDecisionDefinitionKey("discount")
        .setDecisionDefinitionName("Discount")
        .setDecisionDefinitionVersion(1)
        .setDecisionRequirementDefinitionId(DRD_ID)
        .setDecisionRequirementDefinitionKey("drd_discount")
        .setTenantId(TENANT);
  }

  @SuppressWarnings("unchecked")
  private <T extends UnifiedRecordValue<T>> BusinessLogRecord<T> mockLog(
      final com.anyilanxin.orcheng.protocol.business.ValueLifeCycle lifeCycle, final T value) {
    final BusinessLogRecord<T> log = mock(BusinessLogRecord.class);
    when(log.getRequestId()).thenReturn(REQ_ID);
    when(log.getValueState()).thenReturn(lifeCycle);
    when(log.getValue()).thenReturn(value);
    return log;
  }
}
