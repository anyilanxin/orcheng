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
package com.anyilanxin.orcheng.engine.bpmn.command.deployment.processor;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.Behavior;
import com.anyilanxin.orcheng.engine.bpmn.command.behavior.impl.DistributeParallelBehavior;
import com.anyilanxin.orcheng.engine.bpmn.exception.EngineRollbackException;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DeploymentRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ResourceDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.TemplateDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.deployment.create.DeploymentCreateResponseRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.DeploymentLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.ResourceDefinitionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.TemplateDefinitionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.deployment.CommandApiDeploymentValueLifeCycle;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/**
 * 模板部署独立转换链验证：合法模板生成模板定义并回填响应、全区分发写 CREATED_DISTRIBUTE、非法 JSON/非对象/缺 id 抛回滚且不写模板事件。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
class DeploymentCreateTemplateProcessorTest {
  private static final long REQUEST_ID = 400L;
  private static final long DEPLOYMENT_ID = 99L;
  private static final long RESOURCE_ID = 100L;
  private static final long TEMPLATE_ID = 11L;

  private LogEventWriter writer;
  private DistributeParallelBehavior distributeParallelBehavior;
  private DeploymentCreateProcessor processor;

  @BeforeEach
  void setUp() {
    writer = mock(LogEventWriter.class, RETURNS_DEEP_STUBS);
    final Behavior behavior = mock(Behavior.class, RETURNS_DEEP_STUBS);
    distributeParallelBehavior = behavior.distributeParallelBehavior();
    when(writer.behavior()).thenReturn(behavior);
    when(writer.getRepository().templateDefinitionRepository().getVersion("http-hello", "t1"))
        .thenReturn(2);
    when(writer.nextGlobalKey()).thenReturn(RESOURCE_ID, TEMPLATE_ID);
    processor = new DeploymentCreateProcessor(writer);
  }

  @Test
  void validTemplateProducesDefinitionAndResponseAndDistributeEvents() {
    final byte[] json =
        "{\"id\":\"http-hello\",\"name\":\"HTTP Hello\",\"properties\":[]}"
            .getBytes(StandardCharsets.UTF_8);
    final DeploymentRecord deployment = deploymentWithTemplate(json);
    final BusinessLogRecord<DeploymentRecord> logRecord = logRecord(deployment);

    processor.processRecordNew(logRecord);

    final ArgumentCaptor<TemplateDefinitionRecord> templateCaptor =
        ArgumentCaptor.forClass(TemplateDefinitionRecord.class);
    verify(writer)
        .addEvent(
            eq(TEMPLATE_ID),
            eq(TemplateDefinitionLifeCycle.CREATED),
            eq(REQUEST_ID),
            templateCaptor.capture());
    verify(writer)
        .addEvent(
            eq(RESOURCE_ID),
            eq(ResourceDefinitionLifeCycle.CREATED),
            eq(REQUEST_ID),
            any(ResourceDefinitionRecord.class));
    verify(distributeParallelBehavior)
        .addDistributeParallel(
            eq(DEPLOYMENT_ID),
            eq(DeploymentLifeCycle.CREATE_DISTRIBUTE),
            eq(DeploymentLifeCycle.CREATE_DISTRIBUTE_AFTER),
            eq(REQUEST_ID),
            eq(deployment));

    final TemplateDefinitionRecord written = templateCaptor.getValue();
    assertEquals(TEMPLATE_ID, written.getTemplateDefinitionId());
    assertEquals("http-hello", written.getTemplateDefinitionKey());
    assertEquals("HTTP Hello", written.getTemplateDefinitionName());
    assertEquals(2, written.getTemplateDefinitionVersion());
    assertEquals(DEPLOYMENT_ID, written.getDeploymentId());
    assertEquals(RESOURCE_ID, written.getResourceDefinitionId());
    assertEquals("hello.template", written.getResourceDefinitionName());
    assertEquals("t1", written.getTenantId());
    assertArrayEquals(json, written.getResource());

    final ArgumentCaptor<DeploymentCreateResponseRecord> responseCaptor =
        ArgumentCaptor.forClass(DeploymentCreateResponseRecord.class);
    verify(writer)
        .adResponse(
            eq(CommandApiDeploymentValueLifeCycle.CREATE_RESPONSE),
            eq(REQUEST_ID),
            responseCaptor.capture());
    final DeploymentCreateResponseRecord response = responseCaptor.getValue();
    assertEquals(1, response.getTemplateDefinitions().size());
    final var view = response.getTemplateDefinitions().get(0);
    assertEquals(TEMPLATE_ID, view.getTemplateDefinitionId());
    assertEquals("http-hello", view.getTemplateDefinitionKey());
    assertEquals(2, view.getTemplateDefinitionVersion());
    assertEquals(RESOURCE_ID, view.getResourceDefinitionId());
  }

  @Test
  void distributeTargetWritesTemplateCreatedDistributeEvent() {
    final DeploymentRecord deployment = deploymentWithTemplate(validJson());
    processor.processRecordNew(logRecord(deployment));

    processor.processRecordDistribute(logRecord(deployment));

    verify(writer)
        .addEvent(
            eq(TEMPLATE_ID),
            eq(TemplateDefinitionLifeCycle.CREATED_DISTRIBUTE),
            eq(REQUEST_ID),
            any(TemplateDefinitionRecord.class));
    verify(writer)
        .addEvent(
            eq(RESOURCE_ID),
            eq(ResourceDefinitionLifeCycle.CREATED_DISTRIBUTE),
            eq(REQUEST_ID),
            any(ResourceDefinitionRecord.class));
    verify(distributeParallelBehavior).distributeParallelAck(any());
  }

  @Test
  void invalidJsonRollsBackWithoutWritingTemplateEvent() {
    final DeploymentRecord deployment =
        deploymentWithTemplate("{broken".getBytes(StandardCharsets.UTF_8));
    assertThrows(
        EngineRollbackException.class, () -> processor.processRecordNew(logRecord(deployment)));
    verify(writer).adErrorResponse(eq(REQUEST_ID), eq(-1), contains("template parse error"));
    verify(writer, never())
        .addEvent(anyLong(), eq(TemplateDefinitionLifeCycle.CREATED), anyLong(), any());
  }

  @Test
  void nonObjectOrBlankJsonRollsBackWithoutWritingTemplateEvent() {
    for (final String bad : new String[] {"", "[]", "null", "123"}) {
      final DeploymentRecord deployment = deploymentWithTemplate(bad.getBytes(StandardCharsets.UTF_8));
      assertThrows(
          EngineRollbackException.class, () -> processor.processRecordNew(logRecord(deployment)));
    }
    verify(writer, never())
        .addEvent(anyLong(), eq(TemplateDefinitionLifeCycle.CREATED), anyLong(), any());
  }

  @Test
  void missingTemplateIdRollsBackWithoutWritingTemplateEvent() {
    final DeploymentRecord deployment =
        deploymentWithTemplate("{\"name\":\"no-id\"}".getBytes(StandardCharsets.UTF_8));
    assertThrows(
        EngineRollbackException.class, () -> processor.processRecordNew(logRecord(deployment)));
    verify(writer).adErrorResponse(eq(REQUEST_ID), eq(-1), eq("template id is required"));
    verify(writer, never())
        .addEvent(anyLong(), eq(TemplateDefinitionLifeCycle.CREATED), anyLong(), any());
  }

  private static byte[] validJson() {
    return "{\"id\":\"http-hello\",\"name\":\"HTTP Hello\"}".getBytes(StandardCharsets.UTF_8);
  }

  private static DeploymentRecord deploymentWithTemplate(final byte[] json) {
    final DeploymentRecord deployment =
        new DeploymentRecord()
            .setDeploymentId(DEPLOYMENT_ID)
            .setDeploymentName("tpl-deploy")
            .setTenantId("t1");
    final ResourceDefinitionRecord resource = deployment.resourceDefinitions().add();
    resource
        .setResourceDefinitionName("hello.template")
        .setResource(json);
    return deployment;
  }

  @SuppressWarnings("unchecked")
  private static BusinessLogRecord<DeploymentRecord> logRecord(final DeploymentRecord deployment) {
    final BusinessLogRecord<DeploymentRecord> record = mock(BusinessLogRecord.class);
    when(record.getKey()).thenReturn(DEPLOYMENT_ID);
    when(record.getRequestId()).thenReturn(REQUEST_ID);
    when(record.getValue()).thenReturn(deployment);
    return record;
  }
}
