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
package com.anyilanxin.orcheng.engine.bpmn.authorization;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.configuration.broker.AuthorizationCfg;
import com.anyilanxin.orcheng.configuration.broker.BrokerCfg;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.command.timer.TimerDueDateChecker;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.conditional.processor.ConditionalStartEvaluateApiProcessor;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.decision.DecisionEvaluateApiProcessor;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.deployment.processor.DeploymentCreateApiProcessor;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.expression.ExpressionEvaluateApiProcessor;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.message.processor.MessageCorrelationApiProcessor;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.signal.processor.SignalCorrelationApiProcessor;
import com.anyilanxin.orcheng.engine.dmn.DmnEngine;
import com.anyilanxin.orcheng.protocol.business.impl.eventlog.BusinessLogRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.conditional.evaluate.ConditionalEvaluateRequestRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.decision.DecisionEvaluateRequestRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.deployment.create.DeploymentCreateRequestRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.expression.EvaluateExpressionRequestRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.message.correlation.MessageCorrelationRequestRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.signal.correlation.SignalCorrelationRequestRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.DeploymentLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.expression.CommandApiExpressionValueLifeCycle;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.store.business.ImmutableBusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource.ImmutableDmnResourceRepository;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.ObjectProvider;

/**
 * R2-P0-07：验证 DeploymentCreate / DecisionEvaluate / Message / Signal / Conditional /
 * Expression 六个命令 API 处理器在授权启用时的角色、身份与跨租户拦截（统一返回 {@link AuthorizationDeniedException#CODE}），
 * 以及授权关闭或同租户/管理员身份时的正常放行。
 */
class ApiProcessorAuthorizationTest {
  private static final long REQ_ID = 9001L;

  private LogEventWriter writer;
  private AuthorizationCfg authCfg;
  private ImmutableDmnResourceRepository dmnRepo;

  @BeforeEach
  void setUp() {
    writer = mock(LogEventWriter.class);
    final BrokerCfg brokerCfg = new BrokerCfg();
    authCfg = brokerCfg.getAuthorization();
    authCfg.setEnabled(true);
    authCfg.setAdminGroups(List.of("admin"));

    @SuppressWarnings("unchecked")
    final ObjectProvider<BrokerCfg> provider = mock(ObjectProvider.class);
    when(provider.getIfAvailable()).thenReturn(brokerCfg);
    final BeanFactory beanFactory = mock(BeanFactory.class);
    when(beanFactory.getBeanProvider(BrokerCfg.class)).thenReturn(provider);
    when(writer.getBeanFactory()).thenReturn(beanFactory);

    final ImmutableBusinessRepository repo = mock(ImmutableBusinessRepository.class);
    dmnRepo = mock(ImmutableDmnResourceRepository.class);
    when(repo.dmnResourceRepository()).thenReturn(dmnRepo);
    when(writer.getRepository()).thenReturn(repo);
    when(writer.getDmnEngine()).thenReturn(mock(DmnEngine.class));

    final TimerDueDateChecker timerChecker = mock(TimerDueDateChecker.class);
    when(timerChecker.isStartTimerGateOpen()).thenReturn(true);
    when(writer.timerChecker()).thenReturn(timerChecker);
    when(writer.nextGlobalKey()).thenReturn(100L);
    when(writer.nextShardKey()).thenReturn(200L);
  }

  @SuppressWarnings("unchecked")
  private static <T extends UnifiedRecordValue> BusinessLogRecord<T> logRecord(final T value) {
    final BusinessLogRecord<T> record = mock(BusinessLogRecord.class);
    when(record.getRequestId()).thenReturn(REQ_ID);
    when(record.getValue()).thenReturn(value);
    return record;
  }

  @Test
  void deploymentCreateRejectsNonAdminAndAllowsAdmin() {
    final DeploymentCreateApiProcessor processor = new DeploymentCreateApiProcessor(writer);
    final DeploymentCreateRequestRecord req = new DeploymentCreateRequestRecord();
    req.setTenantId("tenant-a");

    // 普通用户无权创建部署
    when(writer.currentAuthorizationMetadata())
        .thenReturn("{\"userId\":\"u1\",\"tenantId\":\"tenant-a\",\"groups\":[]}");
    processor.processRecord(logRecord(req));
    verify(writer).adErrorResponse(eq(REQ_ID), eq(AuthorizationDeniedException.CODE), any());
    verify(writer, never()).addCommand(anyLong(), eq(DeploymentLifeCycle.CREATE), anyLong(), any());

    // 管理员放行
    when(writer.currentAuthorizationMetadata())
        .thenReturn("{\"userId\":\"root\",\"tenantId\":\"tenant-b\",\"groups\":[\"admin\"]}");
    processor.processRecord(logRecord(req));
    verify(writer).addCommand(anyLong(), eq(DeploymentLifeCycle.CREATE), eq(REQ_ID), any());
  }

  @Test
  void decisionEvaluateRejectsCrossTenantCaller() {
    final DecisionEvaluateApiProcessor processor = new DecisionEvaluateApiProcessor(writer);
    final DecisionEvaluateRequestRecord req =
        new DecisionEvaluateRequestRecord()
            .setDecisionDefinitionKey("price-rule")
            .setTenantId("tenant-b")
            .setVariables(Map.of("x", 1));

    when(writer.currentAuthorizationMetadata())
        .thenReturn("{\"userId\":\"u1\",\"tenantId\":\"tenant-a\",\"groups\":[]}");
    processor.processRecord(logRecord(req));
    verify(writer).adErrorResponse(eq(REQ_ID), eq(AuthorizationDeniedException.CODE), any());
    verify(dmnRepo, never()).getLatestDecisionByKey(any(), any());
  }

  @Test
  void messageSignalAndConditionalRejectCrossTenantWith403() {
    when(writer.currentAuthorizationMetadata())
        .thenReturn("{\"userId\":\"u1\",\"tenantId\":\"tenant-a\",\"groups\":[]}");

    final MessageCorrelationRequestRecord msgReq =
        new MessageCorrelationRequestRecord()
            .setMessageName("order-paid")
            .setCorrelationKey("k1")
            .setTenantId("tenant-b");
    new MessageCorrelationApiProcessor(writer).processRecord(logRecord(msgReq));

    final SignalCorrelationRequestRecord sigReq =
        new SignalCorrelationRequestRecord().setSignalName("cancel-all").setTenantId("tenant-b");
    new SignalCorrelationApiProcessor(writer).processRecord(logRecord(sigReq));

    final ConditionalEvaluateRequestRecord condReq =
        new ConditionalEvaluateRequestRecord()
            .setProcessDefinitionKey("proc-1")
            .setTenantId("tenant-b");
    new ConditionalStartEvaluateApiProcessor(writer).processRecord(logRecord(condReq));

    verify(writer, org.mockito.Mockito.times(3))
        .adErrorResponse(eq(REQ_ID), eq(AuthorizationDeniedException.CODE), any());
  }

  @Test
  void expressionEvaluateRequiresAuthenticatedOperatorWhenEnabledAndPassesWhenDisabled() {
    final ExpressionEvaluateApiProcessor processor = new ExpressionEvaluateApiProcessor(writer);
    final EvaluateExpressionRequestRecord req =
        new EvaluateExpressionRequestRecord().setExpression("=1 + 2").setVariables(Map.of());

    // 授权开启且缺失操作人 -> 403 拒绝
    when(writer.currentAuthorizationMetadata()).thenReturn("");
    processor.processRecord(logRecord(req));
    verify(writer).adErrorResponse(eq(REQ_ID), eq(AuthorizationDeniedException.CODE), any());
    verify(writer, never())
        .adResponse(eq(CommandApiExpressionValueLifeCycle.EVALUATE_RESPONSE), anyLong(), any());

    // 授权关闭 -> 放行并正常求值
    authCfg.setEnabled(false);
    processor.processRecord(logRecord(req));
    verify(writer)
        .adResponse(eq(CommandApiExpressionValueLifeCycle.EVALUATE_RESPONSE), eq(REQ_ID), any());
  }
}
