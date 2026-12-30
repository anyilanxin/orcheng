/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * Software distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.anyilanxin.orcheng.client.command;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.client.OrchengClientConfiguration;
import com.anyilanxin.orcheng.client.command.conditional.evaluate.EvaluateConditionalCommandImpl;
import com.anyilanxin.orcheng.client.command.conditional.evaluate.EvaluateConditionalCommandResponseImpl;
import com.anyilanxin.orcheng.gateway.grpc.service.ConditionalServiceGrpc;
import com.anyilanxin.orcheng.gateway.grpc.service.ConditionalServiceOuterClass;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/** Phase 2 client-java 条件开始事件评估响应映射与前置校验测试。 */
class ConditionalClientCommandTest {

  @Test
  void responseImplMapsReceiptFields() {
    final var resp =
        new EvaluateConditionalCommandResponseImpl(
            ConditionalServiceOuterClass.ConditionalEvaluateResponse.newBuilder()
                .setConditionalEvaluationId(7007L)
                .setTenantId("t1")
                .setProcessDefinitionKey("cond-proc")
                .build());
    assertEquals(7007L, resp.getConditionalEvaluationId());
    assertEquals("t1", resp.getTenantId());
    assertEquals("cond-proc", resp.getProcessDefinitionKey());
  }

  @Test
  void commandRejectsNonPositiveTimeout() {
    final OrchengClientConfiguration cfg = mock(OrchengClientConfiguration.class);
    when(cfg.getDefaultRequestTimeout()).thenReturn(Duration.ofSeconds(5));
    final var cmd =
        new EvaluateConditionalCommandImpl(
            mock(ConditionalServiceGrpc.ConditionalServiceStub.class),
            cfg,
            mock(JsonMapper.class),
            _ -> false);
    assertThrows(IllegalArgumentException.class, () -> cmd.requestTimeout(Duration.ZERO));
    assertThrows(IllegalArgumentException.class, () -> cmd.requestTimeout(Duration.ofSeconds(-1)));
  }

  @Test
  void commandUsesDefaultTenantIdWhenNotOverridden() {
    final OrchengClientConfiguration cfg = mock(OrchengClientConfiguration.class);
    when(cfg.getDefaultRequestTimeout()).thenReturn(Duration.ofSeconds(5));
    when(cfg.getDefaultTenantId()).thenReturn("custom-tenant");
    final var stub = mock(ConditionalServiceGrpc.ConditionalServiceStub.class);
    when(stub.withDeadlineAfter(org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.any()))
        .thenReturn(stub);
    final var cmd =
        new EvaluateConditionalCommandImpl(stub, cfg, mock(JsonMapper.class), _ -> false);
    cmd.send();
    final var captor =
        org.mockito.ArgumentCaptor.forClass(
            ConditionalServiceOuterClass.ConditionalEvaluateRequest.class);
    org.mockito.Mockito.verify(stub)
        .evaluateConditional(captor.capture(), org.mockito.ArgumentMatchers.any());
    assertEquals("custom-tenant", captor.getValue().getTenantId());
  }
}
