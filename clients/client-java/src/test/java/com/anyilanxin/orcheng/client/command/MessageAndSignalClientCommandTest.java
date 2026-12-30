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
import com.anyilanxin.orcheng.client.command.message.correlation.MessageCorrelationCommandImpl;
import com.anyilanxin.orcheng.client.command.message.correlation.MessageCorrelationCommandResponseImpl;
import com.anyilanxin.orcheng.client.command.signal.correlation.SignalCorrelationCommandImpl;
import com.anyilanxin.orcheng.client.command.signal.correlation.SignalCorrelationCommandResponseImpl;
import com.anyilanxin.orcheng.gateway.grpc.service.MessageServiceGrpc;
import com.anyilanxin.orcheng.gateway.grpc.service.MessageServiceOuterClass;
import com.anyilanxin.orcheng.gateway.grpc.service.SignalServiceGrpc;
import com.anyilanxin.orcheng.gateway.grpc.service.SignalServiceOuterClass;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/** Phase 3 client-java 响应字段映射与前置校验测试。 */
class MessageAndSignalClientCommandTest {

  @Test
  void responseImplMapsAllFieldsAndGetMessageKeyMatchesCorrelationId() {
    final var msgResp =
        new MessageCorrelationCommandResponseImpl(
            MessageServiceOuterClass.MessageCorrelationResponse.newBuilder()
                .setMessageCorrelationId(5001L)
                .setMessageName("payMsg")
                .setCorrelationKey("ord-1")
                .setProcessInstanceId(12L)
                .setTenantId("t1")
                .build());
    assertEquals(5001L, msgResp.getMessageKey());
    assertEquals(5001L, msgResp.getMessageCorrelationId());
    assertEquals("payMsg", msgResp.getMessageName());
    assertEquals("ord-1", msgResp.getCorrelationKey());
    assertEquals(12L, msgResp.getProcessInstanceId());
    assertEquals("t1", msgResp.getTenantId());

    final var sigResp =
        new SignalCorrelationCommandResponseImpl(
            SignalServiceOuterClass.SignalCorrelationResponse.newBuilder()
                .setSignalBroadcastId(6002L)
                .setSignalName("cancelSig")
                .setProcessInstanceId(34L)
                .setTenantId("t2")
                .build());
    assertEquals(6002L, sigResp.getSignalBroadcastId());
    assertEquals("cancelSig", sigResp.getSignalName());
    assertEquals(34L, sigResp.getProcessInstanceId());
    assertEquals("t2", sigResp.getTenantId());
  }

  @Test
  void commandsRejectBlankNamesBeforeSending() {
    final OrchengClientConfiguration cfg = mock(OrchengClientConfiguration.class);
    when(cfg.getDefaultRequestTimeout()).thenReturn(Duration.ofSeconds(5));
    final var msgCmd =
        new MessageCorrelationCommandImpl(
            mock(MessageServiceGrpc.MessageServiceStub.class), cfg, mock(JsonMapper.class), _ -> false);
    msgCmd.messageName("   ");
    assertThrows(IllegalArgumentException.class, msgCmd::send);

    final var sigCmd =
        new SignalCorrelationCommandImpl(
            mock(SignalServiceGrpc.SignalServiceStub.class), cfg, mock(JsonMapper.class), _ -> false);
    sigCmd.signalName("");
    assertThrows(IllegalArgumentException.class, sigCmd::send);
  }
}
