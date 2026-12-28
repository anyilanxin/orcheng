/*
 * Copyright © 2026 anyilanxin zxh (anyilanxin@aliyun.com)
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
package com.anyilanxin.orcheng.sink.rdbms.write;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.anyilanxin.orcheng.protocol.business.BusinessEventRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionRecordValue;
import com.anyilanxin.orcheng.protocol.business.record.command.message.MessageSubscriptionType;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionRecordValue;
import com.anyilanxin.orcheng.protocol.business.record.command.signal.SignalSubscriptionType;
import com.anyilanxin.orcheng.sink.rdbms.handler.MessageSubscriptionRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.handler.SignalSubscriptionRecordHandler;
import com.anyilanxin.orcheng.sink.rdbms.model.MessageSubscriptionDbModel;
import com.anyilanxin.orcheng.sink.rdbms.model.SignalSubscriptionDbModel;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Phase 3 sink-rdbms 消息/信号订阅处理器测试。 */
class MessageAndSignalSubscriptionHandlerTest {

  @Test
  @SuppressWarnings("unchecked")
  void messageHandlerExportsDistributeLifecyclesAndCorrelationIds() {
    final MessageSubscriptionRecordHandler handler = new MessageSubscriptionRecordHandler();
    assertTrue(handler.accepts(MessageSubscriptionLifeCycle.CREATED));
    assertTrue(handler.accepts(MessageSubscriptionLifeCycle.DISTRIBUTE_CREATED));
    assertTrue(handler.accepts(MessageSubscriptionLifeCycle.CORRELATED));
    assertTrue(handler.accepts(MessageSubscriptionLifeCycle.CANCELED));
    assertTrue(handler.accepts(MessageSubscriptionLifeCycle.DISTRIBUTE_CANCELED));

    final MessageSubscriptionRecordValue val = mock(MessageSubscriptionRecordValue.class);
    when(val.getMessageSubscriptionId()).thenReturn(11L);
    when(val.getMessageName()).thenReturn("m1");
    when(val.getMessageType()).thenReturn(MessageSubscriptionType.EVENT_SUB_PROCESS);
    when(val.getCorrelationProcessInstanceId()).thenReturn(200L);
    when(val.getCorrelationActivityInstanceId()).thenReturn(300L);

    final BusinessEventRecord<MessageSubscriptionRecordValue> distCreate =
        mock(BusinessEventRecord.class);
    when(distCreate.getValue()).thenReturn(val);
    when(distCreate.getValueState()).thenReturn(MessageSubscriptionLifeCycle.DISTRIBUTE_CREATED);
    when(distCreate.getShardId()).thenReturn(1);

    // 1. 单独窗口：DISTRIBUTE_CREATED 生成 INSERT
    final ChangeBuffer createBuffer = new ChangeBuffer();
    handler.transition(distCreate, createBuffer);
    final List<RowChange> createChanges = List.copyOf(createBuffer.view());
    assertEquals(1, createChanges.size());
    assertEquals(RowChange.Kind.INSERT, createChanges.getFirst().kind());
    assertEquals(
        "DISTRIBUTE_CREATED", ((MessageSubscriptionDbModel) createChanges.getFirst().model()).getState());

    // 2. 同窗口折叠：DISTRIBUTE_CREATED + CORRELATED 保留关联 ID
    final BusinessEventRecord<MessageSubscriptionRecordValue> correlated =
        mock(BusinessEventRecord.class);
    when(correlated.getValue()).thenReturn(val);
    when(correlated.getValueState()).thenReturn(MessageSubscriptionLifeCycle.CORRELATED);
    handler.transition(correlated, createBuffer);
    final List<RowChange> folded = List.copyOf(createBuffer.view());
    assertEquals(1, folded.size());
    assertEquals(RowChange.Kind.INSERT, folded.getFirst().kind());
    final MessageSubscriptionDbModel foldedModel =
        (MessageSubscriptionDbModel) folded.getFirst().model();
    assertEquals("CORRELATED", foldedModel.getState());
    assertEquals(200L, foldedModel.getCorrelationProcessInstanceId());
    assertEquals(300L, foldedModel.getCorrelationActivityInstanceId());

    // 3. 单独窗口：CORRELATED 生成 UPDATE 且携带关联 ID
    final ChangeBuffer updateBuffer = new ChangeBuffer();
    handler.transition(correlated, updateBuffer);
    final List<RowChange> updateChanges = List.copyOf(updateBuffer.view());
    assertEquals(1, updateChanges.size());
    assertEquals(RowChange.Kind.UPDATE, updateChanges.getFirst().kind());
    final MessageSubscriptionDbModel upd =
        (MessageSubscriptionDbModel) updateChanges.getFirst().model();
    assertEquals("CORRELATED", upd.getState());
    assertEquals(200L, upd.getCorrelationProcessInstanceId());
    assertEquals(300L, upd.getCorrelationActivityInstanceId());
  }

  @Test
  @SuppressWarnings("unchecked")
  void signalHandlerExportsDistributeLifecycles() {
    final SignalSubscriptionRecordHandler handler = new SignalSubscriptionRecordHandler();
    assertTrue(handler.accepts(SignalSubscriptionLifeCycle.CREATED));
    assertTrue(handler.accepts(SignalSubscriptionLifeCycle.DISTRIBUTE_CREATED));
    assertTrue(handler.accepts(SignalSubscriptionLifeCycle.CORRELATED));
    assertTrue(handler.accepts(SignalSubscriptionLifeCycle.CANCELED));
    assertTrue(handler.accepts(SignalSubscriptionLifeCycle.DISTRIBUTE_CANCELED));

    final SignalSubscriptionRecordValue val = mock(SignalSubscriptionRecordValue.class);
    when(val.getSignalSubscriptionId()).thenReturn(22L);
    when(val.getSignalName()).thenReturn("s1");
    when(val.getSignalType()).thenReturn(SignalSubscriptionType.EVENT_SUB_PROCESS);

    final BusinessEventRecord<SignalSubscriptionRecordValue> distCreate =
        mock(BusinessEventRecord.class);
    when(distCreate.getValue()).thenReturn(val);
    when(distCreate.getValueState()).thenReturn(SignalSubscriptionLifeCycle.DISTRIBUTE_CREATED);
    when(distCreate.getShardId()).thenReturn(1);

    final ChangeBuffer buffer = new ChangeBuffer();
    handler.transition(distCreate, buffer);
    final List<RowChange> changes = List.copyOf(buffer.view());
    assertEquals(1, changes.size());
    assertEquals(RowChange.Kind.INSERT, changes.getFirst().kind());
    assertEquals(
        "DISTRIBUTE_CREATED", ((SignalSubscriptionDbModel) changes.getFirst().model()).getState());
  }
}
