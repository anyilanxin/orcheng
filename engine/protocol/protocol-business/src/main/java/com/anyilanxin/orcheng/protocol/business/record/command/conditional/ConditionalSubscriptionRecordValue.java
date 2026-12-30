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
package com.anyilanxin.orcheng.protocol.business.record.command.conditional;

import com.anyilanxin.orcheng.protocol.common.RecordValue;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;

/** 条件事件订阅 Record 契约。 */
public interface ConditionalSubscriptionRecordValue extends RecordValue, TenantOwned {
  long getConditionalSubscriptionId();

  ConditionalSubscriptionType getSubscriptionType();

  boolean isInterrupting();

  boolean isLastEvaluated();

  long getProcessDefinitionId();

  String getProcessDefinitionKey();

  long getProcessInstanceId();

  String getActivityDefinitionKey();

  long getActivityInstanceId();

  String getConditionExpression();

  default int getEventDefinitionIndex() {
    return 0;
  }
}
