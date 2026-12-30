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
package com.anyilanxin.orcheng.protocol.business.record.command.compensation;

import com.anyilanxin.orcheng.protocol.common.RecordValue;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;
import com.anyilanxin.orcheng.structpack.JsonSerializable;
import java.util.Map;

/** BPMN 2.0.2 补偿订阅记录值契约。 */
public interface CompensationSubscriptionRecordValue
    extends RecordValue, JsonSerializable, TenantOwned {

  long getCompensationSubscriptionId();

  long getProcessInstanceId();

  long getProcessDefinitionId();

  String getProcessDefinitionKey();

  long getScopeActivityInstanceId();

  long getCompensableActivityInstanceId();

  String getCompensableActivityDefinitionKey();

  String getCompensationHandlerId();

  CompensationHandlerType getHandlerType();

  long getThrowActivityInstanceId();

  long getCompensationActivityInstanceId();

  long getCompletionSeq();

  boolean isWaitForCompletion();

  Map<String, Object> getVariables();

  CompensationSubscriptionLifeCycle getState();

  boolean isCancelRollback();
}
