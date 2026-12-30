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
import com.anyilanxin.orcheng.protocol.common.RecordValueWithVariables;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;

/** BPMN 2.0.2 条件开始事件评估命令值接口。 */
public interface ConditionalStartEvaluateRecordValue
    extends RecordValue, RecordValueWithVariables, TenantOwned {
  long getConditionalEvaluationId();

  String getProcessDefinitionKey();
}
