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
package com.anyilanxin.orcheng.protocol.business.record.commandapi.record.conditional.evaluate;

import com.anyilanxin.orcheng.protocol.business.record.commandapi.RequestRecordValue;
import com.anyilanxin.orcheng.protocol.common.RecordValueWithVariables;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;
import com.anyilanxin.orcheng.structpack.JsonSerializable;

/** BPMN 2.0.2 条件开始事件外部评估请求值接口。 */
public interface ConditionalEvaluateRequestRecordValue
    extends TenantOwned, RecordValueWithVariables, RequestRecordValue, JsonSerializable {
  String getProcessDefinitionKey();
}
