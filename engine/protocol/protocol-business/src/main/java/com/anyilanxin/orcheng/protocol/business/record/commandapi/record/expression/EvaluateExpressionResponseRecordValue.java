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
package com.anyilanxin.orcheng.protocol.business.record.commandapi.record.expression;

import com.anyilanxin.orcheng.protocol.business.record.commandapi.ResponseRecordValue;
import com.anyilanxin.orcheng.structpack.JsonSerializable;

/**
 * 表达式评估结果 Record 契约。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public interface EvaluateExpressionResponseRecordValue
    extends ResponseRecordValue, JsonSerializable {

  /** 评估结果，可为任意 JSON 兼容结构（标量/集合/对象）。 */
  Object getResult();
}
