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
package com.anyilanxin.connector.runtime.core.testutil.response;

import com.anyilanxin.orcheng.client.command.expression.EvaluateExpressionCommandResponse;

public class EvaluateExpressionResponseDummy implements EvaluateExpressionCommandResponse {

  private final Object result;

  public EvaluateExpressionResponseDummy(Object result) {
    this.result = result;
  }

  @Override
  public Object getResult() {
    return result;
  }
}
