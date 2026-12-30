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
package com.anyilanxin.orcheng.client.command.conditional.evaluate;

import com.anyilanxin.orcheng.client.command.CommandWithTenantStep;
import com.anyilanxin.orcheng.client.command.CommandWithVariables;
import com.anyilanxin.orcheng.client.command.FinalCommandStep;
import java.io.InputStream;
import java.util.Map;

/** BPMN 2.0.2 条件开始事件无状态外部评估命令。 */
public interface EvaluateConditionalCommand
    extends CommandWithTenantStep<EvaluateConditionalCommand>,
        FinalCommandStep<EvaluateConditionalCommandResponse>,
        CommandWithVariables<EvaluateConditionalCommand> {

  /** 可选流程定义 key 过滤（为空时评估租户下全部最新活跃条件开始事件）。 */
  EvaluateConditionalCommand processDefinitionKey(String processDefinitionKey);

  @Override
  EvaluateConditionalCommand variables(String variables);

  @Override
  EvaluateConditionalCommand variables(Object variables);

  @Override
  EvaluateConditionalCommand variables(InputStream variables);

  @Override
  EvaluateConditionalCommand variables(Map<String, Object> variables);

  @Override
  EvaluateConditionalCommand variable(String key, Object value);
}
