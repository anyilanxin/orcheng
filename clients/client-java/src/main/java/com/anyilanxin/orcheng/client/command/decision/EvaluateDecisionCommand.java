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
package com.anyilanxin.orcheng.client.command.decision;

import com.anyilanxin.orcheng.client.command.CommandWithVariables;
import com.anyilanxin.orcheng.client.command.FinalCommandStep;

/**
 * 独立决策评估命令：在引擎侧求值已部署的 DMN 决策、落盘审计事件并返回输出与有界决策跟踪。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public interface EvaluateDecisionCommand
    extends FinalCommandStep<EvaluateDecisionCommandResponse>,
        CommandWithVariables<EvaluateDecisionCommand> {

  EvaluateDecisionCommand decisionDefinitionId(long decisionDefinitionId);

  EvaluateDecisionCommand decisionDefinitionKey(String decisionDefinitionKey);

  EvaluateDecisionCommand version(int version);

  EvaluateDecisionCommand versionTag(String versionTag);

  EvaluateDecisionCommand tenantId(String tenantId);
}
