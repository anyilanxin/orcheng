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
package com.anyilanxin.orcheng.protocol.business.record.command.decision;

import com.anyilanxin.orcheng.protocol.common.RecordValue;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;

/**
 * 决策评估审计事件 Record 契约。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public interface DecisionEvaluationRecordValue extends TenantOwned, RecordValue {

  /** Raft 帧防护：单条决策输出 JSON 上限（1 MB，超出拒写）。 */
  int MAX_OUTPUT_JSON_BYTES = 1024 * 1024;

  /** Raft 帧防护：单条决策跟踪 JSON 上限（256 KB，超出截断并置 traceTruncated=true）。 */
  int MAX_TRACE_JSON_BYTES = 256 * 1024;

  /** 失败消息字符上限。 */
  int MAX_FAILURE_MESSAGE_CHARS = 4096;

  long getDecisionEvaluationId();

  long getDecisionDefinitionId();

  String getDecisionDefinitionKey();

  String getDecisionDefinitionName();

  int getDecisionDefinitionVersion();

  long getDecisionRequirementDefinitionId();

  String getDecisionRequirementDefinitionKey();

  String getDecisionOutputJson();

  String getEvaluatedDecisionsJson();

  boolean isTraceTruncated();

  String getState();

  String getFailedDecisionKey();

  String getEvaluationFailureMessage();

  long getProcessInstanceId();

  long getActivityInstanceId();

  long getProcessDefinitionId();

  String getProcessDefinitionKey();

  String getActivityDefinitionKey();

  long getEvaluationTime();
}
