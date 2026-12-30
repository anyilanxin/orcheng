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
package com.anyilanxin.orcheng.sink.rdbms.model;

import lombok.Getter;
import lombok.Setter;

/**
 * BPMN 2.0.2
 * 补偿订阅行模型。可变列：state、throwActivityInstanceId、compensationActivityInstanceId、waitForCompletion、cancelRollback、variablesJson。
 */
@Getter
@Setter
public class CompensationSubscriptionDbModel {

  private long compensationSubscriptionId;
  private Long processInstanceId;
  private Long processDefinitionId;
  private String definitionKey;
  private Long scopeActivityInstanceId;
  private Long compensableActivityInstanceId;
  private String compensableActivityDefinitionKey;
  private String compensationHandlerId;
  private String handlerType;
  private Long throwActivityInstanceId;
  private Long compensationActivityInstanceId;
  private Long completionSeq;
  private Boolean waitForCompletion;
  private Boolean cancelRollback;
  private String variablesJson;
  private String tenantId;
  private String state;
  private Integer shardId;
}
