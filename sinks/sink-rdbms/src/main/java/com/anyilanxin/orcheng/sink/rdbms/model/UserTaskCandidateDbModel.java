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

/** 任务候选链接行模型（一行一个候选，USER=候选人/GROUP=候选组）。 */
@Getter
@Setter
public class UserTaskCandidateDbModel {

  private long taskId;
  private long processInstanceId;
  private String candidateType;
  private String candidateValue;
  private Integer shardId;
}
