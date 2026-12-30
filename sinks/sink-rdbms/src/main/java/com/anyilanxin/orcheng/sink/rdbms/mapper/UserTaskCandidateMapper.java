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

package com.anyilanxin.orcheng.sink.rdbms.mapper;

import com.anyilanxin.orcheng.sink.rdbms.model.UserTaskCandidateDbModel;
import org.apache.ibatis.annotations.Param;

/** 任务候选链接表语句（XML：mapper/UserTaskCandidateMapper.xml）。 */
public interface UserTaskCandidateMapper {

  int insert(UserTaskCandidateDbModel model);

  /** 任务候选整任务刷新的清空腿：按任务删全部候选行。 */
  int cleanupByTask(@Param("taskId") long taskId);

  int cleanupHistory(@Param("processInstanceId") long processInstanceId);

  int removePartition(@Param("shardId") int shardId);

  int clearAll();
}
