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
package com.anyilanxin.orcheng.protocol.business.record.commandapi.record.usertask.assignee;

import com.anyilanxin.orcheng.protocol.business.record.commandapi.RequestRecordValue;
import com.anyilanxin.orcheng.structpack.JsonSerializable;

/**
 * 用户任务改派请求 Value。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public interface UserTaskAssigneeRequestRecordValue extends RequestRecordValue, JsonSerializable {

  /** 改派目标审批人（管理员动作：引擎直接写入任务行 assignee，不校验候选人归属） */
  String getAssignee();

  UserTaskAssigneeRequestRecordValue setAssignee(final String assignee);
}
