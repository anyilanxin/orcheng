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
package com.anyilanxin.orcheng.client.command.processinstance;

import com.anyilanxin.orcheng.client.command.FinalCommandStep;

/**
 * 手动清空指定已完结历史流程实例命令。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public interface DeleteProcessInstanceHistoryCommand
    extends FinalCommandStep<DeleteProcessInstanceHistoryCommandResponse> {

  /** 指定要清空的已完结流程实例 id */
  DeleteProcessInstanceHistoryCommand processInstanceId(long processInstanceId);
}
