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
package com.anyilanxin.orcheng.protocol.business;

/**
 * 引擎保留变量名契约（引擎/存储/导出面单源）：内部机械载荷（MI 集合快照、加签展开载荷）以此前缀命名—— 客户端路径写入/删除一律拒绝，导出面按前缀过滤不入业务变量表； MI
 * 计数器（nrOf* 等）为 BPMN 标准业务变量，不在保留之列。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public interface EngineReservedVariables {
  /** 引擎保留变量名前缀 */
  String PREFIX = "__orcheng_";

  /** MI 集合快照（body 作用域，批创建窗口内子实例按游标取元素） */
  String MI_INPUT_COLLECTION = PREFIX + "mi_input_collection";

  /** 加签展开载荷（组活动实例作用域：assignees/mode/phase/taskKey/taskName） */
  String ADD_SIGN_PAYLOAD = PREFIX + "addsign_payload";

  /** 加签组计数器（组活动实例作用域：total/created/completed/terminated/cursor） */
  String ADD_SIGN_COUNTERS = PREFIX + "addsign_counters";

  /** 临时子流程激活集合快照（inner 容器实例作用域，批执行器按游标取目标元素 id） */
  String ADHOC_ACTIVATION_SET = PREFIX + "adhoc_activation_set";
}
