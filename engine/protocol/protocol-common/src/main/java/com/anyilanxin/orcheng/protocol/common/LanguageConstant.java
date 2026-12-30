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
package com.anyilanxin.orcheng.protocol.common;

/**
 * 请求语言头契约常量：客户端 SDK、网关 gRPC/REST 端点与 webapp 查询面四方引用同一常量，不写字面量。 头取值为 {@link
 * LanguageType#tag()}（精确匹配，非法值由各入口响亮拒绝）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public interface LanguageConstant {

  /** 请求语言头名（gRPC metadata 与 HTTP header 同名同值） */
  String X_ORCHENG_LANGUAGE = "x-orcheng-language";
}
