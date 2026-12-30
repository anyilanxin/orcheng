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
package com.anyilanxin.connector.http.client.model;

import com.anyilanxin.connector.generator.java.annotation.DataExample;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * REST 连接器响应模型：{@code {status, headers, body}}——headers 为展平视图（无值空串、单值 字符串、多值列表），body 为解析后的响应体（合法
 * JSON 解析为对象且保留 null 字段，否则原样 字符串，无 body 或空白体为 {@code null}）。
 */
public record HttpConnectorResult(int status, Map<String, Object> headers, Object body) {

  /** 建模器输出映射提示的示例响应（resultExpression 的 tooltip 数据源） */
  @DataExample(feel = "= body.order.id")
  public static HttpConnectorResult example() {
    final Map<String, Object> headers = new LinkedHashMap<>();
    headers.put("Content-Type", "application/json");
    final Map<String, Object> order = new LinkedHashMap<>();
    order.put("id", "123");
    order.put("total", "100.00€");
    final Map<String, Object> body = new LinkedHashMap<>();
    body.put("order", order);
    return new HttpConnectorResult(200, headers, body);
  }
}
