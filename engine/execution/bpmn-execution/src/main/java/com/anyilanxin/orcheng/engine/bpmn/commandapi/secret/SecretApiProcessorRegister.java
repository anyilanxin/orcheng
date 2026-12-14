/*
 * Copyright © 2026 anyilanxin zxh (anyilanxin@aliyun.com)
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
package com.anyilanxin.orcheng.engine.bpmn.commandapi.secret;

import com.anyilanxin.orcheng.engine.bpmn.LogEventProcessors;
import com.anyilanxin.orcheng.engine.bpmn.LogEventWriter;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.secret.processor.SecretDeleteApiProcessor;
import com.anyilanxin.orcheng.engine.bpmn.commandapi.secret.processor.SecretDeployApiProcessor;

/**
 * 密钥 API 处理器注册器。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public final class SecretApiProcessorRegister {

  public static void registerRepository(
      final LogEventProcessors processors, final LogEventWriter writer) {
    processors
        .onCommand(new SecretDeployApiProcessor(writer))
        .onCommand(new SecretDeleteApiProcessor(writer));
  }
}
