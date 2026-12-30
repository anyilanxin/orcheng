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
package com.anyilanxin.orcheng.protocol.business.record.commandapi.record.deployment.create;

/**
 * 部署返回的模板定义信息。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public interface DeploymentTemplateDefinitionResponseRecordValue {

  long getTemplateDefinitionId();

  /** 模板标识（模板 JSON 顶层 id） */
  String getTemplateDefinitionKey();

  String getTemplateDefinitionName();

  int getTemplateDefinitionVersion();

  String getVersionTag();

  long getResourceDefinitionId();

  String getResourceDefinitionName();

  byte[] getChecksum();
}
