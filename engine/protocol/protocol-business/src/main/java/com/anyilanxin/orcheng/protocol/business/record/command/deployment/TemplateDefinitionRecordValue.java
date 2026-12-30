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
package com.anyilanxin.orcheng.protocol.business.record.command.deployment;

import com.anyilanxin.orcheng.protocol.common.RecordValue;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;
import java.util.Map;

/**
 * 模板定义记录值：承载模板 key/name、部署递增版本与所属资源/部署关联。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public interface TemplateDefinitionRecordValue extends TenantOwned, RecordValue {

  long getTemplateDefinitionId();

  /** 模板标识（模板 JSON 顶层 id） */
  String getTemplateDefinitionKey();

  String getTemplateDefinitionName();

  /** 按 (key, tenantId) 递增的部署版本 */
  int getTemplateDefinitionVersion();

  String getVersionTag();

  long getDeploymentId();

  long getResourceDefinitionId();

  String getResourceDefinitionName();

  byte[] getChecksum();

  byte[] getResource();

  String getTenantId();

  Map<String, Object> getExtendedData();
}
