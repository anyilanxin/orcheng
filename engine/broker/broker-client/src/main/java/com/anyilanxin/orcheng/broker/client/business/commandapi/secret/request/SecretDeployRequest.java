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
package com.anyilanxin.orcheng.broker.client.business.commandapi.secret.request;

import com.anyilanxin.orcheng.broker.client.business.commandapi.secret.SecretAbstractRequest;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.secret.deploy.SecretDeployRequestRecord;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.secret.CommandApiSecretValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.secret.deploy.SecretDeployRequestRecordValue;

/**
 * 密钥部署请求：钉 DISTRIBUTE_PARTITION（部署族写入口，全局键单写者）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public class SecretDeployRequest extends SecretAbstractRequest<SecretDeployRequestRecordValue> {

  public SecretDeployRequest() {
    super(CommandApiSecretValueLifeCycle.DEPLOY_REQUEST, new SecretDeployRequestRecord());
    setPartitionId(DISTRIBUTE_PARTITION);
  }

  public SecretDeployRequest setSecretName(final String secretName) {
    getValue().setSecretName(secretName);
    return this;
  }

  public SecretDeployRequest setSecretValue(final String secretValue) {
    getValue().setSecretValue(secretValue);
    return this;
  }

  public SecretDeployRequest setTenantId(final String tenantId) {
    getValue().setTenantId(tenantId);
    return this;
  }
}
