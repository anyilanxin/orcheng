/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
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
