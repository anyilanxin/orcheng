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
package com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.secret.deploy;

import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.TENANT_ID;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.bufferAsString;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapString;

import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.secret.deploy.SecretDeployRequestRecordValue;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.property.StringProperty;
import org.agrona.DirectBuffer;

/**
 * 密钥部署请求 Record。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
@AutoDeclareProperties
public class SecretDeployRequestRecord extends UnifiedRecordValue<SecretDeployRequestRecord>
    implements SecretDeployRequestRecordValue {
  private final StringProperty secretNameProp = new StringProperty(1, "SECRET_NAME", "");
  private final StringProperty secretValueProp = new StringProperty(2, "SECRET_VALUE", "");
  private final StringProperty tenantIdProp =
      new StringProperty(3, TENANT_ID, TenantOwned.DEFAULT_TENANT_IDENTIFIER);

  public SecretDeployRequestRecord() {
    super(3);
    // formatting:off
    declareProperty(secretNameProp)
        .declareProperty(secretValueProp)
        .declareProperty(tenantIdProp);
    // formatting:on
  }

  @Override
  public SecretDeployRequestRecordValue setSecretName(final String secretName) {
    secretNameProp.setValue(wrapString(secretName));
    return this;
  }

  public String getSecretName() {
    return bufferAsString(secretNameProp.getValue());
  }

  public DirectBuffer getSecretNameBuffer() {
    return secretNameProp.getValue();
  }

  @Override
  public SecretDeployRequestRecordValue setSecretValue(final String secretValue) {
    secretValueProp.setValue(wrapString(secretValue));
    return this;
  }

  public String getSecretValue() {
    return bufferAsString(secretValueProp.getValue());
  }

  public DirectBuffer getSecretValueBuffer() {
    return secretValueProp.getValue();
  }

  @Override
  public SecretDeployRequestRecordValue setTenantId(final String tenantId) {
    tenantIdProp.setValue(wrapString(tenantId));
    return this;
  }

  public String getTenantId() {
    return bufferAsString(tenantIdProp.getValue());
  }

  public DirectBuffer getTenantIdBuffer() {
    return tenantIdProp.getValue();
  }
}
