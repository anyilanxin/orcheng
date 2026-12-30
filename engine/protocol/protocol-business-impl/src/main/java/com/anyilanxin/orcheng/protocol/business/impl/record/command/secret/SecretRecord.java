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
package com.anyilanxin.orcheng.protocol.business.impl.record.command.secret;

import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.TENANT_ID;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.bufferAsString;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapString;

import com.anyilanxin.orcheng.protocol.business.record.command.secret.SecretRecordValue;
import com.anyilanxin.orcheng.protocol.common.TenantOwned;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.property.IntegerProperty;
import com.anyilanxin.orcheng.structpack.property.LongProperty;
import com.anyilanxin.orcheng.structpack.property.StringProperty;
import com.fasterxml.jackson.annotation.JsonIgnore;
import org.agrona.DirectBuffer;

/**
 * 密钥 Record：部署族资源载荷，随 DistributeParallel 扇出全分区。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
@AutoDeclareProperties
public class SecretRecord extends UnifiedRecordValue<SecretRecord> implements SecretRecordValue {
  private final LongProperty secretIdProp = new LongProperty(1, "SECRET_ID", -1);
  private final StringProperty secretNameProp = new StringProperty(2, "SECRET_NAME", "");
  private final StringProperty secretValueProp = new StringProperty(3, "SECRET_VALUE", "");
  private final IntegerProperty secretVersionProp = new IntegerProperty(4, "SECRET_VERSION", 1);
  private final LongProperty updateTimeProp = new LongProperty(5, "UPDATE_TIME", -1);
  private final StringProperty tenantIdProp =
      new StringProperty(6, TENANT_ID, TenantOwned.DEFAULT_TENANT_IDENTIFIER);

  public SecretRecord() {
    super(6);
    declareProperty(secretIdProp)
        .declareProperty(secretNameProp)
        .declareProperty(secretValueProp)
        .declareProperty(secretVersionProp)
        .declareProperty(updateTimeProp)
        .declareProperty(tenantIdProp);
  }

  @Override
  public long getSecretId() {
    return secretIdProp.getValue();
  }

  public SecretRecord setSecretId(final long secretId) {
    secretIdProp.setValue(secretId);
    return this;
  }

  @Override
  public String getSecretName() {
    return bufferAsString(secretNameProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getSecretNameBuffer() {
    return secretNameProp.getValue();
  }

  public SecretRecord setSecretName(final String secretName) {
    if (secretName != null) {
      secretNameProp.setValue(wrapString(secretName));
    }
    return this;
  }

  public SecretRecord setSecretName(final DirectBuffer secretName) {
    secretNameProp.setValue(secretName);
    return this;
  }

  @Override
  public String getSecretValue() {
    return bufferAsString(secretValueProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getSecretValueBuffer() {
    return secretValueProp.getValue();
  }

  public SecretRecord setSecretValue(final String secretValue) {
    if (secretValue != null) {
      secretValueProp.setValue(wrapString(secretValue));
    }
    return this;
  }

  public SecretRecord setSecretValue(final DirectBuffer secretValue) {
    secretValueProp.setValue(secretValue);
    return this;
  }

  @Override
  public int getSecretVersion() {
    return secretVersionProp.getValue();
  }

  public SecretRecord setSecretVersion(final int secretVersion) {
    secretVersionProp.setValue(secretVersion);
    return this;
  }

  @Override
  public long getUpdateTime() {
    return updateTimeProp.getValue();
  }

  public SecretRecord setUpdateTime(final long updateTime) {
    updateTimeProp.setValue(updateTime);
    return this;
  }

  @Override
  public String getTenantId() {
    return bufferAsString(tenantIdProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getTenantIdBuffer() {
    return tenantIdProp.getValue();
  }

  public SecretRecord setTenantId(final String tenantId) {
    if (tenantId != null) {
      tenantIdProp.setValue(wrapString(tenantId));
    }
    return this;
  }

  public SecretRecord setTenantId(final DirectBuffer tenantId) {
    tenantIdProp.setValue(tenantId);
    return this;
  }

  @Override
  public String toString() {
    return "SecretRecord{secretId="
        + getSecretId()
        + ", secretName='"
        + getSecretName()
        + "', secretValue='***', secretVersion="
        + getSecretVersion()
        + ", updateTime="
        + getUpdateTime()
        + ", tenantId='"
        + getTenantId()
        + "'}";
  }

  @Override
  protected SecretRecord newRecord() {
    return new SecretRecord();
  }
}
