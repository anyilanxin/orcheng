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
package com.anyilanxin.orcheng.store.business.modules.secret.record;

import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.TENANT_ID;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.bufferAsString;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapString;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.secret.SecretRecord;
import com.anyilanxin.orcheng.store.business.core.types.StoreValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.UnpackedObject;
import com.anyilanxin.orcheng.structpack.property.BooleanProperty;
import com.anyilanxin.orcheng.structpack.property.IntegerProperty;
import com.anyilanxin.orcheng.structpack.property.LongProperty;
import com.anyilanxin.orcheng.structpack.property.StringProperty;
import org.agrona.DirectBuffer;

/**
 * 密钥 Entity：密钥 Record 的落库映射（收敛 id 与墓碑标记为存储侧字段，不进协议 Record）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
@AutoDeclareProperties
public class SecretEntity extends UnpackedObject implements StoreValue {
  private final LongProperty secretIdProp = new LongProperty(1, "SECRET_ID", -1);
  private final StringProperty secretNameProp = new StringProperty(2, "SECRET_NAME", "");
  private final StringProperty secretValueProp = new StringProperty(3, "SECRET_VALUE", "");
  private final IntegerProperty secretVersionProp = new IntegerProperty(4, "SECRET_VERSION", 1);
  private final LongProperty updateTimeProp = new LongProperty(5, "UPDATE_TIME", -1);
  private final StringProperty tenantIdProp = new StringProperty(6, TENANT_ID, "");
  private final BooleanProperty deletedProp = new BooleanProperty(7, "SECRET_DELETED", false);

  public SecretEntity() {
    super(7);
    declareProperty(secretIdProp)
        .declareProperty(secretNameProp)
        .declareProperty(secretValueProp)
        .declareProperty(secretVersionProp)
        .declareProperty(updateTimeProp)
        .declareProperty(tenantIdProp)
        .declareProperty(deletedProp);
  }

  public void wrap(final SecretRecord record) {
    setSecretId(record.getSecretId())
        .setSecretName(record.getSecretNameBuffer())
        .setSecretValue(record.getSecretValueBuffer())
        .setSecretVersion(record.getSecretVersion())
        .setUpdateTime(record.getUpdateTime())
        .setTenantId(record.getTenantIdBuffer());
  }

  public SecretRecord unwrap(final SecretRecord record) {
    record.reset();
    return record
        .setSecretId(getSecretId())
        .setSecretName(getSecretNameBuffer())
        .setSecretValue(getSecretValueBuffer())
        .setSecretVersion(getSecretVersion())
        .setUpdateTime(getUpdateTime())
        .setTenantId(getTenantIdBuffer());
  }

  public long getSecretId() {
    return secretIdProp.getValue();
  }

  public SecretEntity setSecretId(final long secretId) {
    secretIdProp.setValue(secretId);
    return this;
  }

  public String getSecretName() {
    return bufferAsString(secretNameProp.getValue());
  }

  public DirectBuffer getSecretNameBuffer() {
    return secretNameProp.getValue();
  }

  public SecretEntity setSecretName(final String secretName) {
    if (secretName != null) {
      secretNameProp.setValue(wrapString(secretName));
    }
    return this;
  }

  public SecretEntity setSecretName(final DirectBuffer secretName) {
    secretNameProp.setValue(secretName);
    return this;
  }

  public String getSecretValue() {
    return bufferAsString(secretValueProp.getValue());
  }

  public DirectBuffer getSecretValueBuffer() {
    return secretValueProp.getValue();
  }

  public SecretEntity setSecretValue(final String secretValue) {
    if (secretValue != null) {
      secretValueProp.setValue(wrapString(secretValue));
    }
    return this;
  }

  public SecretEntity setSecretValue(final DirectBuffer secretValue) {
    secretValueProp.setValue(secretValue);
    return this;
  }

  public int getSecretVersion() {
    return secretVersionProp.getValue();
  }

  public SecretEntity setSecretVersion(final int secretVersion) {
    secretVersionProp.setValue(secretVersion);
    return this;
  }

  public long getUpdateTime() {
    return updateTimeProp.getValue();
  }

  public SecretEntity setUpdateTime(final long updateTime) {
    updateTimeProp.setValue(updateTime);
    return this;
  }

  public String getTenantId() {
    return bufferAsString(tenantIdProp.getValue());
  }

  public DirectBuffer getTenantIdBuffer() {
    return tenantIdProp.getValue();
  }

  public SecretEntity setTenantId(final String tenantId) {
    if (tenantId != null) {
      tenantIdProp.setValue(wrapString(tenantId));
    }
    return this;
  }

  public SecretEntity setTenantId(final DirectBuffer tenantId) {
    tenantIdProp.setValue(tenantId);
    return this;
  }

  public boolean getDeleted() {
    return deletedProp.getValue();
  }

  public SecretEntity setDeleted(final boolean deleted) {
    deletedProp.setValue(deleted);
    return this;
  }

  @Override
  public String toString() {
    return "SecretEntity{secretName="
        + getSecretName()
        + ", secretVersion="
        + getSecretVersion()
        + ", secretId="
        + getSecretId()
        + ", deleted="
        + getDeleted()
        + ", tenantId="
        + getTenantId()
        + "}";
  }
}
