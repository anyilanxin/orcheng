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

import static com.anyilanxin.orcheng.structpack.util.BufferUtil.bufferAsString;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapString;

import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.secret.deploy.SecretDeployResponseRecordValue;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.property.IntegerProperty;
import com.anyilanxin.orcheng.structpack.property.LongProperty;
import com.anyilanxin.orcheng.structpack.property.StringProperty;
import org.agrona.DirectBuffer;

/**
 * 密钥部署响应 Record。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
@AutoDeclareProperties
public class SecretDeployResponseRecord extends UnifiedRecordValue<SecretDeployResponseRecord>
    implements SecretDeployResponseRecordValue {
  private final LongProperty secretIdProp = new LongProperty(1, "SECRET_ID", -1);
  private final StringProperty secretNameProp = new StringProperty(2, "SECRET_NAME", "");
  private final IntegerProperty secretVersionProp = new IntegerProperty(3, "SECRET_VERSION", 1);

  public SecretDeployResponseRecord() {
    super(3);
    // formatting:off
    declareProperty(secretIdProp)
        .declareProperty(secretNameProp)
        .declareProperty(secretVersionProp);
    // formatting:on
  }

  @Override
  public long getSecretId() {
    return secretIdProp.getValue();
  }

  public SecretDeployResponseRecord setSecretId(final long secretId) {
    secretIdProp.setValue(secretId);
    return this;
  }

  @Override
  public String getSecretName() {
    return bufferAsString(secretNameProp.getValue());
  }

  public DirectBuffer getSecretNameBuffer() {
    return secretNameProp.getValue();
  }

  public SecretDeployResponseRecord setSecretName(final String secretName) {
    if (secretName != null) {
      secretNameProp.setValue(wrapString(secretName));
    }
    return this;
  }

  public SecretDeployResponseRecord setSecretName(final DirectBuffer secretName) {
    secretNameProp.setValue(secretName);
    return this;
  }

  @Override
  public int getSecretVersion() {
    return secretVersionProp.getValue();
  }

  public SecretDeployResponseRecord setSecretVersion(final int secretVersion) {
    secretVersionProp.setValue(secretVersion);
    return this;
  }
}
