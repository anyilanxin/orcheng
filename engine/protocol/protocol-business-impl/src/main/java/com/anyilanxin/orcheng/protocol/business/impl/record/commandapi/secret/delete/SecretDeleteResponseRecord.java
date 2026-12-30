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
package com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.secret.delete;

import static com.anyilanxin.orcheng.structpack.util.BufferUtil.bufferAsString;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.wrapString;

import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.secret.delete.SecretDeleteResponseRecordValue;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.property.StringProperty;
import org.agrona.DirectBuffer;

/**
 * 密钥删除响应 Record。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
@AutoDeclareProperties
public class SecretDeleteResponseRecord extends UnifiedRecordValue<SecretDeleteResponseRecord>
    implements SecretDeleteResponseRecordValue {
  private final StringProperty secretNameProp = new StringProperty(1, "SECRET_NAME", "");

  public SecretDeleteResponseRecord() {
    super(1);
    declareProperty(secretNameProp);
  }

  @Override
  public String getSecretName() {
    return bufferAsString(secretNameProp.getValue());
  }

  public DirectBuffer getSecretNameBuffer() {
    return secretNameProp.getValue();
  }

  public SecretDeleteResponseRecord setSecretName(final String secretName) {
    if (secretName != null) {
      secretNameProp.setValue(wrapString(secretName));
    }
    return this;
  }

  public SecretDeleteResponseRecord setSecretName(final DirectBuffer secretName) {
    secretNameProp.setValue(secretName);
    return this;
  }
}
