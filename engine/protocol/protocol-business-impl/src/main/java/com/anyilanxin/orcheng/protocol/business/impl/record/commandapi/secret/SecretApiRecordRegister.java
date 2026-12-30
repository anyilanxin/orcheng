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
package com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.secret;

import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.secret.delete.SecretDeleteRequestRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.secret.delete.SecretDeleteResponseRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.secret.deploy.SecretDeployRequestRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.secret.deploy.SecretDeployResponseRecord;
import com.anyilanxin.orcheng.protocol.business.record.RecordValueMapperRegister;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.secret.CommandApiSecretValueLifeCycle;

/**
 * 密钥域 API Record 注册器。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public class SecretApiRecordRegister {
  private SecretApiRecordRegister() {}

  @SuppressWarnings({"rawtypes", "unchecked"})
  public static void register(final RecordValueMapperRegister valueMapper) {
    valueMapper
        .register(CommandApiSecretValueLifeCycle.DEPLOY_REQUEST, SecretDeployRequestRecord::new)
        .register(CommandApiSecretValueLifeCycle.DEPLOY_RESPONSE, SecretDeployResponseRecord::new)
        .register(CommandApiSecretValueLifeCycle.DELETE_REQUEST, SecretDeleteRequestRecord::new)
        .register(CommandApiSecretValueLifeCycle.DELETE_RESPONSE, SecretDeleteResponseRecord::new);
  }
}
