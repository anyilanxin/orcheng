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
package com.anyilanxin.orcheng.engine.bpmn.commandapi.secret;

import com.anyilanxin.orcheng.engine.bpmn.LogEventProcessorSingleState;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.secret.CommandApiSecretValueLifeCycle;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;

/**
 * 密钥 API 处理器抽象基类。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public abstract class SecretApiAbstractProcessor<T extends UnifiedRecordValue>
    implements LogEventProcessorSingleState<T> {

  @Override
  public ValueType valueType() {
    return ValueType.SECRET_API;
  }

  @Override
  public abstract CommandApiSecretValueLifeCycle valueLifeCycle();
}
