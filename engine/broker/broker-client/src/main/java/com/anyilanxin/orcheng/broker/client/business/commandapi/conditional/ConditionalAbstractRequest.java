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
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.broker.client.business.commandapi.conditional;

import com.anyilanxin.orcheng.broker.client.business.commandapi.CommandApiBrokerRequest;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.RequestRecordValue;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.conditional.CommandApiConditionalValueLifeCycle;

/** 条件事件类请求抽象基类。 */
public abstract class ConditionalAbstractRequest<VALUE extends RequestRecordValue>
    extends CommandApiBrokerRequest<VALUE> {

  public ConditionalAbstractRequest(
      final CommandApiConditionalValueLifeCycle lifeCycle, final VALUE value) {
    super(ValueType.CONDITIONAL_API, lifeCycle, value);
  }
}
