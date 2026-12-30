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
package com.anyilanxin.orcheng.broker.client.business.commandapi.processinstance.request;

import com.anyilanxin.orcheng.broker.client.business.commandapi.processinstance.ProcessInstanceAbstractRequest;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.processinstance.deletehistory.ProcessInstanceDeleteHistoryRequestRecord;
import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.processinstance.CommandApiProcessInstanceValueLifeCycle;

/**
 * 历史流程实例手动清空请求：按实例 id 路由至所属分区，触发指定已完结实例的历史归档原子清理。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class ProcessInstanceDeleteHistoryRequest
    extends ProcessInstanceAbstractRequest<ProcessInstanceDeleteHistoryRequestRecord> {

  public ProcessInstanceDeleteHistoryRequest(final long processInstanceId) {
    super(
        CommandApiProcessInstanceValueLifeCycle.DELETE_HISTORY_REQUEST,
        new ProcessInstanceDeleteHistoryRequestRecord());
    setKey(processInstanceId);
  }
}
