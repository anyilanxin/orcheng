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
package com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.processinstance.deletehistory;

import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.processinstance.deletehistory.ProcessInstanceDeleteHistoryRequestRecordValue;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;

/**
 * 历史流程实例手动清空请求 Record（实例定位走记录 key）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
@AutoDeclareProperties
public class ProcessInstanceDeleteHistoryRequestRecord
    extends UnifiedRecordValue<ProcessInstanceDeleteHistoryRequestRecord>
    implements ProcessInstanceDeleteHistoryRequestRecordValue {
  public ProcessInstanceDeleteHistoryRequestRecord() {
    super(1);
  }
}
