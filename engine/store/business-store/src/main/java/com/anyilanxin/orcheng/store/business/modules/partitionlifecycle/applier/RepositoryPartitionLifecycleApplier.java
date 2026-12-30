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
package com.anyilanxin.orcheng.store.business.modules.partitionlifecycle.applier;

import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.record.command.partitionlifecycle.PartitionLifecycleLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.partitionlifecycle.PartitionLifecycleRecordValue;
import com.anyilanxin.orcheng.store.business.BusinessApplier;

/**
 * 分区生命周期独立命令域事件应用器接口。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public interface RepositoryPartitionLifecycleApplier<Record extends PartitionLifecycleRecordValue>
    extends BusinessApplier<Record> {
  @Override
  default ValueType valueType() {
    return ValueType.PARTITION_LIFECYCLE;
  }

  @Override
  PartitionLifecycleLifeCycle valueState();
}
