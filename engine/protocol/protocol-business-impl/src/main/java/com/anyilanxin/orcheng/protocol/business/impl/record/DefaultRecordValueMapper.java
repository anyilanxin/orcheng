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
package com.anyilanxin.orcheng.protocol.business.impl.record;

import com.anyilanxin.orcheng.protocol.business.RecordMappingIndex;
import com.anyilanxin.orcheng.protocol.business.ValueLifeCycle;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.CommandRecordRegister;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.CommandApiRecordRegister;
import com.anyilanxin.orcheng.protocol.business.record.RecordValueMapper;
import com.anyilanxin.orcheng.protocol.business.record.RecordValueMapperRegister;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import java.util.function.Supplier;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * 业务协议 Record 值映射默认实现：Record 与落库值的转换。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
@SuppressWarnings({"rawtypes", "unchecked"})
public class DefaultRecordValueMapper<RECORD extends UnifiedRecordValue>
    implements RecordValueMapper<RECORD>, RecordValueMapperRegister<RECORD> {
  private final Supplier<RECORD>[] valueSuppliers;
  private final RECORD[] valueCache;

  public static RecordValueMapper getInstance() {
    return new DefaultRecordValueMapper();
  }

  private DefaultRecordValueMapper() {
    valueSuppliers = new Supplier[RecordMappingIndex.size()];
    valueCache = (RECORD[]) new UnifiedRecordValue[RecordMappingIndex.size()];
    registerInit();
  }

  private int requireValidIndex(final ValueLifeCycle lifeCycle) {
    if (lifeCycle == null) {
      throw new IllegalArgumentException("ValueLifeCycle must not be null");
    }
    final int index = lifeCycle.recordIndex();
    if (index < 0 || index >= valueSuppliers.length) {
      throw new IllegalStateException(
          "Record index out of bounds for value life cycle "
              + lifeCycle.name()
              + ": "
              + index
              + " (capacity="
              + valueSuppliers.length
              + ")");
    }
    return index;
  }

  @Override
  public RecordValueMapperRegister register(
      final ValueLifeCycle lifeCycle, final Supplier<RECORD> recordSupplier) {
    final int index = requireValidIndex(lifeCycle);
    if (valueSuppliers[index] != null) {
      throw new IllegalStateException(
          "Record value mapper has already been registered:"
              + valueSuppliers[index].getClass().getName());
    }
    valueSuppliers[index] = recordSupplier;
    valueCache[index] = recordSupplier.get();
    return this;
  }

  private void registerInit() {
    CommandApiRecordRegister.register(this);
    CommandRecordRegister.register(this);
  }

  @Override
  public RECORD getValue(final ValueLifeCycle lifeCycle) {
    final int index = requireValidIndex(lifeCycle);
    final Supplier<RECORD> valueSupplier = valueSuppliers[index];
    if (valueSupplier == null) {
      throw new IllegalStateException(
          "No record value supplier registered for value life cycle " + lifeCycle.name());
    }
    return valueSupplier.get();
  }

  @Override
  public RECORD getCacheValue(final ValueLifeCycle lifeCycle) {
    final RECORD record = getCacheValueForRead(lifeCycle);
    record.reset();
    return record;
  }

  @Override
  public RECORD getCacheValueForRead(final ValueLifeCycle lifeCycle) {
    final int index = requireValidIndex(lifeCycle);
    final RECORD record = valueCache[index];
    if (record == null) {
      throw new IllegalStateException(
          "No record value cache registered for value life cycle " + lifeCycle.name());
    }
    return record;
  }

  @Override
  public RECORD copyValue(final ValueLifeCycle lifeCycle, final RECORD value) {
    final RECORD copyRecord = getValue(lifeCycle);
    final var valueBuffer = new UnsafeBuffer(new byte[value.getLength()]);
    value.write(valueBuffer, 0);
    copyRecord.wrap(valueBuffer, 0, valueBuffer.capacity());
    return copyRecord;
  }

  @Override
  public RECORD copyCacheValue(final ValueLifeCycle lifeCycle, final RECORD value) {
    final RECORD copyRecord = getCacheValueForRead(lifeCycle);
    final var valueBuffer = new UnsafeBuffer(new byte[value.getLength()]);
    value.write(valueBuffer, 0);
    copyRecord.wrap(valueBuffer, 0, valueBuffer.capacity());
    return copyRecord;
  }
}
