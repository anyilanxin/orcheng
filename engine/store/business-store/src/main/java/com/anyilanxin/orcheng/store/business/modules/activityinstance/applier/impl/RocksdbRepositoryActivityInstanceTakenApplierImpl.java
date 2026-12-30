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
package com.anyilanxin.orcheng.store.business.modules.activityinstance.applier.impl;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.activityinstance.ActivityInstanceListenerType;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.activityinstance.MutableActivityInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.activityinstance.applier.RepositoryActivityInstanceApplier;

/**
 * 顺序流已穿越事件应用器：与 {@link RocksdbRepositoryActivityInstanceTakingApplierImpl} 对称，仅删除曾因 take
 * 监听器落库的活跃顺序流行及索引，避免无监听器路径产生大量空删墓碑。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public class RocksdbRepositoryActivityInstanceTakenApplierImpl
    implements RepositoryActivityInstanceApplier<ActivityInstanceRecord> {
  private final MutableActivityInstanceRepository activityInstance;

  public RocksdbRepositoryActivityInstanceTakenApplierImpl(final BusinessRepository repository) {
    activityInstance = repository.instanceRepository();
  }

  @Override
  public void applyState(final long key, final ActivityInstanceRecord recordValue) {
    if (recordValue.getListenerType() == ActivityInstanceListenerType.TAKE) {
      activityInstance.delete(
          recordValue.getProcessInstanceId(), recordValue.getParentActivityInstanceId(), key);
    }
  }

  @Override
  public ActivityInstanceLifeCycle valueState() {
    return ActivityInstanceLifeCycle.TAKEN;
  }
}
