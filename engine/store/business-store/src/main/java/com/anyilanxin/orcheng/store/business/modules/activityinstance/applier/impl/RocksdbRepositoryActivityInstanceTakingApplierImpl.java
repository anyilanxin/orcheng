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
 * 顺序流穿越中事件应用器：仅当存在在途 take 监听器时落库主表与父子/流程索引，供取消实例时回收；无监听器顺序流瞬时穿越，跳过无效落盘与墓碑积累。
 *
 * @author zxuanhong
 * @since 2026.12
 */
public class RocksdbRepositoryActivityInstanceTakingApplierImpl
    implements RepositoryActivityInstanceApplier<ActivityInstanceRecord> {
  private final MutableActivityInstanceRepository activityInstance;

  public RocksdbRepositoryActivityInstanceTakingApplierImpl(final BusinessRepository repository) {
    activityInstance = repository.instanceRepository();
  }

  @Override
  public void applyState(final long key, final ActivityInstanceRecord recordValue) {
    if (recordValue.getListenerType() == ActivityInstanceListenerType.TAKE) {
      activityInstance.save(key, recordValue);
    }
  }

  @Override
  public ActivityInstanceLifeCycle valueState() {
    return ActivityInstanceLifeCycle.TAKING;
  }
}
