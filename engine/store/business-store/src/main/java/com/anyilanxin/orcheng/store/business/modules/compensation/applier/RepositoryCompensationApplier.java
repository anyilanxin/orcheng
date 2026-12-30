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
package com.anyilanxin.orcheng.store.business.modules.compensation.applier;

import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.compensation.CompensationSubscriptionRecord;
import com.anyilanxin.orcheng.store.business.BusinessApplier;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.compensation.MutableCompensationEventRepository;

/** 补偿订阅事件应用器基类。 */
public abstract class RepositoryCompensationApplier
    implements BusinessApplier<CompensationSubscriptionRecord> {
  protected final MutableCompensationEventRepository compensationRepository;

  protected RepositoryCompensationApplier(final BusinessRepository repository) {
    this.compensationRepository = repository.compensationEventRepository();
  }

  @Override
  public ValueType valueType() {
    return ValueType.COMPENSATION_SUBSCRIPTION;
  }
}
