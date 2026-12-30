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
package com.anyilanxin.orcheng.store.business.modules.conditional.applier.impl;

import com.anyilanxin.orcheng.protocol.business.impl.record.command.conditional.ConditionalSubscriptionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.conditional.ConditionalSubscriptionLifeCycle;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.modules.conditional.MutableConditionalEventRepository;
import com.anyilanxin.orcheng.store.business.modules.conditional.applier.RepositoryConditionalApplier;

/** 条件开始订阅跨分区创建事件应用器。 */
public class RocksdbRepositoryConditionalDistributeCreatedApplierImpl
    implements RepositoryConditionalApplier<ConditionalSubscriptionRecord> {
  private final MutableConditionalEventRepository repository;

  public RocksdbRepositoryConditionalDistributeCreatedApplierImpl(
      final BusinessRepository repository) {
    this.repository = repository.conditionalEventRepository();
  }

  @Override
  public ConditionalSubscriptionLifeCycle valueState() {
    return ConditionalSubscriptionLifeCycle.DISTRIBUTE_CREATED;
  }

  @Override
  public void applyState(final long key, final ConditionalSubscriptionRecord record) {
    repository.save(key, record);
  }
}
