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
package com.anyilanxin.orcheng.store.admin;

import com.anyilanxin.orcheng.protocol.admin.AdminValueLifeCycle;
import com.anyilanxin.orcheng.protocol.admin.AdminValueType;
import com.anyilanxin.orcheng.protocol.admin.record.RecordType;
import com.anyilanxin.orcheng.protocol.common.RecordValue;
import com.anyilanxin.orcheng.store.admin.modules.admin.applier.RepositoryAdminApplierRegister;
import com.anyilanxin.orcheng.store.admin.modules.business.applier.RepositoryBusinessApplierRegister;
import com.anyilanxin.orcheng.store.admin.modules.delayed.applier.RepositoryDelayedApplierRegister;
import com.anyilanxin.orcheng.store.admin.modules.node.applier.RepositoryNodeOrdinalApplierRegister;
import com.anyilanxin.orcheng.store.admin.modules.partition.applier.RepositoryPartitionShardApplierRegister;

/**
 * admin 面日志重放 applier 注册表：按（RecordType, ValueType, LifeCycle）三分量索引分派到领域方法。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
@SuppressWarnings({"unchecked", "rawtypes"})
public final class AdminStoreAppliers implements AdminRegisterRepositoryAppliers {
  private final AdminRecordApplierMap applierMap;
  private final SqliteAdminStore repository;

  public AdminStoreAppliers(final SqliteAdminStore repository) {
    this.repository = repository;
    applierMap = new AdminRecordApplierMap();
    initRegister();
  }

  private void initRegister() {
    RepositoryAdminApplierRegister.register(this, repository);
    RepositoryBusinessApplierRegister.register(this, repository);
    RepositoryDelayedApplierRegister.register(this, repository);
    RepositoryNodeOrdinalApplierRegister.register(this, repository.nodeOrdinalRepository());
    RepositoryPartitionShardApplierRegister.register(this, repository.partitionShardRepository());
  }

  @Override
  public AdminStoreAppliers register(final AdminApplier applier) {
    final AdminValueType valueType = applier.valueType();
    final AdminValueLifeCycle valueState = applier.lifeCycle();
    if (valueType == null) {
      throw new IllegalStateException("value type is null");
    }
    if (valueState == null) {
      throw new IllegalStateException("value state is null");
    }
    applierMap.put(RecordType.EVENT, applier.valueType(), applier.lifeCycle(), applier);
    return this;
  }

  @Override
  public void applyState(
      final long key,
      final AdminValueType valueType,
      final AdminValueLifeCycle valueState,
      final RecordValue recordValue) {
    final AdminApplier applier = applierMap.get(RecordType.EVENT, valueType, valueState);
    if (applier != null) {
      applier.applyState(key, recordValue);
    }
  }
}
