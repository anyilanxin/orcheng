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

import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.EnableRegisterRepositoryAppliers;
import com.anyilanxin.orcheng.store.business.modules.compensation.applier.impl.RocksdbRepositoryCompensationCanceledApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.compensation.applier.impl.RocksdbRepositoryCompensationCompletedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.compensation.applier.impl.RocksdbRepositoryCompensationCreatedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.compensation.applier.impl.RocksdbRepositoryCompensationTriggeredApplierImpl;

/** 补偿订阅域应用器注册器。 */
public final class RepositoryCompensationApplierRegister {

  private RepositoryCompensationApplierRegister() {}

  public static void register(
      final EnableRegisterRepositoryAppliers appliers, final BusinessRepository repository) {
    appliers
        .register(new RocksdbRepositoryCompensationCreatedApplierImpl(repository))
        .register(new RocksdbRepositoryCompensationTriggeredApplierImpl(repository))
        .register(new RocksdbRepositoryCompensationCompletedApplierImpl(repository))
        .register(new RocksdbRepositoryCompensationCanceledApplierImpl(repository));
  }
}
