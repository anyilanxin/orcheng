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
package com.anyilanxin.orcheng.store.business.modules.conditional.applier;

import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.EnableRegisterRepositoryAppliers;
import com.anyilanxin.orcheng.store.business.modules.conditional.applier.impl.RocksdbRepositoryConditionalCanceledApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.conditional.applier.impl.RocksdbRepositoryConditionalCreatedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.conditional.applier.impl.RocksdbRepositoryConditionalDistributeCanceledApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.conditional.applier.impl.RocksdbRepositoryConditionalDistributeCreatedApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.conditional.applier.impl.RocksdbRepositoryConditionalTriggeredApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.conditional.applier.impl.RocksdbRepositoryConditionalUpdatedApplierImpl;

/** 条件事件域应用器注册器。 */
public class RepositoryConditionalApplierRegister {

  public static void register(
      final EnableRegisterRepositoryAppliers appliers, final BusinessRepository repository) {
    appliers
        .register(new RocksdbRepositoryConditionalCreatedApplierImpl(repository))
        .register(new RocksdbRepositoryConditionalUpdatedApplierImpl(repository))
        .register(new RocksdbRepositoryConditionalTriggeredApplierImpl(repository))
        .register(new RocksdbRepositoryConditionalCanceledApplierImpl(repository))
        .register(new RocksdbRepositoryConditionalDistributeCreatedApplierImpl(repository))
        .register(new RocksdbRepositoryConditionalDistributeCanceledApplierImpl(repository));
  }
}
