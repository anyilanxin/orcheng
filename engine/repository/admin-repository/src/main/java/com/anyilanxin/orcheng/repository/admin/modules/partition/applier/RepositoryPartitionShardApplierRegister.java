/*
 * Copyright © 2026 anyilanxin zxh(anyilanxin@aliyun.com)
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
package com.anyilanxin.orcheng.repository.admin.modules.partition.applier;

import com.anyilanxin.orcheng.repository.admin.AdminRegisterRepositoryAppliers;
import com.anyilanxin.orcheng.repository.admin.modules.partition.MutablePartitionShardRepository;
import com.anyilanxin.orcheng.repository.admin.modules.partition.applier.impl.PartitionShardAppliedApplier;
import com.anyilanxin.orcheng.repository.admin.modules.partition.applier.impl.PartitionShardMetaCreatedApplier;
import com.anyilanxin.orcheng.repository.admin.modules.partition.applier.impl.PartitionShardMetaUpdatedApplier;
import com.anyilanxin.orcheng.repository.admin.modules.partition.applier.impl.PartitionShardTransferredApplier;
import com.anyilanxin.orcheng.repository.admin.modules.partition.applier.impl.PartitionShardTransferredRemoveApplier;

/**
 * 分区分片域应用器注册器。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class RepositoryPartitionShardApplierRegister {

  public static void register(
      final AdminRegisterRepositoryAppliers appliers,
      final MutablePartitionShardRepository repository) {
    appliers
        .register(new PartitionShardAppliedApplier(repository))
        .register(new PartitionShardTransferredApplier(repository))
        .register(new PartitionShardTransferredRemoveApplier(repository))
        .register(new PartitionShardMetaCreatedApplier(repository))
        .register(new PartitionShardMetaUpdatedApplier(repository));
  }
}
