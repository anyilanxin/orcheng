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
package com.anyilanxin.orcheng.repository.admin.modules.partition.applier.impl;

import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionShardRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.partition.PartitionShardLifeCycle;
import com.anyilanxin.orcheng.repository.admin.modules.partition.MutablePartitionShardRepository;
import com.anyilanxin.orcheng.repository.admin.modules.partition.applier.PartitionShardApplier;

/**
 * 分区代理分片被迁出：从分区分片记录中移除已转移的代理分片标识。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public class PartitionShardTransferredRemoveApplier implements PartitionShardApplier {
  private final MutablePartitionShardRepository repositoryPartitionShard;

  public PartitionShardTransferredRemoveApplier(final MutablePartitionShardRepository repository) {
    repositoryPartitionShard = repository;
  }

  @Override
  public PartitionShardLifeCycle lifeCycle() {
    return PartitionShardLifeCycle.TRANSFERRED_REMOVE;
  }

  @Override
  public void applyState(final long key, final PartitionShardRecord recordValue) {
    repositoryPartitionShard.transferredRemove(recordValue);
  }
}
