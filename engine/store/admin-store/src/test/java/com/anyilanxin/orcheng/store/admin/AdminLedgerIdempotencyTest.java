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

import static org.assertj.core.api.Assertions.assertThat;

import com.anyilanxin.orcheng.protocol.admin.impl.record.command.node.NodeOrdinalMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.node.NodeOrdinalRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionShardMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionShardRecord;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 验证 NodeOrdinalStore.save 与 PartitionShardStore.save 的幂等防覆盖守卫（ENG-P0-07）。 */
class AdminLedgerIdempotencyTest {
  @TempDir Path directory;

  @Test
  void saveDoesNotOverwriteExistingNodeOrdinalOrPartitionShardLedgers() {
    try (var store = SqliteAdminStore.open(directory)) {
      store.runInTransaction(
          () -> {
            final var nodeMeta = new NodeOrdinalMetaRecord().setVersion(1).setMaxNodeOrdinal(5);
            nodeMeta.nodeOrdinals().add().setMemberId("node-1").setNodeOrdinal(1);
            store.nodeOrdinalRepository().save(nodeMeta);

            final var shardMeta = new PartitionShardMetaRecord().setVersion(1).setMaxPartitionShardId(9);
            shardMeta
                .sources()
                .add()
                .setPartitionGroup("business")
                .setPartitionId(1)
                .setShardId(2);
            store.partitionShardRepository().save(shardMeta);
          });

      // 模拟切主后重复触发初始化 save()：不得清空既有台账
      store.runInTransaction(
          () -> {
            store
                .nodeOrdinalRepository()
                .save(new NodeOrdinalMetaRecord().setVersion(1).setMaxNodeOrdinal(0));
            store
                .partitionShardRepository()
                .save(new PartitionShardMetaRecord().setVersion(1).setMaxPartitionShardId(0));
          });

      final var nodeMetaAfter = store.callInTransaction(() -> store.nodeOrdinalRepository().getNodeOrdinalMeta());
      assertThat(nodeMetaAfter.getMaxNodeOrdinal()).isEqualTo(5);
      assertThat(nodeMetaAfter.getNodeOrdinals()).hasSize(1);
      assertThat(nodeMetaAfter.getNodeOrdinals().getFirst().getMemberId()).isEqualTo("node-1");

      final var shardMetaAfter =
          store.callInTransaction(() -> store.partitionShardRepository().getPartitionShardMeta());
      assertThat(shardMetaAfter.getMaxPartitionShardId()).isEqualTo(9);
      assertThat(shardMetaAfter.getSources()).hasSize(1);
      assertThat(shardMetaAfter.getSources().getFirst().getShardId()).isEqualTo(2);
    }
  }

  @Test
  void partitionShardAppliedUpsertsSingleRowPerPartitionWithoutOrphanRows() {
    try (var store = SqliteAdminStore.open(directory)) {
      store.runInTransaction(
          () -> {
            final var first =
                new PartitionShardRecord()
                    .setPartitionGroup("business")
                    .setPartitionId(2)
                    .setShardId(5);
            store.partitionShardRepository().applied(first);

            // 模拟重试后同一分区分配新 shardId：PK (partition_group, partition_id) 原地覆盖，不留孤儿行
            final var retried =
                new PartitionShardRecord()
                    .setPartitionGroup("business")
                    .setPartitionId(2)
                    .setShardId(6);
            store.partitionShardRepository().applied(retried);
          });

      final var all =
          store.callInTransaction(() -> store.partitionShardRepository().getPartitionShards());
      assertThat(all).hasSize(1);
      final var lookup =
          store.callInTransaction(
              () -> store.partitionShardRepository().getPartitionShard("business", 2));
      assertThat(lookup).isNotNull();
      assertThat(lookup.getShardId()).isEqualTo(6);
    }
  }
}
