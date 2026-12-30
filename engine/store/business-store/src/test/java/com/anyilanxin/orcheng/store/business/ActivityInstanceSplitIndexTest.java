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
package com.anyilanxin.orcheng.store.business;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.anyilanxin.orcheng.bpm.common.BpmnElementType;
import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.activityinstance.ActivityInstanceRecord;
import com.anyilanxin.orcheng.store.business.core.ColumnCopyType;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.rocksdb.DefaultRocksdbFactory;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 验证 ActivityInstanceRepository.splitLocalFamilyData 正确迁移父子与定义复合索引（ENG-P0-25）。 */
class ActivityInstanceSplitIndexTest {
  @TempDir Path tempDir;

  @Test
  void splitLocalFamilyDataPreservesParentAndDefinitionIndexes() throws Exception {
    final int shardId = 3;
    final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    final KvStore donorDb = openDb(tempDir.resolve("donor"), meters);
    final KvStore receiverDb = openDb(tempDir.resolve("receiver"), meters);
    try {
      final BusinessRepository donor = new RocksdbBusinessRepository(null, donorDb, null, meters);
      final long piId = donor.keyGeneratorRepository().nextKey(shardId);
      final long parentId = donor.keyGeneratorRepository().nextKey(shardId);
      final long childId = donor.keyGeneratorRepository().nextKey(shardId);

      final var child =
          new ActivityInstanceRecord()
              .setActivityInstanceId(childId)
              .setProcessInstanceId(piId)
              .setRootProcessInstanceId(piId)
              .setParentActivityInstanceId(parentId)
              .setProcessDefinitionId(77L)
              .setProcessDefinitionKey("proc_split")
              .setActivityDefinitionKey("task_1")
              .setActivityDefinitionType(BpmnElementType.SERVICE_TASK);
      donor.instanceRepository().save(childId, child);

      final Path payload = tempDir.resolve("payload");
      donor.writeShardData(shardId, payload);

      receiverDb.merge(
          payload,
          BusinessRepositoryColumnFamilies.migrationFamilies(),
          ColumnCopyType.VIRTUAL_FAMILY);
      final BusinessRepository receiver =
          new RocksdbBusinessRepository(null, receiverDb, null, meters);

      assertEquals(
          List.of(childId), receiver.instanceRepository().getChildRecord(parentId, 10, r -> true));
      final List<Long> defHits = new ArrayList<>();
      receiver
          .instanceRepository()
          .whileActivityInstance(
              77L,
              "task_1",
              0L,
              (id, rec) -> {
                defHits.add(id);
                return true;
              });
      assertEquals(List.of(childId), defHits);
      assertTrue(receiver.instanceRepository().getProcessInstanceChildCount(piId));
    } finally {
      donorDb.close();
      receiverDb.close();
    }
  }

  private static KvStore openDb(final Path dir, final SimpleMeterRegistry meters) {
    return new DefaultRocksdbFactory()
        .createDb(
            dir.toString(),
            meters,
            0,
            new RocksdbConfiguration(),
            BusinessRepositoryColumnFamilies.DEFAULT);
  }
}
