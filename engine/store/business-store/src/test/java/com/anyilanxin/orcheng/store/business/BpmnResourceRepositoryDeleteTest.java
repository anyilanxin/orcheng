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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ProcessDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ResourceDefinitionRecord;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.rocksdb.DefaultRocksdbFactory;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 验证 BpmnResourceRepository.delete 索引维护、最大剩余版本回退与单调高水位语义（ENG-P0-26）。 */
class BpmnResourceRepositoryDeleteTest {
  private static final byte[] SAMPLE_BPMN =
      """
      <?xml version="1.0" encoding="UTF-8"?>
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        id="Defs_del" targetNamespace="http://bpmn.io/schema/bpmn">
        <bpmn:process id="proc_del" isExecutable="true">
          <bpmn:startEvent id="start"/>
        </bpmn:process>
      </bpmn:definitions>
      """
          .getBytes(StandardCharsets.UTF_8);

  @TempDir Path tempDir;

  @Test
  void deleteMaintainsVersionIndexesRollsBackLatestToMaxAndPreservesHighWaterMark()
      throws Exception {
    final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    final KvStore db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("del").toString(),
                meters,
                0,
                new RocksdbConfiguration(),
                BusinessRepositoryColumnFamilies.DEFAULT);
    try {
      final var repo = new RocksdbBusinessRepository(null, db, null, meters);
      final var res = repo.byteArrayResourceRepository();
      final var bpmn = repo.bpmnResourceRepository();

      res.save(1L, resource(1L, 10L, "v1.bpmn"));
      res.save(2L, resource(2L, 20L, "v2.bpmn"));
      res.save(3L, resource(3L, 30L, "v3.bpmn"));

      bpmn.save(101L, def(101L, 1, 10L, 1L));
      bpmn.save(102L, def(102L, 2, 20L, 2L));
      bpmn.save(103L, def(103L, 3, 30L, 3L));

      assertEquals(4, bpmn.getVersion("proc_del", "t1"));

      // 1) 删除旧版 v1：LATEST 仍指向 v3，v2/v3 索引完好
      bpmn.delete(101L);
      assertNull(bpmn.get(101L));
      assertEquals(103L, bpmn.get("proc_del", "t1").getProcessDefinitionId());
      assertEquals(102L, bpmn.get("proc_del", "t1", 2).getProcessDefinitionId());
      assertEquals(103L, bpmn.get("proc_del", "t1", 3).getProcessDefinitionId());
      assertEquals(4, bpmn.getVersion("proc_del", "t1"));

      // 2) 删除最新 v3：LATEST 必须回退至最大剩余版本 v2，且 v2 自身索引不被覆写
      bpmn.delete(103L);
      assertNull(bpmn.get(103L));
      assertEquals(102L, bpmn.get("proc_del", "t1").getProcessDefinitionId());
      assertEquals(102L, bpmn.get("proc_del", "t1", 2).getProcessDefinitionId());
      assertEquals(4, bpmn.getVersion("proc_del", "t1"));

      // 3) 全部删完：LATEST 返回 null，高水位仍保持 4
      bpmn.delete(102L);
      assertNull(bpmn.get("proc_del", "t1"));
      assertEquals(4, bpmn.getVersion("proc_del", "t1"));

      // 4) 缺失资源字节时 get/delete 不抛 NPE
      bpmn.save(104L, def(104L, 4, 40L, 999L));
      assertNotNull(bpmn.get(104L));
      bpmn.delete(104L);
      assertNull(bpmn.get(104L));
    } finally {
      db.close();
    }
  }

  @Test
  void outOfOrderSaveDoesNotRollBackLatestPointerOrHighWaterMark() throws Exception {
    final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    final KvStore db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("ooo").toString(),
                meters,
                0,
                new RocksdbConfiguration(),
                BusinessRepositoryColumnFamilies.DEFAULT);
    try {
      final var repo = new RocksdbBusinessRepository(null, db, null, meters);
      final var res = repo.byteArrayResourceRepository();
      final var bpmn = repo.bpmnResourceRepository();
      res.save(1L, resource(1L, 10L, "v1.bpmn"));
      res.save(2L, resource(2L, 20L, "v2.bpmn"));

      bpmn.save(202L, def(202L, 2, 20L, 2L));
      bpmn.save(201L, def(201L, 1, 10L, 1L));

      assertEquals(202L, bpmn.get("proc_del", "t1").getProcessDefinitionId());
      assertEquals(3, bpmn.getVersion("proc_del", "t1"));
    } finally {
      db.close();
    }
  }

  private static ResourceDefinitionRecord resource(
      final long id, final long deploymentId, final String name) {
    return new ResourceDefinitionRecord()
        .setResourceDefinitionId(id)
        .setResourceDefinitionName(name)
        .setDeploymentId(deploymentId)
        .setResource(SAMPLE_BPMN)
        .setChecksum(new UnsafeBuffer(new byte[] {1, 2, 3}), 0, 3);
  }

  private static ProcessDefinitionRecord def(
      final long id, final int version, final long deploymentId, final long resourceId) {
    return new ProcessDefinitionRecord()
        .setProcessDefinitionId(id)
        .setProcessDefinitionKey("proc_del")
        .setProcessDefinitionName("Proc Del")
        .setProcessDefinitionVersion(version)
        .setDeploymentId(deploymentId)
        .setResourceDefinitionId(resourceId)
        .setResourceDefinitionName("v" + version + ".bpmn")
        .setTenantId("t1")
        .setResource(SAMPLE_BPMN);
  }
}
