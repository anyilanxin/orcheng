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

/** 验证 BPMN 缓存与复用 recordBuffer 彻底解耦，跨租户交替读取零串改（ENG-P0-24）。 */
class BpmnResourceRepositoryCacheTest {
  @TempDir Path tempDir;

  private static byte[] bpmnXml(final String processId) {
    return ("""
        <?xml version="1.0" encoding="UTF-8"?>
        <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          id="Defs_%s" targetNamespace="http://bpmn.io/schema/bpmn">
          <bpmn:process id="%s" isExecutable="true">
            <bpmn:startEvent id="start"/>
          </bpmn:process>
        </bpmn:definitions>
        """
            .formatted(processId, processId))
        .getBytes(StandardCharsets.UTF_8);
  }

  @Test
  void cachedRuntimeSnapshotIsIsolatedAcrossAlternatingTenantReads() throws Exception {
    final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    final KvStore db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("cache").toString(),
                meters,
                0,
                new RocksdbConfiguration(),
                BusinessRepositoryColumnFamilies.DEFAULT);
    try {
      final var repo = new RocksdbBusinessRepository(null, db, null, meters);
      final var res = repo.byteArrayResourceRepository();
      final var bpmn = repo.bpmnResourceRepository();

      final byte[] xmlA = bpmnXml("procA");
      final byte[] xmlB = bpmnXml("procB");
      res.save(10L, resource(10L, 1L, "procA.bpmn", xmlA));
      res.save(20L, resource(20L, 2L, "procB.bpmn", xmlB));

      bpmn.save(
          100L,
          new ProcessDefinitionRecord()
              .setProcessDefinitionId(100L)
              .setProcessDefinitionKey("procA")
              .setProcessDefinitionName("Proc A")
              .setProcessDefinitionVersion(1)
              .setDeploymentId(1L)
              .setResourceDefinitionId(10L)
              .setResourceDefinitionName("procA.bpmn")
              .setTenantId("tenant-a")
              .setResource(xmlA));
      bpmn.save(
          200L,
          new ProcessDefinitionRecord()
              .setProcessDefinitionId(200L)
              .setProcessDefinitionKey("procB")
              .setProcessDefinitionName("Proc B")
              .setProcessDefinitionVersion(1)
              .setDeploymentId(2L)
              .setResourceDefinitionId(20L)
              .setResourceDefinitionName("procB.bpmn")
              .setTenantId("tenant-b")
              .setResource(xmlB));

      // 交替触发底层 recordBuffer 复用读取
      final var rtA = bpmn.getRuntime(100L, "tenant-a");
      assertNotNull(bpmn.get(200L));
      final var rtB = bpmn.getRuntime(200L, "tenant-b");
      assertNotNull(bpmn.get(100L));

      assertNotNull(rtA);
      assertNotNull(rtB);
      assertEquals("procA", rtA.processDefinition().getProcessDefinitionKey());
      assertEquals("tenant-a", rtA.processDefinition().getTenantId());
      assertEquals(100L, rtA.processDefinition().getProcessDefinitionId());
      assertEquals("procB", rtB.processDefinition().getProcessDefinitionKey());
      assertEquals("tenant-b", rtB.processDefinition().getTenantId());
      assertEquals(200L, rtB.processDefinition().getProcessDefinitionId());
    } finally {
      db.close();
    }
  }

  private static ResourceDefinitionRecord resource(
      final long id, final long deploymentId, final String name, final byte[] bytes) {
    return new ResourceDefinitionRecord()
        .setResourceDefinitionId(id)
        .setResourceDefinitionName(name)
        .setDeploymentId(deploymentId)
        .setResource(bytes)
        .setChecksum(new UnsafeBuffer(new byte[] {1, 2, 3}), 0, 3);
  }
}
