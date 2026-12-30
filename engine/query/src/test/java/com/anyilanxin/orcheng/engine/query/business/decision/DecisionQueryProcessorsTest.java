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
package com.anyilanxin.orcheng.engine.query.business.decision;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DecisionDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DecisionRequirementDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ResourceDefinitionRecord;
import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.business.BusinessRepository;
import com.anyilanxin.orcheng.store.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.store.business.RocksdbBusinessRepositoryFactory;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.rocksdb.DefaultRocksdbFactory;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** DMN 查询处理器真实 RocksDB 验证：有界 cursor 分页、过滤与详情 XML 回填。 */
class DecisionQueryProcessorsTest {

  private static final byte[] DMN_XML =
      "<definitions xmlns=\"https://www.omg.org/spec/DMN/20191111/MODEL/\" id=\"drd1\"/>"
          .getBytes(StandardCharsets.UTF_8);

  @TempDir Path tempDir;

  @Test
  void paginatesAndFetchesDecisionAndRequirementDetails() throws Exception {
    final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    final KvStore db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("q").toString(),
                meters,
                0,
                new RocksdbConfiguration(),
                BusinessRepositoryColumnFamilies.DEFAULT);
    try {
      final BusinessRepository repo =
          new RocksdbBusinessRepositoryFactory(db, null, null, meters).create();
      repo.byteArrayResourceRepository()
          .save(
              900L,
              new ResourceDefinitionRecord()
                  .setResourceDefinitionId(900L)
                  .setResourceDefinitionName("drd1.dmn")
                  .setDeploymentId(1L)
                  .setResource(DMN_XML)
                  .setChecksum(new UnsafeBuffer(new byte[] {1, 2, 3}), 0, 3));

      repo.dmnResourceRepository()
          .saveDecisionRequirement(
              101L,
              new DecisionRequirementDefinitionRecord()
                  .setDecisionRequirementDefinitionId(101L)
                  .setDecisionRequirementDefinitionKey("drd_a")
                  .setDecisionRequirementDefinitionName("DRD A")
                  .setDecisionRequirementsVersion(1)
                  .setDeploymentId(1L)
                  .setResourceDefinitionId(900L)
                  .setResourceDefinitionName("drd1.dmn")
                  .setTenantId("t1"));
      repo.dmnResourceRepository()
          .saveDecisionRequirement(
              102L,
              new DecisionRequirementDefinitionRecord()
                  .setDecisionRequirementDefinitionId(102L)
                  .setDecisionRequirementDefinitionKey("drd_b")
                  .setDecisionRequirementDefinitionName("DRD B")
                  .setDecisionRequirementsVersion(1)
                  .setDeploymentId(1L)
                  .setResourceDefinitionId(900L)
                  .setResourceDefinitionName("drd1.dmn")
                  .setTenantId("t2"));

      repo.dmnResourceRepository()
          .saveDecision(
              201L,
              new DecisionDefinitionRecord()
                  .setDecisionDefinitionId(201L)
                  .setDecisionDefinitionKey("d_a")
                  .setDecisionDefinitionName("Decision A")
                  .setDecisionDefinitionVersion(1)
                  .setVersionTag("v1")
                  .setHistoryTimeToLive(14)
                  .setDecisionRequirementDefinitionId(101L)
                  .setDecisionRequirementDefinitionKey("drd_a")
                  .setDeploymentId(1L)
                  .setResourceDefinitionId(900L)
                  .setResourceDefinitionName("drd1.dmn")
                  .setTenantId("t1"));
      repo.dmnResourceRepository()
          .saveDecision(
              202L,
              new DecisionDefinitionRecord()
                  .setDecisionDefinitionId(202L)
                  .setDecisionDefinitionKey("d_a")
                  .setDecisionDefinitionName("Decision A v2")
                  .setDecisionDefinitionVersion(2)
                  .setVersionTag("v2")
                  .setHistoryTimeToLive(30)
                  .setDecisionRequirementDefinitionId(101L)
                  .setDecisionRequirementDefinitionKey("drd_a")
                  .setDeploymentId(1L)
                  .setResourceDefinitionId(900L)
                  .setResourceDefinitionName("drd1.dmn")
                  .setTenantId("t1"));

      final var dPageProc = new DecisionDefinitionPageProcessor();
      final var p1 =
          (DecisionDefinitionPageVo)
              dPageProc.process(
                  repo, new DecisionDefinitionQueryVo(1, 0L, 1, "t1", "d_a", "drd_a"));
      assertEquals(1, p1.rows().size());
      assertEquals(201L, p1.rows().getFirst().id());
      assertEquals(201L, p1.nextCursor());

      final var p2 =
          (DecisionDefinitionPageVo)
              dPageProc.process(
                  repo, new DecisionDefinitionQueryVo(1, p1.nextCursor(), 1, "t1", "d_a", "drd_a"));
      assertEquals(1, p2.rows().size());
      assertEquals(202L, p2.rows().getFirst().id());
      assertNull(p2.nextCursor());

      final var dDetailProc = new DecisionDefinitionDetailProcessor();
      final var detail =
          (DecisionDefinitionDetailVo)
              dDetailProc.process(
                  repo, new DecisionDefinitionDetailQueryVo(Protocol.DEPLOYMENT_PARTITION, 202L));
      assertEquals("v2", detail.versionTag());
      assertEquals(30, detail.historyTimeToLive());
      assertTrue(detail.resourceXml().contains("drd1"));
      assertThrows(
          IllegalArgumentException.class,
          () -> dDetailProc.process(repo, new DecisionDefinitionDetailQueryVo(2, 202L)));

      final var rPageProc = new DecisionRequirementPageProcessor();
      final var rp1 =
          (DecisionRequirementPageVo)
              rPageProc.process(repo, new DecisionRequirementQueryVo(1, 0L, 1, null, null));
      assertEquals(1, rp1.rows().size());
      assertEquals(101L, rp1.nextCursor());

      final var rDetailProc = new DecisionRequirementDetailProcessor();
      final var rDetail =
          (DecisionRequirementDetailVo)
              rDetailProc.process(
                  repo,
                  new DecisionRequirementDetailQueryVo(Protocol.DEPLOYMENT_PARTITION, 101L));
      assertNotNull(rDetail.resourceXml());
      assertEquals("drd_a", rDetail.key());
    } finally {
      db.close();
    }
  }
}
