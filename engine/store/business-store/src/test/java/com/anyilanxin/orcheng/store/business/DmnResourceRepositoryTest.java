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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import com.anyilanxin.orcheng.bpm.parse.dmn.element.DmnDecisionRequirementsGraph;
import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DecisionDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DecisionRequirementDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.DeploymentRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ResourceDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.DecisionDefinitionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.DecisionRequirementDefinitionLifeCycle;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.DeploymentLifeCycle;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.rocksdb.DefaultRocksdbFactory;
import com.anyilanxin.orcheng.store.business.modules.deployment.deployment.applier.impl.RocksdbRepositoryFromDistributeDeploymentDeleteApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource.MutableDmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource.applier.impl.RocksdbRepositoryCreateDecisionDefinitionApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource.applier.impl.RocksdbRepositoryCreateDecisionRequirementDefinitionApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource.applier.impl.RocksdbRepositoryDeleteDecisionDefinitionApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource.applier.impl.RocksdbRepositoryDeleteDecisionRequirementDefinitionApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource.applier.impl.RocksdbRepositoryFromDistributeCreateDecisionDefinitionApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource.applier.impl.RocksdbRepositoryFromDistributeCreateDecisionRequirementDefinitionApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource.applier.impl.RocksdbRepositoryFromDistributeDeleteDecisionDefinitionApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource.applier.impl.RocksdbRepositoryFromDistributeDeleteDecisionRequirementDefinitionApplierImpl;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** DMN 资源仓储与 8 个 Applier 的真实 RocksDB 验证。 */
class DmnResourceRepositoryTest {
  private static final byte[] SAMPLE_DMN =
      """
      <?xml version="1.0" encoding="UTF-8"?>
      <definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/"
                   id="drd_discount" name="Discount DRD"
                   namespace="http://anyilanxin.com/orcheng/schema/dmn">
        <decision id="d_discount" name="Discount">
          <decisionTable id="dt_discount" hitPolicy="UNIQUE">
            <input id="in_lvl">
              <inputExpression id="ie_lvl" typeRef="string"><text>level</text></inputExpression>
            </input>
            <output id="out_rate" name="rate" typeRef="integer"/>
            <rule id="r1">
              <inputEntry id="c1"><text>"VIP"</text></inputEntry>
              <outputEntry id="o1"><text>20</text></outputEntry>
            </rule>
          </decisionTable>
        </decision>
      </definitions>
      """
          .getBytes(StandardCharsets.UTF_8);

  @TempDir Path tempDir;
  private KvStore db;

  @Test
  void managesVersionsTagsPointersCacheAndCursorScan() {
    final RocksdbBusinessRepository repository = repository();
    try {
      final MutableDmnResourceRepository dmn = repository.dmnResourceRepository();
      repository
          .byteArrayResourceRepository()
          .save(500L, resource(500L, 100L, "discount-v1.dmn", SAMPLE_DMN));
      repository
          .byteArrayResourceRepository()
          .save(501L, resource(501L, 101L, "discount-v2.dmn", SAMPLE_DMN));
      repository
          .byteArrayResourceRepository()
          .save(502L, resource(502L, 102L, "discount-v3.dmn", SAMPLE_DMN));

      assertEquals(1, dmn.getDecisionVersion("d_discount", "t1"));
      assertEquals(1, dmn.getDecisionRequirementVersion("drd_discount", "t1"));

      // v1 (tag=stable), v2 (tag=stable), v3 (tag=canary)
      dmn.saveDecisionRequirement(1000L, drd(1000L, "drd_discount", 1, 100L, 500L, "t1"));
      dmn.saveDecision(
          2000L, decision(2000L, "d_discount", 1, 1000L, "drd_discount", "stable", 100L, 500L, "t1"));

      dmn.saveDecisionRequirement(1001L, drd(1001L, "drd_discount", 2, 101L, 501L, "t1"));
      dmn.saveDecision(
          2001L, decision(2001L, "d_discount", 2, 1001L, "drd_discount", "stable", 101L, 501L, "t1"));

      dmn.saveDecisionRequirement(1002L, drd(1002L, "drd_discount", 3, 102L, 502L, "t1"));
      dmn.saveDecision(
          2002L, decision(2002L, "d_discount", 3, 1002L, "drd_discount", "canary", 102L, 502L, "t1"));

      assertEquals(4, dmn.getDecisionVersion("d_discount", "t1"));
      assertEquals(4, dmn.getDecisionRequirementVersion("drd_discount", "t1"));
      assertEquals(1, dmn.getDecisionVersion("d_discount", "t2"));

      assertEquals(2002L, dmn.getLatestDecisionByKey("t1", "d_discount").getDecisionDefinitionId());
      assertEquals(
          2001L, dmn.getDecisionByKeyAndVersion("t1", "d_discount", 2).getDecisionDefinitionId());
      assertEquals(
          2001L,
          dmn.getDecisionByKeyAndVersionTag("t1", "d_discount", "stable")
              .getDecisionDefinitionId());
      assertEquals(
          2002L,
          dmn.getDecisionByKeyAndVersionTag("t1", "d_discount", "canary")
              .getDecisionDefinitionId());
      assertEquals(
          2000L, dmn.getDecisionByDeploymentAndKey(100L, "d_discount").getDecisionDefinitionId());
      assertArrayEquals(SAMPLE_DMN, dmn.getDecision(2000L).getResource());

      final List<DecisionDefinitionRecord> drdDecisions = dmn.getDecisionsByRequirementId(1001L);
      assertEquals(1, drdDecisions.size());
      assertEquals(2001L, drdDecisions.getFirst().getDecisionDefinitionId());

      assertEquals(
          1002L,
          dmn.getLatestDecisionRequirementByKey("t1", "drd_discount")
              .getDecisionRequirementDefinitionId());
      assertEquals(
          1000L,
          dmn.getDecisionRequirementByKeyAndVersion("t1", "drd_discount", 1)
              .getDecisionRequirementDefinitionId());

      // DRG 编译缓存命中
      final DmnDecisionRequirementsGraph g1 = dmn.getRuntime(1002L);
      final DmnDecisionRequirementsGraph g2 = dmn.getRuntime(1002L);
      assertNotNull(g1);
      assertNotNull(g1.getDecision("d_discount"));
      assertSame(g1, g2);

      // 游标扫描严格递增
      final List<Long> scannedDecisions = new ArrayList<>();
      dmn.whileDecisionRecord(
          0L,
          (id, rec) -> {
            scannedDecisions.add(id);
            return true;
          });
      assertEquals(List.of(2000L, 2001L, 2002L), scannedDecisions);

      final List<Long> afterFirst = new ArrayList<>();
      dmn.whileDecisionRecord(
          2000L,
          (id, rec) -> {
            afterFirst.add(id);
            return true;
          });
      assertEquals(List.of(2001L, 2002L), afterFirst);

      // 删除最新 v3：LATEST 回退到 v2，版本号高水位不回退（仍为 4），canary 标签清空
      dmn.deleteDecision(2002L);
      assertNull(dmn.getDecision(2002L));
      assertEquals(2001L, dmn.getLatestDecisionByKey("t1", "d_discount").getDecisionDefinitionId());
      assertEquals(4, dmn.getDecisionVersion("d_discount", "t1"));
      assertNull(dmn.getDecisionByKeyAndVersionTag("t1", "d_discount", "canary"));

      // 删除 v2（tag=stable）：stable 标签回退到 v1，LATEST 回退到 v1，高水位仍为 4
      dmn.deleteDecision(2001L);
      assertEquals(2000L, dmn.getLatestDecisionByKey("t1", "d_discount").getDecisionDefinitionId());
      assertEquals(4, dmn.getDecisionVersion("d_discount", "t1"));
      assertEquals(
          2000L,
          dmn.getDecisionByKeyAndVersionTag("t1", "d_discount", "stable")
              .getDecisionDefinitionId());

      // 删除 DRD v3 后缓存失效，getRuntime 返回 null，高水位仍为 4
      dmn.deleteDecisionRequirement(1002L);
      assertNull(dmn.getRuntime(1002L));
      assertEquals(
          1001L,
          dmn.getLatestDecisionRequirementByKey("t1", "drd_discount")
              .getDecisionRequirementDefinitionId());
      assertEquals(4, dmn.getDecisionRequirementVersion("drd_discount", "t1"));
    } finally {
      closeDb();
    }
  }

  @Test
  void appliersMatchExpectedLifecycleAndType() {
    final RocksdbBusinessRepository repository = repository();
    try {
      final var c1 = new RocksdbRepositoryCreateDecisionDefinitionApplierImpl(repository);
      final var c2 =
          new RocksdbRepositoryFromDistributeCreateDecisionDefinitionApplierImpl(repository);
      final var d1 = new RocksdbRepositoryDeleteDecisionDefinitionApplierImpl(repository);
      final var d2 =
          new RocksdbRepositoryFromDistributeDeleteDecisionDefinitionApplierImpl(repository);
      final var rc1 =
          new RocksdbRepositoryCreateDecisionRequirementDefinitionApplierImpl(repository);
      final var rc2 =
          new RocksdbRepositoryFromDistributeCreateDecisionRequirementDefinitionApplierImpl(
              repository);
      final var rd1 =
          new RocksdbRepositoryDeleteDecisionRequirementDefinitionApplierImpl(repository);
      final var rd2 =
          new RocksdbRepositoryFromDistributeDeleteDecisionRequirementDefinitionApplierImpl(
              repository);

      assertEquals(ValueType.DECISION_DEFINITION, c1.valueType());
      assertEquals(DecisionDefinitionLifeCycle.CREATED, c1.valueState());
      assertEquals(DecisionDefinitionLifeCycle.CREATED_DISTRIBUTE, c2.valueState());
      assertEquals(DecisionDefinitionLifeCycle.DELETED, d1.valueState());
      assertEquals(DecisionDefinitionLifeCycle.DELETED_DISTRIBUTE, d2.valueState());

      assertEquals(ValueType.DECISION_REQUIREMENTS, rc1.valueType());
      assertEquals(DecisionRequirementDefinitionLifeCycle.CREATED, rc1.valueState());
      assertEquals(DecisionRequirementDefinitionLifeCycle.CREATED_DISTRIBUTE, rc2.valueState());
      assertEquals(DecisionRequirementDefinitionLifeCycle.DELETED, rd1.valueState());
      assertEquals(DecisionRequirementDefinitionLifeCycle.DELETED_DISTRIBUTE, rd2.valueState());

      rc2.applyState(10L, drd(10L, "drd_a", 1, 1L, 100L, "t1"));
      c2.applyState(20L, decision(20L, "d_a", 1, 10L, "drd_a", "v1", 1L, 100L, "t1"));
      assertNotNull(repository.dmnResourceRepository().getDecision(20L));
      assertNotNull(repository.dmnResourceRepository().getDecisionRequirement(10L));

      d2.applyState(20L, decision(20L, "d_a", 1, 10L, "drd_a", "v1", 1L, 100L, "t1"));
      rd2.applyState(10L, drd(10L, "drd_a", 1, 1L, 100L, "t1"));
      assertNull(repository.dmnResourceRepository().getDecision(20L));
      assertNull(repository.dmnResourceRepository().getDecisionRequirement(10L));
    } finally {
      closeDb();
    }
  }

  @Test
  void deploymentRepositoryGetReturnsLinkedDmnResourcesAndDeletesOnDistribute() {
    final RocksdbBusinessRepository repository = repository();
    try {
      repository
          .byteArrayResourceRepository()
          .save(700L, resource(700L, 90L, "dep.dmn", SAMPLE_DMN));
      repository
          .deploymentRepository()
          .save(90L, new DeploymentRecord().setDeploymentId(90L).setTenantId("t1"));
      repository
          .dmnResourceRepository()
          .saveDecisionRequirement(701L, drd(701L, "drd_dep", 1, 90L, 700L, "t1"));
      repository
          .dmnResourceRepository()
          .saveDecision(702L, decision(702L, "d_dep", 1, 701L, "drd_dep", "v1", 90L, 700L, "t1"));

      assertNull(repository.deploymentRepository().get(90L, "wrong-tenant"));
      final DeploymentRecord loaded = repository.deploymentRepository().get(90L, "t1");
      assertNotNull(loaded);
      assertEquals(1, loaded.getDecisionRequirementDefinitions().size());
      assertEquals(1, loaded.getDecisionDefinitions().size());

      final DeploymentRecord loadedAnyTenant = repository.deploymentRepository().get(90L, "");
      assertNotNull(loadedAnyTenant);
      assertEquals(1, loadedAnyTenant.getDecisionDefinitions().size());

      final var depDelDist =
          new RocksdbRepositoryFromDistributeDeploymentDeleteApplierImpl(repository);
      assertEquals(DeploymentLifeCycle.DELETED_DISTRIBUTE, depDelDist.valueState());
      depDelDist.applyState(90L, new DeploymentRecord().setDeploymentId(90L));
      assertNull(repository.deploymentRepository().get(90L, ""));
    } finally {
      closeDb();
    }
  }

  private static ResourceDefinitionRecord resource(
      final long id, final long deploymentId, final String name, final byte[] bytes) {
    return new ResourceDefinitionRecord()
        .setResourceDefinitionId(id)
        .setResourceDefinitionName(name)
        .setDeploymentId(deploymentId)
        .setResource(bytes)
        .setChecksum(new UnsafeBuffer(new byte[] {9, 8, 7}), 0, 3);
  }

  private static DecisionRequirementDefinitionRecord drd(
      final long id,
      final String key,
      final int version,
      final long deploymentId,
      final long resourceId,
      final String tenantId) {
    return new DecisionRequirementDefinitionRecord()
        .setDecisionRequirementDefinitionId(id)
        .setDecisionRequirementDefinitionKey(key)
        .setDecisionRequirementDefinitionName("DRD " + key)
        .setDecisionRequirementsVersion(version)
        .setDeploymentId(deploymentId)
        .setResourceDefinitionId(resourceId)
        .setResourceDefinitionName(key + ".dmn")
        .setTenantId(tenantId);
  }

  private static DecisionDefinitionRecord decision(
      final long id,
      final String key,
      final int version,
      final long drdId,
      final String drdKey,
      final String versionTag,
      final long deploymentId,
      final long resourceId,
      final String tenantId) {
    return new DecisionDefinitionRecord()
        .setDecisionDefinitionId(id)
        .setDecisionDefinitionKey(key)
        .setDecisionDefinitionName("Decision " + key)
        .setDecisionDefinitionVersion(version)
        .setDecisionRequirementDefinitionId(drdId)
        .setDecisionRequirementDefinitionKey(drdKey)
        .setVersionTag(versionTag)
        .setHistoryTimeToLive(30)
        .setDeploymentId(deploymentId)
        .setResourceDefinitionId(resourceId)
        .setResourceDefinitionName(drdKey + ".dmn")
        .setTenantId(tenantId);
  }

  private RocksdbBusinessRepository repository() {
    final SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("live").toString(),
                meterRegistry,
                0,
                new RocksdbConfiguration(),
                BusinessRepositoryColumnFamilies.DEFAULT);
    return new RocksdbBusinessRepository(null, db, null, meterRegistry);
  }

  private void closeDb() {
    if (db != null) {
      try {
        db.close();
      } catch (final Exception e) {
        throw new IllegalStateException(e);
      }
    }
  }
}
