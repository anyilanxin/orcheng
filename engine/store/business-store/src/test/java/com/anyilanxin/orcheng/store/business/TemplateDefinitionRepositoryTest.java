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

import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.protocol.business.ValueType;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.ResourceDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.deployment.TemplateDefinitionRecord;
import com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.deployment.create.DeploymentCreateResponseRecord;
import com.anyilanxin.orcheng.protocol.business.record.command.deployment.TemplateDefinitionLifeCycle;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import com.anyilanxin.orcheng.store.business.core.rocksdb.DefaultRocksdbFactory;
import com.anyilanxin.orcheng.store.business.modules.deployment.deployment.DeploymentAndDefinitionRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.deployment.record.DeploymentAndDefinitionType;
import com.anyilanxin.orcheng.store.business.modules.deployment.templatedefinition.applier.RepositoryTemplateDefinitionApplier;
import com.anyilanxin.orcheng.store.business.modules.deployment.templatedefinition.applier.impl.RocksdbRepositoryCreateTemplateDefinitionApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.deployment.templatedefinition.applier.impl.RocksdbRepositoryFromDistributeCreateTemplateDefinitionApplierImpl;
import com.anyilanxin.orcheng.store.business.modules.deployment.templatedefinition.record.TemplateDefinitionEntity;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * 模板定义仓储与 Applier 真实 RocksDB 验证：版本按 key+tenantId 递增、读取回填资源字节、部署关联类型、 删除最新版本回退最高版本指针、分发与本地两个 Applier 落库。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
class TemplateDefinitionRepositoryTest {
  @TempDir Path tempDir;

  private KvStore db;

  @Test
  void entityWrapUnwrapRoundTrip() {
    final byte[] resource = "{\"id\":\"http-hello\"}".getBytes(StandardCharsets.UTF_8);
    final byte[] checksum = new byte[] {1, 2, 3, 4};
    final TemplateDefinitionRecord record =
        new TemplateDefinitionRecord()
            .setTemplateDefinitionId(11L)
            .setTemplateDefinitionKey("http-hello")
            .setTemplateDefinitionName("HTTP Hello")
            .setTemplateDefinitionVersion(2)
            .setDeploymentId(99L)
            .setResourceDefinitionId(100L)
            .setResourceDefinitionName("hello.template")
            .setChecksum(checksum)
            .setTenantId("t1")
            .setExtendedData(java.util.Map.of("k", "v"));

    final TemplateDefinitionEntity entity = new TemplateDefinitionEntity();
    entity.wrap(record);
    final TemplateDefinitionRecord decoded = entity.unwrap(new TemplateDefinitionRecord());

    assertEquals(11L, decoded.getTemplateDefinitionId());
    assertEquals("http-hello", decoded.getTemplateDefinitionKey());
    assertEquals("HTTP Hello", decoded.getTemplateDefinitionName());
    assertEquals(2, decoded.getTemplateDefinitionVersion());
    assertEquals(99L, decoded.getDeploymentId());
    assertEquals(100L, decoded.getResourceDefinitionId());
    assertEquals("hello.template", decoded.getResourceDefinitionName());
    assertArrayEquals(checksum, decoded.getChecksum());
    assertEquals("t1", decoded.getTenantId());
    assertEquals(0, decoded.getResource().length, "实体不重复存模板 JSON 字节");
    assertEquals("v", decoded.getExtendedData().get("k"));
  }

  @Test
  void versionIncrementsPerKeyAndTenantAndAppliersPersist() {
    final RocksdbBusinessRepository repository = repository();
    final byte[] json = "{\"id\":\"http-hello\",\"name\":\"v1\"}".getBytes(StandardCharsets.UTF_8);
    repository
        .byteArrayResourceRepository()
        .save(100L, resource(100L, "hello.template", json));

    assertEquals(1, repository.templateDefinitionRepository().getVersion("http-hello", "t1"));
    assertEquals(1, repository.templateDefinitionRepository().getVersion("http-hello", "t2"));

    final RepositoryTemplateDefinitionApplier<TemplateDefinitionRecord> createApplier =
        new RocksdbRepositoryCreateTemplateDefinitionApplierImpl(repository);
    final RepositoryTemplateDefinitionApplier<TemplateDefinitionRecord> distributeApplier =
        new RocksdbRepositoryFromDistributeCreateTemplateDefinitionApplierImpl(repository);
    assertEquals(ValueType.TEMPLATE_DEFINITION, createApplier.valueType());
    assertEquals(TemplateDefinitionLifeCycle.CREATED, createApplier.valueState());
    assertEquals(TemplateDefinitionLifeCycle.CREATED_DISTRIBUTE, distributeApplier.valueState());

    createApplier.applyState(
        11L,
        template(11L, "http-hello", 1, 99L, 100L, json, "t1").setTenantId("t1"));
    assertEquals(2, repository.templateDefinitionRepository().getVersion("http-hello", "t1"));
    assertEquals(1, repository.templateDefinitionRepository().getVersion("http-hello", "t2"));

    distributeApplier.applyState(
        12L, template(12L, "http-hello", 2, 98L, 101L, json, "t1").setTenantId("t1"));
    repository
        .byteArrayResourceRepository()
        .save(101L, resource(101L, "hello-v2.template", json));
    distributeApplier.applyState(
        13L, template(13L, "http-hello", 1, 97L, 102L, json, "t2").setTenantId("t2"));
    repository
        .byteArrayResourceRepository()
        .save(102L, resource(102L, "hello-other-tenant.template", json));
    distributeApplier.applyState(
        13L, template(13L, "http-hello", 1, 97L, 102L, json, "t2").setTenantId("t2"));

    final TemplateDefinitionRecord loaded = repository.templateDefinitionRepository().get(11L);
    assertNotNull(loaded);
    assertEquals("http-hello", loaded.getTemplateDefinitionKey());
    assertEquals(1, loaded.getTemplateDefinitionVersion());
    assertEquals("t1", loaded.getTenantId());
    assertArrayEquals(json, loaded.getResource(), "get 必须经资源列族回填模板 JSON");

    final var context = repository.getContext();
    final DeploymentAndDefinitionRepository relations =
        new DeploymentAndDefinitionRepository(db, context, null);
    final List<Long>[] savedRelations = new List[1];
    context.runInTransaction(
        () -> savedRelations[0] = relations.get(99L, DeploymentAndDefinitionType.TEMPLATE_DEFINITION));
    assertEquals(List.of(11L), savedRelations[0]);

    // 删除非最新版本不影响最高版本
    repository.templateDefinitionRepository().delete(11L);
    assertNull(repository.templateDefinitionRepository().get(11L));
    assertEquals(3, repository.templateDefinitionRepository().getVersion("http-hello", "t1"));
    assertEquals(2, repository.templateDefinitionRepository().getVersion("http-hello", "t2"));

    // 删除最新版本回退到剩余最高版本（t2 删除后回到 1）
    repository.templateDefinitionRepository().delete(13L);
    assertEquals(1, repository.templateDefinitionRepository().getVersion("http-hello", "t2"));
    repository.templateDefinitionRepository().delete(12L);
    assertEquals(1, repository.templateDefinitionRepository().getVersion("http-hello", "t1"));
    final List<Long>[] removedRelations = new List[1];
    context.runInTransaction(
        () -> removedRelations[0] = relations.get(98L, DeploymentAndDefinitionType.TEMPLATE_DEFINITION));
    assertEquals(List.of(), removedRelations[0]);
    closeDb();
  }

  @Test
  void responseCopiesTemplateDefinitions() {
    final TemplateDefinitionRecord record =
        template(11L, "http-hello", 1, 99L, 100L, new byte[] {1}, "t1");
    final DeploymentCreateResponseRecord response =
        new DeploymentCreateResponseRecord().addTemplateDefinition(record);
    assertEquals(1, response.getTemplateDefinitions().size());
    final var view = response.getTemplateDefinitions().get(0);
    assertEquals(11L, view.getTemplateDefinitionId());
    assertEquals("http-hello", view.getTemplateDefinitionKey());
    assertEquals(1, view.getTemplateDefinitionVersion());
    assertEquals(100L, view.getResourceDefinitionId());
  }

  private static ResourceDefinitionRecord resource(
      final long id, final String name, final byte[] bytes) {
    return new ResourceDefinitionRecord()
        .setResourceDefinitionId(id)
        .setResourceDefinitionName(name)
        .setDeploymentId(99L)
        .setResource(bytes)
        .setChecksum(new UnsafeBuffer(new byte[] {1, 2, 3}), 0, 3);
  }

  private static TemplateDefinitionRecord template(
      final long id,
      final String key,
      final int version,
      final long deploymentId,
      final long resourceId,
      final byte[] json,
      final String tenantId) {
    return new TemplateDefinitionRecord()
        .setTemplateDefinitionId(id)
        .setTemplateDefinitionKey(key)
        .setTemplateDefinitionName("HTTP Hello")
        .setTemplateDefinitionVersion(version)
        .setDeploymentId(deploymentId)
        .setResourceDefinitionId(resourceId)
        .setResourceDefinitionName("hello.template")
        .setChecksum(new byte[] {1, 2, 3})
        .setResource(json)
        .setTenantId(tenantId);
  }

  private RocksdbBusinessRepository repository() {
    db =
        new DefaultRocksdbFactory()
            .createDb(
                tempDir.resolve("live").toString(),
                new SimpleMeterRegistry(),
                0,
                new RocksdbConfiguration(),
                BusinessRepositoryColumnFamilies.DEFAULT);
    return new RocksdbBusinessRepository(null, db, null, new SimpleMeterRegistry());
  }

  private void closeDb() {
    try {
      db.close();
    } catch (final Exception e) {
      throw new IllegalStateException(e);
    }
  }
}
