/*
 * Copyright © 2026 anyilanxin zxh (anyilanxin@aliyun.com)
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
package com.anyilanxin.orcheng.repository.business;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.kvstore.KvStore;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.secret.SecretRecord;
import com.anyilanxin.orcheng.repository.business.modules.secret.record.SecretEntity;
import com.anyilanxin.orcheng.rocksdb.DefaultRocksdbFactory;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * 密钥域收敛规则验证：分区乱序投递按「入 id &gt; 存 id 才落库」收敛（含墓碑防复活）、重放幂等、
 * 删除后重部署以更新 id 覆盖墓碑、租户隔离、实体往返与关库重开持久化；读侧复用缓冲要求立即消费。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
class SecretRepositoryConvergenceTest {
  @TempDir Path tempDir;

  private KvStore<BusinessRepositoryColumnFamilies> db;

  @Test
  void entityWrapUnwrapRoundTrip() {
    final var entity = new SecretEntity();
    entity.wrap(record("t1", "db-password", "s3cret", 3, 100, 1000));

    final var decoded = entity.unwrap(new SecretRecord());
    assertEquals("db-password", decoded.getSecretName());
    assertEquals("s3cret", decoded.getSecretValue());
    assertEquals(3, decoded.getSecretVersion());
    assertEquals(1000, decoded.getSecretId());
    assertEquals(100, decoded.getUpdateTime());
    assertEquals("t1", decoded.getTenantId());
  }

  @Test
  void outOfOrderDeployIsRejectedByConvergence() {
    final var repository = repository();

    // 高 id 先到（目标分区先落 100），低 id 迟到（源分区后投 90）——乱序不回退
    assertTrue(repository.secretRepository().deployIfNewer(secret(100, "v1", 1)));
    assertFalse(repository.secretRepository().deployIfNewer(secret(90, "stale", 1)));

    final var stored = repository.secretRepository().getSecret("t1", "db-password").orElseThrow();
    assertEquals("v1", stored.getSecretValue());
    assertEquals(100, stored.getSecretId());
    closeDb();
  }

  @Test
  void tombstoneBeatsConcurrentLateDeployAndBlocksResurrection() {
    final var repository = repository();

    assertTrue(repository.secretRepository().deployIfNewer(secret(100, "v1", 1)));
    // 墓碑取新全局 id（110）严格大于任何在途部署 id
    assertTrue(repository.secretRepository().deleteIfNewer(tombstone(110, 2)));

    // 并发在途的旧部署迟到（101 &lt; 110 墓碑）——拒绝，不复活
    assertFalse(repository.secretRepository().deployIfNewer(secret(101, "late", 2)));
    assertFalse(repository.secretRepository().existSecret("t1", "db-password"));

    // 迟到的旧墓碑同样不回退：仍不可见
    final var stored = repository.secretRepository().getSecret("t1", "db-password").orElseThrow();
    assertEquals(110, stored.getSecretId());
    closeDb();
  }

  @Test
  void sameRecordReplayIsIdempotent() {
    final var repository = repository();

    assertTrue(repository.secretRepository().deployIfNewer(secret(100, "v1", 1)));
    // 同 id 重放（恢复后重复投递）：拒绝，值不翻倍写
    assertFalse(repository.secretRepository().deployIfNewer(secret(100, "v1", 1)));

    assertEquals("v1", repository.secretRepository().getSecret("t1", "db-password")
        .orElseThrow().getSecretValue());
    closeDb();
  }

  @Test
  void redeployAfterDeleteCoversTombstoneWithNewerId() {
    final var repository = repository();

    assertTrue(repository.secretRepository().deployIfNewer(secret(100, "v1", 1)));
    assertTrue(repository.secretRepository().deleteIfNewer(tombstone(110, 2)));
    // 重部署取全新全局 id（120 &gt; 110）覆盖墓碑，版本从墓碑版本续算
    assertTrue(repository.secretRepository().deployIfNewer(secret(120, "v2", 3)));

    assertTrue(repository.secretRepository().existSecret("t1", "db-password"));
    final var stored = repository.secretRepository().getSecret("t1", "db-password").orElseThrow();
    assertEquals("v2", stored.getSecretValue());
    assertEquals(3, stored.getSecretVersion());
    closeDb();
  }

  @Test
  void tenantsAreIsolated() {
    final var repository = repository();

    assertTrue(repository.secretRepository().deployIfNewer(secret(100, "v1", 1)));
    // 租户 t2 看不到 t1 的同名密钥，也不存在
    assertTrue(repository.secretRepository().getSecret("t2", "db-password").isEmpty());
    assertFalse(repository.secretRepository().existSecret("t2", "db-password"));

    // t2 同名部署落自己的行，互不覆盖
    final var t2Secret = secret(101, "other", 1);
    t2Secret.setTenantId("t2");
    assertTrue(repository.secretRepository().deployIfNewer(t2Secret));
    assertEquals("other", repository.secretRepository().getSecret("t2", "db-password")
        .orElseThrow().getSecretValue());
    assertEquals("v1", repository.secretRepository().getSecret("t1", "db-password")
        .orElseThrow().getSecretValue());
    closeDb();
  }

  @Test
  void secretsAndTombstonesSurviveRestart() throws Exception {
    var repository = repository();
    repository.secretRepository().deployIfNewer(secret(100, "v1", 1));
    repository.secretRepository().deployIfNewer(secret(120, "v2", 2));
    closeDb();

    // 关库重开：在位密钥仍在（重放收敛依赖行里真有 id）
    repository = repository();
    assertTrue(repository.secretRepository().existSecret("t1", "db-password"));
    final var stored = repository.secretRepository().getSecret("t1", "db-password").orElseThrow();
    assertEquals("v2", stored.getSecretValue());
    assertEquals(120, stored.getSecretId());

    // 删除落墓碑后再关库重开：墓碑仍在（不复活，迟到的旧部署仍被拒）
    assertTrue(repository.secretRepository().deleteIfNewer(tombstone(130, 3)));
    closeDb();

    repository = repository();
    assertFalse(repository.secretRepository().existSecret("t1", "db-password"));
    assertFalse(repository.secretRepository().deployIfNewer(secret(125, "late", 3)));
    assertEquals(130, repository.secretRepository().getSecret("t1", "db-password")
        .orElseThrow().getSecretId());
    closeDb();
  }

  private static SecretRecord record(
      final String tenantId,
      final String name,
      final String value,
      final int version,
      final long updateTime,
      final long secretId) {
    return new SecretRecord()
        .setSecretId(secretId)
        .setSecretName(name)
        .setSecretValue(value)
        .setSecretVersion(version)
        .setUpdateTime(updateTime)
        .setTenantId(tenantId);
  }

  /** 默认租户 t1、密钥 db-password 的部署记录 */
  private static SecretRecord secret(final long secretId, final String value, final int version) {
    return record("t1", "db-password", value, version, 1, secretId);
  }

  /** 墓碑：空值、版本取存量续算、id 全新 */
  private static SecretRecord tombstone(final long secretId, final int version) {
    return record("t1", "db-password", "", version, 1, secretId);
  }

  private RocksdbBusinessRepository repository() {
    db =
        new DefaultRocksdbFactory<BusinessRepositoryColumnFamilies>()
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
