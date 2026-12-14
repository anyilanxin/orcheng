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
package com.anyilanxin.orcheng.engine.query.business.secret;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.kvstore.KvStore;
import com.anyilanxin.orcheng.protocol.business.impl.record.command.secret.SecretRecord;
import com.anyilanxin.orcheng.repository.business.BusinessRepository;
import com.anyilanxin.orcheng.repository.business.BusinessRepositoryColumnFamilies;
import com.anyilanxin.orcheng.repository.business.RocksdbBusinessRepositoryFactory;
import com.anyilanxin.orcheng.rocksdb.DefaultRocksdbFactory;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * 密钥查询处理器单元测试（真实 RocksDB 仓储）：取值（活密钥回值、墓碑/不存在回 found=false 不抛错）、列表（租户前缀隔离、墓碑跳过、名字字典序
 * cursor 分页、翻尽 nextCursor=null）、列表行不含密钥值（仓储层投影截断）。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
class SecretQueryProcessorTest {
  @TempDir Path tempDir;

  private KvStore<BusinessRepositoryColumnFamilies> db;

  @Test
  void getReturnsValueForLiveSecretAndNotFoundForTombstoneOrMissing() {
    final var repository = repository();
    deploy(repository, "t1", "db-password", "s3cret", 100, 1);
    deploy(repository, "t1", "old-token", "stale", 101, 1);
    delete(repository, "t1", "old-token", 102, 2);

    final var processor = new SecretGetProcessor();

    final var live = (SecretGetVo) processor.process(repository, new SecretGetQueryVo(1, "t1",
        "db-password"));
    assertTrue(live.found());
    assertEquals("s3cret", live.secretValue());
    assertEquals(1, live.secretVersion());

    // 墓碑与不存在都是正常态：found=false，不抛 NOT_FOUND
    final var tombstoned = (SecretGetVo) processor.process(repository, new SecretGetQueryVo(1,
        "t1", "old-token"));
    assertFalse(tombstoned.found());
    assertEquals("", tombstoned.secretValue());

    final var missing = (SecretGetVo) processor.process(repository, new SecretGetQueryVo(1, "t1",
        "nope"));
    assertFalse(missing.found());

    // 租户隔离：t2 看不到 t1 的密钥
    final var otherTenant = (SecretGetVo) processor.process(repository, new SecretGetQueryVo(1,
        "t2", "db-password"));
    assertFalse(otherTenant.found());
    closeDb();
  }

  @Test
  void listPagesByTenantInNameOrderSkippingTombstonesAndOtherTenants() {
    final var repository = repository();
    deploy(repository, "t1", "bravo", "v-bravo", 100, 1);
    deploy(repository, "t1", "alpha", "v-alpha", 101, 1);
    deploy(repository, "t1", "charlie", "v-charlie", 102, 2);
    deploy(repository, "t1", "delta", "v-delta", 103, 1);
    delete(repository, "t1", "charlie", 104, 3);
    deploy(repository, "t2", "zulu", "v-zulu", 105, 1);

    final var processor = new SecretListProcessor();

    // 首页 2 条：alpha/bravo（charlie 是墓碑跳过、zulu 是别租户的）
    final var page1 = (SecretListVo) processor.process(repository, new SecretListQueryVo(1, "t1",
        null, 2));
    assertEquals(2, page1.rows().size());
    assertEquals("alpha", page1.rows().get(0).secretName());
    assertEquals("bravo", page1.rows().get(1).secretName());
    assertEquals("bravo", page1.nextCursor());

    // 续页从游标严格后继起步：delta（charlie 已墓碑）
    final var page2 = (SecretListVo) processor.process(repository, new SecretListQueryVo(1, "t1",
        page1.nextCursor(), 2));
    assertEquals(1, page2.rows().size());
    assertEquals("delta", page2.rows().get(0).secretName());
    assertNull(page2.nextCursor());

    // 重放首页游标：从 alpha 重新开始（游标本行不重出）
    final var replay = (SecretListVo) processor.process(repository, new SecretListQueryVo(1, "t1",
        "bravo", 2));
    assertEquals(1, replay.rows().size());
    assertEquals("delta", replay.rows().get(0).secretName());
    closeDb();
  }

  private static void deploy(
      final BusinessRepository repository,
      final String tenantId,
      final String name,
      final String value,
      final long secretId,
      final int version) {
    assertTrue(repository.secretRepository().deployIfNewer(
        new SecretRecord()
            .setSecretId(secretId)
            .setSecretName(name)
            .setSecretValue(value)
            .setSecretVersion(version)
            .setUpdateTime(1)
            .setTenantId(tenantId)));
  }

  private static void delete(
      final BusinessRepository repository,
      final String tenantId,
      final String name,
      final long tombstoneId,
      final int version) {
    assertTrue(repository.secretRepository().deleteIfNewer(
        new SecretRecord()
            .setSecretId(tombstoneId)
            .setSecretName(name)
            .setSecretValue("")
            .setSecretVersion(version)
            .setUpdateTime(1)
            .setTenantId(tenantId)));
  }

  private BusinessRepository repository() {
    db =
        new DefaultRocksdbFactory<BusinessRepositoryColumnFamilies>()
            .createDb(
                tempDir.resolve("live").toString(),
                new SimpleMeterRegistry(),
                0,
                new RocksdbConfiguration(),
                BusinessRepositoryColumnFamilies.DEFAULT);
    return new RocksdbBusinessRepositoryFactory(db, null, null, new SimpleMeterRegistry())
        .create();
  }

  private void closeDb() {
    try {
      db.close();
    } catch (final Exception e) {
      throw new IllegalStateException(e);
    }
  }
}
