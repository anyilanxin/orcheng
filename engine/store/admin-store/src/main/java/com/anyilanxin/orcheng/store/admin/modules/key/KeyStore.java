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
package com.anyilanxin.orcheng.store.admin.modules.key;

import static com.anyilanxin.orcheng.protocol.common.ClusterCommonConstant.ADMIN_PARTITION_SHARD;

import com.anyilanxin.orcheng.protocol.common.Protocol;
import com.anyilanxin.orcheng.store.admin.SqliteAdminStore;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * key 生成域（next_id 表）：admin 分区统一发号器，shard 位编码进 key。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public final class KeyStore implements java.util.function.LongSupplier {
  private static final long INITIAL_VALUE = 0;
  private static final String SELECT = "SELECT next_id FROM next_id WHERE entity_type = ?";
  private static final String UPSERT =
      "INSERT INTO next_id(entity_type, next_id) VALUES(?, ?) "
          + "ON CONFLICT(entity_type) DO UPDATE SET next_id = excluded.next_id";

  private final JdbcTemplate jdbc;

  public KeyStore(final SqliteAdminStore store) {
    this.jdbc = store.jdbc();
  }

  private long getCurrentValue() {
    final var values = jdbc.queryForList(SELECT, Long.class, ADMIN_PARTITION_SHARD);
    return values.isEmpty()
        ? Protocol.encodeShardId(ADMIN_PARTITION_SHARD, INITIAL_VALUE)
        : values.getFirst();
  }

  /** 取下一 key：当前值 +1 并落库。 */
  @Override
  public long getAsLong() {
    return nextKey();
  }

  public long nextKey() {
    final long nextKey = getCurrentValue() + 1;
    jdbc.update(UPSERT, ADMIN_PARTITION_SHARD, nextKey);
    return nextKey;
  }

  /** 日志重放发现更高的已用 key 时抬升水位，防发号回退撞号。 */
  public void setKeyIfHigher(final long key) {
    final long currentKey = getCurrentValue();
    if (key > currentKey) {
      jdbc.update(UPSERT, ADMIN_PARTITION_SHARD, key);
    }
  }
}
