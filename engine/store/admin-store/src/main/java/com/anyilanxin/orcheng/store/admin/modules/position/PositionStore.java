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
package com.anyilanxin.orcheng.store.admin.modules.position;

import com.anyilanxin.orcheng.store.admin.SqliteAdminStore;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * 位置水位域（process_position 单行表）：记录已成功重放到的日志位置。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public final class PositionStore {
  private static final long NO_EVENTS_PROCESSED = -1L;
  private static final String SELECT = "SELECT last_position FROM process_position WHERE id = 1";
  private static final String UPSERT =
      "INSERT INTO process_position(id, last_position) VALUES(1, ?) "
          + "ON CONFLICT(id) DO UPDATE SET last_position = excluded.last_position";

  private final JdbcTemplate jdbc;
  private final JdbcTemplate readJdbc;
  private final Object readLock;

  public PositionStore(final SqliteAdminStore store) {
    this.jdbc = store.jdbc();
    this.readJdbc = store.readJdbc();
    this.readLock = store.readLock();
  }

  /** 无记录时返回 -1（未处理任何事件）；走独立只读连接读取 WAL 已提交快照，避免跨线程脏读与事务冲突。 */
  public long getLastSuccessfulProcessedRecordPosition() {
    final var positions = synchronizedRead(() -> readJdbc.queryForList(SELECT, Long.class));
    return positions.isEmpty() ? NO_EVENTS_PROCESSED : positions.getFirst();
  }

  private <T> T synchronizedRead(final java.util.function.Supplier<T> action) {
    synchronized (readLock) {
      return action.get();
    }
  }

  public void markAsProcessed(final long position) {
    jdbc.update(UPSERT, position);
  }
}
