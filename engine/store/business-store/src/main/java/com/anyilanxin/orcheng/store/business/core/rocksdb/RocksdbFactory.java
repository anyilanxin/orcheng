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
package com.anyilanxin.orcheng.store.business.core.rocksdb;

import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import com.anyilanxin.orcheng.store.business.core.ColumnFamilies;
import com.anyilanxin.orcheng.store.business.core.KvStore;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * RocksDB 数据库工厂。ColumnFamilies 必须是枚举，用于定义 RocksDB 数据库的各个 column family
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public sealed interface RocksdbFactory permits DefaultRocksdbFactory {

  /**
   * 在指定目录创建 RocksDB 数据库
   *
   * @param pathName 数据库创建路径
   * @return 创建的 RocksDB 数据库
   */
  KvStore createDb(
      final String pathName,
      final MeterRegistry registry,
      final int partitionId,
      final RocksdbConfiguration rocksDbConfiguration,
      final ColumnFamilies columnFamilies);

  /**
   * 以只读模式打开已存在的数据库，仅用于从中创建 snapshot
   *
   * <p>注意：如果将来需要支持真正可读取的只读数据库，可在此扩展。但要注意此类数据库无法使用 事务，更合适的做法是等脱离 transaction DB 列族之后再支持。
   *
   * @param pathName 已存在数据库的路径
   * @return 可创建 snapshot 的数据库
   */
  KvStore createReadOnlyDb(final String pathName, final ColumnFamilies columnFamilies);
}
