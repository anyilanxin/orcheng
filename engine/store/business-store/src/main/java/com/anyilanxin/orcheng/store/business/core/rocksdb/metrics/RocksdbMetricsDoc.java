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
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.store.business.core.rocksdb.metrics;

import com.anyilanxin.orcheng.utils.micrometer.CustomMeterDocumentation;
import io.micrometer.core.instrument.Meter.Type;

/**
 * RocksDB 存储指标定义（前缀 {@code orcheng.rocksdb.}），全部指标常驻且不依赖原生 {@code Statistics}。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public enum RocksdbMetricsDoc implements CustomMeterDocumentation {
  /** Java 侧自采读取字节数（含 get、exists 与全量迭代命中字节） */
  BYTES_READ(
      "orcheng.rocksdb.bytes.read",
      "Total bytes read from RocksDB (get, exists, and iterations)",
      Type.COUNTER),
  /** Java 侧自采写入字节数（put key+value、delete key） */
  BYTES_WRITTEN(
      "orcheng.rocksdb.bytes.written",
      "Total bytes written to RocksDB (put and delete)",
      Type.COUNTER),
  /** 共享 LRU Block Cache 当前已用字节 */
  BLOCK_CACHE_USAGE_BYTES(
      "orcheng.rocksdb.block.cache.usage.bytes",
      "Current bytes used by the RocksDB shared block cache",
      Type.GAUGE),
  /** 共享 LRU Block Cache 当前被 Pin 住的字节 */
  BLOCK_CACHE_PINNED_BYTES(
      "orcheng.rocksdb.block.cache.pinned.bytes",
      "Current bytes pinned in the RocksDB shared block cache",
      Type.GAUGE),
  /** 全部 Memtable 当前占用字节 */
  MEMTABLE_SIZE_BYTES(
      "orcheng.rocksdb.memtable.size.bytes",
      "Current total bytes used by all RocksDB memtables",
      Type.GAUGE),
  /** 全部 SST 文件总字节 */
  SST_SIZE_BYTES(
      "orcheng.rocksdb.sst.size.bytes", "Total size in bytes of all RocksDB SST files", Type.GAUGE),
  /** 估算待压实积压字节 */
  PENDING_COMPACTION_BYTES(
      "orcheng.rocksdb.compaction.pending.bytes",
      "Estimated bytes pending compaction in RocksDB",
      Type.GAUGE),
  /** 后台 Compaction 任务耗时 */
  COMPACTION_TIME(
      "orcheng.rocksdb.compaction.time",
      "Duration of completed RocksDB compaction jobs",
      Type.TIMER),
  /** 后台 Compaction 输入读取字节 */
  COMPACTION_BYTES_READ(
      "orcheng.rocksdb.compaction.bytes.read",
      "Total input bytes read by completed RocksDB compaction jobs",
      Type.COUNTER),
  /** 后台 Compaction 输出写入字节 */
  COMPACTION_BYTES_WRITTEN(
      "orcheng.rocksdb.compaction.bytes.written",
      "Total output bytes written by completed RocksDB compaction jobs",
      Type.COUNTER);

  private final String name;
  private final String description;
  private final Type type;

  RocksdbMetricsDoc(final String name, final String description, final Type type) {
    this.name = name;
    this.description = description;
    this.type = type;
  }

  @Override
  public String getName() {
    return name;
  }

  @Override
  public String getDescription() {
    return description;
  }

  @Override
  public Type getType() {
    return type;
  }
}
