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
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.cluster.cluster.disk;

import com.anyilanxin.orcheng.utils.micrometer.CustomMeterDocumentation;
import io.micrometer.core.instrument.Meter.Type;

/**
 * 磁盘目录监控导出的全部指标定义。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public enum DiskDirectoryMetricsDoc implements CustomMeterDocumentation {
  /** 监听目录的磁盘占用（du 语义，字节） */
  DIRECTORY_BYTES("orcheng.disk.directory.bytes", "Monitored directory size in bytes", Type.GAUGE);

  private final String name;
  private final String description;
  private final Type type;

  DiskDirectoryMetricsDoc(final String name, final String description, final Type type) {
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
