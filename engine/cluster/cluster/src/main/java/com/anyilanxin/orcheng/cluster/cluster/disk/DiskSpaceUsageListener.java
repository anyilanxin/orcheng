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

import java.nio.file.Path;

/**
 * 磁盘目录监控监听器：实现方声明自己关心的数据目录，由 {@link DiskDirectoryMonitor} 纳入统一监听
 * （占用空间周期统计、存在性检测）；目录被外部删除时由监控组件触发节点退出。
 *
 * <p>「上报式」注册：分区等组件随自身生命周期调用 {@link DiskDirectoryMonitor#register(DiskSpaceUsageListener)} / {@link
 * DiskDirectoryMonitor#unregister(DiskSpaceUsageListener)}，公共组件不主动发现实现类。
 * 分区在合法离开（缩容/数据手术）删除自身目录前必须先注销，否则会被当作外部删除误触发节点退出。
 *
 * <p>磁盘可用性回调（{@link #onDiskSpaceNotAvailable()}/{@link #onDiskSpaceAvailable()}）语义保留：
 * 磁盘不可用时停止向事件日志写入、恢复后继续；事件源由空闲空间水位需求另行提供，本接口的目录监控部分不触发它们。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public interface DiskSpaceUsageListener {

  /** 声明本组件需要监听的数据目录 */
  Path monitoredDirectory();

  /** 目录类别标签（指标 tag：business / admin / root 等） */
  default String directoryKind() {
    return "other";
  }

  /** 分区 id（非分区组件返回 -1） */
  default int monitoredPartitionId() {
    return -1;
  }

  /** 磁盘不可用（事件源由空闲空间水位需求提供，接入前目录监控不触发，实现方默认无需响应） */
  default void onDiskSpaceNotAvailable() {}

  /** 磁盘恢复（事件源由空闲空间水位需求提供，接入前目录监控不触发，实现方默认无需响应） */
  default void onDiskSpaceAvailable() {}
}
