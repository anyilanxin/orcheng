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
 * 监听目录的最后已知占用快照（webapp 聚合取数形态）。
 *
 * @param directory 目录绝对路径
 * @param kind 目录类别标签（business / admin / root 等）
 * @param partitionId 分区 id（非分区组件为 -1）
 * @param bytes 最后一次成功统计的占用字节数（目录尚未统计过为 0）
 * @author zxuanhong
 * @since 2026.12.0
 */
public record DiskDirectoryInfo(Path directory, String kind, int partitionId, long bytes) {}
