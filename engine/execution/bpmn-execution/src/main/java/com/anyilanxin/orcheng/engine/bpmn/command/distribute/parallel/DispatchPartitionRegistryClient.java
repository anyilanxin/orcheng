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
package com.anyilanxin.orcheng.engine.bpmn.command.distribute.parallel;

import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 * 调度中心业务分区权威名单只读查询 SPI（零外部模块依赖，由 broker 层注入实现）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
@FunctionalInterface
public interface DispatchPartitionRegistryClient {
  /** 查询调度中心业务分区权威快照。 */
  CompletableFuture<DispatchPartitionSnapshot> queryBusinessPartitions();

  /** 调度中心业务分区稳态快照。 */
  record DispatchPartitionSnapshot(boolean stable, Set<Integer> businessPartitionIds) {}
}
