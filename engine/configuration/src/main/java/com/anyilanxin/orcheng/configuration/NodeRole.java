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
package com.anyilanxin.orcheng.configuration;

import java.util.Collection;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * 节点类型词表。
 *
 * <p>只在启动装配（由 orcheng.cluster.type 与内嵌网关开关推导）与按角色取成员的调用点使用：cluster 模块本身不依赖本枚举，成员角色在 cluster
 * 里是纯字符串集合（{@code Member.roles()}），随 SWIM 成员记录传播。新增角色在此登记即可，cluster 无需改动。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public enum NodeRole {
  /** 仅broker */
  BROKER("broker"),
  /** 仅gateway */
  GATEWAY("gateway"),
  ;
  private final String type;

  NodeRole(final String type) {
    this.type = type;
  }

  /** 角色名，即传给 cluster 的字符串（成员记录 {@code roles} 集合里的写法） */
  public String getType() {
    return type;
  }

  /** 把角色集合转成 cluster 认的角色名集合 */
  public static Set<String> roleNamesOf(final Collection<NodeRole> roles) {
    return roles.stream().map(NodeRole::getType).collect(Collectors.toUnmodifiableSet());
  }
}
