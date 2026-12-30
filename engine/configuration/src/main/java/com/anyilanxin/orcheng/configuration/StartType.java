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

import java.util.List;

/**
 * 启动类型枚举（配置键 {@code orcheng.cluster.type}）：区分 broker 与 gateway 两种发行形态，并据此推导集群成员角色。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public enum StartType {
  BROKER("broker") {},

  GATEWAY("gateway") {},
  ;
  private final String id;

  StartType(final String id) {
    this.id = id;
  }

  public String getId() {
    return id;
  }

  /**
   * 按启动类型与内嵌网关开关推导集群成员角色：独立网关 {@code [gateway]}；broker 内嵌网关开启 {@code [broker, gateway]}、关闭 {@code
   * [broker]}
   */
  public List<NodeRole> deriveRoles(final boolean embeddedGateway) {
    if (this == GATEWAY) {
      return List.of(NodeRole.GATEWAY);
    }
    return embeddedGateway ? List.of(NodeRole.BROKER, NodeRole.GATEWAY) : List.of(NodeRole.BROKER);
  }

  @Override
  public String toString() {
    return "Profiles{ordinal='" + ordinal() + "', name='" + name() + "', id='" + id + '\'' + "}";
  }
}
