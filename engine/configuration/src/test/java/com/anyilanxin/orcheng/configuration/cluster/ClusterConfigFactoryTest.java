/*
 * Copyright © 2026 anyilanxin zxh (anyilanxin@aliyun.com)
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
package com.anyilanxin.orcheng.configuration.cluster;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.anyilanxin.orcheng.cluster.cluster.MemberConfig;
import com.anyilanxin.orcheng.configuration.NodeRole;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * {@link ClusterConfigFactory} 集群配置映射测试：钉住已开放用户配置项到运行时 {@code AeronMessagingConfig} 的传递，
 * 与节点身份映射（裸 node-id + 角色名集合）及配置校验（角色必配、node-id 禁 {@code @}）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
class ClusterConfigFactoryTest {

  private ClusterCfg brokerCfg() {
    final ClusterCfg cfg = new ClusterCfg();
    cfg.setNodeRoles(List.of(NodeRole.BROKER));
    cfg.init("build/configuration-test");
    return cfg;
  }

  @Test
  void localIpcFlagFlowsToAeronConfig() {
    final ClusterCfg disabled = brokerCfg();
    disabled.setLocalIpcEnabled(false);
    assertFalse(
        new ClusterConfigFactory().mapConfiguration(disabled, NodeRole.BROKER).getAeronConfig()
            .isLocalIpcEnabled(),
        "orcheng.cluster.local-ipc-enabled=false 应映射到集群面 Aeron 配置");

    final ClusterCfg defaults = brokerCfg();
    assertTrue(
        new ClusterConfigFactory().mapConfiguration(defaults, NodeRole.BROKER).getAeronConfig()
            .isLocalIpcEnabled(),
        "缺省应保持开启");
  }

  @Test
  void memberCarriesBareIdAndRoleProperty() {
    final ClusterCfg cfg = brokerCfg();
    final var config = new ClusterConfigFactory().mapConfiguration(cfg, NodeRole.BROKER);
    final MemberConfig member = (MemberConfig) config.getNodeConfig();
    assertThat(member.getId().id()).isEqualTo(cfg.getNodeId());
    assertThat(member.getId().isBare()).as("成员 id 应为裸 node-id").isTrue();
    assertThat(member.getId().zone()).isNull();
    assertThat(member.getZoneId()).as("不再设置 zone").isNull();
    assertThat(member.getRoles()).as("角色以字符串集合显式传入 cluster 成员配置").containsExactly("broker");
  }

  @Test
  void multiRolesEncodedInDeclarationOrder() {
    final ClusterCfg cfg = brokerCfg();
    cfg.setNodeRoles(List.of(NodeRole.GATEWAY, NodeRole.BROKER));
    final var member =
        (MemberConfig) new ClusterConfigFactory().mapConfiguration(cfg, NodeRole.BROKER)
            .getNodeConfig();
    assertThat(member.getRoles())
        .as("多角色全部以角色名传入 cluster 成员配置")
        .containsExactlyInAnyOrder("broker", "gateway");
  }

  @Test
  void requiredRoleMissingRejected() {
    assertThatThrownBy(() -> new ClusterConfigFactory().mapConfiguration(brokerCfg(), NodeRole.GATEWAY))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("gateway");
  }

  @Test
  void emptyRolesRejectedAtInit() {
    final ClusterCfg cfg = new ClusterCfg();
    assertThatThrownBy(() -> cfg.init("build/configuration-test"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("nodeRoles");
  }

  @Test
  void zonedNodeIdRejectedAtInit() {
    final ClusterCfg cfg = new ClusterCfg();
    cfg.setNodeId("broker@node01");
    cfg.setNodeRoles(List.of(NodeRole.BROKER));
    assertThatThrownBy(() -> cfg.init("build/configuration-test"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("@");
  }
}
