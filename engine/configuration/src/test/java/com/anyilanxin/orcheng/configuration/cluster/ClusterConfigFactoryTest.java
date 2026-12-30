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
package com.anyilanxin.orcheng.configuration.cluster;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.anyilanxin.orcheng.cluster.cluster.MemberConfig;
import com.anyilanxin.orcheng.configuration.StartType;
import org.junit.jupiter.api.Test;

/**
 * {@link ClusterConfigFactory} 集群配置映射测试：钉住已开放用户配置项到运行时 {@code AeronMessagingConfig} 的传递，
 * 与节点身份映射（裸 node-id + 启动装配传入的角色名集合）及内部校验（角色非空、node-id 禁 {@code @}）。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
class ClusterConfigFactoryTest {

  private ClusterCfg brokerCfg() {
    final ClusterCfg cfg = new ClusterCfg();
    cfg.init("build/configuration-test");
    return cfg;
  }

  @Test
  void localIpcFlagFlowsToAeronConfig() {
    final ClusterCfg disabled = brokerCfg();
    disabled.setLocalIpcEnabled(false);
    assertFalse(
        new ClusterConfigFactory().mapConfiguration(disabled, false).getAeronConfig()
            .isLocalIpcEnabled(),
        "orcheng.cluster.local-ipc-enabled=false 应映射到集群面 Aeron 配置");

    final ClusterCfg defaults = brokerCfg();
    assertTrue(
        new ClusterConfigFactory().mapConfiguration(defaults, false).getAeronConfig()
            .isLocalIpcEnabled(),
        "缺省应保持开启");
  }

  @Test
  void memberCarriesBareIdAndRoleProperty() {
    final ClusterCfg cfg = brokerCfg();
    final var config = new ClusterConfigFactory().mapConfiguration(cfg, false);
    final MemberConfig member = (MemberConfig) config.getNodeConfig();
    assertThat(member.getId().id()).isEqualTo(cfg.getNodeId());
    assertThat(member.getId().isBare()).as("成员 id 应为裸 node-id").isTrue();
    assertThat(member.getId().zone()).isNull();
    assertThat(member.getZoneId()).as("不再设置 zone").isNull();
    assertThat(member.getRoles()).as("纯 broker 只携带 broker 角色").containsExactly("broker");
  }

  @Test
  void embeddedGatewayBrokerCarriesBothRoles() {
    final ClusterCfg cfg = brokerCfg();
    final var member = (MemberConfig) new ClusterConfigFactory().mapConfiguration(cfg, true).getNodeConfig();
    assertThat(member.getRoles())
        .as("内嵌网关开启时 broker 同时携带 broker 与 gateway 角色")
        .containsExactlyInAnyOrder("broker", "gateway");
  }

  @Test
  void standaloneGatewayCarriesGatewayRole() {
    final ClusterCfg cfg = brokerCfg();
    cfg.setType(StartType.GATEWAY);
    final var member = (MemberConfig) new ClusterConfigFactory().mapConfiguration(cfg, false).getNodeConfig();
    assertThat(member.getRoles()).containsExactly("gateway");
  }

  @Test
  void zonedNodeIdRejectedAtInit() {
    final ClusterCfg cfg = new ClusterCfg();
    cfg.setNodeId("broker@node01");
    assertThatThrownBy(() -> cfg.init("build/configuration-test"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("@");
  }
}
