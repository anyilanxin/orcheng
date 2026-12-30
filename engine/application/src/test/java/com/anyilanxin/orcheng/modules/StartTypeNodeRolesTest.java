/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 *   This program is free software: you can redistribute it and/or modify
 *   it under the terms of the GNU Affero General Public License as published by
 *   the Free Software Foundation, either version 3 of the License, or
 *   (at your option) any later version.
 *
 *   This program is distributed in the hope that it will be useful,
 *   but WITHOUT ANY WARRANTY; without even the implied warranty of
 *   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *   GNU Affero General Public License for more details.
 *
 *   You should have received a copy of the GNU Affero General Public License
 *   along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.modules;

import static org.assertj.core.api.Assertions.assertThat;

import com.anyilanxin.orcheng.cluster.cluster.MemberConfig;
import com.anyilanxin.orcheng.configuration.StartType;
import com.anyilanxin.orcheng.modules.broker.configuration.BrokerBaseConfiguration;
import com.anyilanxin.orcheng.modules.broker.configuration.BrokerPropertiesConfiguration.BrokerProperties;
import com.anyilanxin.orcheng.modules.broker.configuration.BrokerWorkingDirectoryConfiguration.WorkingDirectory;
import com.anyilanxin.orcheng.modules.common.configuration.ClusterPropertiesConfiguration.ClusterProperties;
import com.anyilanxin.orcheng.modules.gateway.configuration.GatewayBaseConfiguration;
import com.anyilanxin.orcheng.modules.gateway.configuration.GatewayPropertiesConfiguration.GatewayProperties;
import com.anyilanxin.orcheng.modules.gateway.configuration.GatewayWorkingDirectoryConfiguration;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.core.env.StandardEnvironment;

/**
 * 节点角色由启动类型（{@code orcheng.cluster.type} 对应的 profile）与内嵌网关开关自动推导，不作为配置项暴露： 独立网关为 {@code [gateway]}，纯 broker 为 {@code
 * [broker]}，内嵌网关开启的 broker 为 {@code [broker, gateway]}；即便外部传入 {@code orcheng.cluster.node-roles} 也不参与绑定与装配。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
class StartTypeNodeRolesTest {

  @TempDir Path tempDir;

  @Test
  void standaloneGatewayDerivesGatewayRoleAndIgnoresUserConfig() {
    // 模拟用户误配 ORCHENG_CLUSTER_NODEROLES=broker：ClusterCfg 已无 nodeRoles 属性，绑定直接忽略
    final var clusterProperties =
        new Binder(
                new MapConfigurationPropertySource(
                    Map.of("orcheng.cluster.node-roles", "broker", "orcheng.cluster.type", "gateway")))
            .bind("orcheng.cluster", Bindable.of(ClusterProperties.class))
            .get();
    assertThat(clusterProperties.getType()).isEqualTo(StartType.GATEWAY);
    clusterProperties.setNodeId("gateway01");
    clusterProperties.setSeedNodes(List.of("127.0.0.1:24109"));
    clusterProperties.setStartPort(24219);

    final var configuration =
        new GatewayBaseConfiguration(
            clusterProperties,
            new GatewayProperties(),
            new GatewayWorkingDirectoryConfiguration.WorkingDirectory(tempDir, true));

    final MemberConfig member = (MemberConfig) configuration.clusterConfig().getNodeConfig();
    assertThat(member.getId().id()).isEqualTo("gateway01");
    assertThat(member.getRoles()).containsExactly("gateway");
  }

  @Test
  void pureBrokerDerivesBrokerRoleOnly() {
    final var clusterProperties = new ClusterProperties();
    clusterProperties.setNodeId("broker01");
    clusterProperties.setSeedNodes(List.of("127.0.0.1:24109"));
    clusterProperties.setStartPort(24109);
    final var brokerProperties = new BrokerProperties();
    brokerProperties.getManage().setInitBrokerId("broker01");
    brokerProperties.getGateway().setEnable(false);

    final var configuration =
        new BrokerBaseConfiguration(
            clusterProperties,
            brokerProperties,
            new WorkingDirectory(tempDir, true),
            new StandardEnvironment());

    final MemberConfig member = (MemberConfig) configuration.clusterConfig().getNodeConfig();
    assertThat(member.getRoles()).containsExactly("broker");
  }

  @Test
  void embeddedGatewayBrokerDerivesBothRoles() {
    final var clusterProperties = new ClusterProperties();
    clusterProperties.setNodeId("broker01");
    clusterProperties.setSeedNodes(List.of("127.0.0.1:24109"));
    clusterProperties.setStartPort(24109);
    final var brokerProperties = new BrokerProperties();
    brokerProperties.getManage().setInitBrokerId("broker01");
    brokerProperties.getGateway().setEnable(true);

    final var configuration =
        new BrokerBaseConfiguration(
            clusterProperties,
            brokerProperties,
            new WorkingDirectory(tempDir, true),
            new StandardEnvironment());

    final MemberConfig member = (MemberConfig) configuration.clusterConfig().getNodeConfig();
    assertThat(member.getRoles()).containsExactlyInAnyOrder("broker", "gateway");
  }
}
