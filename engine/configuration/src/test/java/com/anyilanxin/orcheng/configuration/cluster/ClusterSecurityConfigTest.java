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

import com.anyilanxin.orcheng.configuration.SecurityCfg;
import com.anyilanxin.orcheng.configuration.broker.BrokerCfg;
import com.anyilanxin.orcheng.configuration.gateway.GatewayWebappCfg;
import java.util.List;
import org.junit.jupiter.api.Test;

/** 回归测试：Aeron TLS 未实现前开启 security.enabled 必须快速失败，且控制台用户密码禁止出现在 toString()（ENG-P0-17）。 */
class ClusterSecurityConfigTest {

  @Test
  void clusterTlsEnabledFailsFastOnAeronTransport() {
    final ClusterCfg clusterCfg = new ClusterCfg();
    clusterCfg.setNodeId("node-1");
    clusterCfg.setSeedNodes(List.of("127.0.0.1:24109"));
    final SecurityCfg security = new SecurityCfg();
    security.setEnabled(true);
    clusterCfg.getNetwork().setHost("127.0.0.1");
    clusterCfg.getNetwork().setPort(24109);
    clusterCfg.getNetwork().setSecurity(security);

    final ClusterConfigFactory factory = new ClusterConfigFactory();
    assertThatThrownBy(() -> factory.mapConfiguration(clusterCfg, false))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("TLS");
  }

  @Test
  void brokerBusinessPlaneTlsEnabledFailsFastOnAeronTransport() {
    final BrokerCfg brokerCfg = new BrokerCfg();
    final SecurityCfg security = new SecurityCfg();
    security.setEnabled(true);
    brokerCfg.getNetwork().setSecurity(security);

    final ClusterConfigFactory factory = new ClusterConfigFactory();
    assertThatThrownBy(() -> factory.businessMessagingConfig(brokerCfg))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("TLS");
  }

  @Test
  void webappUserToStringExcludesPlaintextPassword() {
    final GatewayWebappCfg.GatewayWebappUser user = new GatewayWebappCfg.GatewayWebappUser();
    user.setUsername("ops");
    user.setPassword("{bcrypt}super-secret-value");
    assertThat(user.toString()).doesNotContain("super-secret-value");
  }
}
