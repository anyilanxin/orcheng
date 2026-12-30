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
package com.anyilanxin.orcheng.configuration.cluster;

import com.anyilanxin.orcheng.cluster.cluster.ClusterConfig;
import com.anyilanxin.orcheng.cluster.cluster.MemberConfig;
import com.anyilanxin.orcheng.cluster.cluster.NodeConfig;
import com.anyilanxin.orcheng.cluster.cluster.discovery.BootstrapDiscoveryConfig;
import com.anyilanxin.orcheng.cluster.cluster.messaging.AeronMessagingConfig;
import com.anyilanxin.orcheng.cluster.cluster.messaging.MessagingConfig;
import com.anyilanxin.orcheng.cluster.cluster.protocol.SwimMembershipProtocolConfig;
import com.anyilanxin.orcheng.cluster.utils.net.Address;
import com.anyilanxin.orcheng.configuration.NodeRole;
import com.anyilanxin.orcheng.configuration.broker.BrokerCfg;
import com.anyilanxin.orcheng.configuration.broker.BrokerNetworkCfg;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

/**
 * 集群配置工厂，将 ClusterCfg 映射为集群运行时所需的 ClusterConfig。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class ClusterConfigFactory {

  /** DataSize 显式转 int 字节数：越界直接拒绝，防止 2GB 以上配置被静默截断为负数 */
  public static int toIntBytes(final org.springframework.util.unit.DataSize size) {
    final long bytes = size.toBytes();
    if (bytes < 0 || bytes > Integer.MAX_VALUE) {
      throw new IllegalArgumentException(
          "DataSize out of int range [0, " + Integer.MAX_VALUE + "]: " + bytes + " bytes");
    }
    return (int) bytes;
  }

  /** long 字节数显式转 int：越界直接拒绝，防止静默截断为负数 */
  public static int toIntBytes(final long bytes) {
    if (bytes < 0 || bytes > Integer.MAX_VALUE) {
      throw new IllegalArgumentException(
          "bytes out of int range [0, " + Integer.MAX_VALUE + "]: " + bytes);
    }
    return (int) bytes;
  }

  /** 映射集群运行时配置。成员角色不开放用户配置，由集群启动类型（{@code orcheng.cluster.type}）与内嵌网关开关推导，避免配了角色却不具备对应能力。 */
  public ClusterConfig mapConfiguration(final ClusterCfg cluster, final boolean embeddedGateway) {
    final var name = cluster.getClusterName();
    final var discovery = discoveryConfig(cluster.getSeedNodes());
    final var membership = membershipConfig(cluster.getMembership());
    final var network = cluster.getNetwork();
    final var member =
        memberConfig(network, cluster.getNodeId(), cluster.getType().deriveRoles(embeddedGateway));
    final MessagingConfig messagingConfig = memberMessagingConfig(network);

    // Aeron 传输面仅开放自寻址 IPC 短路开关（同实例自发自收，业务面单边接收不参与），其余参数维持内置默认；驱动每实例独占
    final var aeronConfig =
        new AeronMessagingConfig().setLocalIpcEnabled(cluster.isLocalIpcEnabled());
    return new ClusterConfig()
        .setClusterId(name)
        .setNodeConfig(member)
        .setMessagingConfig(messagingConfig)
        .setAeronConfig(aeronConfig)
        .setDiscoveryConfig(discovery)
        .setProtocolConfig(membership);
  }

  /**
   * 业务面消息服务（独立端口）的 {@link MessagingConfig}：与集群面隔离，承载 gateway↔broker 业务命令 RPC。
   *
   * <p>端口与压缩等取自 broker 网络配置（{@code broker.network}，默认 start-port + port-offset）。
   */
  public MessagingConfig businessMessagingConfig(final BrokerCfg broker) {
    final BrokerNetworkCfg network = broker.getNetwork();
    if (network.getSecurity() != null && network.getSecurity().isEnabled()) {
      throw new UnsupportedOperationException(
          "Broker business-plane TLS is not yet supported on Aeron transport; refusing to"
              + " downgrade to plaintext");
    }
    final var messaging =
        new MessagingConfig()
            .setCompressionAlgorithm(network.getMessageCompression())
            .setInterfaces(Collections.singletonList(network.getHost()))
            .setPort(network.getPort());
    if (network.getSocketSendBuffer() != null) {
      messaging.setSocketSendBuffer(toIntBytes(network.getSocketSendBuffer()));
    }
    if (network.getSocketReceiveBuffer() != null) {
      messaging.setSocketReceiveBuffer(toIntBytes(network.getSocketReceiveBuffer()));
    }
    return messaging;
  }

  private MemberConfig memberConfig(
      final MembershipNetworkCfg network, final String nodeId, final List<NodeRole> roles) {
    if (roles == null || roles.isEmpty()) {
      throw new IllegalArgumentException(
          "roles must not be empty (derived from orcheng.cluster.type and embedded gateway switch)");
    }
    final var memberAddress = Address.from(network.getHost(), network.getPort());
    // 裸 node-id：节点类型判断走成员角色（随 SWIM 传播），不再拼 zone 前缀
    return new MemberConfig()
        .setId(nodeId)
        .setAddress(memberAddress)
        .setRoles(NodeRole.roleNamesOf(roles));
  }

  private SwimMembershipProtocolConfig membershipConfig(final MembershipCfg config) {
    return new SwimMembershipProtocolConfig()
        .setBroadcastDisputes(config.isBroadcastDisputes())
        .setBroadcastUpdates(config.isBroadcastUpdates())
        .setFailureTimeout(config.getFailureTimeout())
        .setGossipFanout(config.getGossipFanout())
        .setGossipInterval(config.getGossipInterval())
        .setNotifySuspect(config.isNotifySuspect())
        .setProbeInterval(config.getProbeInterval())
        .setProbeTimeout(config.getProbeTimeout())
        .setSuspectProbes(config.getSuspectProbes())
        .setSyncInterval(config.getSyncInterval());
  }

  private BootstrapDiscoveryConfig discoveryConfig(final Collection<String> contactPoints) {
    final var nodes =
        contactPoints.stream()
            .map(Address::from)
            .map(address -> new NodeConfig().setAddress(address))
            .collect(Collectors.toSet());
    return new BootstrapDiscoveryConfig().setNodes(nodes);
  }

  private MessagingConfig memberMessagingConfig(final MembershipNetworkCfg membershipNetwork) {
    final var messaging =
        new MessagingConfig()
            .setCompressionAlgorithm(membershipNetwork.getMessageCompression())
            .setInterfaces(Collections.singletonList(membershipNetwork.getHost()))
            .setPort(membershipNetwork.getPort())
            .setHeartbeatTimeout(membershipNetwork.getHeartbeatTimeout())
            .setHeartbeatInterval(membershipNetwork.getHeartbeatInterval());
    if (membershipNetwork.getSocketSendBuffer() != null) {
      messaging.setSocketSendBuffer(toIntBytes(membershipNetwork.getSocketSendBuffer()));
    }
    if (membershipNetwork.getSocketReceiveBuffer() != null) {
      messaging.setSocketReceiveBuffer(toIntBytes(membershipNetwork.getSocketReceiveBuffer()));
    }

    if (membershipNetwork.getSecurity() != null && membershipNetwork.getSecurity().isEnabled()) {
      throw new UnsupportedOperationException(
          "Cluster membership TLS is not yet supported on Aeron transport; refusing to"
              + " downgrade to plaintext");
    }
    return messaging;
  }
}
