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
package com.anyilanxin.orcheng.cluster.cluster;

import static org.assertj.core.api.Assertions.assertThat;

import com.anyilanxin.orcheng.cluster.cluster.discovery.BootstrapDiscoveryConfig;
import com.anyilanxin.orcheng.cluster.cluster.messaging.MessagingConfig;
import com.anyilanxin.orcheng.cluster.cluster.protocol.SwimMembershipProtocolConfig;
import com.anyilanxin.orcheng.cluster.utils.Version;
import com.anyilanxin.orcheng.cluster.utils.net.Address;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.junit.Test;

/**
 * 成员角色测试：角色是成员模型的一等字段（字符串集合），随 SWIM 成员记录在集群内传播。
 *
 * <p>组网实证：node01={broker, gateway}、node02={gateway}，收敛后任一侧按角色查询远端成员都正确、远端成员对象携带
 * 完整角色集合——成员可见即可判型，不依赖本地配置，也不依赖成员 id 的形式。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
public final class MemberRolesTest {

  private static final String BROKER = "broker";
  private static final String GATEWAY = "gateway";

  @Test(timeout = 120_000)
  public void rolesTravelWithSwimMemberRecord() throws Exception {
    final List<String> endpoints = List.of("127.0.0.1:18085", "127.0.0.1:18086");
    final List<AtomixCluster> clusters = new ArrayList<>(endpoints.size());
    try {
      final CompletableFuture<?>[] futures = new CompletableFuture<?>[endpoints.size()];
      for (int i = 0; i < endpoints.size(); i++) {
        // node01 承担双角色（内嵌网关形态），node02 仅网关
        final Set<String> roles = i == 0 ? Set.of(BROKER, GATEWAY) : Set.of(GATEWAY);
        final String nodeId = "node0" + (i + 1);
        clusters.add(
            new AtomixCluster(
                clusterConfig(nodeId, endpoints, Address.from(endpoints.get(i)), roles),
                Version.from("1.0.0"),
                new SimpleMeterRegistry()));
        futures[i] = clusters.get(i).start();
      }
      CompletableFuture.allOf(futures).get(30, TimeUnit.SECONDS);

      // 有界收敛等待：两侧都看见全部成员
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (System.nanoTime() < deadline
          && !clusters.stream()
              .allMatch(c -> c.getMembershipService().getMembers().size() >= endpoints.size())) {
        Thread.sleep(200);
      }

      for (final AtomixCluster cluster : clusters) {
        final ClusterMembershipService membership = cluster.getMembershipService();
        assertThat(membership.getMemberIds(BROKER))
            .as("broker 角色成员应恰好是 node01（本地与远端视角一致）")
            .containsExactlyInAnyOrder(MemberId.from("node01"));
        assertThat(membership.getMemberIds(GATEWAY))
            .as("gateway 角色成员应为 node01+node02")
            .containsExactlyInAnyOrder(MemberId.from("node01"), MemberId.from("node02"));
        assertThat(membership.getMembers(BROKER))
            .as("按角色取成员返回带地址的完整成员")
            .extracting(Member::id)
            .containsExactlyInAnyOrder(MemberId.from("node01"));
        final Member local = membership.getLocalMember();
        final Member remote = membership.getMember(local.id().equals(MemberId.from("node01"))
            ? MemberId.from("node02")
            : MemberId.from("node01"));
        assertThat(remote.roles())
            .as("远端成员的角色随 SWIM 成员记录到达")
            .containsExactlyInAnyOrder(remote.id().equals(MemberId.from("node01"))
                ? new String[] {BROKER, GATEWAY}
                : new String[] {GATEWAY});
      }
    } finally {
      final CompletableFuture<?>[] stops =
          clusters.stream().map(AtomixCluster::stop).toArray(CompletableFuture[]::new);
      try {
        CompletableFuture.allOf(stops).get(15, TimeUnit.SECONDS);
      } catch (final Exception stopError) {
        System.err.println("failed to stop clusters cleanly: " + stopError);
      }
    }
  }

  @Test
  public void memberCarriesRolesAsStringSet() {
    final Set<String> source = new HashSet<>(Set.of(BROKER, GATEWAY));
    final Member member =
        Member.builder(MemberId.from("node01"))
            .withAddress(Address.local())
            .withRoles(source)
            .build();
    source.clear();

    assertThat(member.roles()).containsExactlyInAnyOrder(BROKER, GATEWAY);
    assertThat(member.hasRole(BROKER)).isTrue();
    assertThat(member.hasRole(GATEWAY)).isTrue();
    assertThat(member.hasRole("observer")).isFalse();
    assertThat(member.config().getRoles())
        .as("成员配置往返保留角色")
        .containsExactlyInAnyOrder(BROKER, GATEWAY);
  }

  @Test
  public void memberWithoutRolesHasNone() {
    final Member member = Member.member(MemberId.from("node02"), Address.local());
    assertThat(member.roles()).isEmpty();
    assertThat(member.hasRole(BROKER)).isFalse();
  }

  @Test
  public void rolesParticipateInEqualityAndToString() {
    final Member broker =
        Member.builder(MemberId.from("node01"))
            .withAddress(Address.local())
            .withRoles(Set.of(BROKER))
            .build();
    final Member gateway =
        Member.builder(MemberId.from("node01"))
            .withAddress(Address.local())
            .withRoles(Set.of(GATEWAY))
            .build();
    assertThat(broker).isNotEqualTo(gateway);
    assertThat(broker.toString()).contains("roles").contains(BROKER);
  }

  private ClusterConfig clusterConfig(
      final String nodeId,
      final List<String> seedNodes,
      final Address address,
      final Set<String> roles) {
    final var member =
        new MemberConfig().setId(nodeId).setAddress(address).setRoles(roles);
    return new ClusterConfig()
        .setClusterId("member-roles-test")
        .setMessagingConfig(memberMessagingConfig(address))
        .setNodeConfig(member)
        .setDiscoveryConfig(discoveryConfig(seedNodes))
        .setProtocolConfig(new SwimMembershipProtocolConfig());
  }

  private BootstrapDiscoveryConfig discoveryConfig(final Collection<String> contactPoints) {
    final var nodes =
        contactPoints.stream()
            .map(Address::from)
            .map(address -> new NodeConfig().setAddress(address))
            .collect(Collectors.toSet());
    return new BootstrapDiscoveryConfig().setNodes(nodes);
  }

  private MessagingConfig memberMessagingConfig(final Address address) {
    return new MessagingConfig()
        .setInterfaces(Collections.singletonList(address.host()))
        .setPort(address.port());
  }
}
