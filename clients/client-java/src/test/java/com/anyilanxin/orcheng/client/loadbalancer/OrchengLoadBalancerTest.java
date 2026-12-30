/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * Software distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.anyilanxin.orcheng.client.loadbalancer;

import static org.assertj.core.api.Assertions.assertThat;

import io.grpc.Attributes;
import io.grpc.ConnectivityState;
import io.grpc.ConnectivityStateInfo;
import io.grpc.EquivalentAddressGroup;
import io.grpc.LoadBalancer.CreateSubchannelArgs;
import io.grpc.LoadBalancer.Helper;
import io.grpc.LoadBalancer.ResolvedAddresses;
import io.grpc.LoadBalancer.Subchannel;
import io.grpc.LoadBalancer.SubchannelPicker;
import io.grpc.LoadBalancer.SubchannelStateListener;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Regression tests for {@link OrchengLoadBalancer} subchannel reuse across attribute updates. */
class OrchengLoadBalancerTest {

  @Test
  void attributeUpdatesReuseExistingSubchannelWithoutShutdown() {
    final RecordingHelper helper = new RecordingHelper();
    final OrchengLoadBalancer lb = new OrchengLoadBalancer(helper);
    final InetSocketAddress addr = InetSocketAddress.createUnresolved("gw-1", 2024);

    // Initial discovery: activeConnections=2, online=true
    final EquivalentAddressGroup initialEag =
        new EquivalentAddressGroup(
            addr,
            Attributes.newBuilder()
                .set(OrchengLoadBalancerAttributes.ACTIVE_CONNECTIONS, 2)
                .set(OrchengLoadBalancerAttributes.ONLINE, true)
                .build());
    assertThat(
            lb.acceptResolvedAddresses(
                ResolvedAddresses.newBuilder().setAddresses(List.of(initialEag)).build()))
        .isEqualTo(Status.OK);

    assertThat(helper.createdSubchannels).hasSize(1);
    final RecordingSubchannel sub = helper.createdSubchannels.getFirst();
    assertThat(sub.addresses).hasSize(1);
    assertThat(sub.addresses.getFirst().getAttributes()).isEqualTo(Attributes.EMPTY);

    sub.emitState(ConnectivityState.READY);
    assertThat(helper.lastState).isEqualTo(ConnectivityState.READY);

    // Poll tick #2: ACTIVE_CONNECTIONS changes 2 -> 17; subchannel must NOT be shut down or recreated
    final EquivalentAddressGroup updatedLoad =
        new EquivalentAddressGroup(
            addr,
            Attributes.newBuilder()
                .set(OrchengLoadBalancerAttributes.ACTIVE_CONNECTIONS, 17)
                .set(OrchengLoadBalancerAttributes.ONLINE, true)
                .build());
    lb.acceptResolvedAddresses(
        ResolvedAddresses.newBuilder().setAddresses(List.of(updatedLoad)).build());

    assertThat(helper.createdSubchannels).hasSize(1);
    assertThat(sub.shutdownCount).isZero();
    final TrackedSubchannel tracked = lb.subchannels().values().iterator().next();
    assertThat(tracked.subchannel()).isSameAs(sub);
    assertThat(tracked.metrics().activeConnections()).isEqualTo(17);
    assertThat(tracked.metrics().online()).isTrue();
    assertThat(helper.lastState).isEqualTo(ConnectivityState.READY);

    // Poll tick #3: ONLINE flips false -> excluded from picker, still NOT shut down
    final EquivalentAddressGroup offlineEag =
        new EquivalentAddressGroup(
            addr,
            Attributes.newBuilder()
                .set(OrchengLoadBalancerAttributes.ACTIVE_CONNECTIONS, 17)
                .set(OrchengLoadBalancerAttributes.ONLINE, false)
                .build());
    lb.acceptResolvedAddresses(
        ResolvedAddresses.newBuilder().setAddresses(List.of(offlineEag)).build());

    assertThat(helper.createdSubchannels).hasSize(1);
    assertThat(sub.shutdownCount).isZero();
    assertThat(tracked.metrics().online()).isFalse();
    assertThat(helper.lastState).isEqualTo(ConnectivityState.CONNECTING);

    // Poll tick #4: ONLINE flips back true -> back to READY without recreating subchannel
    lb.acceptResolvedAddresses(
        ResolvedAddresses.newBuilder().setAddresses(List.of(updatedLoad)).build());
    assertThat(helper.createdSubchannels).hasSize(1);
    assertThat(sub.shutdownCount).isZero();
    assertThat(tracked.metrics().online()).isTrue();
    assertThat(helper.lastState).isEqualTo(ConnectivityState.READY);
  }

  @Test
  void removingAddressShutsDownOnlyRemovedSubchannel() {
    final RecordingHelper helper = new RecordingHelper();
    final OrchengLoadBalancer lb = new OrchengLoadBalancer(helper);
    final InetSocketAddress addr1 = InetSocketAddress.createUnresolved("gw-1", 2024);
    final InetSocketAddress addr2 = InetSocketAddress.createUnresolved("gw-2", 2024);

    final EquivalentAddressGroup eag1 =
        new EquivalentAddressGroup(
            addr1,
            Attributes.newBuilder()
                .set(OrchengLoadBalancerAttributes.ACTIVE_CONNECTIONS, 1)
                .set(OrchengLoadBalancerAttributes.ONLINE, true)
                .build());
    final EquivalentAddressGroup eag2 =
        new EquivalentAddressGroup(
            addr2,
            Attributes.newBuilder()
                .set(OrchengLoadBalancerAttributes.ACTIVE_CONNECTIONS, 3)
                .set(OrchengLoadBalancerAttributes.ONLINE, true)
                .build());

    lb.acceptResolvedAddresses(
        ResolvedAddresses.newBuilder().setAddresses(List.of(eag1, eag2)).build());
    assertThat(helper.createdSubchannels).hasSize(2);
    final RecordingSubchannel sub1 = helper.createdSubchannels.get(0);
    final RecordingSubchannel sub2 = helper.createdSubchannels.get(1);

    // Remove gw-2 while updating gw-1 load
    final EquivalentAddressGroup eag1Updated =
        new EquivalentAddressGroup(
            addr1,
            Attributes.newBuilder()
                .set(OrchengLoadBalancerAttributes.ACTIVE_CONNECTIONS, 9)
                .set(OrchengLoadBalancerAttributes.ONLINE, true)
                .build());
    lb.acceptResolvedAddresses(
        ResolvedAddresses.newBuilder().setAddresses(List.of(eag1Updated)).build());

    assertThat(helper.createdSubchannels).hasSize(2);
    assertThat(sub1.shutdownCount).isZero();
    assertThat(sub2.shutdownCount).isEqualTo(1);
    assertThat(lb.subchannels()).hasSize(1);
  }

  private static final class RecordingHelper extends Helper {
    final List<RecordingSubchannel> createdSubchannels = new ArrayList<>();
    ConnectivityState lastState;
    SubchannelPicker lastPicker;

    @Override
    public Subchannel createSubchannel(final CreateSubchannelArgs args) {
      final RecordingSubchannel sub = new RecordingSubchannel(args.getAddresses());
      createdSubchannels.add(sub);
      return sub;
    }

    @Override
    public ManagedChannel createOobChannel(
        final EquivalentAddressGroup eag, final String authority) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void updateBalancingState(
        final ConnectivityState newState, final SubchannelPicker newPicker) {
      this.lastState = newState;
      this.lastPicker = newPicker;
    }

    @Override
    public String getAuthority() {
      return "test-authority";
    }
  }

  private static final class RecordingSubchannel extends Subchannel {
    final List<EquivalentAddressGroup> addresses;
    SubchannelStateListener listener;
    int shutdownCount;
    int requestConnectionCount;

    RecordingSubchannel(final List<EquivalentAddressGroup> addresses) {
      this.addresses = new ArrayList<>(addresses);
    }

    @Override
    public void start(final SubchannelStateListener listener) {
      this.listener = listener;
    }

    void emitState(final ConnectivityState state) {
      if (listener != null) {
        listener.onSubchannelState(ConnectivityStateInfo.forNonError(state));
      }
    }

    @Override
    public void shutdown() {
      shutdownCount++;
    }

    @Override
    public void requestConnection() {
      requestConnectionCount++;
    }

    @Override
    public List<EquivalentAddressGroup> getAllAddresses() {
      return addresses;
    }

    @Override
    public Attributes getAttributes() {
      return Attributes.EMPTY;
    }
  }
}
