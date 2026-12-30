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

import com.anyilanxin.orcheng.client.ClientLoggers;
import com.anyilanxin.orcheng.client.ExecutorResource;
import com.anyilanxin.orcheng.client.OrchengClientConfiguration;
import com.anyilanxin.orcheng.client.OrchengClientImpl;
import com.anyilanxin.orcheng.client.command.gatewaydiscribe.Gateway;
import com.anyilanxin.orcheng.client.command.gatewaydiscribe.GatewayConnectorInfo;
import com.anyilanxin.orcheng.client.command.gatewaydiscribe.GatewayInfo;
import com.anyilanxin.orcheng.client.store.GatewayInfoPersistedStore;
import io.grpc.ManagedChannel;
import java.net.URI;
import java.util.*;
import java.util.concurrent.Executors;
import org.slf4j.Logger;

/**
 * Default adapter: discovery and load both flow through a single {@code discoveryClient} bound to a
 * reachable seed. The load RPC carries the target gateway's grpcAddress; the receiving gateway
 * forwards via cluster messaging when it isn't the target itself. The client therefore only needs
 * one gRPC channel regardless of gateway count.
 *
 * <p>On startup the configured gateway address is tried first. If it is unreachable, persisted
 * gateway addresses from {@link GatewayInfoPersistedStore} are tried immediately. If no gateway can
 * be reached and no discoverable gateway is returned, client startup fails.
 *
 * <p>Every successful discovery response is persisted so it can be used as a fallback after a
 * client restart.
 */
public class GatewayServiceDiscoverAdapterImpl implements GatewayServiceDiscoverAdapter {
  private static final Logger LOG = ClientLoggers.GATEWAY_DISCOVER_LOGGER;

  private final Object lock = new Object();
  private final URI seedServer;
  private final List<URI> discoverGrpcAddress = new ArrayList<>();
  private final OrchengClientConfiguration configuration;

  private OrchengClientImpl discoveryClient;
  private ExecutorResource discoveryExecutor;
  private URI currentClientUri;
  private boolean hasSuccessfulDiscovery;
  private boolean seedServerFailed;
  private boolean closed;

  private record ClientHandle(URI uri, OrchengClientImpl client) {}

  public GatewayServiceDiscoverAdapterImpl(final OrchengClientConfiguration configuration) {
    seedServer = configuration.getGrpcAddress();
    this.configuration = configuration;
    loadStoredGateways();
    final List<URI> initial = eagerDiscover();
    if (initial.isEmpty()) {
      close();
      final List<URI> storedSnapshot;
      synchronized (lock) {
        storedSnapshot = new ArrayList<>(discoverGrpcAddress);
      }
      throw new IllegalStateException(
          "Unable to discover any reachable gateway. Configured address: "
              + seedServer
              + ", stored addresses: "
              + storedSnapshot);
    }
    LOG.debug("Startup discovery succeeded with {} gateway(s)", initial.size());
  }

  private void loadStoredGateways() {
    try {
      final Map<String, String> stored = GatewayInfoPersistedStore.getGatewayInfo();
      for (final String address : stored.values()) {
        if (address == null || address.isBlank()) {
          continue;
        }
        try {
          final URI uri = URI.create(address);
          if (uri.getHost() != null && !uri.getHost().isBlank()) {
            discoverGrpcAddress.add(uri);
          } else {
            LOG.warn("Skipping stored gateway address with no host: {}", address);
          }
        } catch (final IllegalArgumentException e) {
          LOG.warn("Skipping invalid stored gateway address: {}", address, e);
        }
      }
      LOG.debug("Loaded {} persisted gateway addresses", discoverGrpcAddress.size());
    } catch (final Exception e) {
      LOG.warn("Failed to load persisted gateway addresses", e);
    }
  }

  /**
   * Synchronous startup discovery: try the configured seed first, then every persisted address, and
   * stop as soon as a reachable gateway returns at least one discoverable gateway.
   */
  private List<URI> eagerDiscover() {
    final List<URI> candidates = new ArrayList<>();
    synchronized (lock) {
      if (seedServer != null) {
        candidates.add(seedServer);
      }
      candidates.addAll(discoverGrpcAddress);
    }

    final Set<URI> tried = new LinkedHashSet<>();
    for (final URI queryUri : candidates) {
      if (!tried.add(queryUri)) {
        continue;
      }
      ClientHandle handle = null;
      try {
        handle = acquireClient(queryUri);
        final Gateway gateway = handle.client().newQueryGatewayRequest().send().join();
        final List<GatewayInfo> gateways = gateway.getGateways();
        final Set<URI> discovered = parseGatewayAddresses(gateways);
        updateState(gateways, discovered);
        if (!discovered.isEmpty()) {
          return new ArrayList<>(discovered);
        }
        LOG.warn("Gateway {} returned an empty discoverable gateway list", queryUri);
      } catch (final Exception e) {
        LOG.error("Failed to query gateway address from {} during startup", queryUri, e);
        handleFailure(queryUri, handle != null ? handle.client() : null);
      }
    }
    return List.of();
  }

  @Override
  public List<URI> discoverGateways() {
    final URI queryUri = pickQueryUri();
    if (queryUri == null) {
      return List.of();
    }
    ClientHandle handle = null;
    try {
      handle = acquireClient(queryUri);
      final Gateway gateway = handle.client().newQueryGatewayRequest().send().join();
      final List<GatewayInfo> gateways = gateway.getGateways();
      final Set<URI> discovered = parseGatewayAddresses(gateways);
      updateState(gateways, discovered);
      return new ArrayList<>(discovered);
    } catch (final Exception e) {
      LOG.error("Failed to query gateway address from {}", queryUri, e);
      handleFailure(queryUri, handle != null ? handle.client() : null);
      // Fallback: remaining candidates so the LB still has somewhere to send traffic.
      synchronized (lock) {
        return new ArrayList<>(discoverGrpcAddress);
      }
    }
  }

  @Override
  public int queryGatewayLoad(final URI gateway) throws Exception {
    final URI queryUri = pickQueryUri();
    if (queryUri == null) {
      throw new IllegalStateException("No gateway available for load query");
    }
    if (queryUri.getHost() == null || queryUri.getHost().isBlank()) {
      throw new IllegalStateException("Discovery URI has no host authority: " + queryUri);
    }
    ClientHandle handle = null;
    try {
      handle = acquireClient(queryUri);
      final GatewayConnectorInfo join =
          handle.client().newQueryGatewayLoadRequest(gateway.toString()).send().join();
      return join.getActiveConnections();
    } catch (final Exception e) {
      LOG.debug("Load query via {} for {} failed", queryUri, gateway, e);
      handleFailure(queryUri, handle != null ? handle.client() : null);
      throw e;
    }
  }

  @Override
  public void close() {
    final OrchengClientImpl clientToClose;
    final ExecutorResource executorToClose;
    synchronized (lock) {
      closed = true;
      clientToClose = discoveryClient;
      executorToClose = discoveryExecutor;
      discoveryClient = null;
      discoveryExecutor = null;
      currentClientUri = null;
    }
    closeResources(clientToClose, executorToClose);
  }

  private Set<URI> parseGatewayAddresses(final List<GatewayInfo> gateways) {
    final Set<URI> discovered = new LinkedHashSet<>();
    for (final GatewayInfo g : gateways) {
      String address = g.getGrpcAddress();
      if (address == null || address.isBlank()) {
        address = g.getGatewayAddress();
      }
      if (address == null || address.isBlank()) {
        continue;
      }
      try {
        final URI uri = URI.create(address);
        if (uri.getHost() != null && !uri.getHost().isBlank()) {
          discovered.add(uri);
        } else {
          LOG.warn("Skipping discovered gateway address with no host: {}", address);
        }
      } catch (final IllegalArgumentException e) {
        LOG.warn("Skipping invalid discovered gateway address: {}", address, e);
      }
    }
    return discovered;
  }

  private void updateState(final List<GatewayInfo> gateways, final Set<URI> discovered) {
    synchronized (lock) {
      discoverGrpcAddress.clear();
      discoverGrpcAddress.addAll(discovered);
      if (!discovered.isEmpty()) {
        hasSuccessfulDiscovery = true;
      }
    }
    persistGateways(gateways);
  }

  private URI pickQueryUri() {
    synchronized (lock) {
      if (!hasSuccessfulDiscovery && !seedServerFailed && seedServer != null) {
        return seedServer;
      }
      // Sticky reuse: keep probing via the active discovery channel while its URI remains valid.
      if (currentClientUri != null && discoverGrpcAddress.contains(currentClientUri)) {
        return currentClientUri;
      }
      if (!discoverGrpcAddress.isEmpty()) {
        return discoverGrpcAddress.getFirst();
      }
      return seedServer;
    }
  }

  private ClientHandle acquireClient(final URI queryUri) {
    synchronized (lock) {
      if (closed) {
        throw new IllegalStateException("Gateway service discover adapter is closed");
      }
      if (discoveryClient != null && queryUri.equals(currentClientUri)) {
        return new ClientHandle(currentClientUri, discoveryClient);
      }
    }

    final ExecutorResource newExecutor =
        new ExecutorResource(
            Executors.newScheduledThreadPool(
                1,
                r -> {
                  final Thread t = new Thread(r, "orcheng-gateway-discovery-worker");
                  t.setDaemon(true);
                  return t;
                }),
            true);
    ManagedChannel managedChannel = null;
    final OrchengClientImpl newClient;
    try {
      managedChannel = OrchengClientImpl.buildChannel(configuration, queryUri);
      newClient = new OrchengClientImpl(configuration, managedChannel, newExecutor);
    } catch (final RuntimeException | Error e) {
      if (managedChannel != null) {
        managedChannel.shutdownNow();
      }
      newExecutor.close();
      throw e;
    }

    OrchengClientImpl clientToClose = null;
    ExecutorResource executorToClose = null;
    final ClientHandle result;
    synchronized (lock) {
      if (closed) {
        clientToClose = newClient;
        executorToClose = newExecutor;
        result = null;
      } else if (discoveryClient != null && queryUri.equals(currentClientUri)) {
        // Another thread already created a client for the same URI; discard our duplicate.
        clientToClose = newClient;
        executorToClose = newExecutor;
        result = new ClientHandle(currentClientUri, discoveryClient);
      } else {
        clientToClose = discoveryClient;
        executorToClose = discoveryExecutor;
        discoveryClient = newClient;
        discoveryExecutor = newExecutor;
        currentClientUri = queryUri;
        result = new ClientHandle(queryUri, newClient);
      }
    }
    closeResources(clientToClose, executorToClose);
    if (result == null) {
      throw new IllegalStateException("Gateway service discover adapter is closed");
    }
    return result;
  }

  private void handleFailure(final URI failedUri, final OrchengClientImpl failedClient) {
    OrchengClientImpl clientToClose = null;
    ExecutorResource executorToClose = null;
    synchronized (lock) {
      // Only reset & evict when failedClient is still the active reference, avoiding stale
      // in-flight threads tearing down a freshly established healthy channel.
      if (failedClient != null && discoveryClient == failedClient) {
        clientToClose = discoveryClient;
        executorToClose = discoveryExecutor;
        discoveryClient = null;
        discoveryExecutor = null;
        currentClientUri = null;
        if (failedUri.equals(seedServer)) {
          seedServerFailed = true;
        }
        discoverGrpcAddress.remove(failedUri);
      } else if (failedClient == null && discoveryClient == null) {
        if (failedUri.equals(seedServer)) {
          seedServerFailed = true;
        }
        discoverGrpcAddress.remove(failedUri);
      }
    }
    closeResources(clientToClose, executorToClose);
  }

  private static void closeResources(
      final OrchengClientImpl client, final ExecutorResource executor) {
    if (client != null) {
      try {
        client.close();
      } catch (final Exception e) {
        LOG.warn("Failed to close discovery client", e);
      }
    }
    if (executor != null) {
      try {
        executor.close();
      } catch (final Exception e) {
        LOG.warn("Failed to close discovery executor", e);
      }
    }
  }

  private void persistGateways(final List<GatewayInfo> gateways) {
    try {
      final Map<String, String> toStore = new LinkedHashMap<>();
      for (final GatewayInfo g : gateways) {
        String address = g.getGrpcAddress();
        if (address == null || address.isBlank()) {
          address = g.getGatewayAddress();
        }
        if (address != null && !address.isBlank()) {
          toStore.put(g.getNodeId(), address);
        }
      }
      GatewayInfoPersistedStore.setGatewayInfo(toStore);
      LOG.debug("Persisted {} gateway addresses", toStore.size());
    } catch (final Exception e) {
      LOG.warn("Failed to persist gateway addresses", e);
    }
  }
}
