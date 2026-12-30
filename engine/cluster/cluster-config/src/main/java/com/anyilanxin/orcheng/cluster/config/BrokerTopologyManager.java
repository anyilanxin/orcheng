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
package com.anyilanxin.orcheng.cluster.config;

import com.anyilanxin.orcheng.cluster.config.topology.cluster.ClusterTopologyService;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * 拓扑管理器：基于 {@link ClusterTopologyService} 提供拓扑快照查询与变更监听注册
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class BrokerTopologyManager {

  private final ClusterTopologyService topologyService;
  private final List<TopologyListener> listeners = new CopyOnWriteArrayList<>();

  private record CachedTopology(long version, BrokerClusterState state) {}

  /** 单一不可变原子快照缓存：消除双 volatile 字段读写撕裂。 */
  private volatile CachedTopology cache = new CachedTopology(-1, null);

  public BrokerTopologyManager(final ClusterTopologyService topologyService) {
    this.topologyService = topologyService;
    topologyService.addTopologyChangeListener(this::notifyListeners);
  }

  public BrokerClusterState getTopology() {
    final long version = topologyService.getTopologyVersion();
    final CachedTopology current = cache;
    if (current.state() != null && current.version() == version) {
      return current.state();
    }
    final BrokerClusterState fresh = new BrokerClusterState(topologyService.getMemberPartitions());
    cache = new CachedTopology(version, fresh);
    return fresh;
  }

  /** 拓扑视图重建后转发给已登记的监听；运行在拓扑服务的线程上，监听方须自行切回自己的线程 */
  private void notifyListeners() {
    final BrokerClusterState topology = getTopology();
    listeners.forEach(listener -> listener.onTopologyChanged(topology));
  }

  public void addTopologyListener(final TopologyListener listener) {
    listeners.add(listener);
  }

  public void removeTopologyListener(final TopologyListener listener) {
    listeners.remove(listener);
  }
}
