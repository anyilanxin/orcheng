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
package com.anyilanxin.orcheng.gateway.grpc.health;

import io.grpc.Metadata;
import io.grpc.ServerStreamTracer;
import io.grpc.Status;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Counts active RPC streams on the gateway. Each long-lived client TCP/HTTP2 connection carries one
 * or more concurrent RPC streams; the total stream count across all clients is the most direct
 * indicator of gateway load — better than raw TCP connection count, because a connection with zero
 * active streams contributes nothing to load.
 *
 * <p>Registered via {@code ServerBuilder.addStreamTracerFactory(...)}; the count is published to
 * the cluster through {@link
 * com.anyilanxin.orcheng.gateway.grpc.gatewaydiscover.GatewayTopologyManagerImpl} so that clients
 * performing dynamic gateway discovery can prefer less-loaded gateways.
 */
public final class ActiveConnectionCounter extends ServerStreamTracer.Factory {
  private final AtomicInteger activeStreams = new AtomicInteger(0);

  @Override
  public ServerStreamTracer newServerStreamTracer(
      final String fullMethodName, final Metadata headers) {
    activeStreams.incrementAndGet();
    return new ServerStreamTracer() {
      @Override
      public void streamClosed(final Status status) {
        activeStreams.decrementAndGet();
      }
    };
  }

  public int getActiveConnections() {
    return activeStreams.get();
  }
}
