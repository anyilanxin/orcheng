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
package com.anyilanxin.orcheng.broker.business.raft;

import static org.assertj.core.api.Assertions.assertThat;

import com.anyilanxin.orcheng.configuration.broker.rocksdb.RocksdbConfiguration;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

class BusinessRaftSnapshotProviderTest {

  private static BusinessRaftSnapshotProvider newProvider() {
    return new BusinessRaftSnapshotProvider(
        null, new RocksdbConfiguration(), new SimpleMeterRegistry(), null);
  }

  @Test
  void shouldBlockCompactionWhenUnwired() {
    final var provider = newProvider();
    assertThat(provider.getCompactionFloorPosition()).isZero();
  }

  @Test
  void shouldUseProcessPositionWhenNoSinksInstalled() {
    final var provider = newProvider();
    provider.setProcessPositionSupplier(() -> 100L);
    provider.setHasSinksSupplier(() -> false);
    provider.setSinkPositionSupplier(() -> -1L);

    assertThat(provider.getCompactionFloorPosition()).isEqualTo(100L);
  }

  @Test
  void shouldBlockCompactionWhenAnySinkExistsButHasNotConfirmedYet() {
    final var provider = newProvider();
    provider.setProcessPositionSupplier(() -> 100L);
    provider.setHasSinksSupplier(() -> true);
    provider.setSinkPositionSupplier(() -> -1L);

    assertThat(provider.getCompactionFloorPosition()).isZero();
  }

  @Test
  void shouldBlockCompactionWhenProcessPositionIsUnset() {
    final var provider = newProvider();
    provider.setProcessPositionSupplier(() -> -1L);
    provider.setHasSinksSupplier(() -> true);
    provider.setSinkPositionSupplier(() -> 50L);

    assertThat(provider.getCompactionFloorPosition()).isZero();
  }

  @Test
  void shouldReturnMinimumOfProcessAndSinkPositions() {
    final var provider = newProvider();
    provider.setProcessPositionSupplier(() -> 100L);
    provider.setHasSinksSupplier(() -> true);
    provider.setSinkPositionSupplier(() -> 42L);
    assertThat(provider.getCompactionFloorPosition()).isEqualTo(42L);

    provider.setProcessPositionSupplier(() -> 30L);
    assertThat(provider.getCompactionFloorPosition()).isEqualTo(30L);
  }
}
