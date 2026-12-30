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
package com.anyilanxin.orcheng.cluster.cluster.disk;

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * {@link DiskDirectoryMonitor} 行为测试：du 统计数值、目录删除触发退出（恰好一次）、启动时序守卫
 * （未统计过的目录消失不触发）、不可读不停机、注册幂等与注销。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
final class DiskDirectoryMonitorTest {

  private static final Duration SWEEP_INTERVAL = Duration.ofMillis(20);

  @TempDir Path tempDir;

  private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
  private final AtomicInteger exits = new AtomicInteger();
  private DiskDirectoryMonitor monitor;

  @BeforeEach
  void setUp() {
    monitor =
        new DiskDirectoryMonitor(
            registry, SWEEP_INTERVAL, () -> exits.incrementAndGet());
  }

  @AfterEach
  void tearDown() {
    monitor.close();
  }

  @Test
  void shouldSumDirectoryTreeAsGaugeValue() throws IOException {
    final Path directory = Files.createDirectory(tempDir.resolve("business-1"));
    Files.write(directory.resolve("a.log"), new byte[40]);
    final Path nested = Files.createDirectory(directory.resolve("nested"));
    Files.write(nested.resolve("b.data"), new byte[70]);
    final var listener = listener(directory, "business", 1);

    monitor.register(listener);
    monitor.start();

    awaitGaugeBytes(directory, 110L);
    assertThat(exits.get()).isZero();
  }

  @Test
  void shouldTriggerExitExactlyOnceWhenMeasuredDirectoryDeleted() throws IOException {
    final Path directory = Files.createDirectory(tempDir.resolve("business-1"));
    Files.write(directory.resolve("a.log"), new byte[40]);
    final var listener = listener(directory, "business", 1);

    monitor.register(listener);
    monitor.start();
    awaitGaugeBytes(directory, 40L);

    deleteRecursively(directory);
    Awaitility.await()
        .atMost(Duration.ofSeconds(5))
        .until(() -> exits.get() == 1);
    // 已触发守卫: 后续多轮扫描不再重复触发
    Awaitility.await()
        .during(SWEEP_INTERVAL.multipliedBy(10))
        .atMost(Duration.ofSeconds(5))
        .until(() -> exits.get() == 1);
  }

  @Test
  void shouldNotTriggerExitWhenDirectoryNeverMeasured() {
    // 启动时序: 注册早于分区目录落盘, 从未统计成功的目录消失不算被外部删除
    final var listener = listener(tempDir.resolve("not-created-yet"), "business", 1);

    monitor.register(listener);
    monitor.start();

    Awaitility.await()
        .during(SWEEP_INTERVAL.multipliedBy(10))
        .atMost(Duration.ofSeconds(5))
        .until(() -> exits.get() == 0);
  }

  @Test
  void shouldSkipUnreadableSubdirectoryAndResumeCountingAfterUnlock() throws IOException {
    final Path directory = Files.createDirectory(tempDir.resolve("business-1"));
    Files.write(directory.resolve("a.log"), new byte[40]);
    final Path locked = Files.createDirectory(directory.resolve("locked"));
    Files.write(locked.resolve("b.log"), new byte[60]);
    // 子目录不可读 → 跳过该子目录、保留可读文件统计，且调度线程不得因 UncheckedIOException 停摆
    Files.setPosixFilePermissions(locked, PosixFilePermissions.fromString("---------"));
    final var listener = listener(directory, "business", 1);

    monitor.register(listener);
    monitor.start();
    try {
      awaitGaugeBytes(directory, 40L);
      Awaitility.await()
          .during(SWEEP_INTERVAL.multipliedBy(5))
          .atMost(Duration.ofSeconds(5))
          .until(() -> exits.get() == 0);
    } finally {
      Files.setPosixFilePermissions(locked, PosixFilePermissions.fromString("rwx------"));
    }

    // 恢复权限后后续轮次必须继续运行并补计子目录大小
    awaitGaugeBytes(directory, 100L);
    assertThat(exits.get()).isZero();
  }

  @Test
  void shouldKeepLastValueAndNotExitWhenRootDirectoryUnreadable() throws IOException {
    final Path directory = Files.createDirectory(tempDir.resolve("business-root-locked"));
    Files.write(directory.resolve("a.log"), new byte[40]);
    final var listener = listener(directory, "business", 2);

    monitor.register(listener);
    monitor.start();
    awaitGaugeBytes(directory, 40L);

    Files.setPosixFilePermissions(directory, PosixFilePermissions.fromString("---------"));
    try {
      Awaitility.await()
          .during(SWEEP_INTERVAL.multipliedBy(5))
          .atMost(Duration.ofSeconds(5))
          .until(() -> exits.get() == 0 && gaugeBytes(directory) == 40D);
    } finally {
      Files.setPosixFilePermissions(directory, PosixFilePermissions.fromString("rwx------"));
    }

    Files.write(directory.resolve("b.log"), new byte[30]);
    awaitGaugeBytes(directory, 70L);
    assertThat(exits.get()).isZero();
  }

  @Test
  void shouldNotFollowSymlinksWhenSummingDirectorySize() throws IOException {
    final Path outside = Files.createDirectory(tempDir.resolve("outside"));
    final Path externalFile = Files.write(outside.resolve("huge.bin"), new byte[500]);
    final Path directory = Files.createDirectory(tempDir.resolve("business-symlink"));
    Files.write(directory.resolve("local.log"), new byte[25]);
    Files.createSymbolicLink(directory.resolve("link.bin"), externalFile);
    final var listener = listener(directory, "business", 3);

    monitor.register(listener);
    monitor.start();

    awaitGaugeBytes(directory, 25L);
    assertThat(exits.get()).isZero();
  }

  @Test
  void shouldNotTriggerExitAfterCloseWhenDirectoryDeleted() throws IOException {
    final Path directory = Files.createDirectory(tempDir.resolve("business-closed"));
    Files.write(directory.resolve("a.log"), new byte[40]);
    final var listener = listener(directory, "business", 4);

    monitor.register(listener);
    monitor.start();
    awaitGaugeBytes(directory, 40L);

    monitor.close();
    deleteRecursively(directory);
    Awaitility.await()
        .during(SWEEP_INTERVAL.multipliedBy(5))
        .atMost(Duration.ofSeconds(5))
        .until(() -> exits.get() == 0);
  }

  @Test
  void shouldRegisterIdempotentlyAndUnregister() throws IOException {
    final Path directory = Files.createDirectory(tempDir.resolve("admin-0"));
    final var listener = listener(directory, "admin", 0);

    monitor.register(listener);
    monitor.register(listener);
    assertThat(monitor.snapshot()).hasSize(1);
    assertThat(metersNamed()).hasSize(1);

    monitor.unregister(listener);
    assertThat(monitor.snapshot()).isEmpty();
    assertThat(metersNamed()).isEmpty();
  }

  @Test
  void snapshotShouldCarryDirectoryKindPartitionAndBytes() throws IOException {
    final Path adminDir = Files.createDirectory(tempDir.resolve("a-admin"));
    final Path businessDir = Files.createDirectory(tempDir.resolve("b-business"));
    Files.write(businessDir.resolve("data"), new byte[70]);
    monitor.register(listener(adminDir, "admin", 0));
    monitor.register(listener(businessDir, "business", 5));
    monitor.start();

    Awaitility.await()
        .atMost(Duration.ofSeconds(5))
        .until(() -> monitor.snapshot().stream().allMatch(info -> info.bytes() >= 0L)
            && gaugeBytes(businessDir) == 70D);

    final List<DiskDirectoryInfo> snapshot = monitor.snapshot();
    assertThat(snapshot).hasSize(2);
    // 按路径排序稳定输出
    assertThat(snapshot.get(0).directory()).isEqualTo(adminDir);
    assertThat(snapshot.get(0).kind()).isEqualTo("admin");
    assertThat(snapshot.get(0).partitionId()).isZero();
    assertThat(snapshot.get(1).directory()).isEqualTo(businessDir);
    assertThat(snapshot.get(1).kind()).isEqualTo("business");
    assertThat(snapshot.get(1).partitionId()).isEqualTo(5);
    assertThat(snapshot.get(1).bytes()).isEqualTo(70L);
  }

  private DiskSpaceUsageListener listener(
      final Path directory, final String kind, final int partitionId) {
    return new DiskSpaceUsageListener() {
      @Override
      public Path monitoredDirectory() {
        return directory;
      }

      @Override
      public String directoryKind() {
        return kind;
      }

      @Override
      public int monitoredPartitionId() {
        return partitionId;
      }
    };
  }

  private List<io.micrometer.core.instrument.Meter> metersNamed() {
    return registry.getMeters().stream()
        .filter(meter ->
            DiskDirectoryMetricsDoc.DIRECTORY_BYTES.getName().equals(meter.getId().getName()))
        .toList();
  }

  private double gaugeBytes(final Path directory) {
    final var gauge =
        registry
            .get(DiskDirectoryMetricsDoc.DIRECTORY_BYTES.getName())
            .tag("path", directory.toString())
            .gauge();
    return gauge.value();
  }

  private void awaitGaugeBytes(final Path directory, final long expectedBytes) {
    Awaitility.await()
        .atMost(Duration.ofSeconds(5))
        .until(() -> gaugeBytes(directory) == (double) expectedBytes);
  }

  private static void deleteRecursively(final Path root) throws IOException {
    try (Stream<Path> stream = Files.walk(root)) {
      final List<Path> paths = stream.sorted(Comparator.reverseOrder()).toList();
      for (final Path path : paths) {
        Files.deleteIfExists(path);
      }
    }
  }
}
