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
package com.anyilanxin.orcheng.actor.scheduling;

import com.anyilanxin.orcheng.actor.runtime.Actor;
import com.anyilanxin.orcheng.actor.runtime.ActorScheduler;
import com.anyilanxin.orcheng.actor.runtime.SchedulingHints;
import com.anyilanxin.orcheng.actor.scheduling.cache.BoundedPendingCommandRegistry;
import com.anyilanxin.orcheng.eventlog.AppendEntry;
import com.anyilanxin.orcheng.eventlog.AppendResult;
import com.anyilanxin.orcheng.eventlog.EventLogWriter;
import com.anyilanxin.orcheng.eventlog.WriteContext;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import org.slf4j.LoggerFactory;

/**
 * 4 线程下 {@code actor-runtime} 与 {@code actor-scheduling} 压力评估入口（独立 main，不参与 JUnit 测试）。
 *
 * <p>覆盖 MPSC 争用、多 actor 并行扩展、跨 actor 乒乓延迟、future 往返、定时轮突发、混合压测、 {@link OrderedTimerScheduler}
 * 端到端命令批调度、schedule/cancel 堆压缩、在途注册表去重微基准与 headWake 精度。
 *
 * @author zxuanhong
 * @since 2026.12.0
 */
public final class ActorPerformanceBenchmark {

  private static final int THREADS = 4;
  private static final int WARMUP_ROUNDS = 2;
  private static final int MEASURE_ROUNDS = 5;

  private ActorPerformanceBenchmark() {}

  public static void main(final String[] args) throws Exception {
    final String mode = args.length > 0 ? args[0].toLowerCase(Locale.ROOT) : "all";
    printEnvHeader(mode);

    switch (mode) {
      case "runtime" -> runRuntimeSuite();
      case "scheduling" -> runSchedulingSuite();
      case "all" -> {
        runRuntimeSuite();
        coolDown();
        runSchedulingSuite();
      }
      default -> runSingle(mode);
    }

    System.out.printf(
        Locale.ROOT,
        "%n=== DONE (mode=%s, usedHeap=%dMB) ===%n",
        mode,
        usedHeapMb());
  }

  private static void runRuntimeSuite() throws Exception {
    System.out.println("\n=== PART 1: actor-runtime (cpuThreads=4, ioThreads=0) ===");
    runB1Mpsc4P1C();
    coolDown();
    runB2FanOut(16, SchedulingHints.CPU_BOUND, "B2_FanOut_16Actors_4T");
    coolDown();
    runB2FanOut(64, SchedulingHints.CPU_BOUND, "B2b_FanOut_64Actors_4T");
    coolDown();
    runB3PingPongLatency();
    coolDown();
    runB4CallFuture4Actors();
    coolDown();
    runB4bCallFutureSyncRtt();
    coolDown();
    runB5TimerWheelBurst();
    coolDown();
    runB6MixedStress();
    coolDown();
    runB2FanOut(16, SchedulingHints.VIRTUAL_THREAD, "B7_FanOut_16Actors_VT");
  }

  private static void runSchedulingSuite() throws Exception {
    System.out.println("\n=== PART 2: actor-scheduling (cpuThreads=4, ioThreads=0) ===");
    runS1OrderedTimerE2E();
    coolDown();
    runS2ScheduleCancelChurn();
    coolDown();
    runS3RegistryCollectorMicro();
    coolDown();
    runS4HeadWakePrecision();
  }

  private static void runSingle(final String scenario) throws Exception {
    switch (scenario) {
      case "b1" -> runB1Mpsc4P1C();
      case "b2" -> runB2FanOut(16, SchedulingHints.CPU_BOUND, "B2_FanOut_16Actors_4T");
      case "b2b" -> runB2FanOut(64, SchedulingHints.CPU_BOUND, "B2b_FanOut_64Actors_4T");
      case "b3" -> runB3PingPongLatency();
      case "b4" -> runB4CallFuture4Actors();
      case "b4b" -> runB4bCallFutureSyncRtt();
      case "b5" -> runB5TimerWheelBurst();
      case "b6" -> runB6MixedStress();
      case "b7" -> runB2FanOut(16, SchedulingHints.VIRTUAL_THREAD, "B7_FanOut_16Actors_VT");
      case "s1" -> runS1OrderedTimerE2E();
      case "s2" -> runS2ScheduleCancelChurn();
      case "s3" -> runS3RegistryCollectorMicro();
      case "s4" -> runS4HeadWakePrecision();
      default ->
          throw new IllegalArgumentException(
              "Unknown mode/scenario: " + scenario + " (use: runtime | scheduling | all | b1..b7 | s1..s4)");
    }
  }

  private static void coolDown() throws InterruptedException {
    System.gc();
    Thread.sleep(300);
  }

  private static long usedHeapMb() {
    final var rt = Runtime.getRuntime();
    return (rt.totalMemory() - rt.freeMemory()) / (1024 * 1024);
  }

  private static void printEnvHeader(final String mode) {
    final var rt = Runtime.getRuntime();
    System.out.printf(
        Locale.ROOT,
        "ENV: Mode=%s | JDK=%s | OS=%s %s | CPUs=%d | BenchThreads=%d | MaxHeap=%dMB | Warmup=%d | Rounds=%d%n",
        mode,
        System.getProperty("java.version"),
        System.getProperty("os.name"),
        System.getProperty("os.arch"),
        rt.availableProcessors(),
        THREADS,
        rt.maxMemory() / (1024 * 1024),
        WARMUP_ROUNDS,
        MEASURE_ROUNDS);
  }

  private static ActorScheduler newScheduler(final String name) {
    final var scheduler =
        ActorScheduler.newActorScheduler()
            .setSchedulerName(name)
            .setCpuBoundActorThreadCount(THREADS)
            .setIoBoundActorThreadCount(0)
            .build();
    scheduler.start();
    return scheduler;
  }

  // ===== B1: 4 producer threads -> 1 consumer actor =====
  private static void runB1Mpsc4P1C() throws Exception {
    final int perProducer = 100_000;
    final int total = perProducer * THREADS;
    final double[] tps = new double[MEASURE_ROUNDS];
    final long[] gcDelta = new long[MEASURE_ROUNDS];

    for (int round = -WARMUP_ROUNDS; round < MEASURE_ROUNDS; round++) {
      final var scheduler = newScheduler("b1-mpsc");
      try {
        final var actor = Actor.newActor().name("sink").build();
        scheduler.submitActor(actor).get(5, TimeUnit.SECONDS);

        final var done = new CountDownLatch(total);
        final var executed = new AtomicLong();
        final var barrier = new CyclicBarrier(THREADS);
        final long gcBefore = totalGcTimeMs();
        final long startNs = System.nanoTime();

        final Thread[] producers = new Thread[THREADS];
        for (int p = 0; p < THREADS; p++) {
          producers[p] =
              Thread.ofPlatform()
                  .start(
                      () -> {
                        await(barrier);
                        for (int i = 0; i < perProducer; i++) {
                          actor.submit(
                              () -> {
                                executed.lazySet(executed.get() + 1);
                                done.countDown();
                              });
                        }
                      });
        }
        for (final Thread t : producers) {
          t.join();
        }
        if (!done.await(30, TimeUnit.SECONDS)) {
          throw new IllegalStateException("B1 timed out, remaining=" + done.getCount());
        }
        final long elapsedNs = System.nanoTime() - startNs;
        if (round >= 0) {
          tps[round] = total * 1e9 / elapsedNs;
          gcDelta[round] = totalGcTimeMs() - gcBefore;
        }
      } finally {
        scheduler.close();
      }
    }
    printThroughput("B1_MPSC_4P1C", total, tps, gcDelta);
  }

  // ===== B2 / B2b / B7: 4 producers -> N actors =====
  private static void runB2FanOut(
      final int actorCount, final SchedulingHints hint, final String label) throws Exception {
    final int perProducer = 100_000;
    final int total = perProducer * THREADS;
    final double[] tps = new double[MEASURE_ROUNDS];
    final long[] gcDelta = new long[MEASURE_ROUNDS];

    for (int round = -WARMUP_ROUNDS; round < MEASURE_ROUNDS; round++) {
      final var scheduler = newScheduler("b2-fanout");
      try {
        final Actor[] actors = new Actor[actorCount];
        for (int i = 0; i < actorCount; i++) {
          actors[i] = Actor.newActor().name("w-" + i).build();
          scheduler.submitActor(actors[i], hint).get(5, TimeUnit.SECONDS);
        }

        final var done = new CountDownLatch(total);
        final var barrier = new CyclicBarrier(THREADS);
        final long gcBefore = totalGcTimeMs();
        final long startNs = System.nanoTime();

        final Thread[] producers = new Thread[THREADS];
        for (int p = 0; p < THREADS; p++) {
          final int producerIdx = p;
          producers[p] =
              Thread.ofPlatform()
                  .start(
                      () -> {
                        await(barrier);
                        for (int i = 0; i < perProducer; i++) {
                          final Actor target = actors[(i + producerIdx) % actorCount];
                          target.submit(done::countDown);
                        }
                      });
        }
        for (final Thread t : producers) {
          t.join();
        }
        if (!done.await(30, TimeUnit.SECONDS)) {
          throw new IllegalStateException(label + " timed out, remaining=" + done.getCount());
        }
        final long elapsedNs = System.nanoTime() - startNs;
        if (round >= 0) {
          tps[round] = total * 1e9 / elapsedNs;
          gcDelta[round] = totalGcTimeMs() - gcBefore;
        }
      } finally {
        scheduler.close();
      }
    }
    printThroughput(label, total, tps, gcDelta);
  }

  // ===== B3: Actor A <-> B Ping-Pong latency =====
  private static void runB3PingPongLatency() throws Exception {
    final int roundTrips = 50_000;
    final long[] rttSamples = new long[roundTrips];

    for (int round = -WARMUP_ROUNDS; round < MEASURE_ROUNDS; round++) {
      final var scheduler = newScheduler("b3-pingpong");
      try {
        final var actorA = Actor.newActor().name("ping").build();
        final var actorB = Actor.newActor().name("pong").build();
        scheduler.submitActor(actorA).get(5, TimeUnit.SECONDS);
        scheduler.submitActor(actorB).get(5, TimeUnit.SECONDS);

        final var done = new CountDownLatch(1);
        final var count = new AtomicInteger();
        final var sendNs = new AtomicLong();
        final boolean record = (round == MEASURE_ROUNDS - 1);

        final Runnable[] stepA = new Runnable[1];
        final Runnable[] stepB = new Runnable[1];
        stepB[0] = () -> actorA.submit(stepA[0]);
        stepA[0] =
            () -> {
              final int idx = count.getAndIncrement();
              if (idx > 0 && record) {
                rttSamples[idx - 1] = System.nanoTime() - sendNs.get();
              }
              if (idx >= roundTrips) {
                done.countDown();
                return;
              }
              sendNs.set(System.nanoTime());
              actorB.submit(stepB[0]);
            };

        final long startNs = System.nanoTime();
        actorA.submit(stepA[0]);
        if (!done.await(30, TimeUnit.SECONDS)) {
          throw new IllegalStateException("B3 timed out");
        }
        final long elapsedNs = System.nanoTime() - startNs;
        if (round == MEASURE_ROUNDS - 1) {
          printLatencyNs(
              "B3_PingPong_RTT",
              roundTrips,
              roundTrips * 1e9 / elapsedNs,
              rttSamples);
        }
      } finally {
        scheduler.close();
      }
    }
  }

  // ===== B4: 4 producers calling actor.call() + onComplete across 4 actors =====
  private static void runB4CallFuture4Actors() throws Exception {
    final int perProducer = 25_000;
    final int total = perProducer * THREADS;
    final double[] tps = new double[MEASURE_ROUNDS];
    final long[] latNs = new long[total];

    for (int round = -WARMUP_ROUNDS; round < MEASURE_ROUNDS; round++) {
      final var scheduler = newScheduler("b4-future");
      try {
        final Actor[] actors = new Actor[THREADS];
        for (int i = 0; i < THREADS; i++) {
          actors[i] = Actor.newActor().name("svc-" + i).build();
          scheduler.submitActor(actors[i]).get(5, TimeUnit.SECONDS);
        }

        final var done = new CountDownLatch(total);
        final var barrier = new CyclicBarrier(THREADS);
        final boolean record = (round == MEASURE_ROUNDS - 1);
        final long startNs = System.nanoTime();

        final Thread[] producers = new Thread[THREADS];
        for (int p = 0; p < THREADS; p++) {
          final int producerIdx = p;
          final Actor target = actors[p];
          producers[p] =
              Thread.ofPlatform()
                  .start(
                      () -> {
                        await(barrier);
                        for (int i = 0; i < perProducer; i++) {
                          final int slot = producerIdx * perProducer + i;
                          final long t0 = record ? System.nanoTime() : 0L;
                          final int payload = i;
                          target
                              .call(() -> payload + 1)
                              .onComplete(
                                  (v, err) -> {
                                    if (err != null) {
                                      throw new AssertionError(err);
                                    }
                                    if (record) {
                                      latNs[slot] = System.nanoTime() - t0;
                                    }
                                    done.countDown();
                                  });
                        }
                      });
        }
        for (final Thread t : producers) {
          t.join();
        }
        if (!done.await(30, TimeUnit.SECONDS)) {
          throw new IllegalStateException("B4 timed out, remaining=" + done.getCount());
        }
        final long elapsedNs = System.nanoTime() - startNs;
        if (round >= 0) {
          tps[round] = total * 1e9 / elapsedNs;
        }
        if (record) {
          printLatencyNs("B4_CallFuture_4Actors", total, tps[round], latNs);
        }
      } finally {
        scheduler.close();
      }
    }
  }

  // ===== B4b: 4 threads doing synchronous actor.call().join() RTT =====
  private static void runB4bCallFutureSyncRtt() throws Exception {
    final int perProducer = 10_000;
    final int total = perProducer * THREADS;
    final long[] latNs = new long[total];

    final var scheduler = newScheduler("b4b-rtt");
    try {
      final Actor[] actors = new Actor[THREADS];
      for (int i = 0; i < THREADS; i++) {
        actors[i] = Actor.newActor().name("rtt-" + i).build();
        scheduler.submitActor(actors[i]).get(5, TimeUnit.SECONDS);
      }

      // warmup
      for (int i = 0; i < 2_000; i++) {
        actors[i & 3].call(() -> 1).join(5, TimeUnit.SECONDS);
      }

      final var barrier = new CyclicBarrier(THREADS);
      final long startNs = System.nanoTime();
      final Thread[] producers = new Thread[THREADS];
      for (int p = 0; p < THREADS; p++) {
        final int producerIdx = p;
        final Actor target = actors[p];
        producers[p] =
            Thread.ofPlatform()
                .start(
                    () -> {
                      await(barrier);
                      for (int i = 0; i < perProducer; i++) {
                        final long t0 = System.nanoTime();
                        final int payload = i;
                        try {
                          target.call(() -> payload + 1).join(5, TimeUnit.SECONDS);
                        } catch (final Exception e) {
                          throw new RuntimeException(e);
                        }
                        latNs[producerIdx * perProducer + i] = System.nanoTime() - t0;
                      }
                    });
      }
      for (final Thread t : producers) {
        t.join();
      }
      final long elapsedNs = System.nanoTime() - startNs;
      printLatencyNs("B4b_CallFuture_SyncRTT_4T", total, total * 1e9 / elapsedNs, latNs);
    } finally {
      scheduler.close();
    }
  }

  // ===== B5: TimerWheel burst across 4 actors =====
  private static void runB5TimerWheelBurst() throws Exception {
    final int timersPerActor = 5_000;
    final int total = timersPerActor * THREADS;
    final long[] lagMs = new long[total];

    for (int round = -WARMUP_ROUNDS; round < MEASURE_ROUNDS; round++) {
      final var scheduler = newScheduler("b5-timerwheel");
      try {
        final Actor[] actors = new Actor[THREADS];
        for (int i = 0; i < THREADS; i++) {
          actors[i] = Actor.newActor().name("tw-" + i).build();
          scheduler.submitActor(actors[i]).get(5, TimeUnit.SECONDS);
        }
        final var done = new CountDownLatch(total);
        final var scheduled = new CountDownLatch(THREADS);
        final boolean record = (round == MEASURE_ROUNDS - 1);
        final long startNs = System.nanoTime();

        for (int a = 0; a < THREADS; a++) {
          final int actorIdx = a;
          final Actor actor = actors[a];
          actor.run(
              () -> {
                final long baseMs = System.currentTimeMillis();
                for (int i = 0; i < timersPerActor; i++) {
                  final long delayMs = 1 + ((i * 37L + actorIdx * 13L) % 50L);
                  final long expectedMs = baseMs + delayMs;
                  final int slot = actorIdx * timersPerActor + i;
                  actor.schedule(
                      Duration.ofMillis(delayMs),
                      () -> {
                        if (record) {
                          lagMs[slot] = System.currentTimeMillis() - expectedMs;
                        }
                        done.countDown();
                      });
                }
                scheduled.countDown();
              });
        }
        scheduled.await(10, TimeUnit.SECONDS);
        if (!done.await(30, TimeUnit.SECONDS)) {
          throw new IllegalStateException("B5 timed out, remaining=" + done.getCount());
        }
        final long elapsedNs = System.nanoTime() - startNs;
        if (round == MEASURE_ROUNDS - 1) {
          printLatencyMs("B5_TimerWheel_Burst_20k", total, total * 1e9 / elapsedNs, lagMs);
        }
      } finally {
        scheduler.close();
      }
    }
  }

  // ===== B6: Mixed stress (submit + timers + cancel + future) for 3s =====
  private static void runB6MixedStress() throws Exception {
    final int actorCount = 8;
    final long durationMs = 3_000;
    final var scheduler = newScheduler("b6-mixed");
    try {
      final Actor[] actors = new Actor[actorCount];
      for (int i = 0; i < actorCount; i++) {
        actors[i] = Actor.newActor().name("mix-" + i).build();
        scheduler.submitActor(actors[i]).get(5, TimeUnit.SECONDS);
      }

      final var stop = new AtomicBoolean();
      final var submits = new LongAdder();
      final var timersFired = new LongAdder();
      final var timersCancelled = new LongAdder();
      final var futuresDone = new LongAdder();
      final var pending = new LongAdder();

      final long gcBefore = totalGcTimeMs();
      final long startNs = System.nanoTime();
      final Thread[] workers = new Thread[THREADS];
      for (int p = 0; p < THREADS; p++) {
        final int idx = p;
        workers[p] =
            Thread.ofPlatform()
                .start(
                    () -> {
                      long seq = 0;
                      while (!stop.get()) {
                        final Actor target = actors[(int) ((seq + idx) % actorCount)];
                        // backpressure guard so we measure sustained throughput without OOM
                        if (pending.sum() > 20_000) {
                          Thread.onSpinWait();
                          continue;
                        }
                        if ((seq & 15) == 0) {
                          pending.increment();
                          target
                              .call(() -> 42)
                              .onComplete(
                                  (v, e) -> {
                                    futuresDone.increment();
                                    pending.decrement();
                                  });
                        } else if ((seq & 31) == 1) {
                          final boolean cancelMe = (seq & 63) == 1;
                          pending.increment();
                          target.run(
                              () -> {
                                final var timer =
                                    target.schedule(
                                        Duration.ofMillis(cancelMe ? 500 : 2),
                                        () -> {
                                          timersFired.increment();
                                          pending.decrement();
                                        });
                                if (cancelMe) {
                                  timer.cancel();
                                  timersCancelled.increment();
                                  pending.decrement();
                                }
                              });
                        } else {
                          pending.increment();
                          target.submit(
                              () -> {
                                submits.increment();
                                pending.decrement();
                              });
                        }
                        seq++;
                      }
                    });
      }
      Thread.sleep(durationMs);
      stop.set(true);
      for (final Thread t : workers) {
        t.join();
      }
      final long drainStart = System.nanoTime();
      while (pending.sum() > 0 && (System.nanoTime() - drainStart) < TimeUnit.SECONDS.toNanos(10)) {
        Thread.sleep(5);
      }
      final long elapsedNs = System.nanoTime() - startNs;
      final long gcMs = totalGcTimeMs() - gcBefore;
      final long ops = submits.sum() + futuresDone.sum() + timersFired.sum() + timersCancelled.sum();
      System.out.printf(
          Locale.ROOT,
          "%-28s | ops=%d (%.0f ops/s) | submits=%d | futures=%d | timersFired=%d | timersCancelled=%d | pending=%d | gc=%dms%n",
          "B6_Mixed_Stress_3s_4T",
          ops,
          ops * 1e9 / elapsedNs,
          submits.sum(),
          futuresDone.sum(),
          timersFired.sum(),
          timersCancelled.sum(),
          pending.sum(),
          gcMs);
    } finally {
      scheduler.close();
    }
  }

  // ===== S1: OrderedTimerScheduler E2E (4 lanes, batched commands + in-flight dedup/release) =====
  private static void runS1OrderedTimerE2E() throws Exception {
    final int jobsPerLane = 2_000;
    final int cmdsPerJob = 8;
    final int totalJobs = jobsPerLane * THREADS;
    final int totalCmds = totalJobs * cmdsPerJob;
    final long[] lagMs = new long[totalJobs];

    for (int round = -WARMUP_ROUNDS; round < MEASURE_ROUNDS; round++) {
      final var scheduler = newScheduler("s1-sched-e2e");
      final var schedulers = new ArrayList<OrderedTimerScheduler<TestDomain.LifeCycle>>();
      final var laneActors = new ArrayList<Actor>();
      try {
        final var jobsDone = new CountDownLatch(totalJobs);
        final var cmdsAppended = new LongAdder();
        final boolean record = (round == MEASURE_ROUNDS - 1);
        final long startNs = System.nanoTime();

        for (int laneIdx = 0; laneIdx < THREADS; laneIdx++) {
          final int myLane = laneIdx;
          final var registry =
              BoundedPendingCommandRegistry.forIntents(
                  lc -> size -> {}, TestDomain.LifeCycle.TRIGGER);
          final var writer = new StubEventLogWriter(cmdsAppended, registry);
          final var timerScheduler =
              new TimerSchedulerFactory<>(
                      () -> ExecutionPhase.RUNNING,
                      () -> false,
                      () -> writer,
                      registry,
                      TestDomain.ENVELOPE_FACTORY,
                      InstantSource.system(),
                      Duration.ofMillis(250),
                      TimerMetrics.noop(),
                      LoggerFactory.getLogger("bench-s1"))
                  .create();
          schedulers.add(timerScheduler);

          final var laneActor = Actor.newActor().name("lane-" + myLane).build();
          laneActors.add(laneActor);
          scheduler.submitActor(laneActor).get(5, TimeUnit.SECONDS);

          final var attached = new CountDownLatch(1);
          laneActor.run(
              () -> {
                timerScheduler.attach(laneActor.getControl());
                final long baseMs = System.currentTimeMillis();
                for (int j = 0; j < jobsPerLane; j++) {
                  final long delayMs = 1 + (j % 40);
                  final long expectedMs = baseMs + delayMs;
                  final long keyBase = (long) myLane * 1_000_000L + (long) j * cmdsPerJob;
                  final int slot = myLane * jobsPerLane + j;
                  timerScheduler.scheduleAt(
                      expectedMs,
                      collector -> {
                        if (record) {
                          lagMs[slot] = System.currentTimeMillis() - expectedMs;
                        }
                        for (int c = 0; c < cmdsPerJob; c++) {
                          collector.appendCommand(
                              keyBase + c,
                              TestDomain.LifeCycle.TRIGGER,
                              TestDomain.value(keyBase + c),
                              c);
                        }
                        jobsDone.countDown();
                        return collector.build();
                      });
                }
                attached.countDown();
              });
          attached.await(10, TimeUnit.SECONDS);
        }

        if (!jobsDone.await(30, TimeUnit.SECONDS)) {
          throw new IllegalStateException("S1 timed out, remaining=" + jobsDone.getCount());
        }
        // wait briefly for appended commands to flush
        final long waitStart = System.nanoTime();
        while (cmdsAppended.sum() < totalCmds
            && (System.nanoTime() - waitStart) < TimeUnit.SECONDS.toNanos(10)) {
          Thread.sleep(1);
        }
        final long elapsedNs = System.nanoTime() - startNs;
        if (round == MEASURE_ROUNDS - 1) {
          System.out.printf(
              Locale.ROOT,
              "%-28s | jobs=%d (%.0f jobs/s) | cmds=%d (%.0f cmds/s) | ",
              "S1_OrderedTimer_E2E_4Lanes",
              totalJobs,
              totalJobs * 1e9 / elapsedNs,
              cmdsAppended.sum(),
              cmdsAppended.sum() * 1e9 / elapsedNs);
          printPercentilesMs(lagMs);
        }
      } finally {
        closeSchedulersOnActors(schedulers, laneActors);
        scheduler.close();
      }
    }
  }

  // ===== S2: OrderedTimerScheduler schedule + cancel churn =====
  private static void runS2ScheduleCancelChurn() throws Exception {
    final int ops = 100_000;
    final long[] latNs = new long[ops];

    for (int round = -WARMUP_ROUNDS; round < MEASURE_ROUNDS; round++) {
      final var scheduler = newScheduler("s2-churn");
      final var registry =
          BoundedPendingCommandRegistry.forIntents(lc -> size -> {}, TestDomain.LifeCycle.TRIGGER);
      final var timerScheduler =
          new TimerSchedulerFactory<>(
                  () -> ExecutionPhase.RUNNING,
                  () -> false,
                  () -> null,
                  registry,
                  TestDomain.ENVELOPE_FACTORY,
                  InstantSource.system(),
                  Duration.ofMillis(250),
                  TimerMetrics.noop(),
                  LoggerFactory.getLogger("bench-s2"))
              .create();
      try {
        final var actor = Actor.newActor().name("churn").build();
        scheduler.submitActor(actor).get(5, TimeUnit.SECONDS);
        final var scheduledDone = new CountDownLatch(1);
        final var drainedDone = new CountDownLatch(1);
        final boolean record = (round == MEASURE_ROUNDS - 1);
        final var enqueueNs = new AtomicLong();
        final var totalNs = new AtomicLong();

        actor.run(
            () -> {
              timerScheduler.attach(actor.getControl());
              final long startNs = System.nanoTime();
              final TimerScheduler.TimerHandle[] handles = new TimerScheduler.TimerHandle[256];
              for (int i = 0; i < ops; i++) {
                final long t0 = record ? System.nanoTime() : 0L;
                final int idx = i & 255;
                if (handles[idx] != null) {
                  handles[idx].cancel();
                }
                handles[idx] =
                    timerScheduler.scheduleAfter(Duration.ofSeconds(60 + (i % 30)), () -> {});
                if (record) {
                  latNs[i] = System.nanoTime() - t0;
                }
              }
              for (final var h : handles) {
                if (h != null) {
                  h.cancel();
                }
              }
              enqueueNs.set(System.nanoTime() - startNs);
              scheduledDone.countDown();
              // 等全部 entry::admit 排空后再在所属 actor 上 close()
              actor.run(
                  () -> {
                    timerScheduler.close();
                    totalNs.set(System.nanoTime() - startNs);
                    drainedDone.countDown();
                  });
            });
        if (!scheduledDone.await(30, TimeUnit.SECONDS) || !drainedDone.await(30, TimeUnit.SECONDS)) {
          throw new IllegalStateException("S2 timed out");
        }
        if (round == MEASURE_ROUNDS - 1) {
          printLatencyNs("S2_SchedCancel_Enqueue", ops, ops * 1e9 / enqueueNs.get(), latNs);
          System.out.printf(
              Locale.ROOT,
              "%-28s | ops=%d (%.0f ops/s) | totalInclAdmitDrain=%.1fms%n",
              "S2b_SchedCancel_FullDrain",
              ops,
              ops * 1e9 / totalNs.get(),
              totalNs.get() / 1e6);
        }
      } finally {
        scheduler.close();
      }
    }
  }

  // ===== S3: BoundedPendingCommandRegistry + BufferedCommandCollector micro =====
  private static void runS3RegistryCollectorMicro() {
    final int batchCount = 5_000;
    final int batchSize = 32;
    final int total = batchCount * batchSize;
    final CommandBatch.CapacityProbe alwaysAllow = (count, bytes) -> true;
    final var value = TestDomain.value(123L);

    for (int round = -WARMUP_ROUNDS; round < MEASURE_ROUNDS; round++) {
      final var registry =
          BoundedPendingCommandRegistry.forIntents(lc -> size -> {}, TestDomain.LifeCycle.TRIGGER);

      // Fresh path: stage -> appendCommand -> commit -> remove
      final long t0 = System.nanoTime();
      for (int b = 0; b < batchCount; b++) {
        final var staged = registry.stage();
        final var collector =
            new BufferedCommandCollector<>(TestDomain.ENVELOPE_FACTORY, alwaysAllow, staged);
        final long base = (long) b * batchSize;
        for (int i = 0; i < batchSize; i++) {
          collector.appendCommand(base + i, TestDomain.LifeCycle.TRIGGER, value, i);
        }
        staged.commit();
        for (int i = 0; i < batchSize; i++) {
          registry.remove(TestDomain.LifeCycle.TRIGGER, base + i);
        }
      }
      final long freshNs = System.nanoTime() - t0;

      // Dedup hit path: pre-populate batchSize keys, check shortlist rejection
      for (int i = 0; i < batchSize; i++) {
        registry.add(TestDomain.LifeCycle.TRIGGER, i);
      }
      final long t1 = System.nanoTime();
      for (int b = 0; b < batchCount; b++) {
        final var staged = registry.stage();
        final var collector =
            new BufferedCommandCollector<>(TestDomain.ENVELOPE_FACTORY, alwaysAllow, staged);
        for (int i = 0; i < batchSize; i++) {
          collector.appendCommand(i, TestDomain.LifeCycle.TRIGGER, value, i);
        }
        staged.commit();
      }
      final long dedupNs = System.nanoTime() - t1;

      if (round == MEASURE_ROUNDS - 1) {
        System.out.printf(
            Locale.ROOT,
            "%-28s | ops=%d | fresh=%.0f ops/s | dedup_hit=%.0f ops/s%n",
            "S3_RegistryCollector_Micro",
            total,
            total * 1e9 / freshNs,
            total * 1e9 / dedupNs);
      }
    }
  }

  // ===== S4: headWake precision across 4 lanes (non-multiples of 250ms scanInterval) =====
  private static void runS4HeadWakePrecision() throws Exception {
    final long[] offsetsMs = {15, 37, 73, 130, 265, 310};
    final int repeats = 20;
    final int perLane = offsetsMs.length * repeats;
    final int total = perLane * THREADS;
    final long[] lagMs = new long[total];

    final var scheduler = newScheduler("s4-headwake");
    final var schedulers = new ArrayList<OrderedTimerScheduler<TestDomain.LifeCycle>>();
    final var laneActors = new ArrayList<Actor>();
    try {
      final var done = new CountDownLatch(total);
      for (int laneIdx = 0; laneIdx < THREADS; laneIdx++) {
        final int myLane = laneIdx;
        final var registry =
            BoundedPendingCommandRegistry.forIntents(
                lc -> size -> {}, TestDomain.LifeCycle.TRIGGER);
        final var timerScheduler =
            new TimerSchedulerFactory<>(
                    () -> ExecutionPhase.RUNNING,
                    () -> false,
                    () -> null,
                    registry,
                    TestDomain.ENVELOPE_FACTORY,
                    InstantSource.system(),
                    Duration.ofMillis(250),
                    TimerMetrics.noop(),
                    LoggerFactory.getLogger("bench-s4"))
                .create();
        schedulers.add(timerScheduler);

        final var actor = Actor.newActor().name("hw-" + myLane).build();
        laneActors.add(actor);
        scheduler.submitActor(actor).get(5, TimeUnit.SECONDS);

        actor.run(
            () -> {
              timerScheduler.attach(actor.getControl());
              final long baseMs = System.currentTimeMillis();
              int idx = 0;
              for (int r = 0; r < repeats; r++) {
                for (final long off : offsetsMs) {
                  final long targetMs = baseMs + off + r * 5L;
                  final int slot = myLane * perLane + idx++;
                  timerScheduler.scheduleAt(
                      targetMs,
                      () -> {
                        lagMs[slot] = System.currentTimeMillis() - targetMs;
                        done.countDown();
                      });
                }
              }
            });
      }
      if (!done.await(30, TimeUnit.SECONDS)) {
        throw new IllegalStateException("S4 timed out, remaining=" + done.getCount());
      }
      System.out.printf(Locale.ROOT, "%-28s | samples=%d | ", "S4_HeadWake_Precision_4L", total);
      printPercentilesMs(lagMs);
    } finally {
      closeSchedulersOnActors(schedulers, laneActors);
      scheduler.close();
    }
  }

  private static void closeSchedulersOnActors(
      final List<OrderedTimerScheduler<TestDomain.LifeCycle>> schedulers,
      final List<Actor> actors) {
    final var closed = new CountDownLatch(schedulers.size());
    for (int i = 0; i < schedulers.size(); i++) {
      final var s = schedulers.get(i);
      final var a = actors.get(i);
      a.run(
          () -> {
            s.close();
            closed.countDown();
          });
    }
    try {
      closed.await(5, TimeUnit.SECONDS);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  // ===== Stub EventLogWriter (zero mock overhead) =====
  private static final class StubEventLogWriter implements EventLogWriter {
    private final LongAdder appended;
    private final BoundedPendingCommandRegistry<TestDomain.LifeCycle> registry;
    private final AtomicLong pos = new AtomicLong();

    StubEventLogWriter(
        final LongAdder appended,
        final BoundedPendingCommandRegistry<TestDomain.LifeCycle> registry) {
      this.appended = appended;
      this.registry = registry;
    }

    @Override
    public AppendResult tryAppend(final WriteContext context, final AppendEntry entry) {
      final long p = pos.incrementAndGet();
      registry.remove(TestDomain.LifeCycle.TRIGGER, entry.key());
      appended.increment();
      return new AppendResult.Appended(p, p);
    }

    @Override
    public AppendResult tryAppend(final WriteContext context, final List<AppendEntry> entries) {
      return tryAppend(context, entries, -1L);
    }

    @Override
    public AppendResult tryAppend(
        final WriteContext context, final List<AppendEntry> entries, final long sourcePosition) {
      final long first = pos.get() + 1;
      for (final var entry : entries) {
        registry.remove(TestDomain.LifeCycle.TRIGGER, entry.key());
      }
      appended.add(entries.size());
      final long last = pos.addAndGet(entries.size());
      return new AppendResult.Appended(first, last);
    }

    @Override
    public boolean canAppend(
        final WriteContext context, final int entryCount, final int batchSizeBytes) {
      return true;
    }

    @Override
    public void freeze() {}

    @Override
    public void unfreeze() {}

    @Override
    public boolean isFrozen() {
      return false;
    }

    @Override
    public void close() {}
  }

  // ===== Reporting helpers =====
  private static void printThroughput(
      final String label, final int total, final double[] tps, final long[] gcDelta) {
    final double[] sorted = tps.clone();
    Arrays.sort(sorted);
    final double avg = Arrays.stream(tps).average().orElse(0);
    final double med = sorted[sorted.length / 2];
    final long gcSum = Arrays.stream(gcDelta).sum();
    System.out.printf(
        Locale.ROOT,
        "%-28s | ops=%d | median=%.0f ops/s | avg=%.0f ops/s | min=%.0f | max=%.0f | gcTotal=%dms%n",
        label,
        total,
        med,
        avg,
        sorted[0],
        sorted[sorted.length - 1],
        gcSum);
  }

  private static void printLatencyNs(
      final String label, final int count, final double tps, final long[] samplesNs) {
    final long[] s = samplesNs.clone();
    Arrays.sort(s);
    System.out.printf(
        Locale.ROOT,
        "%-28s | ops=%d (%.0f ops/s) | p50=%.2fus | p95=%.2fus | p99=%.2fus | max=%.2fus%n",
        label,
        count,
        tps,
        pct(s, 50) / 1e3,
        pct(s, 95) / 1e3,
        pct(s, 99) / 1e3,
        s[s.length - 1] / 1e3);
  }

  private static void printLatencyMs(
      final String label, final int count, final double tps, final long[] samplesMs) {
    final long[] s = samplesMs.clone();
    Arrays.sort(s);
    System.out.printf(
        Locale.ROOT,
        "%-28s | ops=%d (%.0f ops/s) | ",
        label,
        count,
        tps);
    printPercentilesMs(s);
  }

  private static void printPercentilesMs(final long[] samplesMs) {
    final long[] s = samplesMs.clone();
    Arrays.sort(s);
    System.out.printf(
        Locale.ROOT,
        "lag p50=%dms | p95=%dms | p99=%dms | max=%dms%n",
        pct(s, 50),
        pct(s, 95),
        pct(s, 99),
        s[s.length - 1]);
  }

  private static long pct(final long[] sorted, final int p) {
    final int idx = Math.min(sorted.length - 1, (int) Math.ceil(sorted.length * p / 100.0) - 1);
    return sorted[Math.max(0, idx)];
  }

  private static long totalGcTimeMs() {
    long total = 0;
    for (final GarbageCollectorMXBean bean : ManagementFactory.getGarbageCollectorMXBeans()) {
      final long t = bean.getCollectionTime();
      if (t > 0) {
        total += t;
      }
    }
    return total;
  }

  private static void await(final CyclicBarrier barrier) {
    try {
      barrier.await();
    } catch (final Exception e) {
      throw new RuntimeException(e);
    }
  }
}
