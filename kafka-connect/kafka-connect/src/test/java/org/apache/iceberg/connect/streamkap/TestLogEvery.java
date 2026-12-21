/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.connect.streamkap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.junit.jupiter.api.Test;
import org.slf4j.Marker;
import org.slf4j.event.Level;
import org.slf4j.helpers.LegacyAbstractLogger;
import org.slf4j.helpers.MessageFormatter;

public class TestLogEvery {

  private static final long SECOND = 1_000_000_000L;

  @Test
  public void compactedLevelLogsOncePerIntervalWithSkippedCountAndRate() {
    CapturingLogger log = new CapturingLogger(Level.INFO);
    AtomicLong clock = new AtomicLong(0);
    LogEvery every =
        new LogEvery(log, Level.TRACE, Level.INFO, Duration.ofSeconds(10), 1, 1, clock::get);

    assertThat(every.ready()).isTrue();
    every.log("dropped offset {}", 1);
    for (int i = 0; i < 99; i++) {
      clock.addAndGet(SECOND / 10);
      assertThat(every.ready()).isFalse();
    }
    clock.addAndGet(SECOND / 10);
    assertThat(every.ready()).isTrue();
    assertThat(every.skipped()).isEqualTo(99);
    assertThat(every.ratePerSecond()).isEqualTo(10.0);
    every.log("dropped offset {}", 101);

    assertThat(log.lines)
        .containsExactly(
            "INFO dropped offset 1 (0 more skipped since last line, 0.0/s)",
            "INFO dropped offset 101 (99 more skipped since last line, 10.0/s)");
  }

  @Test
  public void detailLevelLogsEveryCallWithoutSummary() {
    CapturingLogger log = new CapturingLogger(Level.TRACE);
    AtomicLong clock = new AtomicLong(0);
    LogEvery every =
        new LogEvery(log, Level.TRACE, Level.INFO, Duration.ofSeconds(10), 1, 1, clock::get);

    for (int i = 0; i < 3; i++) {
      assertThat(every.ready()).isTrue();
      every.log("dropped offset {}", i);
    }

    assertThat(log.lines)
        .containsExactly(
            "TRACE dropped offset 0", "TRACE dropped offset 1", "TRACE dropped offset 2");
  }

  @Test
  public void disabledLevelsNeverLogNorReadTheClock() {
    CapturingLogger log = new CapturingLogger(Level.WARN);
    AtomicLong clockReads = new AtomicLong();
    LogEvery every =
        new LogEvery(
            log,
            Level.TRACE,
            Level.INFO,
            Duration.ofSeconds(10),
            1,
            1,
            () -> {
              clockReads.incrementAndGet();
              return 0L;
            });

    for (int i = 0; i < 1000; i++) {
      assertThat(every.ready()).isFalse();
    }
    // only the thread's window creation reads the clock
    assertThat(clockReads.get()).isEqualTo(1);
    assertThat(log.lines).isEmpty();
  }

  @Test
  public void burstAndStrideMatchTheOriginalDesign() {
    CapturingLogger log = new CapturingLogger(Level.INFO);
    AtomicLong clock = new AtomicLong(0);
    AtomicLong clockReads = new AtomicLong();
    LogEvery every =
        new LogEvery(
            log,
            Level.TRACE,
            Level.INFO,
            Duration.ofSeconds(1),
            3,
            100,
            () -> {
              clockReads.incrementAndGet();
              return clock.get();
            });

    int passed = 0;
    for (int i = 0; i < 3; i++) {
      passed += every.ready() ? 1 : 0;
    }
    assertThat(passed).isEqualTo(3);

    long readsAfterBurst = clockReads.get();
    clock.set(2 * SECOND);
    for (int i = 0; i < 99; i++) {
      assertThat(every.ready()).isFalse();
    }
    assertThat(clockReads.get()).isEqualTo(readsAfterBurst);
    assertThat(every.ready()).isTrue();
    assertThat(every.skipped()).isEqualTo(99);
  }

  @Test
  public void windowsArePerThread() throws InterruptedException {
    CapturingLogger log = new CapturingLogger(Level.INFO);
    LogEvery every =
        new LogEvery(log, Level.TRACE, Level.INFO, Duration.ofHours(1), 1, 1, () -> 0L);
    assertThat(every.ready()).isTrue();
    assertThat(every.ready()).isFalse();

    AtomicReference<Boolean> other = new AtomicReference<>();
    Thread thread = new Thread(() -> other.set(every.ready()));
    thread.start();
    thread.join();
    assertThat(other.get()).isTrue();
  }

  @Test
  public void throwableStaysTheLastArgument() {
    CapturingLogger log = new CapturingLogger(Level.INFO);
    LogEvery every =
        new LogEvery(log, Level.TRACE, Level.INFO, Duration.ofSeconds(1), 1, 1, () -> 0L);
    RuntimeException failure = new RuntimeException("boom");

    assertThat(every.ready()).isTrue();
    every.log("failed on {}", "t1", failure);

    assertThat(log.lines).hasSize(1);
    assertThat(log.lines.get(0)).startsWith("INFO failed on t1 (0 more skipped since last line, ");
    assertThat(log.throwables).containsExactly(failure);
  }

  @Test
  public void rejectsInvalidArguments() {
    CapturingLogger log = new CapturingLogger(Level.INFO);
    assertThatThrownBy(() -> new LogEvery(log, Level.TRACE, Level.INFO, Duration.ZERO))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("interval must be positive");
    assertThatThrownBy(
            () -> new LogEvery(log, Level.TRACE, Level.INFO, Duration.ofSeconds(1), 0, 1))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("burst and stride must be >= 1");
  }

  @Test
  public void statsLineCarriesPercentilesCountersAndGauges() {
    CapturingLogger log = new CapturingLogger(Level.INFO);
    AtomicLong clock = new AtomicLong(0);
    LogEvery.Stats stats =
        LogEvery.stats(log, "write stats:", 10_000, clock::get)
            .withTimers("put", "idle")
            .withCounters("records");
    // 1..100 ms: p75 = 75 ms, p99 = 99 ms, avg 50.5 ms
    for (int ms = 1; ms <= 100; ms++) {
      stats.time("put", ms * 1_000_000L);
    }
    stats.count("records", 500);
    stats.gauge("open_partitions", 7);
    stats.value("file_rows", 10);
    stats.value("file_rows", 30);
    assertThat(log.lines).isEmpty();

    clock.set(10_000);
    stats.count("records", 0);

    assertThat(log.lines)
        .containsExactly(
            "INFO write stats: window_ms=10000 put_calls=100 put_per_s=10.0 put_avg_ms=50.500"
                + " put_p75_ms=75.000 put_p99_ms=99.000 put_max_ms=100.000 put_busy_pct=50.5"
                + " idle_calls=0 idle_per_s=0.0 file_rows_n=2 file_rows_avg=20.0 file_rows_p75=30"
                + " file_rows_p99=30 file_rows_max=30 records=500 open_partitions=7");
  }

  @Test
  public void statsWindowResetsAtEachLineAndIdleWindowsStaySilent() {
    CapturingLogger log = new CapturingLogger(Level.INFO);
    AtomicLong clock = new AtomicLong(0);
    LogEvery.Stats stats = LogEvery.stats(log, "s:", 1_000, clock::get).withCounters("n");

    stats.count("n", 3);
    clock.set(1_000);
    stats.count("n", 1); // closes the window: 4 since the window opened
    clock.set(50_000); // idle: nothing logged
    stats.count("n", 2); // opens a fresh window at 50000
    clock.set(50_400);
    assertThat(stats.flush()).isEqualTo("s: window_ms=400 n=2");
    assertThat(stats.flush()).isNull();

    assertThat(log.lines)
        .containsExactly("INFO s: window_ms=1000 n=4", "INFO s: window_ms=400 n=2");
  }

  @Test
  public void statsCountEveryCallUnderConcurrentTime() throws Exception {
    CapturingLogger log = new CapturingLogger(Level.INFO);
    LogEvery.Stats stats = LogEvery.stats(log, "s:", Long.MAX_VALUE, () -> 0L).withTimers("t");
    int threads = 8;
    int perThread = 20_000;
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    CountDownLatch go = new CountDownLatch(1);
    try {
      for (int i = 0; i < threads; i++) {
        pool.submit(
            () -> {
              go.await();
              for (int n = 1; n <= perThread; n++) {
                stats.time("t", n % 2 == 0 ? 2_000_000L : 1_000_000L);
              }
              return null;
            });
      }
      go.countDown();
      pool.shutdown();
      assertThat(pool.awaitTermination(30, TimeUnit.SECONDS)).isTrue();
    } finally {
      pool.shutdownNow();
    }

    String line = stats.flush();
    assertThat(line)
        .contains("t_calls=" + (threads * perThread))
        .contains("t_avg_ms=1.500")
        .contains("t_p99_ms=2.000")
        .contains("t_max_ms=2.000");
  }

  @Test
  public void disabledStatsDropEverything() {
    CapturingLogger log = new CapturingLogger(Level.INFO);
    LogEvery.Stats stats = LogEvery.stats(log, "s:", 0, () -> 0L).withTimers("t");
    stats.time("t", 1);
    stats.count("c", 1);
    assertThat(stats.isEnabled()).isFalse();
    assertThat(stats.flush()).isNull();
    assertThat(log.lines).isEmpty();
  }

  private static class CapturingLogger extends LegacyAbstractLogger {
    private final Level threshold;
    private final List<String> lines = Lists.newArrayList();
    private final List<Throwable> throwables = Lists.newArrayList();

    CapturingLogger(Level threshold) {
      this.threshold = threshold;
      this.name = "test";
    }

    private boolean enabled(Level level) {
      return level.toInt() >= threshold.toInt();
    }

    @Override
    public boolean isTraceEnabled() {
      return enabled(Level.TRACE);
    }

    @Override
    public boolean isDebugEnabled() {
      return enabled(Level.DEBUG);
    }

    @Override
    public boolean isInfoEnabled() {
      return enabled(Level.INFO);
    }

    @Override
    public boolean isWarnEnabled() {
      return enabled(Level.WARN);
    }

    @Override
    public boolean isErrorEnabled() {
      return enabled(Level.ERROR);
    }

    @Override
    protected String getFullyQualifiedCallerName() {
      return null;
    }

    @Override
    protected void handleNormalizedLoggingCall(
        Level level, Marker marker, String msg, Object[] arguments, Throwable throwable) {
      lines.add(level + " " + MessageFormatter.basicArrayFormat(msg, arguments));
      if (throwable != null) {
        throwables.add(throwable);
      }
    }
  }
}
