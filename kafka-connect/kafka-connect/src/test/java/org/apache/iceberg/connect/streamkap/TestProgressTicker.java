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

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Predicate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TestProgressTicker {
  private static final Logger LOG = LoggerFactory.getLogger(TestProgressTicker.class);

  private final List<String> lines = new CopyOnWriteArrayList<>();
  private final Consumer<String> listener = lines::add;

  @BeforeEach
  public void before() {
    ProgressTicker.addListener(listener);
  }

  @AfterEach
  public void after() {
    ProgressTicker.removeListener(listener);
  }

  @Test
  public void ticksWithLiveCountersAndTheIntervalTimersThenStopsWithoutLeakingAThread()
      throws Exception {
    AtomicLong done = new AtomicLong();
    LogEvery.Stats window = LogEvery.window(20).withTimers("file_open");
    try (ProgressTicker ticker =
        ProgressTicker.start(LOG, "test", 20, () -> "Test progress: done=" + done.get(), window)) {
      assertThat(ticker.isRunning()).isTrue();
      assertThat(ProgressTicker.liveThreads()).isEqualTo(1);
      done.set(7);
      window.time("file_open", 3_000_000);
      String line = await(l -> l.startsWith("Test progress: done=7") && l.contains("_calls=1"));
      assertThat(line)
          .contains(" window_ms=", "file_open_calls=1", "file_open_avg_ms=3.000")
          .contains("file_open_max_ms=3.000", "file_open_busy_pct=");
      // the next tick reports only its own interval
      int seen = lines.indexOf(line) + 1;
      String next = await(l -> l.startsWith("Test progress: done=7"), seen);
      assertThat(next).contains("file_open_calls=0");
    }
    awaitNoTickerThreads();
  }

  @Test
  public void silentWhenThePhaseEndsBeforeTheFirstInterval() throws Exception {
    AtomicInteger asked = new AtomicInteger();
    try (ProgressTicker ticker =
        ProgressTicker.start(
            LOG,
            "short",
            60_000,
            () -> {
              asked.incrementAndGet();
              return "Short progress";
            })) {
      assertThat(ticker.isRunning()).isTrue();
    }
    assertThat(asked.get()).isZero();
    assertThat(lines).isEmpty();
    awaitNoTickerThreads();
  }

  @Test
  public void zeroIntervalStartsNothing() {
    long before = ProgressTicker.liveThreads();
    try (ProgressTicker ticker = ProgressTicker.start(LOG, "off", 0, () -> "never")) {
      assertThat(ticker.isRunning()).isFalse();
      assertThat(ProgressTicker.liveThreads()).isEqualTo(before);
    }
    assertThat(LogEvery.window(0).isEnabled()).isFalse();
    assertThat(LogEvery.window(0).drain()).isEmpty();
  }

  @Test
  public void nullLineSkipsTheTickAndAFailingLineKeepsTheSchedule() throws Exception {
    AtomicInteger calls = new AtomicInteger();
    try (ProgressTicker ticker =
        ProgressTicker.start(
            LOG,
            "flaky",
            10,
            () -> {
              int call = calls.incrementAndGet();
              if (call == 1) {
                return null;
              }
              if (call == 2) {
                throw new IllegalStateException("boom");
              }
              return "Flaky progress: call=" + call;
            })) {
      assertThat(await(l -> l.startsWith("Flaky progress: call=")))
          .isEqualTo("Flaky progress: call=3");
    }
    awaitNoTickerThreads();
  }

  @Test
  public void drainSpansDrainToDrainAndKeepsDeclaredTimers() {
    AtomicLong clock = new AtomicLong(1_000);
    LogEvery.Stats window = LogEvery.window(10, clock::get).withTimers("a").withCounters("n");
    clock.addAndGet(500);
    window.time("a", 2_000_000);
    window.count("n", 3);
    clock.addAndGet(500);
    assertThat(window.drain())
        .isEqualTo(
            " window_ms=1000 a_calls=1 a_per_s=1.0 a_avg_ms=2.000 a_p75_ms=2.000 a_p99_ms=2.000 a_max_ms=2.000 a_busy_pct=0.2 n=3");
    clock.addAndGet(250);
    // idle: still a line, zeroed, over the time since the previous drain
    assertThat(window.drain()).isEqualTo(" window_ms=250 a_calls=0 a_per_s=0.0 n=0");
  }

  private String await(Predicate<String> match) throws InterruptedException {
    return await(match, 0);
  }

  private String await(Predicate<String> match, int from) throws InterruptedException {
    long deadline = System.nanoTime() + 10_000_000_000L;
    while (System.nanoTime() < deadline) {
      List<String> snapshot = List.copyOf(lines);
      for (int i = from; i < snapshot.size(); i++) {
        if (match.test(snapshot.get(i))) {
          return snapshot.get(i);
        }
      }
      Thread.sleep(5);
    }
    throw new AssertionError("No matching progress line in " + lines);
  }

  /** Every ticker thread is gone: close waited for it. */
  public static void awaitNoTickerThreads() throws InterruptedException {
    long deadline = System.nanoTime() + 2_000_000_000L;
    while (ProgressTicker.liveThreads() > 0 && System.nanoTime() < deadline) {
      Thread.sleep(5);
    }
    assertThat(ProgressTicker.liveThreads()).isZero();
  }
}
