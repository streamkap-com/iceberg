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

import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.MDC;

/**
 * Streamkap: logs a long phase's progress while it runs, so a resolve, a compaction or a writer
 * close that takes minutes is never silent. One daemon thread per running phase; every {@code
 * intervalMs} it asks {@code line} for a line built from the phase's live counters, appends the
 * fields of {@code window} (the timers recorded since the previous tick, see {@link
 * LogEvery.Stats#drain()}) and logs it at INFO with the starting thread's MDC.
 *
 * <p>Start it when the phase starts and {@link #close()} it in {@code finally}: close stops the
 * thread and waits for it, so no ticker thread outlives its phase. The first line comes one
 * interval after the start, so a phase shorter than the interval logs nothing. {@code intervalMs <=
 * 0} starts no thread. A {@code line} returning null skips that tick.
 */
public final class ProgressTicker implements AutoCloseable {
  /** Name prefix of every ticker thread. */
  public static final String THREAD_PREFIX = "iceberg-progress-";

  private static final ProgressTicker NOOP = new ProgressTicker(null);
  private static final List<Consumer<String>> LISTENERS = new CopyOnWriteArrayList<>();

  private final ScheduledExecutorService exec;

  private ProgressTicker(ScheduledExecutorService exec) {
    this.exec = exec;
  }

  public static ProgressTicker start(
      Logger log, String name, long intervalMs, Supplier<String> line) {
    return start(log, name, intervalMs, line, LogEvery.Stats.disabled());
  }

  public static ProgressTicker start(
      Logger log, String name, long intervalMs, Supplier<String> line, LogEvery.Stats window) {
    if (intervalMs <= 0) {
      return NOOP;
    }
    Map<String, String> mdc = MDC.getCopyOfContextMap();
    // samples recorded before the phase started belong to no tick
    window.drain();
    ScheduledExecutorService exec =
        Executors.newSingleThreadScheduledExecutor(
            runnable -> {
              Thread thread = new Thread(runnable, THREAD_PREFIX + name);
              thread.setDaemon(true);
              return thread;
            });
    exec.scheduleAtFixedRate(
        () -> tick(log, name, mdc, line, window), intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    return new ProgressTicker(exec);
  }

  @SuppressWarnings({"Slf4jConstantLogMessage", "checkstyle:IllegalCatch"})
  private static void tick(
      Logger log,
      String name,
      Map<String, String> mdc,
      Supplier<String> line,
      LogEvery.Stats window) {
    if (mdc != null) {
      MDC.setContextMap(mdc);
    }
    try {
      String text = line.get();
      if (text == null) {
        return;
      }
      String full = text + window.drain();
      log.info("{}", full);
      LISTENERS.forEach(listener -> listener.accept(full));
    } catch (Throwable t) {
      // never let one bad line cancel the schedule
      log.warn("Progress line {} failed", name, t);
    }
  }

  /** True while the ticker thread runs; false for an interval of 0 and after {@link #close()}. */
  public boolean isRunning() {
    return exec != null && !exec.isTerminated();
  }

  /** Stops the ticker and waits for an in-flight tick, so the thread is gone when this returns. */
  @Override
  public void close() {
    if (exec == null) {
      return;
    }
    exec.shutdownNow();
    try {
      exec.awaitTermination(10, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /** Receives every progress line logged by any ticker, for tests. */
  @VisibleForTesting
  public static void addListener(Consumer<String> listener) {
    LISTENERS.add(listener);
  }

  @VisibleForTesting
  public static void removeListener(Consumer<String> listener) {
    LISTENERS.remove(listener);
  }

  /** Ticker threads alive in this JVM, for leak tests. */
  @VisibleForTesting
  public static long liveThreads() {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(thread -> thread.isAlive() && thread.getName().startsWith(THREAD_PREFIX))
        .count();
  }
}
