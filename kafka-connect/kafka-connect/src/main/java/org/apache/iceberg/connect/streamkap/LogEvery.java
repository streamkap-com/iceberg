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

import java.time.Duration;
import java.util.Arrays;
import java.util.Locale;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.event.Level;

/**
 * Throttles one log call site on a hot path (Streamkap). While {@code level} is enabled every call
 * logs at {@code level}; otherwise up to {@code burst} lines per {@code interval} log at {@code
 * compactedLevel}, each with the calls skipped since the previous line and their rate per second.
 *
 * <p>One {@code static final} instance per call site; the window inside is per thread, so each
 * Connect task gets its own and one busy task can't hide another's line. A call that does not log
 * costs a level check, a thread-local lookup and a counter increment: no clock read inside the
 * first {@code burst} calls or between {@code stride} calls, no formatting, no allocation. Gate the
 * call so the arguments are built only when it logs:
 *
 * <pre>{@code
 * private static final LogEvery DROPPED = new LogEvery(LOG, Level.TRACE, Level.INFO, Duration.ofMinutes(1));
 * if (DROPPED.ready()) DROPPED.log("Dropped record without route, topic {} offset {}", topic, offset);
 * }</pre>
 *
 * <p>At {@code compactedLevel} the line reads {@code <message> (<n> more skipped since last line,
 * <r>/s)}. A trailing {@link Throwable} argument stays last, so slf4j still prints its stack trace.
 */
public final class LogEvery {

  private static final double NANOS_PER_SECOND = 1_000_000_000d;

  private static final class Window {
    private long start;
    private long lastLine;
    private int passed;
    private long calls;
    private long skipped;
    private long reportedSkipped;
    private double reportedRate;
    private boolean detail;

    Window(long now) {
      this.start = now;
      this.lastLine = now;
    }
  }

  private final Logger log;
  private final Level level;
  private final Level compactedLevel;
  private final long intervalNanos;
  private final int burst;
  private final int stride;
  private final LongSupplier nanoClock;
  private final ThreadLocal<Window> window;

  public LogEvery(Logger log, Level level, Level compactedLevel, Duration interval) {
    this(log, level, compactedLevel, interval, 1, 1);
  }

  public LogEvery(
      Logger log, Level level, Level compactedLevel, Duration interval, int burst, int stride) {
    this(log, level, compactedLevel, interval, burst, stride, System::nanoTime);
  }

  LogEvery(
      Logger log,
      Level level,
      Level compactedLevel,
      Duration interval,
      int burst,
      int stride,
      LongSupplier nanoClock) {
    if (interval.isNegative() || interval.isZero()) {
      throw new IllegalArgumentException("interval must be positive: " + interval);
    }
    if (burst < 1 || stride < 1) {
      throw new IllegalArgumentException(
          "burst and stride must be >= 1: burst=" + burst + " stride=" + stride);
    }
    this.log = log;
    this.level = level;
    this.compactedLevel = compactedLevel;
    this.intervalNanos = interval.toNanos();
    this.burst = burst;
    this.stride = stride;
    this.nanoClock = nanoClock;
    this.window = ThreadLocal.withInitial(() -> new Window(nanoClock.getAsLong()));
  }

  /**
   * Counts this call; true when the caller should log it with {@link #log}: every call while {@code
   * level} is enabled, else the first {@code burst} calls of each per-thread {@code interval} at
   * {@code compactedLevel}.
   */
  public boolean ready() {
    Window win = window.get();
    if (enabled(level)) {
      win.detail = true;
      return true;
    }
    win.detail = false;
    if (!enabled(compactedLevel)) {
      return false;
    }
    if (win.passed < burst) {
      win.passed++;
      report(win, nanoClock.getAsLong());
      return true;
    }
    if (++win.calls % stride != 0) {
      win.skipped++;
      return false;
    }
    long now = nanoClock.getAsLong();
    if (now - win.start >= intervalNanos) {
      win.start = now;
      win.passed = 1;
      report(win, now);
      return true;
    }
    win.skipped++;
    return false;
  }

  private static void report(Window win, long now) {
    long elapsed = now - win.lastLine;
    win.reportedSkipped = win.skipped;
    // 0 when no time has passed since the window opened: unknown, not infinite
    win.reportedRate = elapsed <= 0 ? 0d : (win.skipped + 1) * NANOS_PER_SECOND / elapsed;
    win.skipped = 0;
    win.lastLine = now;
  }

  /**
   * Logs the line {@link #ready()} just allowed on this thread, at {@code level} or, compacted, at
   * {@code compactedLevel}.
   */
  public void log(String format, Object... args) {
    Window win = window.get();
    if (win.detail) {
      emit(level, format, args);
      return;
    }
    Object[] all;
    boolean throwableLast = args.length > 0 && args[args.length - 1] instanceof Throwable;
    if (throwableLast) {
      all = Arrays.copyOf(args, args.length + 2);
      all[args.length + 1] = args[args.length - 1];
      all[args.length - 1] = win.reportedSkipped;
      all[args.length] = rate(win.reportedRate);
    } else {
      all = Arrays.copyOf(args, args.length + 2);
      all[args.length] = win.reportedSkipped;
      all[args.length + 1] = rate(win.reportedRate);
    }
    emit(compactedLevel, format + " ({} more skipped since last line, {}/s)", all);
  }

  // slf4j 1.7 API only: Connect shares the worker's slf4j-api with plugins, which may predate
  // isEnabledForLevel
  private boolean enabled(Level at) {
    switch (at) {
      case TRACE:
        return log.isTraceEnabled();
      case DEBUG:
        return log.isDebugEnabled();
      case INFO:
        return log.isInfoEnabled();
      case WARN:
        return log.isWarnEnabled();
      default:
        return log.isErrorEnabled();
    }
  }

  // the plain varargs methods, not atLevel(): slf4j 1.7 has no atLevel, and every binding pulls a
  // trailing Throwable out of them
  @SuppressWarnings("Slf4jConstantLogMessage") // the call site's constant format, passed through
  private void emit(Level at, String format, Object[] args) {
    switch (at) {
      case TRACE:
        log.trace(format, args);
        break;
      case DEBUG:
        log.debug(format, args);
        break;
      case INFO:
        log.info(format, args);
        break;
      case WARN:
        log.warn(format, args);
        break;
      default:
        log.error(format, args);
    }
  }

  /** Calls skipped on this thread before the line {@link #ready()} just allowed. */
  public long skipped() {
    return window.get().reportedSkipped;
  }

  /** Calls per second on this thread since the previous logged line, the allowed one included. */
  public double ratePerSecond() {
    return window.get().reportedRate;
  }

  private static String rate(double perSecond) {
    return String.format(Locale.ROOT, "%.1f", perSecond);
  }
}
