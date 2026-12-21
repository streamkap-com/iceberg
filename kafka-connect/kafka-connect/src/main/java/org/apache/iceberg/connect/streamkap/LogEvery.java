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
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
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

  /**
   * A throttled stats line for a hot path: see {@link Stats}. {@code intervalMs <= 0} returns the
   * inert instance, which drops every record and never logs.
   */
  public static Stats stats(Logger logger, String prefix, long intervalMs) {
    return stats(logger, prefix, intervalMs, System::currentTimeMillis);
  }

  static Stats stats(Logger logger, String prefix, long intervalMs, LongSupplier millisClock) {
    return intervalMs <= 0 ? Stats.DISABLED : new Stats(logger, prefix, intervalMs, millisClock);
  }

  /**
   * A window that never logs by itself: a {@link ProgressTicker} closes it with {@link
   * Stats#drain()} once per tick and appends its fields to the progress line. {@code intervalMs <=
   * 0} returns the inert instance, so the hot path records nothing when progress lines are off.
   */
  public static Stats window(long intervalMs) {
    return window(intervalMs, System::currentTimeMillis);
  }

  static Stats window(long intervalMs, LongSupplier millisClock) {
    return intervalMs <= 0 ? Stats.DISABLED : new Stats(null, "", Long.MAX_VALUE, millisClock);
  }

  /**
   * Streamkap (ported from the Debezium fork's STR-5222 LogEvery): callers record durations ({@link
   * #time}), counts ({@link #count}) and gauges ({@link #gauge}) on every call; at most once per
   * interval, the record that closes the window logs ONE INFO line with what accumulated since the
   * previous line, then resets. {@link #flush()} logs the window now: a per-cycle line is a Stats
   * with a long interval flushed once per cycle.
   *
   * <p>Per timer the line carries {@code <name>_calls}, {@code _per_s}, {@code _avg_ms}, {@code
   * _p75_ms}, {@code _p99_ms}, {@code _max_ms} and {@code _busy_pct} (summed duration over the
   * window, above 100 when several threads record into one timer); per counter and gauge {@code
   * <name>=n}. Percentiles come from a uniform reservoir of {@link #RESERVOIR_SIZE} samples per
   * window; calls, sum and max are exact.
   *
   * <p>Silent while nothing is recorded: an idle window logs nothing, and the next record starts a
   * fresh window. No background thread, so the last partial window is logged only by {@link
   * #flush()} or by the next record after the interval. Thread-safe; a record costs one monitor and
   * an array store.
   */
  public static final class Stats {
    static final int RESERVOIR_SIZE = 1024;
    static final Stats DISABLED = new Stats(null, null, 0, () -> 0L);

    private final Logger logger;
    private final String prefix;
    private final long intervalMs;
    private final LongSupplier clock;
    private final Map<String, Timer> timers = new LinkedHashMap<>();
    private final Map<String, long[]> counters = new LinkedHashMap<>();
    private final Map<String, long[]> gauges = new LinkedHashMap<>();
    private long windowStartMs;
    private boolean empty = true;
    // the previous drain(): an interval window spans drain to drain, recorded into or not
    private long lastDrainMs;

    private Stats(Logger logger, String prefix, long intervalMs, LongSupplier clock) {
      this.logger = logger;
      this.prefix = prefix;
      this.intervalMs = intervalMs;
      this.clock = clock;
      this.lastDrainMs = clock.getAsLong();
    }

    /** The inert instance: records are dropped and nothing is ever logged. */
    public static Stats disabled() {
      return DISABLED;
    }

    public boolean isEnabled() {
      return this != DISABLED;
    }

    /** Declares timers up front so every line carries them, in this order, even when idle. */
    public synchronized Stats withTimers(String... names) {
      if (isEnabled()) {
        for (String name : names) {
          timers.computeIfAbsent(name, n -> new Timer(true));
        }
      }
      return this;
    }

    /** Declares counters up front so every line carries them, in this order, even when zero. */
    public synchronized Stats withCounters(String... names) {
      if (isEnabled()) {
        for (String name : names) {
          counters.computeIfAbsent(name, n -> new long[1]);
        }
      }
      return this;
    }

    /** Records one call of {@code name} that took {@code nanos}. */
    public void time(String name, long nanos) {
      if (!isEnabled()) {
        return;
      }
      String line;
      synchronized (this) {
        long now = startIfEmpty();
        timers.computeIfAbsent(name, n -> new Timer(true)).record(nanos);
        line = closeWindowIfDue(now);
      }
      log(line);
    }

    /**
     * Records one sample of a unitless distribution (rows per file, batch size): the line carries
     * {@code <name>_n}, {@code _avg}, {@code _p75}, {@code _p99} and {@code _max}.
     */
    public void value(String name, long value) {
      if (!isEnabled()) {
        return;
      }
      String line;
      synchronized (this) {
        long now = startIfEmpty();
        timers.computeIfAbsent(name, n -> new Timer(false)).record(value);
        line = closeWindowIfDue(now);
      }
      log(line);
    }

    /** Adds {@code delta} to counter {@code name}. */
    public void count(String name, long delta) {
      if (!isEnabled()) {
        return;
      }
      String line;
      synchronized (this) {
        long now = startIfEmpty();
        counters.computeIfAbsent(name, n -> new long[1])[0] += delta;
        line = closeWindowIfDue(now);
      }
      log(line);
    }

    /** Sets gauge {@code name}: the line carries the last value set, which survives the reset. */
    public void gauge(String name, long value) {
      if (!isEnabled()) {
        return;
      }
      String line;
      synchronized (this) {
        long now = startIfEmpty();
        gauges.computeIfAbsent(name, n -> new long[1])[0] = value;
        line = closeWindowIfDue(now);
      }
      log(line);
    }

    /**
     * Logs the current window now if it recorded anything, e.g. once per commit cycle or when the
     * task stops.
     *
     * @return the line logged, or null when nothing was recorded or the instance is inert
     */
    public String flush() {
      if (!isEnabled()) {
        return null;
      }
      String line;
      synchronized (this) {
        line = empty ? null : closeWindow(clock.getAsLong());
      }
      log(line);
      return line;
    }

    /**
     * Closes the window now and returns its fields without logging them: {@code " window_ms=<ms
     * since the previous drain>"}, then every timer, counter and gauge, declared ones at zero when
     * idle. "" for the inert instance.
     */
    public String drain() {
      if (!isEnabled()) {
        return "";
      }
      synchronized (this) {
        long now = clock.getAsLong();
        windowStartMs = lastDrainMs;
        lastDrainMs = now;
        return closeWindow(now).substring(prefix.length());
      }
    }

    private long startIfEmpty() {
      long now = clock.getAsLong();
      if (empty) {
        windowStartMs = now;
        empty = false;
      }
      return now;
    }

    private String closeWindowIfDue(long now) {
      return now - windowStartMs >= intervalMs ? closeWindow(now) : null;
    }

    private String closeWindow(long now) {
      long windowMs = Math.max(1, now - windowStartMs);
      StringBuilder sb = new StringBuilder(prefix).append(" window_ms=").append(windowMs);
      for (Map.Entry<String, Timer> entry : timers.entrySet()) {
        entry.getValue().appendTo(sb, entry.getKey(), windowMs);
        entry.getValue().reset();
      }
      for (Map.Entry<String, long[]> entry : counters.entrySet()) {
        sb.append(' ').append(entry.getKey()).append('=').append(entry.getValue()[0]);
        entry.getValue()[0] = 0;
      }
      for (Map.Entry<String, long[]> entry : gauges.entrySet()) {
        sb.append(' ').append(entry.getKey()).append('=').append(entry.getValue()[0]);
      }
      empty = true;
      return sb.toString();
    }

    @SuppressWarnings("Slf4jConstantLogMessage") // a built line, never a format with arguments
    private void log(String line) {
      if (line != null) {
        logger.info("{}", line);
      }
    }

    private static final class Timer {
      private final long[] reservoir = new long[RESERVOIR_SIZE];
      // false: a unitless value distribution, not durations
      private final boolean durations;
      private long calls;
      private long sumNanos;
      private long maxNanos;

      Timer(boolean durations) {
        this.durations = durations;
      }

      void record(long nanos) {
        calls++;
        sumNanos += nanos;
        maxNanos = Math.max(maxNanos, nanos);
        if (calls <= RESERVOIR_SIZE) {
          reservoir[(int) (calls - 1)] = nanos;
        } else {
          long slot = ThreadLocalRandom.current().nextLong(calls);
          if (slot < RESERVOIR_SIZE) {
            reservoir[(int) slot] = nanos;
          }
        }
      }

      void appendTo(StringBuilder sb, String name, long windowMs) {
        if (!durations) {
          appendValuesTo(sb, name);
          return;
        }
        sb.append(' ').append(name).append("_calls=").append(calls);
        sb.append(' ').append(name).append("_per_s=").append(format(calls * 1000.0 / windowMs));
        if (calls == 0) {
          return;
        }
        long[] samples = Arrays.copyOf(reservoir, (int) Math.min(calls, RESERVOIR_SIZE));
        Arrays.sort(samples);
        sb.append(' ').append(name).append("_avg_ms=").append(ms(sumNanos / (double) calls));
        sb.append(' ')
            .append(name)
            .append("_p75_ms=")
            .append(ms((double) percentile(samples, 0.75)));
        sb.append(' ')
            .append(name)
            .append("_p99_ms=")
            .append(ms((double) percentile(samples, 0.99)));
        sb.append(' ').append(name).append("_max_ms=").append(ms((double) maxNanos));
        sb.append(' ')
            .append(name)
            .append("_busy_pct=")
            .append(format(sumNanos / 10_000.0 / windowMs));
      }

      private void appendValuesTo(StringBuilder sb, String name) {
        sb.append(' ').append(name).append("_n=").append(calls);
        if (calls == 0) {
          return;
        }
        long[] samples = Arrays.copyOf(reservoir, (int) Math.min(calls, RESERVOIR_SIZE));
        Arrays.sort(samples);
        sb.append(' ').append(name).append("_avg=").append(format(sumNanos / (double) calls));
        sb.append(' ').append(name).append("_p75=").append(percentile(samples, 0.75));
        sb.append(' ').append(name).append("_p99=").append(percentile(samples, 0.99));
        sb.append(' ').append(name).append("_max=").append(maxNanos);
      }

      void reset() {
        calls = 0;
        sumNanos = 0;
        maxNanos = 0;
      }

      private static long percentile(long[] sorted, double quantile) {
        int index = (int) Math.ceil(quantile * sorted.length) - 1;
        return sorted[Math.max(0, Math.min(sorted.length - 1, index))];
      }

      private static String ms(double nanos) {
        return String.format(Locale.ROOT, "%.3f", nanos / 1_000_000.0);
      }

      private static String format(double value) {
        return String.format(Locale.ROOT, "%.1f", value);
      }
    }
  }
}
