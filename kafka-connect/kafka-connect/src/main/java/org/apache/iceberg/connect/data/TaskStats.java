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
package org.apache.iceberg.connect.data;

import java.util.Locale;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.connect.streamkap.JvmStats;
import org.apache.iceberg.connect.streamkap.LogEvery;
import org.apache.iceberg.connect.streamkap.ProgressTicker;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.FileWriterFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Streamkap: the stats lines of one sink task. {@link #write()} is throttled by {@code
 * iceberg.stats.log.interval-ms}: where the put loop spends its time (convert vs write vs control
 * topic poll). {@link #close()} is flushed once per commit answer by the worker: every data and
 * delete file closed since the previous answer, by type, so object store upload time per file is
 * visible. While writers close (commit, revoke, stop), {@link #closeProgress} logs a {@code Task
 * close progress:} line every interval with the per-file close timers of that interval. All inert
 * when the interval is 0.
 */
public class TaskStats {
  private static final Logger LOG = LoggerFactory.getLogger(TaskStats.class);

  public static final String PUT = "put";
  public static final String CONVERT = "convert";
  public static final String WRITE = "write";
  public static final String CONTROL_POLL = "control_poll";
  public static final String RECORDS = "records";
  public static final String TOMBSTONES = "tombstones";
  public static final String WRITERS_OPENED = "table_writers_opened";
  public static final String PARTITIONS_OPENED = "partitions_opened";
  public static final String OPEN_WRITERS = "open_table_writers";
  public static final String OPEN_PARTITIONS = "open_partitions";
  static final String OPEN_FILES = "open_files";
  static final String HEAP_USED_MB = "heap_used_mb";
  static final String HEAP_MAX_MB = "heap_max_mb";

  public static final String TABLE_WRITER_CLOSE = "table_writer_close";
  static final String DATA_FILE_CLOSE = "data_file_close";
  static final String EQ_DELETE_FILE_CLOSE = "equality_delete_file_close";
  static final String POS_DELETE_FILE_CLOSE = "position_delete_file_close";
  static final String FILE_CREATE = "file_create";

  public static final TaskStats DISABLED =
      new TaskStats(
          LogEvery.Stats.disabled(), LogEvery.Stats.disabled(), LogEvery.Stats.disabled(), 0, "");

  private final LogEvery.Stats write;
  private final LogEvery.Stats close;
  // the file closes of the last close-progress interval, drained by its ticker
  private final LogEvery.Stats closeInterval;
  private final long intervalMs;
  private final String task;
  // live file counts, from the writer threads and the close pool
  private final AtomicLong filesCreated = new AtomicLong();
  private final AtomicLong filesClosed = new AtomicLong();
  private final AtomicLong bytesClosed = new AtomicLong();
  private final AtomicInteger tableWritersClosed = new AtomicInteger();
  // the current put batch, task thread only
  private long batchConvertNanos;
  private long batchWriteNanos;
  private long batchTombstones;
  private long lastOpenPartitions;

  private TaskStats(
      LogEvery.Stats write,
      LogEvery.Stats close,
      LogEvery.Stats closeInterval,
      long intervalMs,
      String task) {
    this.write = write;
    this.close = close;
    this.closeInterval = closeInterval;
    this.intervalMs = intervalMs;
    this.task = task;
  }

  public static TaskStats create(IcebergSinkConfig config) {
    long intervalMs = config.statsLogIntervalMs();
    if (intervalMs <= 0) {
      return DISABLED;
    }
    String task = config.connectorName() + "-" + config.taskId();
    return new TaskStats(
        LogEvery.stats(LOG, "Sink task " + task + " write stats:", intervalMs)
            .withTimers(PUT, CONVERT, WRITE, CONTROL_POLL)
            .withCounters(RECORDS, TOMBSTONES, WRITERS_OPENED, PARTITIONS_OPENED),
        // flushed per commit answer, never by the interval
        LogEvery.stats(LOG, "Sink task " + task + " file close stats:", Long.MAX_VALUE)
            .withTimers(
                TABLE_WRITER_CLOSE, DATA_FILE_CLOSE, EQ_DELETE_FILE_CLOSE, POS_DELETE_FILE_CLOSE)
            .withCounters(
                "data_files",
                "data_bytes",
                "equality_delete_files",
                "equality_delete_bytes",
                "position_delete_files",
                "position_delete_bytes"),
        LogEvery.window(intervalMs)
            .withTimers(DATA_FILE_CLOSE, EQ_DELETE_FILE_CLOSE, POS_DELETE_FILE_CLOSE, FILE_CREATE),
        intervalMs,
        task);
  }

  public boolean isEnabled() {
    return write.isEnabled();
  }

  /** Put loop: per batch timers, record counters, open writer gauges; interval-throttled. */
  public LogEvery.Stats write() {
    return write;
  }

  /** File closes since the last commit answer; the worker flushes it with each answer. */
  public LogEvery.Stats close() {
    return close;
  }

  /** Adds one record's convert and write time to the current batch. */
  void record(long convertNanos, long writeNanos) {
    batchConvertNanos += convertNanos;
    batchWriteNanos += writeNanos;
  }

  void tombstone() {
    batchTombstones++;
  }

  /** Ends a put batch: one sample per timer, the counters, and the open writer gauges. */
  void endBatch(int records, long putNanos, int openWriters, int openPartitions) {
    write.time(PUT, putNanos);
    write.time(CONVERT, batchConvertNanos);
    write.time(WRITE, batchWriteNanos);
    write.count(RECORDS, records);
    write.count(TOMBSTONES, batchTombstones);
    write.count(PARTITIONS_OPENED, Math.max(0, openPartitions - lastOpenPartitions));
    write.gauge(OPEN_WRITERS, openWriters);
    write.gauge(OPEN_PARTITIONS, openPartitions);
    write.gauge(OPEN_FILES, openFiles());
    write.gauge(HEAP_USED_MB, JvmStats.heapUsedMb());
    write.gauge(HEAP_MAX_MB, JvmStats.heapMaxMb());
    lastOpenPartitions = openPartitions;
    batchConvertNanos = 0;
    batchWriteNanos = 0;
    batchTombstones = 0;
  }

  /** The writers were closed for a commit: partitions open again from zero. */
  void writersClosed() {
    lastOpenPartitions = 0;
  }

  /** {@code factory} with every output stream close timed into {@link #close()}, when enabled. */
  FileWriterFactory<Record> timed(FileWriterFactory<Record> factory) {
    return isEnabled() ? new TimedFileWriterFactory(factory, this) : factory;
  }

  /** An output stream was created (the object store upload opened) in {@code nanos}. */
  void fileCreated(long nanos) {
    filesCreated.incrementAndGet();
    close.time(FILE_CREATE, nanos);
    closeInterval.time(FILE_CREATE, nanos);
  }

  /** An output stream was closed (the object store upload finalized) in {@code nanos}. */
  void fileClosed(String timer, String type, long bytes, long nanos) {
    close.time(timer, nanos);
    close.count(type + "_files", 1);
    close.count(type + "_bytes", bytes);
    closeInterval.time(timer, nanos);
    filesClosed.incrementAndGet();
    bytesClosed.addAndGet(bytes);
  }

  /** Output streams created and not closed yet: the files the task's writers hold open. */
  long openFiles() {
    return Math.max(0, filesCreated.get() - filesClosed.get());
  }

  /** One table writer finished closing inside a {@link #closeProgress} phase. */
  void tableWriterClosed() {
    tableWritersClosed.incrementAndGet();
  }

  /**
   * While the task's writers close for {@code reason} (commit, revoke, stop), logs every interval
   * how many table writers and files are closed so far and the per-file close times by type of the
   * interval. Close it in {@code finally}; inert when the interval is 0.
   */
  ProgressTicker closeProgress(String reason, int tableWriters, int partitions) {
    if (intervalMs <= 0) {
      return ProgressTicker.start(LOG, "task-close", 0, () -> null);
    }
    long start = System.nanoTime();
    long closedAtStart = filesClosed.get();
    long bytesAtStart = bytesClosed.get();
    tableWritersClosed.set(0);
    long[] lastTick = {closedAtStart, start};
    return ProgressTicker.start(
        LOG,
        "task-close",
        intervalMs,
        () -> {
          long now = System.nanoTime();
          long closed = filesClosed.get();
          double perSecond = (closed - lastTick[0]) * 1e9 / Math.max(1, now - lastTick[1]);
          lastTick[0] = closed;
          lastTick[1] = now;
          long closedNow = closed - closedAtStart;
          return String.format(
              Locale.ROOT,
              "Task close progress: task=%s reason=%s elapsed_ms=%d table_writers_closed=%d/%d partitions=%d files_closed=%d/%d bytes_closed=%d files_per_s=%.1f%s",
              task,
              reason,
              (now - start) / 1_000_000,
              tableWritersClosed.get(),
              tableWriters,
              partitions,
              closedNow,
              closedNow + openFiles(),
              bytesClosed.get() - bytesAtStart,
              perSecond,
              " heap_used_mb=" + JvmStats.heapUsedMb() + " heap_max_mb=" + JvmStats.heapMaxMb());
        },
        closeInterval);
  }
}
