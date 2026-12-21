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

import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.connect.streamkap.LogEvery;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.FileWriterFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Streamkap: the stats lines of one sink task. {@link #write()} is throttled by {@code
 * iceberg.stats.log.interval-ms}: where the put loop spends its time (convert vs write vs control
 * topic poll). {@link #close()} is flushed once per commit answer by the worker: every data and
 * delete file closed since the previous answer, by type, so object store upload time per file is
 * visible. Both are inert when the interval is 0.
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

  public static final String TABLE_WRITER_CLOSE = "table_writer_close";
  static final String DATA_FILE_CLOSE = "data_file_close";
  static final String EQ_DELETE_FILE_CLOSE = "equality_delete_file_close";
  static final String POS_DELETE_FILE_CLOSE = "position_delete_file_close";

  public static final TaskStats DISABLED =
      new TaskStats(LogEvery.Stats.disabled(), LogEvery.Stats.disabled());

  private final LogEvery.Stats write;
  private final LogEvery.Stats close;
  // the current put batch, task thread only
  private long batchConvertNanos;
  private long batchWriteNanos;
  private long batchTombstones;
  private long lastOpenPartitions;

  private TaskStats(LogEvery.Stats write, LogEvery.Stats close) {
    this.write = write;
    this.close = close;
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
                "position_delete_bytes"));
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
    return isEnabled() ? new TimedFileWriterFactory(factory, close) : factory;
  }
}
