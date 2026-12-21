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

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.connect.streamkap.LogEvery;
import org.apache.iceberg.connect.streamkap.ProgressTicker;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;

public class SinkWriter {
  private static final Logger LOG = LoggerFactory.getLogger(SinkWriter.class);
  // per record: every unrouted record at TRACE, else a periodic INFO count
  private static final LogEvery UNROUTED_LOG =
      new LogEvery(LOG, Level.TRACE, Level.INFO, Duration.ofMinutes(1));

  private final IcebergSinkConfig config;
  private final IcebergWriterFactory writerFactory;
  private final Map<String, RecordWriter> writers;
  private final Map<TopicPartition, Offset> sourceOffsets;
  private final TaskStats stats;
  private Pattern routePattern;

  public SinkWriter(Catalog catalog, IcebergSinkConfig config) {
    this.config = config;
    this.stats = TaskStats.create(config);
    this.writerFactory = new IcebergWriterFactory(catalog, config, stats);
    this.writers = Maps.newHashMap();
    this.sourceOffsets = Maps.newHashMap();
  }

  public void close() {
    close("stop");
  }

  /** Closes every writer on revoke or stop; {@code reason} names it in the progress line. */
  public void close(String reason) {
    try (ProgressTicker ticker = closeProgress(reason)) {
      writers
          .values()
          .forEach(
              writer -> {
                writer.close();
                stats.tableWriterClosed();
              });
    }
    stats.write().flush();
    // files closed on revoke or stop, never answered in a commit
    stats.close().flush();
  }

  /** This task's stats lines. */
  public TaskStats stats() {
    return stats;
  }

  public SinkWriterResult completeWrite() {
    List<IcebergWriterResult> writerResults;
    try (ProgressTicker ticker = closeProgress("commit")) {
      writerResults =
          writers.values().stream()
              .flatMap(
                  writer -> {
                    List<IcebergWriterResult> results = writer.complete();
                    stats.tableWriterClosed();
                    return results.stream();
                  })
              .collect(Collectors.toList());
    }
    Map<TopicPartition, Offset> offsets = Maps.newHashMap(sourceOffsets);

    writers.clear();
    sourceOffsets.clear();
    stats.writersClosed();

    return new SinkWriterResult(writerResults, offsets);
  }

  private ProgressTicker closeProgress(String reason) {
    int partitions = 0;
    for (RecordWriter writer : writers.values()) {
      partitions += writer.openPartitions();
    }
    return stats.closeProgress(reason, writers.size(), partitions);
  }

  public void save(Collection<SinkRecord> sinkRecords) {
    if (!stats.isEnabled()) {
      sinkRecords.forEach(this::save);
      return;
    }
    int writersBefore = writers.size();
    long start = System.nanoTime();
    sinkRecords.forEach(this::save);
    long putNanos = System.nanoTime() - start;
    int openPartitions = 0;
    for (RecordWriter writer : writers.values()) {
      openPartitions += writer.openPartitions();
    }
    stats.write().count(TaskStats.WRITERS_OPENED, Math.max(0, writers.size() - writersBefore));
    stats.endBatch(sinkRecords.size(), putNanos, writers.size(), openPartitions);
  }

  private void save(SinkRecord record) {
    // the consumer stores the offsets that corresponds to the next record to consume,
    // so increment the record offset by one
    OffsetDateTime timestamp =
        record.timestamp() == null
            ? null
            : OffsetDateTime.ofInstant(Instant.ofEpochMilli(record.timestamp()), ZoneOffset.UTC);
    sourceOffsets.put(
        new TopicPartition(record.topic(), record.kafkaPartition()),
        new Offset(record.kafkaOffset() + 1, timestamp));

    if (config.dynamicTablesEnabled()) {
      routeRecordDynamically(record);
    } else {
      routeRecordStatically(record);
    }
  }

  private void routeRecordStatically(SinkRecord record) {
    String routeField = config.tablesRouteField();

    if (routeField == null) {
      // route to all tables
      config
          .tables()
          .forEach(
              tableName -> {
                writerForTable(tableName, record, false).write(record);
              });

    } else {
      String routeValue = extractRouteValue(record, routeField);
      boolean routed = false;
      if (routeValue != null) {
        for (String tableName : config.tables()) {
          Pattern regex = config.tableConfig(tableName).routeRegex();
          if (regex != null && regex.matcher(routeValue).matches()) {
            writerForTable(tableName, record, false).write(record);
            routed = true;
          }
        }
      }
      if (!routed) {
        logUnrouted(record, routeValue);
      }
    }
  }

  private void routeRecordDynamically(SinkRecord record) {
    String routeField = config.tablesRouteField();
    Preconditions.checkNotNull(routeField, "Route field cannot be null with dynamic routing");

    String routeValue = extractRouteValue(record, routeField);
    if (routeValue != null) {
      String tableName = routeValue.toLowerCase(Locale.ROOT);
      writerForTable(tableName, record, true).write(record);
    } else {
      logUnrouted(record, null);
    }
  }

  private static void logUnrouted(SinkRecord record, String routeValue) {
    if (UNROUTED_LOG.ready()) {
      UNROUTED_LOG.log(
          "Skipped record matching no table, topic {} partition {} offset {}, route value {}",
          record.topic(),
          record.kafkaPartition(),
          record.kafkaOffset(),
          routeValue);
    }
  }

  private String extractRouteValue(SinkRecord record, String routeField) {
    if (config.tablesRouteFieldIsRegex()) {
      if (routePattern == null) {
        routePattern = Pattern.compile(routeField);
      }
      Matcher matcher = routePattern.matcher(record.topic());
      if (matcher.matches()) {
        return matcher.replaceAll(config.tablesRouteFieldRegexReplacement());
      }
      return null;
    }

    if (record.value() == null) {
      return null;
    }
    Object routeValue = RecordUtils.extractFromRecordValue(record.value(), routeField);
    return routeValue == null ? null : routeValue.toString();
  }

  private RecordWriter writerForTable(
      String tableName, SinkRecord sample, boolean ignoreMissingTable) {
    return writers.computeIfAbsent(
        tableName, notUsed -> writerFactory.createWriter(tableName, sample, ignoreMissingTable));
  }
}
