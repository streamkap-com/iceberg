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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.Table;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.connect.events.TableReference;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.TaskWriter;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class IcebergWriter implements RecordWriter {
  private static final Logger LOG = LoggerFactory.getLogger(IcebergWriter.class);

  private final Table table;
  private final TableReference tableReference;
  private final IcebergSinkConfig config;
  private final List<String> keyFieldNames;
  private final List<IcebergWriterResult> writerResults;
  private final TaskStats stats;

  private RecordConverter recordConverter;
  private TaskWriter<Record> writer;

  IcebergWriter(
      Table table,
      TableReference tableReference,
      IcebergSinkConfig config,
      List<String> keyFieldNames) {
    this(table, tableReference, config, keyFieldNames, TaskStats.DISABLED);
  }

  IcebergWriter(
      Table table,
      TableReference tableReference,
      IcebergSinkConfig config,
      List<String> keyFieldNames,
      TaskStats stats) {
    this.stats = stats;
    this.table = table;
    this.tableReference = tableReference;
    this.config = config;
    this.keyFieldNames = keyFieldNames;
    this.writerResults = Lists.newArrayList();
    initNewWriter();
  }

  private void initNewWriter() {
    this.writer =
        RecordUtils.createTableWriter(table, tableReference, config, keyFieldNames, stats);
    this.recordConverter = new RecordConverter(table, config);
  }

  @Override
  public void write(SinkRecord record) {
    try {
      // ignore tombstones...
      if (record.value() == null) {
        stats.tombstone();
      } else {
        boolean timed = stats.isEnabled();
        long start = timed ? System.nanoTime() : 0;
        Record row = convertToRow(record);
        long converted = timed ? System.nanoTime() : 0;

        String cdcField = config.tablesCdcField();
        if (cdcField != null) {
          Operation op = extractCdcOperation(record.value(), cdcField);
          if (op != null) {
            row = new RecordWrapper(row, op);
          }
        }

        writer.write(row);
        if (timed) {
          stats.record(converted - start, System.nanoTime() - converted);
        }
      }
    } catch (Exception e) {
      throw new DataException(
          String.format(
              Locale.ROOT,
              "An error occurred converting record, topic: %s, partition, %d, offset: %d",
              record.topic(),
              record.kafkaPartition(),
              record.kafkaOffset()),
          e);
    }
  }

  static Operation extractCdcOperation(Object recordValue, String cdcField) {
    Object opValue = RecordUtils.extractFromRecordValue(recordValue, cdcField);
    if (opValue == null) {
      return null;
    }

    String opStr = opValue.toString().trim();
    if (opStr.isEmpty()) {
      return null;
    }

    char first = Character.toUpperCase(opStr.charAt(0));
    switch (first) {
      case 'I':
      case 'C': // Debezium uses 'c' for create
      case 'R': // Debezium uses 'r' for read/snapshot
        return Operation.INSERT;
      case 'U':
        return Operation.UPDATE;
      case 'D':
        return Operation.DELETE;
      default:
        return null;
    }
  }

  private Record convertToRow(SinkRecord record) {
    if (!config.evolveSchemaEnabled()) {
      return recordConverter.convert(record.value());
    }

    SchemaUpdate.Consumer updates = new SchemaUpdate.Consumer();
    Record row = recordConverter.convert(record.value(), updates);

    if (!updates.empty()) {
      // complete the current file
      flush("schema change");
      // apply the schema updates, this will refresh the table
      SchemaUtils.applySchemaUpdates(table, updates);
      // initialize a new writer with the new schema
      initNewWriter();
      // convert the row again, this time using the new table schema
      row = recordConverter.convert(record.value(), null);
    }

    return row;
  }

  private void flush(String reason) {
    WriteResult writeResult;
    long start = System.nanoTime();
    try {
      writeResult = writer.complete();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    long closeNanos = System.nanoTime() - start;
    stats.close().time(TaskStats.TABLE_WRITER_CLOSE, closeNanos);
    logClose(reason, writeResult, closeNanos / 1_000_000);

    writerResults.add(
        new IcebergWriterResult(
            tableReference,
            Arrays.asList(writeResult.dataFiles()),
            Arrays.asList(writeResult.deleteFiles()),
            table.spec().partitionType()));
  }

  @Override
  public List<IcebergWriterResult> complete() {
    flush("commit");

    List<IcebergWriterResult> result = Lists.newArrayList(writerResults);
    writerResults.clear();

    return result;
  }

  @Override
  public void close() {
    long start = System.nanoTime();
    try {
      writer.close();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    // revoke or stop: open files are closed (uploaded) and never committed
    BaseDeltaTaskWriter delta = deltaWriter();
    LOG.info(
        "Closed writer for table {} on revoke or stop in {} ms: {} partition(s) on {} thread(s), inserts/updates/deletes {}, its files are discarded uncommitted",
        tableReference.identifier(),
        (System.nanoTime() - start) / 1_000_000,
        delta == null ? null : delta.closedPartitions(),
        delta == null ? null : delta.closeThreadsUsed(),
        delta == null ? null : delta.operationCounts());
  }

  @Override
  public int openPartitions() {
    BaseDeltaTaskWriter delta = deltaWriter();
    return delta == null ? 1 : delta.openPartitions();
  }

  private BaseDeltaTaskWriter deltaWriter() {
    return writer instanceof BaseDeltaTaskWriter ? (BaseDeltaTaskWriter) writer : null;
  }

  /** One line per writer close: how long, how many partitions and files, what was written. */
  private void logClose(String reason, WriteResult result, long closeMs) {
    BaseDeltaTaskWriter delta = deltaWriter();
    long dataRows = 0;
    long dataBytes = 0;
    long eqFiles = 0;
    long eqRows = 0;
    long posFiles = 0;
    long posRows = 0;
    for (DataFile file : result.dataFiles()) {
      dataRows += file.recordCount();
      dataBytes += file.fileSizeInBytes();
    }
    for (DeleteFile file : result.deleteFiles()) {
      if (file.content() == FileContent.EQUALITY_DELETES) {
        eqFiles++;
        eqRows += file.recordCount();
      } else {
        posFiles++;
        posRows += file.recordCount();
      }
    }
    LOG.info(
        "Closed writer for table {} on {} in {} ms: {} partition(s) on {} thread(s), {} data file(s) {} rows {} bytes, {} equality-delete file(s) {} rows, {} position-delete file(s) {} rows, inserts/updates/deletes {}",
        tableReference.identifier(),
        reason,
        closeMs,
        delta == null ? null : delta.closedPartitions(),
        delta == null ? null : delta.closeThreadsUsed(),
        result.dataFiles().length,
        dataRows,
        dataBytes,
        eqFiles,
        eqRows,
        posFiles,
        posRows,
        delta == null ? null : delta.operationCounts());
  }
}
