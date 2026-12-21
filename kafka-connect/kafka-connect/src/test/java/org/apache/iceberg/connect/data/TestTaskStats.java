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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.connect.TableSinkConfig;
import org.apache.iceberg.connect.events.TableReference;
import org.apache.iceberg.connect.streamkap.ProgressTicker;
import org.apache.iceberg.connect.streamkap.TestProgressTicker;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.TaskWriter;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class TestTaskStats {

  private static final Schema SCHEMA =
      new Schema(
          ImmutableList.of(
              Types.NestedField.required(1, "id", Types.LongType.get()),
              Types.NestedField.optional(2, "data", Types.StringType.get())),
          ImmutableSet.of(1));

  @TempDir File tempDir;

  @Test
  public void testFileClosesAreTimedByTypeAndFilesStayReadable() throws IOException {
    Table table =
        new HadoopTables()
            .create(
                SCHEMA,
                PartitionSpec.unpartitioned(),
                ImmutableMap.of("format-version", "2"),
                tempDir.getAbsolutePath() + "/t");
    IcebergSinkConfig config = config(60_000);
    TaskStats stats = TaskStats.create(config);
    assertThat(stats.isEnabled()).isTrue();

    commit(table, config, stats, ImmutableList.of(row(1, "a"), row(2, "b")));
    String first = stats.close().flush();
    // the first commit: one data file, the upsert's own equality delete
    assertThat(first)
        .contains("file close stats:", "data_file_close_calls=1", "data_files=1")
        .contains("equality_delete_file_close_calls=1", "equality_delete_files=1")
        .contains("position_delete_file_close_calls=0", "position_delete_files=0")
        .doesNotContain("data_bytes=0");

    // update in the same writer: a position delete
    commit(table, config, stats, ImmutableList.of(row(3, "c"), row(3, "c2")));
    assertThat(stats.close().flush())
        .contains("position_delete_file_close_calls=1", "position_delete_files=1");

    List<String> rows = Lists.newArrayList();
    try (CloseableIterable<Record> records = IcebergGenerics.read(table).build()) {
      records.forEach(r -> rows.add(r.getField("id") + "=" + r.getField("data")));
    }
    assertThat(rows).containsExactlyInAnyOrder("1=a", "2=b", "3=c2");
  }

  @Test
  public void testWriteStatsPerBatch() {
    TaskStats stats = TaskStats.create(config(60_000));
    stats.record(1_000_000, 2_000_000);
    stats.tombstone();
    stats.endBatch(10, 5_000_000, 1, 3);
    stats.endBatch(10, 5_000_000, 1, 4);
    assertThat(stats.write().flush())
        .contains("put_calls=2", "records=20", "tombstones=1")
        .contains("partitions_opened=4", "open_table_writers=1", "open_partitions=4")
        .contains("open_files=0", "heap_used_mb=", "heap_max_mb=");
  }

  @Test
  public void testDisabledByZeroInterval() throws InterruptedException {
    assertThat(TaskStats.create(config(0))).isSameAs(TaskStats.DISABLED);
    try (ProgressTicker ticker = TaskStats.DISABLED.closeProgress("commit", 3, 9)) {
      assertThat(ticker.isRunning()).isFalse();
    }
    TestProgressTicker.awaitNoTickerThreads();
  }

  @Test
  public void testCloseProgressWhileWritersClose() throws InterruptedException {
    TaskStats stats = TaskStats.create(config(10));
    stats.fileCreated(1_000_000);
    stats.fileCreated(1_000_000);
    List<String> lines = new CopyOnWriteArrayList<>();
    Consumer<String> listener = lines::add;
    ProgressTicker.addListener(listener);
    try (ProgressTicker ticker = stats.closeProgress("revoke", 3, 9)) {
      stats.tableWriterClosed();
      stats.fileClosed(TaskStats.DATA_FILE_CLOSE, "data", 100, 4_000_000);
      long deadline = System.nanoTime() + 10_000_000_000L;
      while (lines.stream().noneMatch(l -> l.contains("data_file_close_calls=1"))
          && System.nanoTime() < deadline) {
        Thread.sleep(5);
      }
    } finally {
      ProgressTicker.removeListener(listener);
    }
    assertThat(lines)
        .anySatisfy(
            line ->
                assertThat(line)
                    .startsWith("Task close progress: task=c-0 reason=revoke elapsed_ms=")
                    .contains("table_writers_closed=1/3", "partitions=9", "files_closed=1/2")
                    .contains("bytes_closed=100", "files_per_s=", "heap_used_mb=", "heap_max_mb=")
                    .contains(
                        " window_ms=", "data_file_close_calls=1", "data_file_close_max_ms=4.000")
                    .contains("equality_delete_file_close_calls=0")
                    .contains("position_delete_file_close_calls=0", "file_create_calls=0"));
    // the per-commit close line still counts it
    assertThat(stats.close().flush()).contains("data_file_close_calls=1", "file_create_calls=2");
    TestProgressTicker.awaitNoTickerThreads();
  }

  private static IcebergSinkConfig config(long statsIntervalMs) {
    IcebergSinkConfig config = mock(IcebergSinkConfig.class);
    when(config.tableConfig(any())).thenReturn(mock(TableSinkConfig.class));
    when(config.writeProps()).thenReturn(ImmutableMap.of("write.format.default", "parquet"));
    when(config.upsertModeEnabled()).thenReturn(true);
    when(config.writerCloseThreads()).thenReturn(1);
    when(config.statsLogIntervalMs()).thenReturn(statsIntervalMs);
    when(config.connectorName()).thenReturn("c");
    when(config.taskId()).thenReturn("0");
    return config;
  }

  private static void commit(
      Table table, IcebergSinkConfig config, TaskStats stats, List<Record> records)
      throws IOException {
    TableReference ref = TableReference.of("cat", TableIdentifier.of("t"), UUID.randomUUID());
    WriteResult result;
    try (TaskWriter<Record> writer =
        RecordUtils.createTableWriter(table, ref, config, null, stats)) {
      for (Record record : records) {
        writer.write(record);
      }
      result = writer.complete();
    }
    RowDelta rowDelta = table.newRowDelta();
    for (DataFile file : result.dataFiles()) {
      rowDelta.addRows(file);
    }
    for (DeleteFile file : result.deleteFiles()) {
      rowDelta.addDeletes(file);
    }
    rowDelta.commit();
  }

  private static Record row(long id, String data) {
    Record record = GenericRecord.create(SCHEMA);
    record.setField("id", id);
    record.setField("data", data);
    return record;
  }
}
