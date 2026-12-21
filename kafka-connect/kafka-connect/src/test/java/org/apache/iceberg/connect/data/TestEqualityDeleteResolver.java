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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SnapshotRef;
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
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class TestEqualityDeleteResolver {

  private static final Schema SCHEMA =
      new Schema(
          ImmutableList.of(
              Types.NestedField.required(1, "id", Types.LongType.get()),
              Types.NestedField.required(2, "data", Types.StringType.get())),
          ImmutableSet.of(1));

  @TempDir File tempDir;

  @Test
  public void testResolvedTableReadsTheSameRowsWithoutEqualityDeletes() throws IOException {
    for (int threads : new int[] {1, 4}) {
      Table table =
          newTable("t" + threads, PartitionSpec.builderFor(SCHEMA).bucket("id", 4).build());
      EqualityDeleteResolver resolver = new EqualityDeleteResolver(threads);

      upsert(table, null, rows(0, 100, "v"));
      List<Record> changes = Lists.newArrayList();
      for (long id = 0; id < 100; id += 3) {
        changes.add(row(id, "u" + id));
      }
      for (long id = 1; id < 100; id += 7) {
        changes.add(new RecordWrapper(row(id, "x"), Operation.DELETE));
      }
      changes.addAll(rows(100, 20, "v"));
      upsert(table, null, changes);
      Map<Long, List<String>> before = readById(table);
      assertThat(liveDeletes(table, FileContent.EQUALITY_DELETES)).isNotEmpty();

      EqualityDeleteResolver.Result result = resolver.resolve(table, null);

      assertThat(result.equalityDeleteFiles()).isGreaterThan(0);
      assertThat(result.deletedRows()).isGreaterThan(0);
      assertThat(readById(table)).isEqualTo(before);
      assertThat(liveDeletes(table, FileContent.EQUALITY_DELETES)).isEmpty();
      assertThat(liveDeletes(table, FileContent.POSITION_DELETES)).isNotEmpty();

      // a commit after resolution still deletes the resolved rows' latest versions
      upsert(table, null, ImmutableList.of(row(0, "w0"), row(3, "w3"), row(5, "w5")));
      before = readById(table);
      resolver.resolve(table, null);
      assertThat(readById(table)).isEqualTo(before);
      assertThat(readById(table).get(0L)).containsExactly("w0");
      assertThat(liveDeletes(table, FileContent.EQUALITY_DELETES)).isEmpty();
      assertThat(Thread.getAllStackTraces().keySet())
          .noneMatch(t -> t.getName().startsWith("iceberg-eq-resolve") && t.isAlive());
    }
  }

  @Test
  public void testResolveOnIngestBranchThenFastForwardMain() throws IOException {
    Table table = newTable("branch", PartitionSpec.unpartitioned());
    EqualityDeleteResolver resolver = new EqualityDeleteResolver(2);
    upsert(table, "ingest", rows(0, 50, "v"));
    upsert(table, "ingest", rows(0, 25, "u"));
    resolver.resolve(table, "ingest");
    table.manageSnapshots().fastForwardBranch(SnapshotRef.MAIN_BRANCH, "ingest").commit();

    table.refresh();
    Map<Long, List<String>> main = readById(table);
    assertThat(main).hasSize(50);
    assertThat(main.get(0L)).containsExactly("u0");
    assertThat(main.get(30L)).containsExactly("v30");
    assertThat(liveDeletes(table, FileContent.EQUALITY_DELETES)).isEmpty();
    // unpartitioned: no empty partition segment in the path (S3-compatible stores reject "//")
    assertThat(liveDeletes(table, FileContent.POSITION_DELETES))
        .isNotEmpty()
        .allSatisfy(
            d -> assertThat(d.location().replaceFirst("^[a-z]+:/+", "/")).doesNotContain("//"));
  }

  @Test
  public void testSecondResolveReadsKeyColumnsFromCache() throws IOException {
    Table table = newTable("cache", PartitionSpec.unpartitioned());
    EqualityDeleteResolver resolver = new EqualityDeleteResolver(2);
    upsert(table, null, rows(0, 100, "v"));
    upsert(table, null, ImmutableList.of(row(10, "u10"), row(200, "v200")));
    EqualityDeleteResolver.Result first = resolver.resolve(table, null);
    assertThat(first.cachedFiles()).isZero();

    // the next commit hits the same old data file: its ids come from the cache
    upsert(table, null, ImmutableList.of(row(20, "u20"), row(300, "v300")));
    Map<Long, List<String>> before = readById(table);
    EqualityDeleteResolver.Result second = resolver.resolve(table, null);

    assertThat(second.cachedFiles()).isGreaterThan(0);
    assertThat(readById(table)).isEqualTo(before);
    assertThat(readById(table).get(20L)).containsExactly("u20");
    assertThat(liveDeletes(table, FileContent.EQUALITY_DELETES)).isEmpty();

    // cache off: same rows, nothing cached
    upsert(table, null, ImmutableList.of(row(30, "u30")));
    before = readById(table);
    EqualityDeleteResolver.Result uncached = new EqualityDeleteResolver(2, 0).resolve(table, null);
    assertThat(uncached.cachedFiles()).isZero();
    assertThat(readById(table)).isEqualTo(before);
  }

  @Test
  public void testDataFileWithoutDeletedKeysInItsBoundsIsSkipped() throws IOException {
    Table table = newTable("bounds", PartitionSpec.unpartitioned());
    EqualityDeleteResolver resolver = new EqualityDeleteResolver(1);
    upsert(table, null, rows(0, 100, "a"));
    upsert(table, null, rows(100, 100, "b"));
    // deleted keys {50, 5000}: their range [50, 5000] overlaps both files, but only the first
    // file holds a deleted key; the second ([100, 199]) is skipped without reading it
    upsert(table, null, ImmutableList.of(row(50, "a50-2"), row(5000, "c")));
    Map<Long, List<String>> before = readById(table);

    EqualityDeleteResolver.Result result = resolver.resolve(table, null);

    assertThat(result.skippedFiles()).isEqualTo(1);
    assertThat(readById(table)).isEqualTo(before);
    assertThat(readById(table).get(50L)).containsExactly("a50-2");
    assertThat(liveDeletes(table, FileContent.EQUALITY_DELETES)).isEmpty();
  }

  @Test
  public void testResultExplainsKeyPathCacheMissesBoundsAndParallelism() throws IOException {
    Table table = newTable("details", PartitionSpec.unpartitioned());
    upsert(table, null, rows(0, 100, "a"));
    upsert(table, null, rows(100, 100, "b"));
    upsert(table, null, ImmutableList.of(row(50, "a50-2"), row(5000, "c")));

    EqualityDeleteResolver.Result first = new EqualityDeleteResolver(2).resolve(table, null);

    EqualityDeleteResolver.Details details = first.details();
    assertThat(details.keyPath()).isEqualTo("long(long)");
    // both targets had key bounds; one held a deleted key and was read, its key column was new
    assertThat(details.boundsChecked()).isEqualTo(2);
    assertThat(details.boundsIneligibleGenericKey()).isZero();
    assertThat(details.cacheMisses()).containsExactly(Map.entry("new", 1L));
    assertThat(details.deleteManifests()).isGreaterThan(0);
    assertThat(details.scanThreads()).isEqualTo(2);
    assertThat(details.scanParallelism()).isGreaterThan(0);
    assertThat(first.toString()).contains("key_path=long(long)", "bounds_checked=2");
    assertThat(first.fileStats())
        .contains(
            "delete_file_load_calls=",
            "open_footer_calls=1",
            "key_column_read_calls=1",
            "membership_scan_calls=1",
            "file_rows_n=1",
            "file_rows_max=100");

    upsert(table, null, ImmutableList.of(row(10, "a10-2")));
    EqualityDeleteResolver.Result uncached = new EqualityDeleteResolver(1, 0).resolve(table, null);
    assertThat(uncached.details().cacheMisses()).containsEntry("disabled", 1L);
    assertThat(uncached.details().scanThreads()).isEqualTo(1);
  }

  @Test
  public void testProgressLinesWhileASlowResolveRuns() throws Exception {
    Table table = newTable("progress", PartitionSpec.builderFor(SCHEMA).bucket("id", 8).build());
    upsert(table, null, rows(0, 200, "v"));
    upsert(table, null, rows(0, 200, "u"));
    Map<Long, List<String>> before = readById(table);
    EqualityDeleteResolver resolver = new EqualityDeleteResolver(2, 0, 20);
    // each target file takes 60 ms: the resolve spans many 20 ms intervals
    resolver.setTargetFileHook(
        () -> {
          try {
            Thread.sleep(60);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        });
    List<String> lines = new CopyOnWriteArrayList<>();
    Consumer<String> listener = lines::add;
    ProgressTicker.addListener(listener);
    EqualityDeleteResolver.Result result;
    try {
      result = resolver.resolve(table, null);
    } finally {
      ProgressTicker.removeListener(listener);
    }

    assertThat(result.deletedRows()).isEqualTo(200);
    assertThat(readById(table)).isEqualTo(before);
    assertThat(lines)
        .anySatisfy(
            line ->
                assertThat(line)
                    .startsWith(
                        "Resolve progress for table " + table.name() + " branch main: phase=scan ")
                    .contains("elapsed_ms=", "delete_files_loaded=8/8", "target_files_done=")
                    .contains("/8 pct=", "skipped=", "rows_scanned=", "rows_deleted=")
                    .contains("position_delete_files=", "files_per_s=", "eta_ms=")
                    .contains("busy_threads=", "/2", " window_ms=", "open_footer_calls=")
                    .contains("key_column_read_calls=", "membership_scan_calls=")
                    .contains("generic_read_scan_calls=", "position_delete_close_calls=")
                    .contains("delete_file_load_calls="));
    // the whole-run line is still logged at the end
    assertThat(result.fileStats()).contains("Resolver per-file stats for table");
    TestProgressTicker.awaitNoTickerThreads();
  }

  @Test
  public void testNothingToResolve() throws IOException {
    Table table = newTable("empty", PartitionSpec.unpartitioned());
    assertThat(new EqualityDeleteResolver(1).resolve(table, null).equalityDeleteFiles()).isZero();
    assertThatThrownBy(() -> new EqualityDeleteResolver(0))
        .isInstanceOf(IllegalArgumentException.class);
  }

  private Table newTable(String name, PartitionSpec spec) {
    return new HadoopTables()
        .create(
            SCHEMA,
            spec,
            ImmutableMap.of("format-version", "2"),
            tempDir.getAbsolutePath() + "/" + name);
  }

  private static Record row(long id, String data) {
    Record record = GenericRecord.create(SCHEMA);
    record.setField("id", id);
    record.setField("data", data);
    return record;
  }

  private static List<Record> rows(int from, int count, String prefix) {
    List<Record> records = Lists.newArrayList();
    for (int id = from; id < from + count; id++) {
      records.add(row(id, prefix + id));
    }
    return records;
  }

  /** One sink commit in upsert mode: data + equality/position deletes in one RowDelta. */
  static void upsert(Table table, String branch, List<Record> records) {
    IcebergSinkConfig config = mock(IcebergSinkConfig.class);
    when(config.tableConfig(any())).thenReturn(mock(TableSinkConfig.class));
    when(config.writeProps()).thenReturn(ImmutableMap.of("write.format.default", "parquet"));
    when(config.upsertModeEnabled()).thenReturn(true);
    when(config.writerCloseThreads()).thenReturn(1);
    TableReference ref = TableReference.of("cat", TableIdentifier.of("t"), UUID.randomUUID());
    try (TaskWriter<Record> writer = RecordUtils.createTableWriter(table, ref, config)) {
      for (Record record : records) {
        writer.write(record);
      }
      WriteResult result = writer.complete();
      RowDelta rowDelta = table.newRowDelta();
      for (DataFile file : result.dataFiles()) {
        rowDelta.addRows(file);
      }
      for (DeleteFile file : result.deleteFiles()) {
        rowDelta.addDeletes(file);
      }
      if (branch != null) {
        rowDelta.toBranch(branch);
      }
      rowDelta.commit();
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  static Map<Long, List<String>> readById(Table table) throws IOException {
    Map<Long, List<String>> byId = Maps.newTreeMap();
    table.refresh();
    try (CloseableIterable<Record> records = IcebergGenerics.read(table).build()) {
      for (Record record : records) {
        byId.computeIfAbsent((Long) record.getField("id"), k -> Lists.newArrayList())
            .add((String) record.getField("data"));
      }
    }
    return byId;
  }

  static List<DeleteFile> liveDeletes(Table table, FileContent content) throws IOException {
    List<DeleteFile> deletes = Lists.newArrayList();
    table.refresh();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      for (FileScanTask task : tasks) {
        task.deletes().stream().filter(d -> d.content() == content).forEach(deletes::add);
      }
    }
    return deletes;
  }
}
