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
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.actions.RewriteFileGroup;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.connect.TableSinkConfig;
import org.apache.iceberg.connect.events.TableReference;
import org.apache.iceberg.connect.streamkap.ProgressTicker;
import org.apache.iceberg.connect.streamkap.TestProgressTicker;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.TaskWriter;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.SnapshotUtil;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class TestTableCompactor {

  private static final Schema SCHEMA =
      new Schema(
          ImmutableList.of(
              Types.NestedField.required(1, "id", Types.LongType.get()),
              Types.NestedField.required(2, "data", Types.StringType.get()),
              Types.NestedField.required(3, "id2", Types.LongType.get())),
          ImmutableSet.of(1, 3));

  @TempDir File tempDir;

  private Table table;
  private IcebergSinkConfig config;

  @BeforeEach
  public void before() {
    HadoopTables tables = new HadoopTables();
    table =
        tables.create(
            SCHEMA,
            PartitionSpec.unpartitioned(),
            ImmutableMap.of(),
            tempDir.getAbsolutePath() + "/test_table");

    config = mock(IcebergSinkConfig.class);
    when(config.tableConfig(any())).thenReturn(mock(TableSinkConfig.class));
    when(config.writeProps()).thenReturn(ImmutableMap.of("write.format.default", "parquet"));
  }

  @Test
  public void testCompactSmallFiles() throws IOException {
    // Write multiple small batches to create several small files
    int numBatches = 5;
    int recordsPerBatch = 10;
    int totalRecords = numBatches * recordsPerBatch;

    for (int batch = 0; batch < numBatches; batch++) {
      writeRecords(batch * recordsPerBatch, recordsPerBatch);
    }

    // Verify we have multiple data files
    List<FileScanTask> filesBefore = scanFiles();
    assertThat(filesBefore).hasSize(numBatches);

    // Run compaction with a large target size so all files get merged
    TableCompactor compactor = new TableCompactor(512 * 1024 * 1024, 2, 100);
    TableCompactor.CompactionResult result = compactor.compact(table, null);

    assertThat(result.hasChanges()).isTrue();
    assertThat(result.filesRemoved()).isEqualTo(numBatches);
    assertThat(result.filesAdded()).isEqualTo(1);

    // Verify data is preserved
    List<FileScanTask> filesAfter = scanFiles();
    assertThat(filesAfter).hasSize(1);

    int recordCount = countRecords();
    assertThat(recordCount).isEqualTo(totalRecords);
  }

  @Test
  public void testSkipCompactionBelowThreshold() {
    // Write only 2 small files
    writeRecords(0, 10);
    writeRecords(10, 10);

    // Compactor requires at least 5 small files
    TableCompactor compactor = new TableCompactor(512 * 1024 * 1024, 5, 100);
    TableCompactor.CompactionResult result = compactor.compact(table, null);

    assertThat(result.hasChanges()).isFalse();
  }

  @Test
  public void testNoCompactionWhenNoSmallFiles() {
    // Write a single file — it's small but below min threshold of 2
    writeRecords(0, 10);

    TableCompactor compactor = new TableCompactor(512 * 1024 * 1024, 2, 100);
    TableCompactor.CompactionResult result = compactor.compact(table, null);

    assertThat(result.hasChanges()).isFalse();
  }

  @Test
  public void testMaxFilesPerCompaction() throws IOException {
    // Write 10 small files
    for (int i = 0; i < 10; i++) {
      writeRecords(i * 5, 5);
    }

    // Limit compaction to 5 files at a time
    TableCompactor compactor = new TableCompactor(512 * 1024 * 1024, 2, 5);
    TableCompactor.CompactionResult result = compactor.compact(table, null);

    assertThat(result.hasChanges()).isTrue();
    // Should have compacted at most 5 files
    assertThat(result.filesRemoved()).isLessThanOrEqualTo(5);

    // Total records should be preserved
    int recordCount = countRecords();
    assertThat(recordCount).isEqualTo(50);
  }

  @Test
  public void testCompactionPreservesData() throws IOException {
    // Write specific records and verify they survive compaction
    List<Record> expectedRecords = Lists.newArrayList();
    for (int batch = 0; batch < 3; batch++) {
      List<Record> batchRecords = createRecords(batch * 100, 100);
      expectedRecords.addAll(batchRecords);
      writeRecordList(batchRecords);
    }

    TableCompactor compactor = new TableCompactor(512 * 1024 * 1024, 2, 100);
    compactor.compact(table, null);

    // Read back all records and verify count
    int recordCount = countRecords();
    assertThat(recordCount).isEqualTo(300);
  }

  @Test
  public void testCompactPartitionedTable() throws IOException {
    // Create a partitioned table
    HadoopTables tables = new HadoopTables();
    PartitionSpec partSpec = PartitionSpec.builderFor(SCHEMA).identity("data").build();
    Table partTable =
        tables.create(
            SCHEMA, partSpec, ImmutableMap.of(), tempDir.getAbsolutePath() + "/partitioned_table");

    // Write files across multiple partitions — each batch writes to a different partition value
    for (int batch = 0; batch < 6; batch++) {
      String partValue = "part-" + (batch % 3); // 3 distinct partitions, 2 files each
      List<Record> records = Lists.newArrayList();
      for (int i = 0; i < 5; i++) {
        Record record = GenericRecord.create(SCHEMA);
        record.setField("id", (long) (batch * 5 + i));
        record.setField("data", partValue);
        record.setField("id2", (long) i);
        records.add(record);
      }
      TableReference tableRef =
          TableReference.of("test_catalog", TableIdentifier.of("part_table"), UUID.randomUUID());
      try (TaskWriter<Record> writer = RecordUtils.createTableWriter(partTable, tableRef, config)) {
        for (Record record : records) {
          writer.write(record);
        }
        WriteResult result = writer.complete();
        org.apache.iceberg.AppendFiles append = partTable.newAppend();
        for (DataFile dataFile : result.dataFiles()) {
          append.appendFile(dataFile);
        }
        append.commit();
      }
    }

    // Verify we have 6 files (2 per partition)
    List<FileScanTask> filesBefore = Lists.newArrayList();
    try (CloseableIterable<FileScanTask> tasks = partTable.newScan().planFiles()) {
      tasks.forEach(filesBefore::add);
    }
    assertThat(filesBefore).hasSize(6);

    // Compact — should merge 2 files into 1 for each of the 3 partitions
    TableCompactor compactor = new TableCompactor(512 * 1024 * 1024, 2, 100);
    TableCompactor.CompactionResult result = compactor.compact(partTable, null);

    assertThat(result.hasChanges()).isTrue();
    assertThat(result.filesRemoved()).isEqualTo(6);
    assertThat(result.filesAdded()).isEqualTo(3); // one file per partition

    // Verify all records preserved
    int recordCount = 0;
    try (CloseableIterable<Record> records = IcebergGenerics.read(partTable).build()) {
      for (Record ignored : records) {
        recordCount++;
      }
    }
    assertThat(recordCount).isEqualTo(30);
  }

  @Test
  public void testCompactWithSnapshotExpiration() throws IOException {
    // Write 5 batches — creates 5 snapshots + 5 data files
    for (int i = 0; i < 5; i++) {
      writeRecords(i * 10, 10);
    }

    // Verify we have 5 snapshots
    int snapshotsBefore = 0;
    for (org.apache.iceberg.Snapshot ignored : table.snapshots()) {
      snapshotsBefore++;
    }
    assertThat(snapshotsBefore).isEqualTo(5);

    // Compact with expiration enabled, retain only last 1 snapshot
    TableCompactor compactor = new TableCompactor(512 * 1024 * 1024, 2, 100, true, 1);
    TableCompactor.CompactionResult result = compactor.compact(table, null);

    assertThat(result.hasChanges()).isTrue();
    assertThat(result.filesRemoved()).isEqualTo(5);
    assertThat(result.filesAdded()).isEqualTo(1);
    assertThat(result.snapshotsExpired()).isGreaterThan(0);

    // After expiration, should have fewer snapshots
    table.refresh();
    int snapshotsAfter = 0;
    for (org.apache.iceberg.Snapshot ignored : table.snapshots()) {
      snapshotsAfter++;
    }
    assertThat(snapshotsAfter).isLessThan(snapshotsBefore);

    // Verify data is still intact
    int recordCount = countRecords();
    assertThat(recordCount).isEqualTo(50);

    // Verify old data files are cleaned up from disk
    List<FileScanTask> filesAfter = scanFiles();
    assertThat(filesAfter).hasSize(1);
  }

  @Test
  public void testPlanSmallFiles() {
    // Write 3 small files
    writeRecords(0, 10);
    writeRecords(10, 10);
    writeRecords(20, 10);

    // These files are all well under 128MB: one group of 3 once min-small-files is met
    TableCompactor compactor = new TableCompactor(128 * 1024 * 1024, 2, 100);
    List<RewriteFileGroup> groups = compactor.plan(table, null).groups();
    assertThat(groups).hasSize(1);
    assertThat(groups.get(0).fileScanTasks()).hasSize(3);

    // Below min-small-files and no deletes: nothing to rewrite
    assertThat(new TableCompactor(128 * 1024 * 1024, 5, 100).plan(table, null).groups()).isEmpty();
  }

  @Test
  public void testCompactAppliesPositionDeleteFromSameCommit() throws IOException {
    upsertCommit(ImmutableList.of(row(1, "a"), row(2, "b"), row(3, "c")));
    // Insert then delete key 10 in one commit: the delete is a POSITION delete on the new file
    upsertCommit(
        ImmutableList.of(
            row(4, "d"), row(10, "ghost"), new RecordWrapper(row(10, "ghost"), Operation.DELETE)));
    assertThat(deleteFiles(FileContent.POSITION_DELETES)).isNotEmpty();
    assertThat(readById()).doesNotContainKey(10L).hasSize(4);

    TableCompactor.CompactionResult result =
        new TableCompactor(512 * 1024 * 1024, 2, 100).compact(table, null);

    assertThat(result.filesRemoved()).isEqualTo(2);
    assertThat(readById()).doesNotContainKey(10L).hasSize(4);
  }

  @Test
  public void testCompactKeepsLatestVersionAfterUpdatesInSameCommit() throws IOException {
    upsertCommit(ImmutableList.of(row(1, "a"), row(2, "b")));
    // Upsert key 10 three times in one commit: the two older versions are POSITION-deleted
    upsertCommit(ImmutableList.of(row(10, "v1"), row(10, "v2"), row(10, "v3")));
    assertThat(readById().get(10L)).containsExactly("v3");

    new TableCompactor(512 * 1024 * 1024, 2, 100).compact(table, null);

    assertThat(readById().get(10L)).containsExactly("v3");
    assertThat(readById()).hasSize(3);
  }

  @Test
  public void testCompactAppliesEqualityDeletesAcrossCommits() throws IOException {
    upsertCommit(ImmutableList.of(row(1, "a"), row(2, "b"), row(3, "c"), row(4, "d")));
    // Later commit: update key 2, delete key 3 → EQUALITY deletes against the first file
    upsertCommit(ImmutableList.of(row(2, "b2"), new RecordWrapper(row(3, "c"), Operation.DELETE)));
    assertThat(deleteFiles(FileContent.EQUALITY_DELETES)).isNotEmpty();

    new TableCompactor(512 * 1024 * 1024, 2, 100).compact(table, null);

    assertThat(readById())
        .containsOnlyKeys(1L, 2L, 4L)
        .containsEntry(1L, List.of("a"))
        .containsEntry(2L, List.of("b2"))
        .containsEntry(4L, List.of("d"));
  }

  @Test
  public void testFullSizeFileWithEqualityDeletesIsRewritten() throws IOException {
    upsertCommit(rows(0, 200));
    long fileSize = scanFiles().get(0).file().fileSizeInBytes();
    upsertCommit(ImmutableList.of(delete(1, "v1"), delete(2, "v2"), delete(3, "v3")));
    assertThat(TableCompactor.equalityDeleteRecords(scanFiles().get(0))).isEqualTo(3);

    // The file is target-sized: the old size-only selection never touched it
    TableCompactor belowThreshold =
        new TableCompactor(fileSize, 5, 100, false, 1, 4, 1000, Long.MAX_VALUE);
    assertThat(belowThreshold.plan(table, null).groups()).isEmpty();

    TableCompactor compactor =
        new TableCompactor(fileSize, 5, 100, false, 1, 3, 1000, Long.MAX_VALUE);
    TableCompactor.CompactionResult result = compactor.compact(table, null);

    assertThat(result.filesRemoved()).isEqualTo(1);
    // the rewrite drops the 3-row delete; the sweep drops the upsert insert's own key delete,
    // which no older data file ever needed
    assertThat(result.deleteFilesRemoved()).isEqualTo(2);
    assertThat(readById()).hasSize(197).doesNotContainKeys(1L, 2L, 3L);
    assertNoAppliedEqualityDeletes(table, null);
    assertThat(liveDeleteFiles(table, table.currentSnapshot())).isEmpty();
  }

  @Test
  public void testSingleFileWithDeletesIsRewritten() throws IOException {
    upsertCommit(rows(0, 10));
    upsertCommit(ImmutableList.of(delete(4, "v4"), delete(7, "v7")));
    assertThat(scanFiles()).hasSize(1);

    TableCompactor compactor =
        new TableCompactor(512 * 1024 * 1024, 2, 100, false, 1, 1, 1000, Long.MAX_VALUE);
    TableCompactor.CompactionResult result = compactor.compact(table, null);

    assertThat(result.filesRemoved()).isEqualTo(1);
    assertThat(readById()).hasSize(8).doesNotContainKeys(4L, 7L);
    assertNoAppliedEqualityDeletes(table, null);
    assertThat(liveDeleteFiles(table, table.currentSnapshot())).isEmpty();
  }

  @Test
  public void testDeletesCommittedAfterPlanStillApply() throws IOException {
    upsertCommit(rows(0, 10));
    upsertCommit(ImmutableList.of(row(2, "b2"), delete(3, "v3")));

    TableCompactor compactor =
        new TableCompactor(512 * 1024 * 1024, 2, 100, false, 1, 1, 1000, Long.MAX_VALUE);
    TableCompactor.CompactionPlan plan = compactor.plan(table, null);
    long startSequence = plan.startSnapshot().sequenceNumber();
    assertThat(plan.groups()).hasSize(1);
    assertThat(plan.danglingDeletes()).isNotEmpty();

    // A sink commit lands between plan and commit: equality deletes for rewritten files
    upsertCommit(ImmutableList.of(delete(5, "v5"), row(6, "f2"), row(2, "b3")));
    compactor.execute(table, null, plan);
    compactor.removeDanglingDeletes(table, null);

    Map<Long, List<String>> byId = readById();
    assertThat(byId).doesNotContainKeys(3L, 5L).hasSize(8);
    assertThat(byId).containsEntry(2L, List.of("b3")).containsEntry(6L, List.of("f2"));
    assertThat(byId.values()).allSatisfy(versions -> assertThat(versions).hasSize(1));

    // Deletes at or below the starting sequence number are gone; the later ones remain
    List<DeleteFile> live = liveDeleteFiles(table, table.currentSnapshot());
    assertThat(live).isNotEmpty();
    assertThat(live)
        .allSatisfy(d -> assertThat(d.dataSequenceNumber()).isGreaterThan(startSequence));
  }

  @Test
  public void testParallelCompactionMatchesSerialAndLeavesNoThreads() throws IOException {
    PartitionSpec bucketSpec = PartitionSpec.builderFor(SCHEMA).bucket("id", 8).build();
    Map<Integer, TableCompactor.CompactionResult> results = Maps.newHashMap();
    Map<Integer, Map<Long, List<String>>> rowsAfter = Maps.newHashMap();
    for (int threads : new int[] {1, 4}) {
      Table bucketed =
          new HadoopTables()
              .create(
                  SCHEMA,
                  bucketSpec,
                  ImmutableMap.of(),
                  tempDir.getAbsolutePath() + "/bucketed_" + threads);
      upsertCommit(bucketed, null, rows(0, 200), ImmutableMap.of());
      List<Record> changes = Lists.newArrayList();
      for (long id = 0; id < 200; id += 3) {
        changes.add(row(id, "u" + id));
      }
      for (long id = 1; id < 200; id += 7) {
        changes.add(delete(id, "v" + id));
      }
      upsertCommit(bucketed, null, changes, ImmutableMap.of());
      upsertCommit(bucketed, null, rows(200, 40), ImmutableMap.of());
      Map<Long, List<String>> before = readById(bucketed, "main");

      TableCompactor compactor =
          new TableCompactor(512 * 1024 * 1024, 2, 100, false, 1, 1, 1000, Long.MAX_VALUE, threads);
      results.put(threads, compactor.compact(bucketed, null));
      rowsAfter.put(threads, readById(bucketed, "main"));

      assertThat(rowsAfter.get(threads)).isEqualTo(before);
      assertNoAppliedEqualityDeletes(bucketed, null);
      assertThat(liveDeleteFiles(bucketed, bucketed.currentSnapshot())).isEmpty();
    }

    assertThat(results.get(4).filesAdded()).isEqualTo(results.get(1).filesAdded());
    assertThat(results.get(4).filesRemoved()).isEqualTo(results.get(1).filesRemoved());
    assertThat(rowsAfter.get(4)).isEqualTo(rowsAfter.get(1));
    assertThat(Thread.getAllStackTraces().keySet())
        .noneMatch(thread -> thread.getName().startsWith("iceberg-compact") && thread.isAlive());
  }

  @Test
  public void testCompactionThreadsMustBePositive() {
    assertThatThrownBy(
            () ->
                new TableCompactor(512 * 1024 * 1024, 2, 100, false, 1, 1, 1000, Long.MAX_VALUE, 0))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("compaction threads");
  }

  @Test
  public void testRowsCorrectAcrossUpdateChainsAndDeletes() throws IOException {
    TableCompactor compactor =
        new TableCompactor(512 * 1024 * 1024, 2, 100, false, 1, 1, 1000, Long.MAX_VALUE);
    upsertCommit(rows(1, 6));
    upsertCommit(ImmutableList.of(row(1, "a2"), delete(2, "v2"), row(7, "g")));
    upsertCommit(ImmutableList.of(row(1, "a3"), row(2, "b-new"), delete(3, "v3")));
    // insert+delete of 8 and two updates of 4 inside one commit: position deletes
    upsertCommit(ImmutableList.of(row(8, "h"), delete(8, "h"), row(4, "d2"), row(4, "d3")));
    Map<Long, List<String>> expected =
        ImmutableMap.of(
            1L, List.of("a3"),
            2L, List.of("b-new"),
            4L, List.of("d3"),
            5L, List.of("v5"),
            6L, List.of("v6"),
            7L, List.of("g"));
    assertThat(readById()).isEqualTo(expected);

    assertThat(compactor.compact(table, null).hasChanges()).isTrue();
    assertThat(readById()).isEqualTo(expected);
    assertNoAppliedEqualityDeletes(table, null);

    // Deletes after a compaction must hit the compacted rows, with no resurrection
    upsertCommit(ImmutableList.of(delete(1, "a3"), row(5, "e2"), row(3, "c-back")));
    Map<Long, List<String>> expectedAfter =
        ImmutableMap.of(
            2L, List.of("b-new"),
            3L, List.of("c-back"),
            4L, List.of("d3"),
            5L, List.of("e2"),
            6L, List.of("v6"),
            7L, List.of("g"));
    assertThat(readById()).isEqualTo(expectedAfter);

    assertThat(compactor.compact(table, null).hasChanges()).isTrue();
    assertThat(readById()).isEqualTo(expectedAfter);
    assertNoAppliedEqualityDeletes(table, null);
    assertThat(liveDeleteFiles(table, table.currentSnapshot())).isEmpty();
  }

  @Test
  public void testCompactsConfiguredBranch() throws IOException {
    upsertCommit(rows(0, 5));
    long mainSnapshotId = table.currentSnapshot().snapshotId();
    table.manageSnapshots().createBranch("b1", mainSnapshotId).commit();
    upsertCommit(table, "b1", ImmutableList.of(row(1, "b1-1"), delete(2, "v2")), Map.of());
    upsertCommit(table, "b1", ImmutableList.of(row(1, "b1-2"), row(9, "new")), Map.of());

    TableCompactor compactor =
        new TableCompactor(512 * 1024 * 1024, 2, 100, false, 1, 1, 1000, Long.MAX_VALUE);
    TableCompactor.CompactionResult result = compactor.compact(table, "b1");

    assertThat(result.filesRemoved()).isEqualTo(3);
    table.refresh();
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(mainSnapshotId);
    assertThat(readById(table, "main")).hasSize(5).containsEntry(1L, List.of("v1"));
    assertThat(readById(table, "b1"))
        .containsOnlyKeys(0L, 1L, 3L, 4L, 9L)
        .containsEntry(1L, List.of("b1-2"));
    assertNoAppliedEqualityDeletes(table, "b1");
    assertThat(table.snapshot("b1").operation()).isEqualTo("replace");
  }

  @Test
  public void testExpiresSnapshotsWhenNothingToCompact() throws IOException {
    for (int batch = 0; batch < 3; batch++) {
      writeRecords(batch * 10, 10);
    }
    long headBefore = table.currentSnapshot().snapshotId();

    // 3 small files, below min-small-files 100, no deletes: no rewrite, no sweep
    TableCompactor compactor =
        new TableCompactor(512 * 1024 * 1024, 100, 100, true, 1, 50_000, 1000, Long.MAX_VALUE);
    TableCompactor.CompactionResult result = compactor.compact(table, null);

    assertThat(result.filesRemoved()).isZero();
    assertThat(result.deleteFilesRemoved()).isZero();
    assertThat(result.snapshotsExpired()).isEqualTo(2);
    assertThat(result.hasChanges()).isTrue();
    table.refresh();
    assertThat(table.snapshots()).hasSize(1);
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(headBefore);
    assertThat(countRecords()).isEqualTo(30);
  }

  @Test
  public void testCompactionAndExpiryProgressLines() throws Exception {
    for (int batch = 0; batch < 5; batch++) {
      writeRecords(batch * 10, 10);
    }
    // every data file read and every expired file delete takes 30 ms: both span many intervals
    Table slow = spy(table);
    doReturn(new SlowFileIO(table.io(), 30)).when(slow).io();
    TableCompactor compactor =
        new TableCompactor(512 * 1024 * 1024, 2, 100, true, 1, 50_000, 1000, Long.MAX_VALUE)
            .withProgressInterval(10);
    List<String> lines = new CopyOnWriteArrayList<>();
    Consumer<String> listener = lines::add;
    ProgressTicker.addListener(listener);
    TableCompactor.CompactionResult result;
    try {
      result = compactor.compact(slow, null);
    } finally {
      ProgressTicker.removeListener(listener);
    }

    assertThat(result.filesRemoved()).isEqualTo(5);
    assertThat(result.snapshotsExpired()).isEqualTo(5);
    assertThat(countRecords()).isEqualTo(50);
    assertThat(lines)
        .anySatisfy(
            line ->
                assertThat(line)
                    .startsWith("Compaction progress for table " + table.name() + " branch null: ")
                    .contains("phase=rewrite", "elapsed_ms=", "groups_done=0/1")
                    .contains("files_rewritten=", "/5 bytes_in=", "files_out=", "bytes_out=")
                    .contains("delete_files_removed=0", "files_per_s=", "eta_ms=")
                    .contains("busy_threads=1", " window_ms=", "rewrite_group_calls=")
                    .contains("file_open_footer_calls=", "file_read_filter_write_calls=")
                    .contains("writer_close_calls="));
    assertThat(lines)
        .anySatisfy(
            line ->
                assertThat(line)
                    .startsWith("Snapshot expiry progress for table " + table.name() + ": ")
                    .contains("phase=commit_and_delete_files", "elapsed_ms=")
                    .contains("snapshots_expired=5", "files_deleted="));
    // during expiry the expiry line alone reports
    assertThat(lines)
        .noneMatch(line -> line.startsWith("Compaction progress") && line.contains("phase=expire"));
    assertThat(compactor.phase()).isEqualTo("idle");
    TestProgressTicker.awaitNoTickerThreads();
  }

  /** Delegates to a real FileIO, sleeping before every read open and every delete. */
  private static class SlowFileIO implements FileIO {
    private final FileIO delegate;
    private final long sleepMs;

    SlowFileIO(FileIO delegate, long sleepMs) {
      this.delegate = delegate;
      this.sleepMs = sleepMs;
    }

    private void pause() {
      try {
        Thread.sleep(sleepMs);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }

    @Override
    public InputFile newInputFile(String path) {
      pause();
      return delegate.newInputFile(path);
    }

    @Override
    public OutputFile newOutputFile(String path) {
      return delegate.newOutputFile(path);
    }

    @Override
    public void deleteFile(String path) {
      pause();
      delegate.deleteFile(path);
    }

    @Override
    public Map<String, String> properties() {
      return delegate.properties();
    }
  }

  @Test
  public void testCompactWithoutExpiryThenExpireSeparately() throws IOException {
    for (int batch = 0; batch < 3; batch++) {
      writeRecords(batch * 10, 10);
    }
    long headBefore = table.currentSnapshot().snapshotId();
    TableCompactor compactor =
        new TableCompactor(512 * 1024 * 1024, 100, 100, true, 1, 50_000, 1000, Long.MAX_VALUE);

    // expiry configured, but the caller expires elsewhere
    TableCompactor.CompactionResult result = compactor.compact(table, null, false);
    assertThat(result.snapshotsExpired()).isZero();
    table.refresh();
    assertThat(table.snapshots()).hasSize(3);

    assertThat(compactor.expire(table, null)).isEqualTo(2);
    table.refresh();
    assertThat(table.snapshots()).hasSize(1);
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(headBefore);
    assertThat(countRecords()).isEqualTo(30);
  }

  @Test
  public void testExpiryKeepsTheChainFromMainToTheWriteBranch() throws IOException {
    upsertCommit(table, null, rows(0, 10), Map.of());
    long mainHead = table.currentSnapshot().snapshotId();
    table.manageSnapshots().createBranch("streamkap-ingest", mainHead).commit();
    // three sink commits on the write branch whose resolves failed: main stays behind
    upsertCommit(table, "streamkap-ingest", ImmutableList.of(row(1, "a2")), Map.of());
    upsertCommit(table, "streamkap-ingest", ImmutableList.of(row(2, "b2")), Map.of());
    upsertCommit(table, "streamkap-ingest", ImmutableList.of(row(3, "c2")), Map.of());
    table.refresh();
    long ingestHead = table.snapshot("streamkap-ingest").snapshotId();

    TableCompactor compactor =
        new TableCompactor(512 * 1024 * 1024, 100, 100, true, 1, 50_000, 1000, Long.MAX_VALUE);
    compactor.expire(table, "streamkap-ingest");
    table.refresh();

    // main can still fast-forward along the write branch's ancestry
    assertThat(SnapshotUtil.isAncestorOf(table, ingestHead, mainHead)).isTrue();
    table.manageSnapshots().fastForwardBranch(SnapshotRef.MAIN_BRANCH, "streamkap-ingest").commit();
    table.refresh();
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(ingestHead);
  }

  @Test
  public void testOffsetsSurviveCompactionAndExpiry() throws IOException {
    String offsetsKey = "kafka.connect.offsets.control-iceberg.cg-control-test";
    upsertCommit(table, null, rows(0, 10), Map.of(offsetsKey, "{\"0\":1}"));
    upsertCommit(table, null, ImmutableList.of(row(1, "a2")), Map.of(offsetsKey, "{\"0\":2}"));
    upsertCommit(table, null, ImmutableList.of(delete(3, "v3")), Map.of(offsetsKey, "{\"0\":3}"));

    TableCompactor compactor =
        new TableCompactor(512 * 1024 * 1024, 2, 100, true, 1, 1, 1000, Long.MAX_VALUE);
    TableCompactor.CompactionResult result = compactor.compact(table, null);
    assertThat(result.filesRemoved()).isGreaterThan(0);
    assertThat(result.snapshotsExpired()).isGreaterThan(0);

    table.refresh();
    assertThat(table.snapshots()).hasSize(1);
    // The coordinator takes the first ancestor of the branch head that carries its offsets key
    String recovered =
        Lists.newArrayList(
                SnapshotUtil.ancestorsOf(table.currentSnapshot().snapshotId(), table::snapshot))
            .stream()
            .filter(snapshot -> snapshot.summary().containsKey(offsetsKey))
            .map(snapshot -> snapshot.summary().get(offsetsKey))
            .findFirst()
            .orElse(null);
    assertThat(recovered).isEqualTo("{\"0\":3}");
  }

  @Test
  public void testCompactionRejectedWhenOffsetsMoveAfterPlan() throws IOException {
    String offsetsKey = "kafka.connect.offsets.control-iceberg.cg-control-test";
    upsertCommit(table, null, rows(0, 10), Map.of(offsetsKey, "{\"0\":1}"));
    upsertCommit(table, null, ImmutableList.of(row(1, "a2")), Map.of(offsetsKey, "{\"0\":2}"));

    TableCompactor compactor =
        new TableCompactor(512 * 1024 * 1024, 2, 100, false, 1, 1, 1000, Long.MAX_VALUE);
    TableCompactor.CompactionPlan plan = compactor.plan(table, null);
    upsertCommit(table, null, ImmutableList.of(row(2, "b2")), Map.of(offsetsKey, "{\"0\":3}"));

    assertThatThrownBy(() -> compactor.execute(table, null, plan))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("sink offsets changed");
    assertThat(table.currentSnapshot().summary()).containsEntry(offsetsKey, "{\"0\":3}");
  }

  @Test
  public void testBudgetTakesHighestEqualityDeleteGroupsFirst() throws IOException {
    PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("id2").build();
    Table partTable =
        new HadoopTables()
            .create(SCHEMA, spec, ImmutableMap.of(), tempDir.getAbsolutePath() + "/budget_table");
    List<Record> inserts = Lists.newArrayList();
    for (long p = 0; p < 3; p++) {
      for (long i = 0; i < 10; i++) {
        inserts.add(row(p * 100 + i, "v", p));
      }
    }
    upsertCommit(partTable, null, inserts, Map.of());
    // Applied equality-delete rows per partition: p0=1, p1=5, p2=3
    List<Record> updates = Lists.newArrayList();
    long[] updatesPerPartition = {1, 5, 3};
    for (int p = 0; p < 3; p++) {
      for (long i = 0; i < updatesPerPartition[p]; i++) {
        updates.add(row(p * 100L + i, "u", p));
      }
    }
    upsertCommit(partTable, null, updates, Map.of());

    assertThat(partitionsOf(budgetCompactor(100, Long.MAX_VALUE).plan(partTable, null)))
        .containsExactly(1L, 2L, 0L);
    assertThat(partitionsOf(budgetCompactor(4, Long.MAX_VALUE).plan(partTable, null)))
        .containsExactly(1L, 2L);
    assertThat(partitionsOf(budgetCompactor(2, Long.MAX_VALUE).plan(partTable, null)))
        .containsExactly(1L);

    // A byte budget below one file still takes the single highest-delete file
    TableCompactor.CompactionPlan bytePlan = budgetCompactor(100, 1).plan(partTable, null);
    assertThat(partitionsOf(bytePlan)).containsExactly(1L);
    assertThat(bytePlan.groups().get(0).fileScanTasks()).hasSize(1);
    FileScanTask firstTask = bytePlan.groups().get(0).fileScanTasks().get(0);
    assertThat(TableCompactor.equalityDeleteRecords(firstTask)).isEqualTo(5);

    budgetCompactor(2, Long.MAX_VALUE).compact(partTable, null);
    try (CloseableIterable<Record> records = IcebergGenerics.read(partTable).build()) {
      assertThat(Lists.newArrayList(records)).hasSize(30);
    }
  }

  @Test
  public void testDeleteLoaderReadsEachDeleteFileOnce() throws IOException {
    upsertCommit(rows(0, 5));
    upsertCommit(rows(5, 5));
    upsertCommit(rows(10, 5));
    upsertCommit(ImmutableList.of(delete(1, "v1"), delete(6, "v6"), delete(11, "v11")));
    DeleteFile eqDelete = deleteFiles(FileContent.EQUALITY_DELETES).get(0);
    Schema keySchema = SCHEMA.select("id", "id2");

    AtomicInteger opened = new AtomicInteger();
    TableCompactor.CachingDeleteLoader loader =
        new TableCompactor.CachingDeleteLoader(
            file -> {
              opened.incrementAndGet();
              return table.io().newInputFile(file);
            },
            1024 * 1024);
    for (int i = 0; i < 3; i++) {
      assertThat(loader.loadEqualityDeletes(List.of(eqDelete), keySchema)).hasSize(3);
    }
    assertThat(opened.get()).isEqualTo(1);
    assertThat(loader.cachedFiles()).isEqualTo(1);

    // Over budget: read every time, never cached
    AtomicInteger uncached = new AtomicInteger();
    TableCompactor.CachingDeleteLoader tiny =
        new TableCompactor.CachingDeleteLoader(
            file -> {
              uncached.incrementAndGet();
              return table.io().newInputFile(file);
            },
            1);
    tiny.loadEqualityDeletes(List.of(eqDelete), keySchema);
    tiny.loadEqualityDeletes(List.of(eqDelete), keySchema);
    assertThat(uncached.get()).isEqualTo(2);
    assertThat(tiny.cachedFiles()).isZero();

    TableCompactor compactor =
        new TableCompactor(512 * 1024 * 1024, 2, 100, false, 1, 1, 1000, Long.MAX_VALUE);
    compactor.compact(table, null);
    assertThat(readById()).hasSize(12).doesNotContainKeys(1L, 6L, 11L);
  }

  @Test
  public void testSweepRemovesDanglingDeletes() throws IOException {
    upsertCommit(rows(0, 10));
    upsertCommit(ImmutableList.of(delete(2, "v2")));
    // Overwrite the only data file away: the equality delete now applies to nothing
    DataFile dataFile = scanFiles().get(0).file();
    table.newDelete().deleteFile(dataFile).commit();
    assertThat(liveDeleteFiles(table, table.currentSnapshot())).hasSize(1);

    TableCompactor compactor = new TableCompactor(512 * 1024 * 1024, 2, 100);
    TableCompactor.CompactionResult result = compactor.compact(table, null);

    assertThat(result.filesRemoved()).isZero();
    assertThat(result.deleteFilesRemoved()).isEqualTo(1);
    assertThat(liveDeleteFiles(table, table.currentSnapshot())).isEmpty();
  }

  @Test
  public void testTargetOfOneByteRewritesFileWithEqualityDeletes() throws IOException {
    upsertCommit(rows(0, 10));
    upsertCommit(ImmutableList.of(delete(2, "v2"), delete(5, "v5")));

    // target 1 byte: every file is full size, only the delete threshold selects
    TableCompactor compactor = new TableCompactor(1, 5, 100, false, 1, 2, 1000, Long.MAX_VALUE);
    TableCompactor.CompactionResult result = compactor.compact(table, null);

    assertThat(result.filesRemoved()).isEqualTo(1);
    assertThat(readById()).hasSize(8).doesNotContainKeys(2L, 5L);
    assertNoAppliedEqualityDeletes(table, null);
    assertThat(liveDeleteFiles(table, table.currentSnapshot())).isEmpty();
  }

  @Test
  public void testOversizedFilesWithoutDeletesAreNotRewritten() throws IOException {
    writeRecords(0, 100);
    writeRecords(100, 100);
    long smallest =
        scanFiles().stream().mapToLong(task -> task.file().fileSizeInBytes()).min().getAsLong();
    long target = smallest / 2; // both files are over 1.8x the target

    TableCompactor compactor = new TableCompactor(target, 2, 100);
    assertThat(compactor.plan(table, null).groups()).isEmpty();
    assertThat(compactor.compact(table, null).hasChanges()).isFalse();
    assertThat(scanFiles()).hasSize(2);
  }

  @Test
  public void testFileBelowTargetIsSmallFileCandidate() throws IOException {
    writeRecords(0, 100);
    writeRecords(100, 100);
    List<Long> sizes =
        scanFiles().stream()
            .map(task -> task.file().fileSizeInBytes())
            .collect(Collectors.toList());
    long largest = sizes.stream().mapToLong(Long::longValue).max().getAsLong();
    long smallest = sizes.stream().mapToLong(Long::longValue).min().getAsLong();

    // just below the target (within the planner's default 75% min-size band) is still small
    List<RewriteFileGroup> groups =
        new TableCompactor(largest + 1, 2, 100).plan(table, null).groups();
    assertThat(groups).hasSize(1);
    assertThat(groups.get(0).fileScanTasks()).hasSize(2);

    // at or above the target is not a size candidate
    assertThat(new TableCompactor(smallest, 2, 100).plan(table, null).groups()).isEmpty();
  }

  private TableCompactor budgetCompactor(int maxFiles, long maxBytes) {
    return new TableCompactor(512 * 1024 * 1024, 5, maxFiles, false, 1, 1, 1000, maxBytes);
  }

  private static List<Long> partitionsOf(TableCompactor.CompactionPlan plan) {
    return plan.groups().stream()
        .map(group -> group.fileScanTasks().get(0).file().partition().get(0, Long.class))
        .collect(Collectors.toList());
  }

  private Record row(long id, String data) {
    Record record = GenericRecord.create(SCHEMA);
    record.setField("id", id);
    record.setField("data", data);
    record.setField("id2", id);
    return record;
  }

  /** One sink commit in upsert mode: data + equality/position deletes in a single RowDelta. */
  private void upsertCommit(List<Record> records) {
    upsertCommit(table, null, records, ImmutableMap.of());
  }

  private void upsertCommit(
      Table target, String branch, List<Record> records, Map<String, String> summary) {
    IcebergSinkConfig upsertConfig = mock(IcebergSinkConfig.class);
    when(upsertConfig.tableConfig(any())).thenReturn(mock(TableSinkConfig.class));
    when(upsertConfig.writeProps()).thenReturn(ImmutableMap.of("write.format.default", "parquet"));
    when(upsertConfig.upsertModeEnabled()).thenReturn(true);
    TableReference tableRef =
        TableReference.of("test_catalog", TableIdentifier.of("test_table"), UUID.randomUUID());
    try (TaskWriter<Record> writer =
        RecordUtils.createTableWriter(target, tableRef, upsertConfig)) {
      for (Record record : records) {
        writer.write(record);
      }
      WriteResult result = writer.complete();
      RowDelta rowDelta = target.newRowDelta();
      for (DataFile dataFile : result.dataFiles()) {
        rowDelta.addRows(dataFile);
      }
      for (DeleteFile deleteFile : result.deleteFiles()) {
        rowDelta.addDeletes(deleteFile);
      }
      summary.forEach(rowDelta::set);
      if (branch != null) {
        rowDelta.toBranch(branch);
      }
      rowDelta.commit();
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  private Record row(long id, String data, long id2) {
    Record record = GenericRecord.create(SCHEMA);
    record.setField("id", id);
    record.setField("data", data);
    record.setField("id2", id2);
    return record;
  }

  private RecordWrapper delete(long id, String data) {
    return new RecordWrapper(row(id, data), Operation.DELETE);
  }

  private List<Record> rows(int fromId, int count) {
    List<Record> records = Lists.newArrayList();
    for (int i = fromId; i < fromId + count; i++) {
      records.add(row(i, "v" + i));
    }
    return records;
  }

  /** Delete files still live in the snapshot's delete manifests. */
  private List<DeleteFile> liveDeleteFiles(Table target, Snapshot snapshot) throws IOException {
    List<DeleteFile> deletes = Lists.newArrayList();
    for (ManifestFile manifest : snapshot.deleteManifests(target.io())) {
      try (ManifestReader<DeleteFile> reader =
          ManifestFiles.readDeleteManifest(manifest, target.io(), target.specs())) {
        reader.forEach(deletes::add);
      }
    }
    return deletes;
  }

  private void assertNoAppliedEqualityDeletes(Table target, String ref) throws IOException {
    try (CloseableIterable<FileScanTask> tasks =
        target.newScan().useRef(ref == null ? "main" : ref).planFiles()) {
      for (FileScanTask task : tasks) {
        assertThat(TableCompactor.equalityDeleteRecords(task)).isZero();
      }
    }
  }

  private Map<Long, List<String>> readById(Table target, String ref) throws IOException {
    Map<Long, List<String>> byId = Maps.newHashMap();
    try (CloseableIterable<Record> records =
        IcebergGenerics.read(target).useSnapshot(target.snapshot(ref).snapshotId()).build()) {
      for (Record record : records) {
        byId.computeIfAbsent((Long) record.getField("id"), k -> Lists.newArrayList())
            .add((String) record.getField("data"));
      }
    }
    return byId;
  }

  private List<DeleteFile> deleteFiles(FileContent content) throws IOException {
    List<DeleteFile> deletes = Lists.newArrayList();
    for (FileScanTask task : scanFiles()) {
      task.deletes().stream().filter(d -> d.content() == content).forEach(deletes::add);
    }
    return deletes;
  }

  /** Live rows grouped by id, with every visible version of {@code data} per id. */
  private Map<Long, List<String>> readById() throws IOException {
    Map<Long, List<String>> byId = Maps.newHashMap();
    try (CloseableIterable<Record> records = IcebergGenerics.read(table).build()) {
      for (Record record : records) {
        byId.computeIfAbsent((Long) record.getField("id"), k -> Lists.newArrayList())
            .add((String) record.getField("data"));
      }
    }
    return byId;
  }

  private void writeRecords(int startId, int count) {
    List<Record> records = createRecords(startId, count);
    writeRecordList(records);
  }

  private void writeRecordList(List<Record> records) {
    TableReference tableRef =
        TableReference.of("test_catalog", TableIdentifier.of("test_table"), UUID.randomUUID());
    try (TaskWriter<Record> writer = RecordUtils.createTableWriter(table, tableRef, config)) {
      for (Record record : records) {
        writer.write(record);
      }
      WriteResult result = writer.complete();

      // Commit the files to the table
      if (result.dataFiles().length > 0) {
        org.apache.iceberg.AppendFiles append = table.newAppend();
        for (DataFile dataFile : result.dataFiles()) {
          append.appendFile(dataFile);
        }
        append.commit();
      }
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  private List<Record> createRecords(int startId, int count) {
    List<Record> records = Lists.newArrayList();
    for (int i = 0; i < count; i++) {
      Record record = GenericRecord.create(SCHEMA);
      record.setField("id", (long) (startId + i));
      record.setField("data", "record-" + (startId + i));
      record.setField("id2", (long) ((startId + i) % 100));
      records.add(record);
    }
    return records;
  }

  private List<FileScanTask> scanFiles() throws IOException {
    List<FileScanTask> files = Lists.newArrayList();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      tasks.forEach(files::add);
    }
    return files;
  }

  private int countRecords() throws IOException {
    int count = 0;
    try (CloseableIterable<Record> records = IcebergGenerics.read(table).build()) {
      for (Record ignored : records) {
        count++;
      }
    }
    return count;
  }
}
