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
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.connect.TableSinkConfig;
import org.apache.iceberg.connect.events.TableReference;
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
            SCHEMA,
            partSpec,
            ImmutableMap.of(),
            tempDir.getAbsolutePath() + "/partitioned_table");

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
      try (TaskWriter<Record> writer =
          RecordUtils.createTableWriter(partTable, tableRef, config)) {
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
  public void testFindSmallFiles() {
    // Write 3 small files
    writeRecords(0, 10);
    writeRecords(10, 10);
    writeRecords(20, 10);

    // These files should all be well under 128MB
    TableCompactor compactor = new TableCompactor(128 * 1024 * 1024, 2, 100);
    List<FileScanTask> smallFiles = compactor.findSmallFiles(table);
    assertThat(smallFiles).hasSize(3);

    // With a tiny target size, no files should be considered "small"
    TableCompactor tinyCompactor = new TableCompactor(1, 2, 100);
    List<FileScanTask> noSmallFiles = tinyCompactor.findSmallFiles(table);
    assertThat(noSmallFiles).isEmpty();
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

  private Record row(long id, String data) {
    Record record = GenericRecord.create(SCHEMA);
    record.setField("id", id);
    record.setField("data", data);
    record.setField("id2", id);
    return record;
  }

  /** One sink commit in upsert mode: data + equality/position deletes in a single RowDelta. */
  private void upsertCommit(List<Record> records) {
    IcebergSinkConfig upsertConfig = mock(IcebergSinkConfig.class);
    when(upsertConfig.tableConfig(any())).thenReturn(mock(TableSinkConfig.class));
    when(upsertConfig.writeProps()).thenReturn(ImmutableMap.of("write.format.default", "parquet"));
    when(upsertConfig.upsertModeEnabled()).thenReturn(true);
    TableReference tableRef =
        TableReference.of("test_catalog", TableIdentifier.of("test_table"), UUID.randomUUID());
    try (TaskWriter<Record> writer = RecordUtils.createTableWriter(table, tableRef, upsertConfig)) {
      for (Record record : records) {
        writer.write(record);
      }
      WriteResult result = writer.complete();
      RowDelta rowDelta = table.newRowDelta();
      for (DataFile dataFile : result.dataFiles()) {
        rowDelta.addRows(dataFile);
      }
      for (DeleteFile deleteFile : result.deleteFiles()) {
        rowDelta.addDeletes(deleteFile);
      }
      rowDelta.commit();
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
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
    try (TaskWriter<Record> writer =
        RecordUtils.createTableWriter(table, tableRef, config)) {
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