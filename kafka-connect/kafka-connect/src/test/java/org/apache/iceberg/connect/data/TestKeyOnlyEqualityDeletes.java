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
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Set;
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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * {@code iceberg.tables.upsert-key-only-deletes}: with the flag on, upsert updates and deletes
 * write equality-delete files holding only the id columns; with it off, the full row. Readers, the
 * resolver and compaction must give the same rows either way.
 */
public class TestKeyOnlyEqualityDeletes {

  private static final Schema SCHEMA =
      new Schema(
          ImmutableList.of(
              Types.NestedField.required(1, "id", Types.LongType.get()),
              Types.NestedField.optional(2, "data", Types.StringType.get()),
              Types.NestedField.required(3, "date", Types.DateType.get()),
              Types.NestedField.optional(4, "__deleted", Types.StringType.get())),
          ImmutableSet.of(1));

  // composite key with a temporal column: the key projection must convert like the full row
  private static final Schema COMPOSITE_KEY_SCHEMA =
      new Schema(SCHEMA.columns(), ImmutableSet.of(1, 3));

  private static final LocalDate DAY = LocalDate.of(2024, 1, 1);

  @TempDir File tempDir;

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testDeleteFileSchemaFollowsTheFlag(boolean partitioned) throws IOException {
    for (boolean keyOnly : new boolean[] {false, true}) {
      Table table = newTable("schema-" + partitioned + "-" + keyOnly, SCHEMA, partitioned);
      WriteResult first = upsert(table, keyOnly, ImmutableList.of(row(1, "a", 0), row(2, "b", 1)));
      WriteResult second =
          upsert(table, keyOnly, ImmutableList.of(row(1, "a2", 0), deleted(row(2, "b", 1))));

      List<DeleteFile> eqDeletes = Lists.newArrayList(first.deleteFiles());
      eqDeletes.addAll(List.of(second.deleteFiles()));
      eqDeletes.removeIf(d -> d.content() != FileContent.EQUALITY_DELETES);
      assertThat(eqDeletes).isNotEmpty();
      Set<Integer> expectedColumns = keyOnly ? Set.of(1) : Set.of(1, 2, 3, 4);
      assertThat(eqDeletes)
          .allSatisfy(
              d -> {
                assertThat(d.equalityFieldIds()).containsExactly(1);
                assertThat(d.valueCounts().keySet()).isEqualTo(expectedColumns);
              });
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testRowsAreTheSameEitherWay(boolean partitioned) throws IOException {
    Table fullRow = newTable("rows-full-" + partitioned, SCHEMA, partitioned);
    Table keyOnly = newTable("rows-key-" + partitioned, SCHEMA, partitioned);
    for (List<Record> cycle : cycles()) {
      upsert(fullRow, false, cycle);
      upsert(keyOnly, true, cycle);
    }

    Map<Long, List<String>> expected = expectedRows();
    assertThat(readById(fullRow)).isEqualTo(expected);
    assertThat(readById(keyOnly)).isEqualTo(expected);
    assertThat(liveDeletes(keyOnly, FileContent.EQUALITY_DELETES)).isNotEmpty();
    assertThat(liveDeletes(keyOnly, FileContent.POSITION_DELETES))
        .hasSameSizeAs(liveDeletes(fullRow, FileContent.POSITION_DELETES))
        .isNotEmpty();
  }

  @Test
  public void testSameCycleUpdateOfACompositeTemporalKeyIsAPositionDelete() throws IOException {
    Table table = newTable("composite", COMPOSITE_KEY_SCHEMA, true);
    WriteResult result =
        upsert(
            table,
            true,
            ImmutableList.of(
                row(1, "a", 0), row(1, "a2", 0), row(2, "b", 1), deleted(row(2, "b", 1))));

    // both repeats hit the key inserted earlier in the same writer: position deletes only
    assertThat(result.deleteFiles())
        .filteredOn(d -> d.content() == FileContent.POSITION_DELETES)
        .isNotEmpty();
    assertThat(readById(table)).isEqualTo(ImmutableMap.of(1L, List.of("a2")));

    upsert(table, true, ImmutableList.of(row(1, "a3", 0)));
    assertThat(liveDeletes(table, FileContent.EQUALITY_DELETES))
        .allSatisfy(d -> assertThat(d.valueCounts().keySet()).isEqualTo(Set.of(1, 3)));
    assertThat(readById(table)).isEqualTo(ImmutableMap.of(1L, List.of("a3")));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testResolverTurnsKeyOnlyDeletesIntoTheSamePositionDeletes(boolean partitioned)
      throws IOException {
    Table fullRow = newTable("resolve-full-" + partitioned, SCHEMA, partitioned);
    Table keyOnly = newTable("resolve-key-" + partitioned, SCHEMA, partitioned);
    EqualityDeleteResolver resolver = new EqualityDeleteResolver(2);
    long fullDeleted = 0;
    long keyDeleted = 0;
    for (List<Record> cycle : cycles()) {
      upsert(fullRow, false, cycle);
      upsert(keyOnly, true, cycle);
      fullDeleted += resolver.resolve(fullRow, null).deletedRows();
      keyDeleted += resolver.resolve(keyOnly, null).deletedRows();
    }

    assertThat(keyDeleted).isEqualTo(fullDeleted).isGreaterThan(0);
    assertThat(liveDeletes(keyOnly, FileContent.EQUALITY_DELETES)).isEmpty();
    assertThat(deletedPositions(keyOnly)).isEqualTo(deletedPositions(fullRow));
    assertThat(readById(keyOnly)).isEqualTo(expectedRows());
    assertThat(readById(fullRow)).isEqualTo(expectedRows());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testCompactionAppliesKeyOnlyDeletes(boolean partitioned) throws IOException {
    Table table = newTable("compact-" + partitioned, SCHEMA, partitioned);
    for (List<Record> cycle : cycles()) {
      upsert(table, true, cycle);
    }
    assertThat(liveDeletes(table, FileContent.EQUALITY_DELETES)).isNotEmpty();

    TableCompactor compactor =
        new TableCompactor(512 * 1024 * 1024, 1, 100, false, 1, 1, 1000, Long.MAX_VALUE);
    assertThat(compactor.compact(table, null).hasChanges()).isTrue();

    assertThat(readById(table)).isEqualTo(expectedRows());
    table.refresh();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      for (FileScanTask task : tasks) {
        assertThat(TableCompactor.equalityDeleteRecords(task)).isZero();
      }
    }

    // a key-only delete after compaction still hits the compacted row
    upsert(table, true, ImmutableList.of(deleted(row(4, "v4", 1))));
    Map<Long, List<String>> expected = expectedRows();
    expected.remove(4L);
    assertThat(readById(table)).isEqualTo(expected);
  }

  /** Inserts, cross-commit updates, hard deletes, same-cycle insert/update/delete chains. */
  private static List<List<Record>> cycles() {
    List<Record> first = Lists.newArrayList();
    for (long id = 1; id <= 6; id++) {
      first.add(row(id, "v" + id, id % 3));
    }
    return ImmutableList.of(
        first,
        ImmutableList.of(
            row(1, "a2", 1),
            deleted(row(2, "v2", 2)),
            new RecordWrapper(row(3, "v3", 0), Operation.DELETE),
            row(7, "g", 1),
            // same cycle: insert, update, update (position deletes)
            row(8, "h", 2),
            row(8, "h2", 2),
            row(8, "h3", 2),
            // same cycle: insert then hard delete
            row(9, "i", 0),
            deleted(row(9, "i", 0))),
        ImmutableList.of(row(1, "a3", 1), row(2, "b-back", 2), row(5, "e2", 2)));
  }

  private static Map<Long, List<String>> expectedRows() {
    Map<Long, List<String>> rows = Maps.newTreeMap();
    rows.put(1L, List.of("a3"));
    rows.put(2L, List.of("b-back"));
    rows.put(4L, List.of("v4"));
    rows.put(5L, List.of("e2"));
    rows.put(6L, List.of("v6"));
    rows.put(7L, List.of("g"));
    rows.put(8L, List.of("h3"));
    return rows;
  }

  private Table newTable(String name, Schema schema, boolean partitioned) {
    PartitionSpec spec =
        partitioned
            ? PartitionSpec.builderFor(schema).day("date").build()
            : PartitionSpec.unpartitioned();
    return new HadoopTables()
        .create(
            schema,
            spec,
            ImmutableMap.of("format-version", "2"),
            tempDir.getAbsolutePath() + "/" + name);
  }

  private static Record row(long id, String data, long dayOffset) {
    Record record = GenericRecord.create(SCHEMA);
    record.setField("id", id);
    record.setField("data", data);
    record.setField("date", DAY.plusDays(dayOffset));
    record.setField("__deleted", "false");
    return record;
  }

  private static Record deleted(Record row) {
    row.setField("__deleted", "true");
    return row;
  }

  /** One sink commit in upsert + hard-delete mode, as the sink commits it. */
  private static WriteResult upsert(Table table, boolean keyOnly, List<Record> records)
      throws IOException {
    IcebergSinkConfig config = mock(IcebergSinkConfig.class);
    when(config.tableConfig(any())).thenReturn(mock(TableSinkConfig.class));
    when(config.writeProps()).thenReturn(ImmutableMap.of("write.format.default", "parquet"));
    when(config.upsertModeEnabled()).thenReturn(true);
    when(config.hardDeleteEnabled()).thenReturn(true);
    when(config.hardDeleteField()).thenReturn("__deleted");
    when(config.writerCloseThreads()).thenReturn(1);
    when(config.upsertKeyOnlyDeletes()).thenReturn(keyOnly);
    TableReference ref = TableReference.of("cat", TableIdentifier.of("t"), UUID.randomUUID());
    WriteResult result;
    try (TaskWriter<Record> writer = RecordUtils.createTableWriter(table, ref, config)) {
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
    return result;
  }

  private static Map<Long, List<String>> readById(Table table) throws IOException {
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

  /** Live position-delete row count per partition. */
  private static Map<String, Long> deletedPositions(Table table) throws IOException {
    Map<String, Long> byPartition = Maps.newTreeMap();
    for (DeleteFile delete : liveDeletes(table, FileContent.POSITION_DELETES)) {
      byPartition.merge(String.valueOf(delete.partition()), delete.recordCount(), Long::sum);
    }
    return byPartition;
  }

  private static List<DeleteFile> liveDeletes(Table table, FileContent content) throws IOException {
    List<DeleteFile> deletes = Lists.newArrayList();
    Set<String> seen = new java.util.HashSet<>();
    table.refresh();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      for (FileScanTask task : tasks) {
        task.deletes().stream()
            .filter(d -> d.content() == content && seen.add(d.location()))
            .forEach(deletes::add);
      }
    }
    return deletes;
  }
}
