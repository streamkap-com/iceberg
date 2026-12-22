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

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.TypeUtil;

/** Streamkap: day-partitioned upsert tables for the distributed-resolve tests of other packages. */
public final class ResolveTestTables {
  private static final int[] KEY = {1, 3};

  private ResolveTestTables() {}

  /**
   * A day-partitioned table keyed by (id, other) over {@code days} days: a load, then {@code
   * rounds} commits of equality deletes and new rows, all on {@code branch} (null: main).
   */
  public static Table dayTable(File dir, String name, long seed, int days, int rounds) {
    Table table =
        TestEqualityDeleteResolverCompositeKeys.newTable(
            dir,
            name,
            PartitionSpec.builderFor(TestEqualityDeleteResolverCompositeKeys.SCHEMA)
                .day("date")
                .build());
    Random random = new Random(seed);
    Map<LocalDate, List<Record>> written = Maps.newHashMap();
    RowDelta load = table.newRowDelta();
    for (int file = 0; file < 2 * days; file++) {
      load.addRows(dataFile(table, random, days, written));
    }
    load.commit();
    for (int round = 0; round < rounds; round++) {
      RowDelta next = table.newRowDelta();
      for (int file = 0; file < days; file++) {
        next.addDeletes(deleteFile(table, random, days, written));
      }
      for (int file = 0; file < 3; file++) {
        next.addRows(dataFile(table, random, days, written));
      }
      next.commit();
    }
    table.refresh();
    return table;
  }

  /** New data and equality-delete files for one more cycle, not committed. */
  public static List<DataFile> dataFiles(Table table, long seed, int days, int count) {
    Random random = new Random(seed);
    List<DataFile> files = Lists.newArrayList();
    for (int i = 0; i < count; i++) {
      files.add(dataFile(table, random, days, Maps.newHashMap()));
    }
    return files;
  }

  public static List<DeleteFile> deleteFiles(Table table, long seed, int days, int count) {
    Random random = new Random(seed);
    List<DeleteFile> files = Lists.newArrayList();
    Map<LocalDate, List<Record>> written = Maps.newHashMap();
    for (int i = 0; i < count; i++) {
      files.add(deleteFile(table, random, days, written));
    }
    return files;
  }

  /** The rows a reader sees at {@code snapshotId} (all deletes applied), sorted. */
  public static List<String> rowsAt(Table table, long snapshotId) {
    try {
      return TestEqualityDeleteResolverCompositeKeys.rowsAt(table, snapshotId);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Every live position delete of {@code branch}: data file -> sorted positions. */
  public static Map<String, List<Long>> positionDeletes(Table table, String branch) {
    try {
      return TestEqualityDeleteResolverCompositeKeys.positionDeletes(table, branch);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** A data file of {@code rows} copied from {@code source} (a rewrite: same rows). */
  public static DataFile rewrite(Table table, DataFile source) {
    List<Record> rows = Lists.newArrayList();
    try (org.apache.iceberg.io.CloseableIterable<Record> records =
        org.apache.iceberg.formats.FormatModelRegistry.readBuilder(
                source.format(), Record.class, table.io().newInputFile(source.location()))
            .project(table.schema())
            .build()) {
      records.forEach(record -> rows.add(record.copy()));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return TestEqualityDeleteResolverCompositeKeys.writeData(table, rows);
  }

  private static DataFile dataFile(
      Table table, Random random, int days, Map<LocalDate, List<Record>> written) {
    LocalDate date =
        TestEqualityDeleteResolverCompositeKeys.FIRST_DAY.plusDays(random.nextInt(days));
    List<Record> rows = Lists.newArrayList();
    for (int i = 0; i < 20 + random.nextInt(40); i++) {
      Record row =
          TestEqualityDeleteResolverCompositeKeys.row(
              random.nextInt(200), date, (long) random.nextInt(4), null, 0);
      rows.add(row);
      written.computeIfAbsent(date, d -> Lists.newArrayList()).add(row);
    }
    return TestEqualityDeleteResolverCompositeKeys.writeData(table, rows);
  }

  private static DeleteFile deleteFile(
      Table table, Random random, int days, Map<LocalDate, List<Record>> written) {
    LocalDate date =
        TestEqualityDeleteResolverCompositeKeys.FIRST_DAY.plusDays(random.nextInt(days));
    Schema keys = TypeUtil.select(table.schema(), Sets.newHashSet(1, 3));
    List<Record> existing = written.getOrDefault(date, List.of());
    List<Record> deleted = Lists.newArrayList();
    for (int i = 0; i < 5 + random.nextInt(20); i++) {
      Record key = GenericRecord.create(keys);
      if (!existing.isEmpty() && random.nextInt(4) > 0) {
        Record source = existing.get(random.nextInt(existing.size()));
        key.setField("id", source.getField("id"));
        key.setField("other", source.getField("other"));
      } else {
        key.setField("id", (long) random.nextInt(200));
        key.setField("other", (long) random.nextInt(4));
      }
      deleted.add(key);
    }
    return TestEqualityDeleteResolverCompositeKeys.writeEqualityDeletes(
        table, KEY, TestEqualityDeleteResolverCompositeKeys.row(0, date, 0L, null, 0), deleted);
  }
}
