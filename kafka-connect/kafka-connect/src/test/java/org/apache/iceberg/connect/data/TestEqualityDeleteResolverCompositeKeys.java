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

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.connect.data.EqualityDeleteResolver.CompositeKeySet;
import org.apache.iceberg.connect.data.EqualityDeleteResolver.GenericKeySet;
import org.apache.iceberg.connect.data.EqualityDeleteResolver.KeyColumnCache;
import org.apache.iceberg.connect.data.EqualityDeleteResolver.KeySet;
import org.apache.iceberg.connect.data.EqualityDeleteResolver.LongKeySet;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.formats.FormatModelRegistry;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The resolver's integral composite-key fast path against its generic path (Streamkap). */
public class TestEqualityDeleteResolverCompositeKeys {

  static final Schema SCHEMA =
      new Schema(
          ImmutableList.of(
              Types.NestedField.required(1, "id", Types.LongType.get()),
              Types.NestedField.required(2, "date", Types.DateType.get()),
              Types.NestedField.optional(3, "other", Types.LongType.get()),
              Types.NestedField.optional(4, "data", Types.StringType.get()),
              Types.NestedField.optional(5, "code", Types.StringType.get()),
              Types.NestedField.optional(6, "ts", Types.TimestampType.withZone()),
              Types.NestedField.optional(7, "n", Types.IntegerType.get())));

  static final LocalDate FIRST_DAY = LocalDate.of(2026, 12, 1);
  static final OffsetDateTime EPOCH = OffsetDateTime.of(1970, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC);
  private static final long[] SPECIAL = {Long.MIN_VALUE, Long.MAX_VALUE, 0, -1, 1};

  @TempDir File tempDir;

  // ---- key sets ----

  @Test
  public void testCompositeSetOfTwoLongs() {
    Schema keys = TypeUtil.select(SCHEMA, Sets.newHashSet(1, 3));
    KeySet set = KeySet.forSchema(keys, 2, true);
    assertThat(set).isInstanceOf(CompositeKeySet.class);
    long[][] added = {
      {0, 0},
      {-1, Long.MAX_VALUE},
      {Long.MIN_VALUE, Long.MIN_VALUE},
      {Long.MAX_VALUE, Long.MAX_VALUE},
      {5, 7},
      {5, 7},
      {7, 5},
      {Long.MIN_VALUE, Long.MAX_VALUE}
    };
    for (long[] key : added) {
      set.add(keyRecord(keys, key[0], key[1]));
    }
    set.seal();
    CompositeKeySet composite = (CompositeKeySet) set;

    for (long[] key : added) {
      assertThat(composite.contains(key)).as(Arrays.toString(key)).isTrue();
      assertThat(composite.contains(keyRecord(keys, key[0], key[1]))).isTrue();
    }
    // distinct, like the generic set
    assertThat(composite.size()).isEqualTo(7);
    for (long[] key :
        new long[][] {
          {0, 1},
          {1, 0},
          {5, 5},
          {7, 7},
          {-1, -1},
          {Long.MAX_VALUE, Long.MIN_VALUE},
          {Long.MIN_VALUE, 0},
          {Long.MAX_VALUE, 0},
          {-2, Long.MAX_VALUE}
        }) {
      assertThat(composite.contains(key)).as(Arrays.toString(key)).isFalse();
    }
    // per-column ranges for bounds pruning
    assertThat(composite.anyInRange(0, 1, 4)).isFalse();
    assertThat(composite.anyInRange(0, 1, 5)).isTrue();
    assertThat(composite.anyInRange(0, Long.MIN_VALUE, Long.MIN_VALUE)).isTrue();
    assertThat(composite.anyInRange(1, 8, Long.MAX_VALUE - 1)).isFalse();
    assertThat(composite.anyInRange(1, 8, Long.MAX_VALUE)).isTrue();
    assertThat(composite.hasNullKeys()).isFalse();
  }

  @Test
  public void testCompositeSetOfThreeMixedIntegralColumns() {
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "i", Types.IntegerType.get()),
            Types.NestedField.required(2, "l", Types.LongType.get()),
            Types.NestedField.required(3, "d", Types.DateType.get()),
            Types.NestedField.required(4, "t", Types.TimeType.get()),
            Types.NestedField.required(5, "ts", Types.TimestampType.withoutZone()),
            Types.NestedField.required(6, "tz", Types.TimestampType.withZone()));
    Schema three = TypeUtil.select(schema, Sets.newHashSet(1, 2, 3));
    CompositeKeySet set = (CompositeKeySet) KeySet.forSchema(three, 0, true);
    Random random = new Random(3);
    Set<List<Long>> expected = Sets.newHashSet();
    for (int i = 0; i < 2_000; i++) {
      int iv = random.nextInt(21) - 10;
      long lv =
          random.nextInt(10) == 0 ? SPECIAL[random.nextInt(SPECIAL.length)] : random.nextInt(9);
      LocalDate dv = FIRST_DAY.plusDays(random.nextInt(7) - 3);
      Record key = GenericRecord.create(three);
      key.set(0, iv);
      key.set(1, lv);
      key.set(2, dv);
      set.add(key);
      expected.add(ImmutableList.of((long) iv, lv, dv.toEpochDay()));
    }
    set.seal();
    assertThat(set.size()).isEqualTo(expected.size());
    for (int iv = -11; iv <= 11; iv++) {
      for (long lv : new long[] {Long.MIN_VALUE, -1, 0, 1, 4, 8, 9, Long.MAX_VALUE}) {
        for (int day = -4; day <= 4; day++) {
          long dv = FIRST_DAY.plusDays(day).toEpochDay();
          assertThat(set.contains(iv, lv, dv))
              .isEqualTo(expected.contains(ImmutableList.of((long) iv, lv, dv)));
        }
      }
    }

    // time, timestamp and timestamptz map to Iceberg's micros, the unit of their column bounds
    Schema times = TypeUtil.select(schema, Sets.newHashSet(4, 5, 6));
    CompositeKeySet timeSet = (CompositeKeySet) KeySet.forSchema(times, 0, true);
    LocalTime time = LocalTime.of(13, 45, 7, 123_456_000);
    LocalDateTime timestamp = LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999_999_000);
    OffsetDateTime timestamptz = OffsetDateTime.of(2026, 12, 21, 10, 0, 0, 1_000, ZoneOffset.UTC);
    Record key = GenericRecord.create(times);
    key.set(0, time);
    key.set(1, timestamp);
    key.set(2, timestamptz);
    timeSet.add(key);
    timeSet.seal();
    long timeMicros = DateTimeUtil.microsFromTime(time);
    assertThat(timeSet.contains(key)).isTrue();
    assertThat(
            timeSet.contains(
                timeMicros,
                DateTimeUtil.microsFromTimestamp(timestamp),
                DateTimeUtil.microsFromTimestamptz(timestamptz)))
        .isTrue();
    assertThat(timeSet.contains(timeMicros, DateTimeUtil.microsFromTimestamp(timestamp), 0))
        .isFalse();
    assertThat(timeSet.anyInRange(1, -2, -1)).isTrue();
  }

  @Test
  public void testCompositeSetKeepsKeysWithANullColumnApart() {
    Schema keys = TypeUtil.select(SCHEMA, Sets.newHashSet(1, 3));
    CompositeKeySet set = (CompositeKeySet) KeySet.forSchema(keys, 0, true);
    set.add(keyRecord(keys, 1L, 2L));
    set.add(keyRecord(keys, 3L, null));
    set.seal();
    assertThat(set.hasNullKeys()).isTrue();
    assertThat(set.size()).isEqualTo(2);
    assertThat(set.contains(keyRecord(keys, 3L, null))).isTrue();
    assertThat(set.contains(keyRecord(keys, 1L, null))).isFalse();
    assertThat(set.contains(keyRecord(keys, 1L, 2L))).isTrue();
    assertThat(set.contains(3, 0)).isFalse();
  }

  @Test
  public void testGenericSetComparesDateAndTimestampKeysByValue() {
    // equal keys used to throw: StructLikeSet compares internal values (days, micros)
    Schema keys = TypeUtil.select(SCHEMA, Sets.newHashSet(1, 2, 6));
    GenericKeySet set = new GenericKeySet(keys);
    OffsetDateTime ts = EPOCH.plusNanos(5_000);
    set.add(keyRecord(keys, 1L, FIRST_DAY, ts));
    set.add(keyRecord(keys, 1L, FIRST_DAY, ts));
    set.add(keyRecord(keys, 2L, FIRST_DAY.plusDays(1), ts));
    set.seal();
    assertThat(set.size()).isEqualTo(2);
    assertThat(set.contains(keyRecord(keys, 1L, FIRST_DAY, ts))).isTrue();
    assertThat(set.contains(keyRecord(keys, 1L, FIRST_DAY.plusDays(1), ts))).isFalse();
    assertThat(set.contains(keyRecord(keys, 1L, FIRST_DAY, ts.plusNanos(1_000)))).isFalse();
  }

  @Test
  public void testKeySetChoiceFollowsTheFlagAndTheKeyTypes() {
    Schema twoLongs = TypeUtil.select(SCHEMA, Sets.newHashSet(1, 3));
    assertThat(KeySet.forSchema(twoLongs, 1)).isInstanceOf(GenericKeySet.class);
    assertThat(KeySet.forSchema(twoLongs, 1, false)).isInstanceOf(GenericKeySet.class);
    assertThat(KeySet.forSchema(twoLongs, 1, true)).isInstanceOf(CompositeKeySet.class);
    assertThat(KeySet.forSchema(TypeUtil.select(SCHEMA, Sets.newHashSet(1, 2, 6, 7)), 1, true))
        .isInstanceOf(CompositeKeySet.class);
    assertThat(KeySet.forSchema(TypeUtil.select(SCHEMA, Sets.newHashSet(1)), 1, true))
        .isInstanceOf(LongKeySet.class);
    assertThat(KeySet.forSchema(TypeUtil.select(SCHEMA, Sets.newHashSet(2)), 1, true))
        .isInstanceOf(GenericKeySet.class);
    assertThat(KeySet.forSchema(TypeUtil.select(SCHEMA, Sets.newHashSet(1, 5)), 1, true))
        .isInstanceOf(GenericKeySet.class);
    Schema withUuid =
        new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "u", Types.UUIDType.get()));
    assertThat(KeySet.forSchema(withUuid, 1, true)).isInstanceOf(GenericKeySet.class);
  }

  @Test
  public void testCompositeSetMatchesAHashSetOnRandomKeys() {
    Schema keys = TypeUtil.select(SCHEMA, Sets.newHashSet(1, 3));
    Random random = new Random(11);
    for (int round = 0; round < 20; round++) {
      CompositeKeySet set = (CompositeKeySet) KeySet.forSchema(keys, random.nextInt(50), true);
      Set<List<Long>> expected = Sets.newHashSet();
      int count = random.nextInt(3_000);
      for (int i = 0; i < count; i++) {
        long a = randomLong(random, 40);
        long b = randomLong(random, 40);
        set.add(keyRecord(keys, a, b));
        expected.add(ImmutableList.of(a, b));
      }
      set.seal();
      assertThat(set.size()).isEqualTo(expected.size());
      for (int i = 0; i < 3_000; i++) {
        long a = randomLong(random, 45);
        long b = randomLong(random, 45);
        assertThat(set.contains(a, b)).isEqualTo(expected.contains(ImmutableList.of(a, b)));
      }
    }
  }

  // ---- key-column cache ----

  @Test
  public void testScanResistantCacheKeepsAStableShareOfALargerSweep() {
    long entry = KeyColumnCache.bytes(2, 100);
    String[] files = new String[10];
    for (int i = 0; i < files.length; i++) {
      files[i] = "file-" + i;
    }
    // LRU: a sweep over 10 files with room for 6 evicts each file before its next use
    KeyColumnCache lru = new KeyColumnCache(entry * 6, false);
    assertThat(sweep(lru, "t", files)).isZero();
    assertThat(sweep(lru, "t", files)).isZero();
    assertThat(sweep(lru, "t", files)).isZero();

    KeyColumnCache resistant = new KeyColumnCache(entry * 6, true);
    assertThat(sweep(resistant, "t", files)).isZero();
    assertThat(resistant.missReason("file-9", 100, 2)).isEqualTo("not_admitted");
    assertThat(sweep(resistant, "t", files)).isEqualTo(6);
    assertThat(sweep(resistant, "t", files)).isEqualTo(6);
    assertThat(resistant.usedBytes()).isLessThanOrEqualTo(entry * 6);

    // the files change (compaction): the old entries are warm for one more resolve, then make room
    String[] compacted = new String[10];
    for (int i = 0; i < compacted.length; i++) {
      compacted[i] = "compacted-" + i;
    }
    assertThat(sweep(resistant, "t", compacted)).isZero();
    assertThat(resistant.get("t", "compacted-0", new int[] {1, 3})).isNull();
    assertThat(sweep(resistant, "t", compacted)).isZero();
    assertThat(resistant.missReason("file-0", 100, 2)).isEqualTo("evicted");
    assertThat(sweep(resistant, "t", compacted)).isEqualTo(6);

    // another key over the same file is a miss
    assertThat(resistant.get("t", "compacted-0", new int[] {1, 2})).isNull();
    assertThat(resistant.get("t", "compacted-0", new int[] {1, 3})).isNotNull();
  }

  /** One resolve over {@code files} through the cache, as the resolver does; returns the hits. */
  private static int sweep(KeyColumnCache cache, String table, String[] files) {
    cache.startResolve(table);
    int hits = 0;
    int[] fieldIds = {1, 3};
    for (String file : files) {
      if (cache.get(table, file, fieldIds) != null) {
        hits++;
      } else {
        cache.put(table, file, fieldIds, new long[][] {new long[100], new long[100]});
      }
    }
    return hits;
  }

  // ---- resolves: fast path vs generic path ----

  @Test
  public void testDayPartitionedIdDateKeyMatchesTheGenericPath() throws IOException {
    for (int seed = 0; seed < 3; seed++) {
      Scenario scenario = new Scenario("daily" + seed, seed, true, new int[] {1, 2}, false);
      Comparison comparison = scenario.compare();
      assertThat(comparison.fast.details().keyPath()).isEqualTo("integral[2](long,date)");
      assertThat(comparison.generic.details().keyPath()).isEqualTo("generic(long,date)");
      assertThat(comparison.fast.details().boundsIneligibleGenericKey()).isZero();
      assertThat(comparison.fast.details().genericKeyFiles()).isZero();
      assertThat(comparison.fast.toString()).contains("key_path=integral[2](long,date)");
    }
  }

  @Test
  public void testUnpartitionedTwoLongKeyMatchesTheGenericPath() throws IOException {
    for (int seed = 0; seed < 3; seed++) {
      Scenario scenario = new Scenario("flat" + seed, seed, false, new int[] {1, 3}, false);
      Comparison comparison = scenario.compare();
      assertThat(comparison.fast.details().keyPath()).isEqualTo("integral[2](long,long)");
      assertThat(comparison.fast.details().genericKeyFiles()).isZero();
    }
  }

  @Test
  public void testNullKeyValuesFallBackToTheGenericPathPerFile() throws IOException {
    for (int seed = 0; seed < 2; seed++) {
      Scenario scenario = new Scenario("nulls" + seed, seed, false, new int[] {1, 3}, true);
      Comparison comparison = scenario.compare();
      assertThat(comparison.fast.details().keyPath()).isEqualTo("integral[2](long,long)");
      // data files with a null key value took the generic scan; null delete keys stop pruning
      assertThat(comparison.fast.details().genericKeyFiles()).isGreaterThan(0);
      assertThat(comparison.fast.details().boundsIneligibleNullKey()).isGreaterThan(0);
    }
  }

  @Test
  public void testThreeColumnIntTimestamptzKeyMatchesTheGenericPath() throws IOException {
    for (int seed = 0; seed < 2; seed++) {
      Scenario scenario = new Scenario("mixed" + seed, seed, true, new int[] {1, 6, 7}, false);
      Comparison comparison = scenario.compare();
      assertThat(comparison.fast.details().keyPath())
          .isEqualTo("integral[3](long,timestamptz,int)");
    }
  }

  @Test
  public void testSingleLongAndStringKeysAreUnchangedWithTheFlagOn() throws IOException {
    for (int seed = 0; seed < 2; seed++) {
      Comparison single = new Scenario("single" + seed, seed, true, new int[] {1}, false).compare();
      assertThat(single.fast.details().keyPath()).isEqualTo("long(long)");
      assertThat(single.generic.details().keyPath()).isEqualTo("long(long)");
      Comparison string =
          new Scenario("string" + seed, seed, false, new int[] {3, 5}, true).compare();
      assertThat(string.fast.details().keyPath()).isEqualTo("generic(long,string)");
      assertThat(string.fast.details().boundsIneligibleGenericKey()).isGreaterThan(0);
    }
  }

  @Test
  public void testSecondResolveOverTheSameFilesReadsKeyColumnsFromTheCache() throws IOException {
    Scenario scenario = new Scenario("warm", 5, true, new int[] {1, 2}, false);
    Comparison comparison = scenario.compare();
    assertThat(comparison.fast.cachedFiles()).isZero();
    assertThat(comparison.fast.details().cacheMisses()).containsOnlyKeys("new");
    long read = comparison.fast.details().cacheMisses().get("new");
    assertThat(comparison.warm.cachedFiles()).isEqualTo(read);
    assertThat(comparison.warm.details().cacheMisses()).isEmpty();
    // a cache too small for the sweep: the first files stay, the rest are not admitted
    assertThat(comparison.tiny.details().cacheMisses()).containsKey("new");
  }

  @Test
  public void testBoundsSkipIdOrderedFilesOnAnyKeyColumn() throws IOException {
    Table table = newTable(tempDir, "bounds", PartitionSpec.unpartitioned());
    int[] eqIds = {1, 3};
    RowDelta load = table.newRowDelta();
    // 10 files of ids [100f, 100f + 100), other = 2 * id: snapshot-era, id-ordered files
    for (int file = 0; file < 10; file++) {
      List<Record> rows = Lists.newArrayList();
      for (long id = 100L * file; id < 100L * file + 100; id++) {
        rows.add(row(id, FIRST_DAY, 2 * id, null, 0));
      }
      load.addRows(writeData(table, rows));
    }
    load.commit();
    Schema keys = TypeUtil.select(table.schema(), Sets.newHashSet(1, 3));
    // the planner targets files 1..8 (the delete file's id range [150, 850] and other range
    // [1, 1700]); files 2..7 hold none of its ids, and file 5 holds 555 but not other = 1
    table
        .newRowDelta()
        .addDeletes(
            writeEqualityDeletes(
                table,
                eqIds,
                null,
                ImmutableList.of(
                    keyRecord(keys, 150L, 300L),
                    keyRecord(keys, 850L, 1700L),
                    keyRecord(keys, 555L, 1L))))
        .commit();
    List<String> before = rowsAt(table, table.currentSnapshot().snapshotId());

    EqualityDeleteResolver.Result result =
        new EqualityDeleteResolver(2, EqualityDeleteResolver.DEFAULT_KEY_CACHE_BYTES, 0, true)
            .resolve(table, null);

    assertThat(result.skippedFiles()).isEqualTo(6);
    assertThat(result.details().boundsChecked()).isEqualTo(8);
    assertThat(result.deletedRows()).isEqualTo(2);
    assertThat(result.scannedRows()).isEqualTo(200);
    assertThat(rowsAt(table, table.currentSnapshot().snapshotId())).isEqualTo(before).hasSize(998);
    assertThat(TestEqualityDeleteResolver.liveDeletes(table, FileContent.EQUALITY_DELETES))
        .isEmpty();
  }

  // ---- fixture ----

  /** Random data and equality-delete files over three commits, resolved by every path. */
  final class Scenario {
    private final Table table;
    private final Random random;
    private final boolean daily;
    private final int[] eqIds;
    private final boolean nulls;
    private final Schema keys;
    private final Map<LocalDate, List<Record>> written = Maps.newHashMap();

    Scenario(String name, long seed, boolean daily, int[] eqIds, boolean nulls) {
      this.table =
          newTable(
              tempDir,
              name,
              daily
                  ? PartitionSpec.builderFor(SCHEMA).day("date").build()
                  : PartitionSpec.unpartitioned());
      this.random = new Random(seed);
      this.daily = daily;
      this.eqIds = eqIds;
      this.nulls = nulls;
      this.keys = TypeUtil.select(SCHEMA, Arrays.stream(eqIds).boxed().collect(Collectors.toSet()));
    }

    Comparison compare() throws IOException {
      RowDelta first = table.newRowDelta();
      for (int file = 0; file < 12; file++) {
        first.addRows(randomDataFile());
      }
      first.commit();
      for (int round = 0; round < 2; round++) {
        RowDelta next = table.newRowDelta();
        for (int file = 0; file < 5; file++) {
          next.addDeletes(randomDeleteFile());
        }
        for (int file = 0; file < 3; file++) {
          next.addRows(randomDataFile());
        }
        next.commit();
      }
      long head = table.currentSnapshot().snapshotId();
      // the reference: a read of the head applies its equality deletes
      List<String> expected = rowsAt(table, head);
      for (String branch : new String[] {"generic", "fast", "warm", "tiny", "uncached"}) {
        table.manageSnapshots().createBranch(branch, head).commit();
      }

      Comparison comparison = new Comparison();
      comparison.generic =
          new EqualityDeleteResolver(2, EqualityDeleteResolver.DEFAULT_KEY_CACHE_BYTES, 0, false)
              .resolve(table, "generic");
      EqualityDeleteResolver fast =
          new EqualityDeleteResolver(3, EqualityDeleteResolver.DEFAULT_KEY_CACHE_BYTES, 0, true);
      comparison.fast = fast.resolve(table, "fast");
      comparison.warm = fast.resolve(table, "warm");
      comparison.tiny =
          new EqualityDeleteResolver(
                  2, KeyColumnCache.bytes(keys.columns().size(), 100) * 8, 0, true)
              .resolve(table, "tiny");
      comparison.uncached = new EqualityDeleteResolver(1, 0, 0, true).resolve(table, "uncached");

      Map<String, List<Long>> reference = positionDeletes(table, "generic");
      assertThat(reference).isNotEmpty();
      assertThat(comparison.generic.deletedRows()).isGreaterThan(0);
      for (String branch : new String[] {"fast", "warm", "tiny", "uncached"}) {
        assertThat(positionDeletes(table, branch)).as(branch).isEqualTo(reference);
        assertThat(rowsAt(table, table.snapshot(branch).snapshotId()))
            .as(branch)
            .isEqualTo(expected);
      }
      assertThat(rowsAt(table, table.snapshot("generic").snapshotId())).isEqualTo(expected);
      for (EqualityDeleteResolver.Result result :
          ImmutableList.of(
              comparison.fast, comparison.warm, comparison.tiny, comparison.uncached)) {
        assertThat(result.deletedRows()).isEqualTo(comparison.generic.deletedRows());
        assertThat(result.equalityDeleteFiles())
            .isEqualTo(comparison.generic.equalityDeleteFiles());
      }
      return comparison;
    }

    private DataFile randomDataFile() {
      LocalDate date = FIRST_DAY.plusDays(daily ? random.nextInt(4) : random.nextInt(30));
      List<Record> rows = Lists.newArrayList();
      int count = 20 + random.nextInt(80);
      for (int i = 0; i < count; i++) {
        Record row = randomRow(date);
        rows.add(row);
        written.computeIfAbsent(daily ? date : FIRST_DAY, d -> Lists.newArrayList()).add(row);
      }
      if (random.nextBoolean()) {
        // id-ordered, like a snapshot load
        rows.sort((a, b) -> Long.compare((Long) a.getField("id"), (Long) b.getField("id")));
      }
      return writeData(table, rows);
    }

    private DeleteFile randomDeleteFile() {
      LocalDate date = daily ? FIRST_DAY.plusDays(random.nextInt(4)) : FIRST_DAY;
      List<Record> existing = written.getOrDefault(date, ImmutableList.of());
      List<Record> deleted = Lists.newArrayList();
      int count = 5 + random.nextInt(40);
      for (int i = 0; i < count; i++) {
        Record source =
            !existing.isEmpty() && random.nextInt(3) > 0
                ? existing.get(random.nextInt(existing.size()))
                : randomRow(date);
        Record key = GenericRecord.create(keys);
        for (Types.NestedField column : keys.columns()) {
          key.setField(column.name(), source.getField(column.name()));
        }
        deleted.add(key);
      }
      if (nulls) {
        Record key = GenericRecord.create(keys);
        for (Types.NestedField column : keys.columns()) {
          key.setField(
              column.name(), column.isOptional() ? null : randomRow(date).getField(column.name()));
        }
        deleted.add(key);
      }
      return writeEqualityDeletes(table, eqIds, daily ? randomRow(date) : null, deleted);
    }

    private Record randomRow(LocalDate date) {
      long id = randomLong(random, 30);
      Long other = nulls && random.nextInt(25) == 0 ? null : randomLong(random, 6);
      OffsetDateTime ts = EPOCH.plusNanos(1_000L * (random.nextInt(5) - 2) * 86_400_000_000L);
      return row(id, date, other, ts, random.nextInt(5) - 2);
    }
  }

  static final class Comparison {
    private EqualityDeleteResolver.Result generic;
    private EqualityDeleteResolver.Result fast;
    private EqualityDeleteResolver.Result warm;
    private EqualityDeleteResolver.Result tiny;
    private EqualityDeleteResolver.Result uncached;
  }

  static long randomLong(Random random, int range) {
    return random.nextInt(12) == 0
        ? SPECIAL[random.nextInt(SPECIAL.length)]
        : random.nextInt(2 * range + 1) - range;
  }

  static Table newTable(File dir, String name, PartitionSpec spec) {
    return new HadoopTables()
        .create(
            SCHEMA,
            spec,
            ImmutableMap.of("format-version", "2"),
            dir.getAbsolutePath() + "/" + name);
  }

  static Record row(long id, LocalDate date, Long other, OffsetDateTime ts, int n) {
    Record record = GenericRecord.create(SCHEMA);
    record.setField("id", id);
    record.setField("date", date);
    record.setField("other", other);
    record.setField("data", "d" + id);
    record.setField("code", "c" + (other == null ? 0 : other % 3));
    record.setField("ts", ts == null ? EPOCH : ts);
    record.setField("n", n);
    return record;
  }

  static Record keyRecord(Schema keys, Object... values) {
    Record key = GenericRecord.create(keys);
    for (int i = 0; i < values.length; i++) {
      key.set(i, values[i]);
    }
    return key;
  }

  private static OutputFileFactory fileFactory(Table table) {
    return OutputFileFactory.builderFor(table, 1, System.nanoTime())
        .operationId(UUID.randomUUID().toString())
        .format(FileFormat.PARQUET)
        .build();
  }

  private static PartitionKey partition(Table table, Record row) {
    PartitionKey key = new PartitionKey(table.spec(), table.schema());
    key.partition(new InternalRecordWrapper(table.schema().asStruct()).wrap(row));
    return key;
  }

  /** One data file of {@code rows}, all in the first row's partition. */
  static DataFile writeData(Table table, List<Record> rows) {
    GenericFileWriterFactory factory =
        new GenericFileWriterFactory.Builder(table)
            .dataSchema(table.schema())
            .dataFileFormat(FileFormat.PARQUET)
            .build();
    OutputFileFactory files = fileFactory(table);
    DataWriter<Record> writer;
    if (table.spec().isUnpartitioned()) {
      writer = factory.newDataWriter(files.newOutputFile(), table.spec(), null);
    } else {
      PartitionKey key = partition(table, rows.get(0));
      writer = factory.newDataWriter(files.newOutputFile(table.spec(), key), table.spec(), key);
    }
    try (DataWriter<Record> closing = writer) {
      rows.forEach(closing::write);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return writer.toDataFile();
  }

  /** One key-only equality-delete file, in {@code partitionRow}'s partition (null: global). */
  static DeleteFile writeEqualityDeletes(
      Table table, int[] eqIds, Record partitionRow, List<Record> keys) {
    Schema keySchema =
        TypeUtil.select(table.schema(), Arrays.stream(eqIds).boxed().collect(Collectors.toSet()));
    GenericFileWriterFactory factory =
        new GenericFileWriterFactory.Builder(table)
            .dataSchema(table.schema())
            .dataFileFormat(FileFormat.PARQUET)
            .deleteFileFormat(FileFormat.PARQUET)
            .equalityFieldIds(eqIds)
            .equalityDeleteRowSchema(keySchema)
            .build();
    OutputFileFactory files = fileFactory(table);
    EqualityDeleteWriter<Record> writer;
    if (partitionRow == null) {
      writer = factory.newEqualityDeleteWriter(files.newOutputFile(), table.spec(), null);
    } else {
      PartitionKey key = partition(table, partitionRow);
      writer =
          factory.newEqualityDeleteWriter(
              files.newOutputFile(table.spec(), key), table.spec(), key);
    }
    try (EqualityDeleteWriter<Record> closing = writer) {
      keys.forEach(closing::write);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return writer.toDeleteFile();
  }

  /** Every live position delete of {@code branch}: data file -> sorted positions. */
  static Map<String, List<Long>> positionDeletes(Table table, String branch) throws IOException {
    table.refresh();
    Map<String, List<Long>> positions = Maps.newTreeMap();
    Set<String> seen = Sets.newHashSet();
    Schema projection =
        new Schema(MetadataColumns.DELETE_FILE_PATH, MetadataColumns.DELETE_FILE_POS);
    try (CloseableIterable<FileScanTask> tasks = table.newScan().useRef(branch).planFiles()) {
      for (FileScanTask task : tasks) {
        for (DeleteFile delete : task.deletes()) {
          assertThat(delete.content()).isEqualTo(FileContent.POSITION_DELETES);
          if (!seen.add(delete.location())) {
            continue;
          }
          try (CloseableIterable<Record> rows =
              FormatModelRegistry.readBuilder(
                      delete.format(), Record.class, table.io().newInputFile(delete.location()))
                  .project(projection)
                  .build()) {
            for (Record row : rows) {
              positions
                  .computeIfAbsent(row.get(0).toString(), file -> Lists.newArrayList())
                  .add((Long) row.get(1));
            }
          }
        }
      }
    }
    positions.values().forEach(list -> list.sort(Long::compare));
    return positions;
  }

  /** The rows a reader sees at {@code snapshotId}, sorted. */
  static List<String> rowsAt(Table table, long snapshotId) throws IOException {
    table.refresh();
    List<String> rows = Lists.newArrayList();
    try (CloseableIterable<Record> records =
        IcebergGenerics.read(table).useSnapshot(snapshotId).build()) {
      int columns = table.schema().columns().size();
      for (Record record : records) {
        // the reader appends _pos to rows of files with position deletes
        StringBuilder row = new StringBuilder();
        for (int i = 0; i < columns; i++) {
          row.append(record.get(i)).append('|');
        }
        rows.add(row.toString());
      }
    }
    rows.sort(String::compareTo);
    return rows;
  }
}
