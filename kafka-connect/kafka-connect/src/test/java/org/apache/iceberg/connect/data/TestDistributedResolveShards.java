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

import static org.apache.iceberg.connect.data.TestEqualityDeleteResolverCompositeKeys.FIRST_DAY;
import static org.apache.iceberg.connect.data.TestEqualityDeleteResolverCompositeKeys.SCHEMA;
import static org.apache.iceberg.connect.data.TestEqualityDeleteResolverCompositeKeys.newTable;
import static org.apache.iceberg.connect.data.TestEqualityDeleteResolverCompositeKeys.positionDeletes;
import static org.apache.iceberg.connect.data.TestEqualityDeleteResolverCompositeKeys.randomLong;
import static org.apache.iceberg.connect.data.TestEqualityDeleteResolverCompositeKeys.row;
import static org.apache.iceberg.connect.data.TestEqualityDeleteResolverCompositeKeys.rowsAt;
import static org.apache.iceberg.connect.data.TestEqualityDeleteResolverCompositeKeys.writeData;
import static org.apache.iceberg.connect.data.TestEqualityDeleteResolverCompositeKeys.writeEqualityDeletes;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.io.IOException;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Streamkap: the distributed resolve (phase 1) against the central one, over random tables. For
 * every seed: the union of the shards, for several shard counts, commits exactly the position
 * deletes of the central resolve and reads exactly the rows of the unresolved snapshot; and the
 * flag-off resolve commits the same snapshot as the resolver before the phase-1 split ({@link
 * LegacyEqualityDeleteResolver}).
 */
public class TestDistributedResolveShards {

  // env RESOLVE_SHARDS_SEEDS for a longer run, RESOLVE_SHARDS_FIRST_SEED to move the window
  private static final int SEEDS =
      Integer.parseInt(System.getenv().getOrDefault("RESOLVE_SHARDS_SEEDS", "12"));
  private static final int FIRST_SEED =
      Integer.parseInt(System.getenv().getOrDefault("RESOLVE_SHARDS_FIRST_SEED", "0"));
  private static final int[] SHARD_COUNTS = {1, 2, 3, 5, 8};
  private static final int[][] KEYS = {{1}, {1, 3}, {1, 2}};
  private static final java.util.function.Function<Long, Integer> BUCKET =
      org.apache.iceberg.transforms.Transforms.<Long>bucket(4).bind(Types.LongType.get());

  @TempDir File tempDir;

  /** Partition layouts: day only; day then day + bucket(id) (two specs); unpartitioned then day. */
  enum Layout {
    DAY,
    DAY_THEN_BUCKET,
    UNPARTITIONED_THEN_DAY
  }

  @Test
  public void testShardUnionEqualsCentralResolveOnRandomTables() throws IOException {
    for (int seed = FIRST_SEED; seed < FIRST_SEED + SEEDS; seed++) {
      Random random = new Random(seed);
      Layout layout = Layout.values()[seed % Layout.values().length];
      int[] eqIds = KEYS[(seed / Layout.values().length) % KEYS.length];
      boolean composite = random.nextBoolean();
      String name = "t" + seed + "-" + layout + "-" + Arrays.toString(eqIds) + "-" + composite;
      try {
        checkSeed(name, random, layout, eqIds, composite);
      } catch (AssertionError | RuntimeException e) {
        throw new AssertionError("seed " + seed + " (" + name + ")", e);
      }
    }
  }

  private void checkSeed(String name, Random random, Layout layout, int[] eqIds, boolean composite)
      throws IOException {
    Table table = newTable(tempDir, name, initialSpec(layout));
    Generator generator = new Generator(table, random, eqIds, 60);
    // a snapshot-era load, then cycles of upserts (deletes + rows) over many days
    RowDelta load = table.newRowDelta();
    for (int file = 0; file < 16; file++) {
      load.addRows(generator.dataFile());
    }
    load.commit();
    for (int round = 0; round < 3; round++) {
      if (round == 1 && layout != Layout.DAY) {
        evolve(table, layout);
      }
      RowDelta next = table.newRowDelta();
      for (int file = 0; file < 6 + random.nextInt(6); file++) {
        next.addDeletes(generator.deleteFile());
      }
      for (int file = 0; file < 4; file++) {
        next.addRows(generator.dataFile());
      }
      next.commit();
    }
    table.refresh();
    Snapshot head = table.currentSnapshot();
    List<String> expected = rowsAt(table, head.snapshotId());
    List<DeleteFile> equalityDeletes = EqualityDeleteResolver.liveEqualityDeletes(table, head);
    assertThat(equalityDeletes).isNotEmpty();
    assertThat(EqualityDeleteResolver.hasGlobalEqualityDeletes(table, equalityDeletes))
        .isEqualTo(layout == Layout.UNPARTITIONED_THEN_DAY);

    // today's code, before the split, and the flag-off path after it
    table.manageSnapshots().createBranch("legacy", head.snapshotId()).commit();
    table.manageSnapshots().createBranch("central", head.snapshotId()).commit();
    LegacyEqualityDeleteResolver.Result legacy =
        new LegacyEqualityDeleteResolver(2, 1L << 26, 0, composite).resolve(table, "legacy");
    EqualityDeleteResolver.Result central =
        new EqualityDeleteResolver(2, 1L << 26, 0, composite).resolve(table, "central");
    table.refresh();
    Snapshot legacySnapshot = table.snapshot("legacy");
    Snapshot centralSnapshot = table.snapshot("central");
    assertThat(centralSnapshot.parentId()).isEqualTo(head.snapshotId());
    assertThat(centralSnapshot.operation()).isEqualTo(legacySnapshot.operation());
    assertThat(centralSnapshot.summary()).isEqualTo(legacySnapshot.summary());
    assertThat(central.deletedRows()).isEqualTo(legacy.deletedRows());
    assertThat(central.scannedRows()).isEqualTo(legacy.scannedRows());
    assertThat(central.skippedFiles()).isEqualTo(legacy.skippedFiles());
    assertThat(central.positionDeleteFiles()).isEqualTo(legacy.positionDeleteFiles());
    assertThat(central.equalityDeleteFiles()).isEqualTo(legacy.equalityDeleteFiles());
    assertThat(central.details().keyPath()).isEqualTo(legacy.details().keyPath());
    Map<String, List<Long>> reference = positionDeletes(table, "legacy");
    assertThat(positionDeletes(table, "central")).isEqualTo(reference);
    assertThat(rowsAt(table, legacySnapshot.snapshotId())).isEqualTo(expected);
    assertThat(rowsAt(table, centralSnapshot.snapshotId())).isEqualTo(expected);
    ResolveAssertions.assertBigQueryReadable(table, centralSnapshot, true);

    Map<String, DataFile> liveDataFiles = Maps.newHashMap();
    try (org.apache.iceberg.io.CloseableIterable<org.apache.iceberg.FileScanTask> tasks =
        table.newScan().useSnapshot(head.snapshotId()).planFiles()) {
      tasks.forEach(task -> liveDataFiles.put(task.file().location(), task.file()));
    }
    for (int shardCount : SHARD_COUNTS) {
      String branch = "sharded" + shardCount;
      table.manageSnapshots().createBranch(branch, head.snapshotId()).commit();
      List<DeleteFile> union = Lists.newArrayList();
      long deleted = 0;
      Set<String> referenced = new java.util.HashSet<>();
      for (int shard = 0; shard < shardCount; shard++) {
        // a fresh resolver per shard, like a task on another pod, with its own threads and cache
        EqualityDeleteResolver worker =
            new EqualityDeleteResolver(1 + random.nextInt(3), 1L << 26, 0, composite);
        EqualityDeleteResolver.Shard result =
            worker.computeShard(
                table,
                head.snapshotId(),
                ResolveShards.owning(table, ImmutableSet.of(shard), shardCount),
                () -> false);
        for (DeleteFile file : result.positionDeletes()) {
          // shards are disjoint: no data file gets position deletes from two shards
          assertThat(referenced.add(file.location())).isTrue();
          assertThat(
                  ResolveShards.shardOf(
                      table, liveDataFiles.get(ContentFileUtilBridge.referenced(file)), shardCount))
              .isEqualTo(shard);
        }
        union.addAll(result.positionDeletes());
        deleted += result.result().deletedRows();
      }
      assertThat(deleted)
          .as("rows deleted by %s shards", shardCount)
          .isEqualTo(central.deletedRows());
      assertThat(union).hasSize(central.positionDeleteFiles());
      // through manifests, the way workers hand them over
      List<DeleteFile> handedOver =
          ResolveManifests.read(table, ResolveManifests.write(table, head.snapshotId(), union));
      new EqualityDeleteResolver(1)
          .commitShards(
              table,
              branch,
              head,
              equalityDeletes,
              handedOver,
              ImmutableMap.of("streamkap.resolve-shards", String.valueOf(shardCount)));
      table.refresh();
      Snapshot sharded = table.snapshot(branch);
      assertThat(positionDeletes(table, branch)).as(branch).isEqualTo(reference);
      assertThat(rowsAt(table, sharded.snapshotId())).as(branch).isEqualTo(expected);
      ResolveAssertions.assertBigQueryReadable(table, sharded, true);
      for (String key :
          ImmutableSet.of(
              "added-position-delete-files",
              "added-position-deletes",
              "removed-equality-delete-files",
              "removed-equality-deletes",
              "total-equality-deletes",
              "total-position-deletes",
              "total-records",
              "streamkap.equality-deletes-resolved")) {
        assertThat(sharded.summary().get(key))
            .as("%s %s", branch, key)
            .isEqualTo(centralSnapshot.summary().get(key));
      }
    }
  }

  private static PartitionSpec initialSpec(Layout layout) {
    return layout == Layout.UNPARTITIONED_THEN_DAY
        ? PartitionSpec.unpartitioned()
        : PartitionSpec.builderFor(SCHEMA).day("date").build();
  }

  private static void evolve(Table table, Layout layout) {
    if (layout == Layout.DAY_THEN_BUCKET) {
      table.updateSpec().addField(Expressions.bucket("id", 4)).commit();
    } else {
      table.updateSpec().addField(Expressions.day("date")).commit();
    }
  }

  /** Random rows over {@code days} days; deletes mostly hit written keys. */
  private static final class Generator {
    private final Table table;
    private final Random random;
    private final int[] eqIds;
    private final int days;
    private final Schema keys;
    private final Map<LocalDate, List<Record>> written = Maps.newHashMap();

    Generator(Table table, Random random, int[] eqIds, int days) {
      this.table = table;
      this.random = random;
      this.eqIds = eqIds;
      this.days = days;
      this.keys = TypeUtil.select(SCHEMA, Arrays.stream(eqIds).boxed().collect(Collectors.toSet()));
    }

    DataFile dataFile() {
      LocalDate date = FIRST_DAY.plusDays(random.nextInt(days));
      List<Record> rows = Lists.newArrayList();
      int count = 20 + random.nextInt(60);
      for (int i = 0; i < count; i++) {
        Record row = randomRow(date);
        rows.add(row);
      }
      if (bucketed()) {
        // day + bucket(id): a data file holds one partition, so keep the first row's bucket
        int bucket = BUCKET.apply((Long) rows.get(0).getField("id"));
        rows.removeIf(row -> BUCKET.apply((Long) row.getField("id")) != bucket);
      }
      rows.forEach(row -> written.computeIfAbsent(date, d -> Lists.newArrayList()).add(row));
      return writeData(table, rows);
    }

    DeleteFile deleteFile() {
      LocalDate date = FIRST_DAY.plusDays(random.nextInt(days));
      List<Record> existing =
          table.spec().isUnpartitioned()
              ? written.values().stream().flatMap(List::stream).collect(Collectors.toList())
              : written.getOrDefault(date, List.of());
      List<Record> deleted = Lists.newArrayList();
      int count = 3 + random.nextInt(30);
      Record partitionRow = existing.isEmpty() ? randomRow(date) : existing.get(0);
      for (int i = 0; i < count; i++) {
        Record source =
            !existing.isEmpty() && random.nextInt(4) > 0
                ? existing.get(random.nextInt(existing.size()))
                : randomRow(date);
        if (bucketed()
            && !BUCKET
                .apply((Long) source.getField("id"))
                .equals(BUCKET.apply((Long) partitionRow.getField("id")))) {
          // an equality delete holds keys of its own partition only
          continue;
        }
        Record key = GenericRecord.create(keys);
        for (Types.NestedField column : keys.columns()) {
          key.setField(column.name(), source.getField(column.name()));
        }
        deleted.add(key);
      }
      return writeEqualityDeletes(
          table, eqIds, table.spec().isUnpartitioned() ? null : partitionRow, deleted);
    }

    private boolean bucketed() {
      return table.spec().fields().size() > 1;
    }

    private Record randomRow(LocalDate date) {
      long id = randomLong(random, 40);
      Long other = random.nextInt(30) == 0 ? null : randomLong(random, 5);
      return row(id, date, other, null, random.nextInt(5) - 2);
    }
  }

  /** Helper used by both shard checks. */
  static final class ContentFileUtilBridge {
    private ContentFileUtilBridge() {}

    static String referenced(DeleteFile file) {
      return org.apache.iceberg.util.ContentFileUtil.referencedDataFileLocation(file);
    }
  }

  @Test
  public void testShardFunctionIsStableAndSpreadsDays() {
    Table table = newTable(tempDir, "spread", PartitionSpec.builderFor(SCHEMA).day("date").build());
    int shardCount = 7;
    int[] perShard = new int[shardCount];
    for (int day = 0; day < 730; day++) {
      Record dayRow = row(1, FIRST_DAY.plusDays(day), 1L, null, 0);
      DataFile file = writeData(table, List.of(dayRow));
      int shard = ResolveShards.shardOf(table, file, shardCount);
      assertThat(ResolveShards.shardOf(table, file, shardCount)).isEqualTo(shard);
      perShard[shard]++;
      if (day > 40) {
        break;
      }
    }
    // every shard gets some of 42 days at 7 shards
    assertThat(IntStream.of(perShard).filter(count -> count == 0).count()).isLessThanOrEqualTo(1);
  }
}
