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
import java.time.LocalDate;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.TypeUtil;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

/**
 * Resolver wall time on a {@code transactions}-shaped table with a two-long key {@code (id,
 * other)}: {@code day(date)} partitions, BENCH_FILES data files of BENCH_ROWS rows (default 2000 x
 * 1200), id-ordered per day. Three delete shapes, each resolved by the generic path, the composite
 * fast path with a cold key cache, then warm: CDC (random existing keys of every partition, every
 * file targeted and written), sparse CDC (every file targeted, few written) and a snapshot re-send
 * (keys of one id range plus one far key, so bounds prune most targets). Local disk, so per-file
 * open costs far less than on GCS. Non-asserting except for equal results; run with
 * RESOLVER_COMPOSITE_BENCH=true.
 */
@Tag("performance")
@EnabledIfEnvironmentVariable(named = "RESOLVER_COMPOSITE_BENCH", matches = "true")
public class TestEqualityDeleteResolverCompositeBench {

  private static final int FILES = envInt("BENCH_FILES", 2_000);
  private static final int ROWS = envInt("BENCH_ROWS", 1_200);
  private static final int DAYS = envInt("BENCH_DAYS", 100);
  private static final int THREADS = envInt("BENCH_THREADS", 8);
  private static final int CDC_KEYS_PER_DAY = envInt("BENCH_CDC_KEYS_PER_DAY", 600);
  private static final int[] KEY = {1, 3};

  @TempDir File warehouse;

  @Test
  public void fastVersusGenericColdVersusWarm() throws Exception {
    Table table =
        TestEqualityDeleteResolverCompositeKeys.newTable(
            warehouse,
            "transactions",
            PartitionSpec.builderFor(TestEqualityDeleteResolverCompositeKeys.SCHEMA)
                .day("date")
                .build());
    int filesPerDay = FILES / DAYS;
    long rowsPerDay = (long) filesPerDay * ROWS;
    long loadStart = System.nanoTime();
    ExecutorService pool = Executors.newFixedThreadPool(Math.max(1, THREADS));
    try {
      List<Future<List<DataFile>>> days = Lists.newArrayList();
      for (int day = 0; day < DAYS; day++) {
        int at = day;
        days.add(pool.submit(() -> writeDay(table, at, filesPerDay)));
      }
      AppendFiles append = table.newFastAppend();
      for (Future<List<DataFile>> day : days) {
        day.get().forEach(append::appendFile);
      }
      append.commit();
    } finally {
      pool.shutdownNow();
    }
    long loaded = table.currentSnapshot().snapshotId();
    System.out.printf(
        Locale.ROOT,
        "bench load files=%d rows/file=%d days=%d threads=%d cpus=%d heap=%dMB load=%.1fs%n",
        filesPerDay * DAYS,
        ROWS,
        DAYS,
        THREADS,
        Runtime.getRuntime().availableProcessors(),
        Runtime.getRuntime().maxMemory() >> 20,
        (System.nanoTime() - loadStart) / 1e9);

    Schema keys = TypeUtil.select(table.schema(), Sets.newHashSet(1, 3));
    Random random = new Random(7);
    long lastIndex = rowsPerDay - 1;
    // CDC: random existing keys of every day, most files get a position-delete file
    commitDeletes(
        table,
        "cdc",
        loaded,
        keys,
        day -> {
          List<Long> ids = Lists.newArrayList();
          for (int i = 0; i < CDC_KEYS_PER_DAY; i++) {
            ids.add(id(day, (long) (random.nextDouble() * rowsPerDay)));
          }
          return ids;
        });
    // sparse CDC: 20 random keys a day spanning the day's id range, every file is targeted and
    // most hold no deleted key: the read and membership cost without the position-delete writes
    commitDeletes(
        table,
        "sparse",
        loaded,
        keys,
        day -> {
          List<Long> ids = Lists.newArrayList(id(day, 0), id(day, lastIndex));
          for (int i = 0; i < 18; i++) {
            ids.add(id(day, (long) (random.nextDouble() * rowsPerDay)));
          }
          return ids;
        });
    // snapshot re-send: every other key of each day's first file, plus the day's last key, so
    // the planner targets every file and bounds prune all but the first and last
    commitDeletes(
        table,
        "resend",
        loaded,
        keys,
        day -> {
          List<Long> ids = Lists.newArrayList(id(day, lastIndex));
          for (int i = 0; i < ROWS; i += 2) {
            ids.add(id(day, i));
          }
          return ids;
        });

    for (String base : new String[] {"cdc", "sparse", "resend"}) {
      long head = table.snapshot(base).snapshotId();
      for (String run : new String[] {"generic", "cold", "warm"}) {
        table.manageSnapshots().createBranch(base + "-" + run, head).commit();
      }
      EqualityDeleteResolver generic =
          new EqualityDeleteResolver(
              THREADS, EqualityDeleteResolver.DEFAULT_KEY_CACHE_BYTES, 0, false);
      EqualityDeleteResolver fast =
          new EqualityDeleteResolver(
              THREADS, EqualityDeleteResolver.DEFAULT_KEY_CACHE_BYTES, 0, true);
      EqualityDeleteResolver.Result genericResult = timed(base, "generic", generic, table);
      EqualityDeleteResolver.Result cold = timed(base, "fast-cold", fast, table, base + "-cold");
      EqualityDeleteResolver.Result warm = timed(base, "fast-warm", fast, table, base + "-warm");
      assertThat(cold.deletedRows()).isEqualTo(genericResult.deletedRows());
      assertThat(warm.deletedRows()).isEqualTo(genericResult.deletedRows());
      assertThat(TestEqualityDeleteResolverCompositeKeys.positionDeletes(table, base + "-cold"))
          .isEqualTo(
              TestEqualityDeleteResolverCompositeKeys.positionDeletes(table, base + "-generic"));
    }
  }

  private static EqualityDeleteResolver.Result timed(
      String base, String name, EqualityDeleteResolver resolver, Table table) {
    return timed(base, name, resolver, table, base + "-generic");
  }

  private static EqualityDeleteResolver.Result timed(
      String base, String name, EqualityDeleteResolver resolver, Table table, String branch) {
    long start = System.nanoTime();
    EqualityDeleteResolver.Result result = resolver.resolve(table, branch);
    System.out.printf(
        Locale.ROOT,
        "bench %s %-9s wall=%5d ms | %s%n  per-file: %s%n",
        base,
        name,
        (System.nanoTime() - start) / 1_000_000,
        result,
        result.fileStats());
    return result;
  }

  /** One equality-delete file per day on a new branch {@code branch} from {@code from}. */
  private static void commitDeletes(
      Table table,
      String branch,
      long from,
      Schema keys,
      java.util.function.IntFunction<List<Long>> idsOfDay) {
    table.manageSnapshots().createBranch(branch, from).commit();
    RowDelta delta = table.newRowDelta().toBranch(branch);
    for (int day = 0; day < DAYS; day++) {
      List<Record> deleted = Lists.newArrayList();
      for (long id : idsOfDay.apply(day)) {
        deleted.add(TestEqualityDeleteResolverCompositeKeys.keyRecord(keys, id, other(id)));
      }
      delta.addDeletes(
          TestEqualityDeleteResolverCompositeKeys.writeEqualityDeletes(
              table, KEY, row(id(day, 0), day), deleted));
    }
    delta.commit();
  }

  /** Day {@code day}'s i-th id: ids interleave over the days, increasing within a day. */
  private static long id(int day, long index) {
    return day + index * DAYS;
  }

  private static long other(long id) {
    return id % 1_000;
  }

  private static Record row(long id, int day) {
    return TestEqualityDeleteResolverCompositeKeys.row(
        id,
        LocalDate.of(2024, 1, 1).plusDays(day),
        other(id),
        TestEqualityDeleteResolverCompositeKeys.EPOCH,
        0);
  }

  private static List<DataFile> writeDay(Table table, int day, int files) {
    List<DataFile> written = Lists.newArrayList();
    for (int file = 0; file < files; file++) {
      List<Record> rows = Lists.newArrayListWithCapacity(ROWS);
      for (int i = 0; i < ROWS; i++) {
        rows.add(row(id(day, (long) file * ROWS + i), day));
      }
      written.add(TestEqualityDeleteResolverCompositeKeys.writeData(table, rows));
    }
    return written;
  }

  private static int envInt(String name, int defaultValue) {
    String value = System.getenv(name);
    return value == null || value.isEmpty() ? defaultValue : Integer.parseInt(value);
  }
}
