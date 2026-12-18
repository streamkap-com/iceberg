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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Random;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

/**
 * Worst case for BigQuery's equality-delete limit: every row lands in today's day() partition, a
 * share of each commit updates older keys of today. Each cycle commits the sink's upsert output to
 * the {@code ingest} branch, resolves its equality deletes into position deletes with {@link
 * EqualityDeleteResolver}, then fast-forwards {@code main}, which is what readers see. Reports the
 * resolver's time per cycle as today's partition grows, and BigQuery's per-data-file delete counts
 * on {@code main}. Run with ICEBERG_PERF=true; PERF_ROWS_PER_COMMIT, PERF_COMMITS, PERF_UPDATE_PCT,
 * PERF_RESOLVE_THREADS tune it (5 min at 25k rows/s = 7.5M rows per commit).
 */
@Tag("performance")
@EnabledIfEnvironmentVariable(named = "ICEBERG_PERF", matches = "true")
public class TestEqualityDeleteResolverPerf {

  private static final int ROWS_PER_COMMIT = envInt("PERF_ROWS_PER_COMMIT", 750_000);
  private static final int COMMITS = envInt("PERF_COMMITS", 12);
  private static final int UPDATE_PCT = envInt("PERF_UPDATE_PCT", 5);
  private static final int THREADS = envInt("PERF_RESOLVE_THREADS", 8);
  private static final String INGEST = "ingest";

  private static final Schema SCHEMA =
      new Schema(
          ImmutableList.of(
              Types.NestedField.required(1, "id", Types.LongType.get()),
              Types.NestedField.optional(2, "date", Types.DateType.get()),
              Types.NestedField.optional(3, "account_id", Types.LongType.get()),
              Types.NestedField.optional(4, "amount", Types.DecimalType.of(18, 2)),
              Types.NestedField.optional(5, "status", Types.StringType.get()),
              Types.NestedField.optional(6, "description", Types.StringType.get())),
          ImmutableSet.of(1));

  @TempDir File warehouse;

  @Test
  public void resolveEveryCommitOnTodaysPartition() throws Exception {
    Path out = Path.of(System.getenv().getOrDefault("PERF_OUT", "build/perf")).toAbsolutePath();
    Files.createDirectories(out);
    Path reportFile =
        out.resolve(
            "resolver-"
                + DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss")
                    .format(java.time.LocalDateTime.now())
                + ".txt");
    List<String> report = Lists.newArrayList();
    report.add(
        String.format(
            "params rows/commit=%d commits=%d update=%d%% resolve-threads=%d cpus=%d max-heap=%dMB",
            ROWS_PER_COMMIT,
            COMMITS,
            UPDATE_PCT,
            THREADS,
            Runtime.getRuntime().availableProcessors(),
            Runtime.getRuntime().maxMemory() >> 20));

    Table table =
        new HadoopTables()
            .create(
                SCHEMA,
                PartitionSpec.builderFor(SCHEMA).day("date").build(),
                ImmutableMap.of("format-version", "2"),
                warehouse.getAbsolutePath() + "/transactions");
    EqualityDeleteResolver resolver = new EqualityDeleteResolver(THREADS);
    Random random = new Random(7);
    LocalDate today = LocalDate.of(2026, 12, 18);
    String description = "card purchase " + "x".repeat(80);
    long nextId = 0;
    long todayRows = 0;

    for (int commit = 0; commit < COMMITS; commit++) {
      List<Record> rows = Lists.newArrayListWithCapacity(ROWS_PER_COMMIT);
      for (int i = 0; i < ROWS_PER_COMMIT; i++) {
        boolean update = nextId > 0 && random.nextInt(100) < UPDATE_PCT;
        long id = update ? (long) (random.nextDouble() * nextId) : nextId++;
        Record row = GenericRecord.create(SCHEMA);
        row.setField("id", id);
        row.setField("date", today);
        row.setField("account_id", id % 50_000);
        row.setField("amount", java.math.BigDecimal.valueOf(random.nextInt(1_000_000), 2));
        row.setField("status", update ? "posted" : "pending");
        row.setField("description", description);
        rows.add(row);
      }

      long t0 = System.nanoTime();
      TestEqualityDeleteResolver.upsert(table, INGEST, rows);
      long written = System.nanoTime();
      EqualityDeleteResolver.Result result = resolver.resolve(table, INGEST);
      long resolved = System.nanoTime();
      table.manageSnapshots().fastForwardBranch(SnapshotRef.MAIN_BRANCH, INGEST).commit();
      long published = System.nanoTime();
      todayRows = nextId;

      report.add(
          String.format(
              "commit %d today-keys=%d write %.1fs -> resolve %.1fs (%.1fM id/s scanned) -> publish %d ms | %s",
              commit,
              todayRows,
              (written - t0) / 1e9,
              (resolved - written) / 1e9,
              result.scannedRows() / Math.max(1e-9, (resolved - written) / 1e9) / 1e6,
              (published - resolved) / 1_000_000,
              result));
      report.add("  main " + TestUpsertDayPartitionPerf.bigQueryLoad(table));
    }

    long count = 0;
    try (CloseableIterable<Record> rows = IcebergGenerics.read(table).select("id").build()) {
      for (Record ignored : rows) {
        count++;
      }
    }
    report.add(String.format("verify main rows=%d expected=%d", count, nextId));

    Files.write(reportFile, report, StandardCharsets.UTF_8);
    report.forEach(System.out::println);
    System.out.println("report " + reportFile);
    assertThat(count).isEqualTo(nextId);
  }

  private static int envInt(String name, int defaultValue) {
    String value = System.getenv(name);
    return value == null || value.isEmpty() ? defaultValue : Integer.parseInt(value);
  }
}
