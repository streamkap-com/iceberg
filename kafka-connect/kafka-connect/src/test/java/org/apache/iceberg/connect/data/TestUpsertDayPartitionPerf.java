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
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.stream.Collectors;
import jdk.jfr.Configuration;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordedFrame;
import jdk.jfr.consumer.RecordedStackTrace;
import jdk.jfr.consumer.RecordingFile;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Types;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

/**
 * Load harness for one sink task writing an upsert snapshot into a day()-partitioned table: the
 * real SinkWriter path (RecordConverter, PartitionedDeltaWriter, Parquet data + full-row equality
 * delete files) against a local HadoopCatalog whose FileIO sleeps on every file close (object store
 * upload latency), then a RowDelta commit per cycle and a TableCompactor run. Reports rows/s, CPU
 * and allocation per row, retained heap with all partitions open, close time, and the CPU and
 * allocation hotspots from an in-process JFR recording. Run with ICEBERG_PERF=true; knobs are the
 * PERF_* environment variables below.
 */
@Tag("performance")
@EnabledIfEnvironmentVariable(named = "ICEBERG_PERF", matches = "true")
public class TestUpsertDayPartitionPerf {

  private static final int PARTITIONS = envInt("PERF_PARTITIONS", 700);
  private static final int ROWS_PER_COMMIT = envInt("PERF_ROWS_PER_COMMIT", 200_000);
  private static final int COMMITS = envInt("PERF_COMMITS", 4);
  private static final int BATCH = envInt("PERF_BATCH", 1000);
  private static final int CLOSE_LATENCY_MS = envInt("PERF_CLOSE_LATENCY_MS", 0);
  private static final int CLOSE_THREADS = envInt("PERF_CLOSE_THREADS", 1);
  private static final int UPDATE_PCT = envInt("PERF_UPDATE_PCT", 0);
  private static final int JSON_BYTES = envInt("PERF_JSON_BYTES", 600);
  private static final int STRING_COLS = envInt("PERF_STRING_COLS", 50);
  private static final boolean COMPACT = envInt("PERF_COMPACT", 1) == 1;
  // iceberg.tables.upsert-key-only-deletes: 1 writes key-only equality deletes
  private static final boolean KEY_ONLY_DELETES = envInt("PERF_KEY_ONLY_DELETES", 0) == 1;
  private static final boolean JFR = envInt("PERF_JFR", 1) == 1;
  private static final boolean VERIFY = envInt("PERF_VERIFY", 1) == 1;
  private static final int MIN_ROWS_PER_SEC = envInt("PERF_MIN_ROWS_PER_SEC", 0);
  private static final LocalDate FIRST_DAY = LocalDate.of(2024, 1, 1);
  private static final DateTimeFormatter ZONED = DateTimeFormatter.ISO_OFFSET_DATE_TIME;

  @TempDir File warehouse;

  @Test
  public void upsertSnapshotIntoDayPartitions() throws Exception {
    Path out = Path.of(System.getenv().getOrDefault("PERF_OUT", "build/perf")).toAbsolutePath();
    Files.createDirectories(out);
    String stamp =
        DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss").format(java.time.LocalDateTime.now());
    Path jfrFile = out.resolve("perf-" + stamp + ".jfr");
    Path reportFile = out.resolve("perf-" + stamp + ".txt");
    List<String> report = Lists.newArrayList();

    report.add(
        String.format(
            "params page-size="
                + System.getenv("PERF_PAGE_SIZE")
                + " partitions=%d rows/commit=%d commits=%d batch=%d close-latency=%dms close-threads=%d update=%d%% json=%dB string-cols=%d key-only-deletes=%b max-heap=%dMB cpus=%d",
            PARTITIONS,
            ROWS_PER_COMMIT,
            COMMITS,
            BATCH,
            CLOSE_LATENCY_MS,
            CLOSE_THREADS,
            UPDATE_PCT,
            JSON_BYTES,
            STRING_COLS,
            KEY_ONLY_DELETES,
            Runtime.getRuntime().maxMemory() >> 20,
            Runtime.getRuntime().availableProcessors()));

    Recording recording = null;
    if (JFR) {
      recording = new Recording(Configuration.getConfiguration("profile"));
      recording.enable("jdk.ObjectAllocationSample").with("throttle", "1000/s");
      recording.setToDisk(true);
      recording.setDestination(jfrFile);
      recording.start();
    }

    LatencyFileIO.closeLatencyMs = CLOSE_LATENCY_MS;
    org.apache.iceberg.catalog.Catalog catalog = catalog();
    Schema schema = icebergSchema();
    TableIdentifier identifier = TableIdentifier.parse(TABLE);
    report.add(
        "table " + TABLE + " catalog " + System.getenv().getOrDefault("PERF_CATALOG", "local"));
    if (COMPACT_ONLY) {
      Table existing = catalog.loadTable(identifier);
      report.add("  " + bigQueryLoad(existing));
      compact(existing, report, retainedHeap());
      Files.write(reportFile, report, StandardCharsets.UTF_8);
      report.forEach(System.out::println);
      return;
    }
    if (catalog instanceof org.apache.iceberg.catalog.SupportsNamespaces) {
      org.apache.iceberg.catalog.SupportsNamespaces namespaces =
          (org.apache.iceberg.catalog.SupportsNamespaces) catalog;
      if (!namespaces.namespaceExists(identifier.namespace())) {
        namespaces.createNamespace(identifier.namespace());
      }
    }
    Table table =
        catalog.createTable(
            identifier, schema, PartitionSpec.builderFor(schema).day("date").build(), tableProps());

    IcebergSinkConfig config = new IcebergSinkConfig(sinkProps());
    org.apache.kafka.connect.data.Schema connectSchema = connectSchema();
    Random random = new Random(42);
    String json = "{\"k\":\"" + "x".repeat(Math.max(0, JSON_BYTES - 10)) + "\"}";
    long nextId = 0;
    long offset = 0;
    long baseHeap = retainedHeap();
    double sumRowsPerSec = 0;

    for (int commit = 0; commit < COMMITS; commit++) {
      SinkWriter sinkWriter = new SinkWriter(catalog, config);
      long writeNanos = 0;
      long writeCpu = 0;
      long writeAlloc = 0;
      long gcBefore = gcMillis();
      int rows = 0;
      while (rows < ROWS_PER_COMMIT) {
        List<SinkRecord> batch = Lists.newArrayListWithCapacity(BATCH);
        for (int i = 0; i < BATCH; i++) {
          boolean update = commit > 0 && nextId > 0 && random.nextInt(100) < UPDATE_PCT;
          long id = update ? (long) (random.nextDouble() * nextId) : nextId++;
          batch.add(record(connectSchema, id, offset++, json, random));
        }
        long cpu0 = threadCpu();
        long alloc0 = threadAlloc();
        long t0 = System.nanoTime();
        sinkWriter.save(batch);
        writeNanos += System.nanoTime() - t0;
        writeCpu += threadCpu() - cpu0;
        writeAlloc += threadAlloc() - alloc0;
        rows += BATCH;
      }
      long heapOpen = retainedHeap() - baseHeap;
      if (commit == 0) {
        report.addAll(histogram(12));
      }

      long closes0 = LatencyFileIO.CLOSES.get();
      long processCpu0 = processCpu();
      long t0 = System.nanoTime();
      SinkWriterResult result = sinkWriter.completeWrite();
      long closeNanos = System.nanoTime() - t0;
      long closeCpu = processCpu() - processCpu0;
      long closes = LatencyFileIO.CLOSES.get() - closes0;

      int dataFiles = 0;
      int deleteFiles = 0;
      long dataBytes = 0;
      long deleteBytes = 0;
      long deleteRows = 0;
      table.refresh();
      RowDelta rowDelta = table.newRowDelta();
      for (IcebergWriterResult writerResult : result.writerResults()) {
        for (org.apache.iceberg.DataFile file : writerResult.dataFiles()) {
          rowDelta.addRows(file);
          dataFiles++;
          dataBytes += file.fileSizeInBytes();
        }
        for (org.apache.iceberg.DeleteFile file : writerResult.deleteFiles()) {
          rowDelta.addDeletes(file);
          deleteFiles++;
          deleteBytes += file.fileSizeInBytes();
          deleteRows += file.recordCount();
        }
      }
      t0 = System.nanoTime();
      rowDelta.commit();
      long commitNanos = System.nanoTime() - t0;
      sinkWriter.close();

      double rowsPerSec = rows / (writeNanos / 1e9);
      sumRowsPerSec += rowsPerSec;
      report.add(
          String.format(
              "commit %d write rows=%d %.0f rows/s cpu=%.0f%% of wall %.1fus cpu/row %.1fKB alloc/row gc=%dms heap-open=%dMB -> close %.1fs (%d closes, cpu %.1fs) data=%d files %.1fMB eq-delete=%d files %.1fMB %d rows -> commit %.1fs",
              commit,
              rows,
              rowsPerSec,
              100.0 * writeCpu / writeNanos,
              writeCpu / 1e3 / rows,
              writeAlloc / 1024.0 / rows,
              gcMillis() - gcBefore,
              heapOpen >> 20,
              closeNanos / 1e9,
              closes,
              closeCpu / 1e9,
              dataFiles,
              dataBytes / 1048576.0,
              deleteFiles,
              deleteBytes / 1048576.0,
              deleteRows,
              commitNanos / 1e9));
      report.add("  " + bigQueryLoad(table));
    }

    if (COMPACT) {
      compact(table, report, baseHeap);
    }

    if (VERIFY) {
      long t0 = System.nanoTime();
      long count = 0;
      try (CloseableIterable<Record> rows = IcebergGenerics.read(table).select("id").build()) {
        for (Record ignored : rows) {
          count++;
        }
      }
      report.add(
          String.format(
              "verify rows=%d expected=%d (%.1fs)", count, nextId, (System.nanoTime() - t0) / 1e9));
      assertThat(count).isEqualTo(nextId);
    }

    if (recording != null) {
      recording.stop();
      recording.close();
      report.addAll(hotspots(jfrFile));
      report.add("jfr " + jfrFile);
    }

    Files.write(reportFile, report, StandardCharsets.UTF_8);
    report.forEach(System.out::println);
    System.out.println("report " + reportFile);
    assertThat(sumRowsPerSec / COMMITS).isGreaterThanOrEqualTo(MIN_ROWS_PER_SEC);
  }

  // --- workload -------------------------------------------------------------------------------

  private static void compact(Table table, List<String> report, long baseHeap) throws IOException {
    TableCompactor compactor =
        new TableCompactor(
            128L * 1024 * 1024,
            2,
            Integer.MAX_VALUE,
            true,
            1,
            50_000,
            1000,
            Long.MAX_VALUE,
            envInt("PERF_COMPACT_THREADS", 1));
    long cpu0 = processCpu();
    long alloc0 = threadAlloc();
    long gc0 = gcMillis();
    long t0 = System.nanoTime();
    TableCompactor.CompactionResult compaction = compactor.compact(table, null);
    long nanos = System.nanoTime() - t0;
    report.add(
        String.format(
            "compact threads="
                + envInt("PERF_COMPACT_THREADS", 1)
                + " %.1fs cpu %.1fs alloc %.0fMB (compactor thread) gc=%dms heap-after=%dMB -> %s",
            nanos / 1e9,
            (processCpu() - cpu0) / 1e9,
            (threadAlloc() - alloc0) / 1048576.0,
            gcMillis() - gc0,
            (retainedHeap() - baseHeap) >> 20,
            compaction));
    report.add("  " + bigQueryLoad(table));
  }

  private static final String TABLE =
      System.getenv().getOrDefault("PERF_TABLE", "perf.transactions");
  private static final boolean COMPACT_ONLY = envInt("PERF_COMPACT_ONLY", 0) == 1;

  /**
   * local (default): HadoopCatalog in a temp dir with the latency FileIO. lakehouse: Google's
   * Lakehouse Iceberg REST catalog on GCS with application default credentials; PERF_GCP_PROJECT
   * and PERF_GCS_BUCKET (= the catalog name) select where.
   */
  private org.apache.iceberg.catalog.Catalog catalog() {
    if ("lakehouse".equals(System.getenv("PERF_CATALOG"))) {
      String project = System.getenv("PERF_GCP_PROJECT");
      String bucket = System.getenv("PERF_GCS_BUCKET");
      Map<String, String> props = Maps.newHashMap();
      props.put("type", "rest");
      props.put("uri", "https://biglake.googleapis.com/iceberg/v1/restcatalog");
      props.put("warehouse", "gs://" + bucket);
      props.put("rest.auth.type", "google");
      props.put("header.x-goog-user-project", project);
      props.put("gcs.project-id", project);
      props.put(CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.gcp.gcs.GCSFileIO");
      return org.apache.iceberg.CatalogUtil.buildIcebergCatalog(
          "lakehouse", props, new org.apache.hadoop.conf.Configuration());
    }
    HadoopCatalog hadoop = new HadoopCatalog();
    hadoop.setConf(new org.apache.hadoop.conf.Configuration());
    hadoop.initialize(
        "perf",
        Map.of(
            CatalogProperties.WAREHOUSE_LOCATION, warehouse.getAbsolutePath(),
            CatalogProperties.FILE_IO_IMPL, LatencyFileIO.class.getName()));
    return hadoop;
  }

  private static Map<String, String> tableProps() {
    Map<String, String> props = Maps.newHashMap();
    props.put("format-version", "2");
    String pageSize = System.getenv("PERF_PAGE_SIZE");
    if (pageSize != null && !pageSize.isEmpty()) {
      props.put("write.parquet.page-size-bytes", pageSize);
      props.put("write.delete.parquet.page-size-bytes", pageSize);
    }
    return props;
  }

  private static Map<String, String> sinkProps() {
    Map<String, String> props = Maps.newHashMap();
    props.put("iceberg.catalog.warehouse", "unused");
    props.put("iceberg.tables", TABLE);
    props.put("iceberg.tables.upsert-mode-enabled", "true");
    props.put("iceberg.tables.hard-delete-enabled", "true");
    props.put("iceberg.tables.hard-delete-field", "__deleted");
    props.put("iceberg.tables.default-id-columns", "id");
    props.put("iceberg.tables.auto-create-enabled", "false");
    props.put("iceberg.tables.writer-close-threads", String.valueOf(CLOSE_THREADS));
    props.put("iceberg.tables.upsert-key-only-deletes", String.valueOf(KEY_ONLY_DELETES));
    return props;
  }

  private static Schema icebergSchema() {
    List<Types.NestedField> fields = Lists.newArrayList();
    int id = 1;
    fields.add(Types.NestedField.required(id++, "id", Types.LongType.get()));
    fields.add(Types.NestedField.optional(id++, "account_id", Types.LongType.get()));
    fields.add(Types.NestedField.optional(id++, "user_id", Types.LongType.get()));
    fields.add(Types.NestedField.optional(id++, "date", Types.DateType.get()));
    fields.add(Types.NestedField.optional(id++, "created_at", Types.TimestampType.withZone()));
    fields.add(Types.NestedField.optional(id++, "updated_at", Types.TimestampType.withZone()));
    fields.add(Types.NestedField.optional(id++, "amount", Types.DecimalType.of(18, 2)));
    fields.add(Types.NestedField.optional(id++, "original_amount", Types.DecimalType.of(18, 2)));
    fields.add(Types.NestedField.optional(id++, "pending", Types.BooleanType.get()));
    fields.add(Types.NestedField.optional(id++, "metadata", Types.StringType.get()));
    for (int i = 0; i < STRING_COLS; i++) {
      fields.add(Types.NestedField.optional(id++, "s" + i, Types.StringType.get()));
    }
    fields.add(Types.NestedField.optional(id, "__deleted", Types.StringType.get()));
    return new Schema(fields, ImmutableSet.of(1));
  }

  private static org.apache.kafka.connect.data.Schema connectSchema() {
    SchemaBuilder builder = SchemaBuilder.struct().name("perf.transactions.Value");
    builder.field("id", org.apache.kafka.connect.data.Schema.INT64_SCHEMA);
    builder.field("account_id", org.apache.kafka.connect.data.Schema.OPTIONAL_INT64_SCHEMA);
    builder.field("user_id", org.apache.kafka.connect.data.Schema.OPTIONAL_INT64_SCHEMA);
    builder.field("date", org.apache.kafka.connect.data.Date.builder().optional().build());
    org.apache.kafka.connect.data.Schema zoned =
        SchemaBuilder.string().name("io.debezium.time.ZonedTimestamp").optional().build();
    builder.field("created_at", zoned);
    builder.field("updated_at", zoned);
    builder.field("amount", Decimal.builder(2).optional().build());
    builder.field("original_amount", Decimal.builder(2).optional().build());
    builder.field("pending", org.apache.kafka.connect.data.Schema.OPTIONAL_BOOLEAN_SCHEMA);
    builder.field("metadata", org.apache.kafka.connect.data.Schema.OPTIONAL_STRING_SCHEMA);
    for (int i = 0; i < STRING_COLS; i++) {
      builder.field("s" + i, org.apache.kafka.connect.data.Schema.OPTIONAL_STRING_SCHEMA);
    }
    builder.field("__deleted", org.apache.kafka.connect.data.Schema.OPTIONAL_STRING_SCHEMA);
    return builder.build();
  }

  /** The day partition is a function of the key, so an update of a key stays in its partition. */
  private static SinkRecord record(
      org.apache.kafka.connect.data.Schema schema,
      long id,
      long offset,
      String json,
      Random random) {
    long mixed = id * 0x9E3779B97F4A7C15L;
    int day = (int) Math.floorMod(mixed ^ (mixed >>> 29), (long) PARTITIONS);
    LocalDate date = FIRST_DAY.plusDays(day);
    Instant created = date.atStartOfDay(ZoneOffset.UTC).toInstant().plusSeconds(id % 86_400);
    Struct value = new Struct(schema);
    value.put("id", id);
    value.put("account_id", id % 50_000);
    value.put("user_id", id % 20_000);
    value.put("date", java.util.Date.from(date.atStartOfDay(ZoneOffset.UTC).toInstant()));
    value.put("created_at", ZONED.format(created.atOffset(ZoneOffset.UTC)));
    value.put("updated_at", ZONED.format(Instant.now().atOffset(ZoneOffset.UTC)));
    value.put("amount", BigDecimal.valueOf(random.nextInt(1_000_000), 2));
    value.put("original_amount", BigDecimal.valueOf(random.nextInt(1_000_000), 2));
    value.put("pending", (id & 7) == 0);
    value.put("metadata", json);
    for (int i = 0; i < STRING_COLS; i++) {
      value.put("s" + i, "v" + i + "-" + (id % (10 + i * 37)));
    }
    value.put("__deleted", "false");
    return new SinkRecord("perf-topic", 0, null, null, schema, value, offset);
  }

  // --- BigQuery read limits -----------------------------------------------------------------

  static final long BQ_MAX_EQ_DELETE_ROWS = 100_000;
  static final int BQ_MAX_DELETE_FILES = 10_000;

  /**
   * What BigQuery checks per data file, from Iceberg scan planning (DeleteFileIndex): the
   * equality-delete rows and the delete files that apply to it. BigQuery fails the whole query past
   * 100k rows or 10k files on any one data file.
   */
  static String bigQueryLoad(Table table) throws IOException {
    table.refresh();
    // unpruned: every equality delete of the same partition with a higher sequence number, as an
    // engine without key-bounds pruning would apply it (upper bound for BigQuery's count)
    Map<String, List<org.apache.iceberg.DeleteFile>> eqByPartition = Maps.newHashMap();
    if (table.currentSnapshot() != null) {
      for (org.apache.iceberg.ManifestFile manifest :
          table.currentSnapshot().deleteManifests(table.io())) {
        try (org.apache.iceberg.ManifestReader<org.apache.iceberg.DeleteFile> reader =
            org.apache.iceberg.ManifestFiles.readDeleteManifest(
                manifest, table.io(), table.specs())) {
          for (org.apache.iceberg.DeleteFile delete : reader) {
            if (delete.content() == org.apache.iceberg.FileContent.EQUALITY_DELETES) {
              eqByPartition
                  .computeIfAbsent(
                      partitionKey(delete.specId(), delete.partition()), k -> Lists.newArrayList())
                  .add(delete.copyWithoutStats());
            }
          }
        }
      }
    }
    long maxUnprunedEqRows = 0;
    long overLimitUnpruned = 0;
    long dataFiles = 0;
    long maxEqRows = 0;
    long maxDeleteFiles = 0;
    long overLimit = 0;
    long withDeletes = 0;
    try (CloseableIterable<org.apache.iceberg.FileScanTask> tasks = table.newScan().planFiles()) {
      for (org.apache.iceberg.FileScanTask task : tasks) {
        dataFiles++;
        long eqRows = 0;
        for (org.apache.iceberg.DeleteFile delete : task.deletes()) {
          if (delete.content() == org.apache.iceberg.FileContent.EQUALITY_DELETES) {
            eqRows += delete.recordCount();
          }
        }
        int deleteFiles = task.deletes().size();
        if (deleteFiles > 0) {
          withDeletes++;
        }
        long unpruned = 0;
        long dataSeq = task.file().dataSequenceNumber();
        for (org.apache.iceberg.DeleteFile delete :
            eqByPartition.getOrDefault(
                partitionKey(task.file().specId(), task.file().partition()), List.of())) {
          if (delete.dataSequenceNumber() > dataSeq) {
            unpruned += delete.recordCount();
          }
        }
        maxUnprunedEqRows = Math.max(maxUnprunedEqRows, unpruned);
        if (unpruned > BQ_MAX_EQ_DELETE_ROWS) {
          overLimitUnpruned++;
        }
        maxEqRows = Math.max(maxEqRows, eqRows);
        maxDeleteFiles = Math.max(maxDeleteFiles, deleteFiles);
        if (eqRows > BQ_MAX_EQ_DELETE_ROWS || deleteFiles > BQ_MAX_DELETE_FILES) {
          overLimit++;
        }
      }
    }
    return String.format(
        "bigquery-load data-files=%d with-deletes=%d max-applied-eq-delete-rows=%d (unpruned %d) max-applied-delete-files=%d over-limit=%d (unpruned %d)%s",
        dataFiles,
        withDeletes,
        maxEqRows,
        maxUnprunedEqRows,
        maxDeleteFiles,
        overLimit,
        overLimitUnpruned,
        overLimit > 0
            ? " -> BigQuery would fail: Too many equality constraints for data file"
            : "");
  }

  private static String partitionKey(int specId, org.apache.iceberg.StructLike partition) {
    StringBuilder key = new StringBuilder().append(specId);
    for (int i = 0; i < partition.size(); i++) {
      key.append('|').append(partition.get(i, Object.class));
    }
    return key.toString();
  }

  // --- measurement ----------------------------------------------------------------------------

  private static int envInt(String name, int defaultValue) {
    String value = System.getenv(name);
    return value == null || value.isEmpty() ? defaultValue : Integer.parseInt(value);
  }

  private static long threadCpu() {
    return ManagementFactory.getThreadMXBean().getCurrentThreadCpuTime();
  }

  private static long threadAlloc() {
    return ((com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean())
        .getCurrentThreadAllocatedBytes();
  }

  private static long processCpu() {
    return ((com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean())
        .getProcessCpuTime();
  }

  private static long gcMillis() {
    return ManagementFactory.getGarbageCollectorMXBeans().stream()
        .mapToLong(GarbageCollectorMXBean::getCollectionTime)
        .sum();
  }

  /** Heap still referenced after a full GC: what the open writers hold, not garbage. */
  private static long retainedHeap() {
    System.gc();
    Runtime runtime = Runtime.getRuntime();
    return runtime.totalMemory() - runtime.freeMemory();
  }

  /** Live-object histogram of this JVM (jcmd GC.class_histogram), top n classes by bytes. */
  private static List<String> histogram(int n) throws IOException, InterruptedException {
    Process process =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "jcmd").toString(),
                String.valueOf(ProcessHandle.current().pid()),
                "GC.class_histogram")
            .redirectErrorStream(true)
            .start();
    List<String> lines;
    try (java.io.BufferedReader reader =
        new java.io.BufferedReader(
            new java.io.InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
      lines = reader.lines().collect(Collectors.toList());
    }
    process.waitFor();
    List<String> out = Lists.newArrayList("  heap-open live objects (jcmd GC.class_histogram)");
    lines.stream()
        .filter(line -> line.matches("\\s*\\d+:\\s+\\d+\\s+\\d+\\s+.*"))
        .limit(n)
        .forEach(
            line -> {
              String[] cols = line.trim().split("\\s+");
              out.add(
                  String.format(
                      "    %dMB %s instances=%s", Long.parseLong(cols[2]) >> 20, cols[3], cols[1]));
            });
    return out;
  }

  // --- JFR hotspot report ---------------------------------------------------------------------

  private static final List<String[]> BUCKETS =
      List.of(
          new String[] {
            "compression",
            "com.github.luben.zstd",
            "io.airlift.compress",
            "org.apache.parquet.hadoop.codec",
            "org.apache.hadoop.io.compress"
          },
          new String[] {
            "parquet-encode",
            "org.apache.parquet.column",
            "org.apache.parquet.bytes",
            "org.apache.parquet.io",
            "org.apache.parquet.schema"
          },
          new String[] {
            "parquet-file",
            "org.apache.parquet.hadoop",
            "org.apache.parquet.format",
            "shaded.parquet"
          },
          new String[] {
            "iceberg-parquet", "org.apache.iceberg.parquet", "org.apache.iceberg.data.parquet"
          },
          new String[] {
            "convert",
            "org.apache.iceberg.connect.data.RecordConverter",
            "org.apache.iceberg.connect.data.DebeziumTemporal"
          },
          new String[] {
            "delete-index",
            "org.apache.iceberg.util.StructLike",
            "org.apache.iceberg.io.BaseTaskWriter"
          },
          new String[] {
            "partition",
            "org.apache.iceberg.PartitionKey",
            "org.apache.iceberg.transforms",
            "org.apache.iceberg.connect.data.PartitionedDeltaWriter"
          },
          new String[] {
            "metrics",
            "org.apache.iceberg.MetricsUtil",
            "org.apache.iceberg.parquet.ParquetMetrics",
            "org.apache.iceberg.FieldMetrics"
          },
          new String[] {
            "compactor",
            "org.apache.iceberg.connect.data.TableCompactor",
            "org.apache.iceberg.data.DeleteFilter",
            "org.apache.iceberg.deletes",
            "org.apache.iceberg.actions"
          },
          new String[] {
            "commit-metadata",
            "org.apache.iceberg.SnapshotProducer",
            "org.apache.iceberg.Manifest",
            "org.apache.iceberg.avro",
            "org.apache.avro"
          },
          new String[] {
            "fs-io",
            "org.apache.hadoop.fs",
            "java.io.FileOutputStream",
            "sun.nio.ch",
            "org.apache.iceberg.hadoop"
          },
          new String[] {
            "harness",
            "org.apache.iceberg.connect.data.TestUpsertDayPartitionPerf",
            "org.apache.kafka.connect.data"
          });

  private static final List<String> INCLUSIVE =
      List.of(
          "SinkWriter.save",
          "RecordConverter.convert",
          "BaseDeltaTaskWriter.write",
          "BaseEqualityDeltaWriter.write",
          "BaseEqualityDeltaWriter.delete",
          "PartitionedDeltaWriter.route",
          "SinkWriter.completeWrite",
          "ParquetWriter.close",
          "TableCompactor.compact",
          "TableCompactor.execute",
          "TableCompactor.plan",
          "SnapshotProducer.commit",
          "org.apache.hadoop.conf.Configuration.getProps",
          "CodecFactory.getCompressor");

  private static String frameName(RecordedFrame frame) {
    return frame.getMethod().getType().getName() + "." + frame.getMethod().getName();
  }

  private static boolean isJdk(String name) {
    return name.startsWith("java.")
        || name.startsWith("jdk.")
        || name.startsWith("sun.")
        || name.startsWith("com.sun.");
  }

  /** The first frame below the JDK: where application code spends or allocates. */
  private static String appFrame(RecordedStackTrace stack) {
    if (stack == null) {
      return "?";
    }
    for (RecordedFrame frame : stack.getFrames()) {
      String name = frameName(frame);
      if (!isJdk(name)) {
        return name;
      }
    }
    return frameName(stack.getFrames().get(0));
  }

  private static String bucket(RecordedStackTrace stack) {
    if (stack == null) {
      return "?";
    }
    for (RecordedFrame frame : stack.getFrames()) {
      String name = frameName(frame);
      for (String[] bucket : BUCKETS) {
        for (int i = 1; i < bucket.length; i++) {
          if (name.startsWith(bucket[i])) {
            return bucket[0];
          }
        }
      }
    }
    return "other";
  }

  private static List<String> hotspots(Path jfrFile) throws IOException {
    Map<String, Long> cpuSelf = Maps.newHashMap();
    Map<String, Long> cpuBucket = Maps.newHashMap();
    Map<String, Long> cpuThread = Maps.newHashMap();
    Map<String, Long> cpuInclusive = Maps.newHashMap();
    Map<String, Long> allocClass = Maps.newHashMap();
    Map<String, Long> allocSite = Maps.newHashMap();
    Map<String, Long> allocBucket = Maps.newHashMap();
    Map<String, Long> lockSite = Maps.newHashMap();
    long cpuSamples = 0;
    long allocTotal = 0;
    long gcPauseNanos = 0;
    long gcCount = 0;
    long maxHeapAfterGc = 0;

    for (RecordedEvent event : RecordingFile.readAllEvents(jfrFile)) {
      String type = event.getEventType().getName();
      switch (type) {
        case "jdk.ExecutionSample":
          {
            RecordedStackTrace stack = event.getStackTrace();
            if (stack == null || stack.getFrames().isEmpty()) {
              break;
            }
            cpuSamples++;
            cpuSelf.merge(frameName(stack.getFrames().get(0)), 1L, Long::sum);
            cpuBucket.merge(bucket(stack), 1L, Long::sum);
            String thread = event.getThread("sampledThread").getJavaName();
            cpuThread.merge(thread == null ? "?" : thread.replaceAll("[0-9]+", "N"), 1L, Long::sum);
            String frames =
                stack.getFrames().stream()
                    .map(TestUpsertDayPartitionPerf::frameName)
                    .collect(Collectors.joining("|"));
            for (String marker : INCLUSIVE) {
              if (frames.contains(marker)) {
                cpuInclusive.merge(marker, 1L, Long::sum);
              }
            }
            break;
          }
        case "jdk.ObjectAllocationSample":
          {
            long weight = event.getLong("weight");
            allocTotal += weight;
            allocClass.merge(event.getClass("objectClass").getName(), weight, Long::sum);
            allocSite.merge(appFrame(event.getStackTrace()), weight, Long::sum);
            allocBucket.merge(bucket(event.getStackTrace()), weight, Long::sum);
            break;
          }
        case "jdk.JavaMonitorEnter":
        case "jdk.ThreadPark":
          lockSite.merge(appFrame(event.getStackTrace()), event.getDuration().toNanos(), Long::sum);
          break;
        case "jdk.GarbageCollection":
          gcCount++;
          gcPauseNanos += event.getDuration("sumOfPauses").toNanos();
          break;
        case "jdk.GCHeapSummary":
          if ("After GC".equals(event.getString("when"))) {
            maxHeapAfterGc = Math.max(maxHeapAfterGc, event.getLong("heapUsed"));
          }
          break;
        default:
          break;
      }
    }

    List<String> lines = Lists.newArrayList();
    long samples = Math.max(1, cpuSamples);
    long alloc = Math.max(1, allocTotal);
    lines.add(
        String.format(
            "jfr cpu-samples=%d alloc-sampled=%.0fMB gc=%d pauses=%.0fms max-heap-after-gc=%dMB",
            cpuSamples, allocTotal / 1048576.0, gcCount, gcPauseNanos / 1e6, maxHeapAfterGc >> 20));
    top(lines, "cpu by subsystem", cpuBucket, 15, v -> pct(v, samples));
    top(lines, "cpu by thread", cpuThread, 8, v -> pct(v, samples));
    top(lines, "cpu inclusive", cpuInclusive, INCLUSIVE.size(), v -> pct(v, samples));
    top(lines, "cpu self (top frame)", cpuSelf, 25, v -> pct(v, samples));
    top(lines, "alloc by subsystem", allocBucket, 15, v -> pct(v, alloc));
    top(lines, "alloc by class", allocClass, 15, v -> pct(v, alloc));
    top(lines, "alloc by site (first non-JDK frame)", allocSite, 20, v -> pct(v, alloc));
    top(lines, "blocked/parked by site (ms)", lockSite, 10, v -> String.format("%.0fms", v / 1e6));
    return lines;
  }

  private static String pct(long value, long total) {
    return String.format("%.1f%%", 100.0 * value / total);
  }

  private static void top(
      List<String> lines,
      String title,
      Map<String, Long> counts,
      int n,
      Function<Long, String> fmt) {
    lines.add("  " + title);
    counts.entrySet().stream()
        .sorted(Map.Entry.<String, Long>comparingByValue(Comparator.reverseOrder()))
        .limit(n)
        .forEach(e -> lines.add("    " + fmt.apply(e.getValue()) + " " + e.getKey()));
  }

  // --- object store latency -------------------------------------------------------------------

  /** HadoopFileIO whose output streams sleep on close, like a final object store upload. */
  public static class LatencyFileIO implements FileIO {
    static volatile long closeLatencyMs = 0;
    static final AtomicLong CLOSES = new AtomicLong();
    private Map<String, String> properties = Map.of();

    public LatencyFileIO() {}

    @Override
    public void initialize(Map<String, String> props) {
      this.properties = props;
    }

    /** Plain java.nio files, not Hadoop: no Hadoop OutputFile (like GCS), no shell per file. */
    private static String local(String path) {
      return path.startsWith("file:") ? java.net.URI.create(path).getPath() : path;
    }

    @Override
    public InputFile newInputFile(String path) {
      return org.apache.iceberg.Files.localInput(local(path));
    }

    @Override
    public OutputFile newOutputFile(String path) {
      String local = local(path);
      new File(local).getParentFile().mkdirs();
      OutputFile file = org.apache.iceberg.Files.localOutput(local);
      return new OutputFile() {
        @Override
        public PositionOutputStream create() {
          return slowClose(file.create());
        }

        @Override
        public PositionOutputStream createOrOverwrite() {
          return slowClose(file.createOrOverwrite());
        }

        @Override
        public String location() {
          return file.location();
        }

        @Override
        public InputFile toInputFile() {
          return file.toInputFile();
        }
      };
    }

    @Override
    public void deleteFile(String path) {
      new File(local(path)).delete();
    }

    @Override
    public Map<String, String> properties() {
      return properties;
    }

    private static PositionOutputStream slowClose(PositionOutputStream stream) {
      return new PositionOutputStream() {
        @Override
        public long getPos() throws IOException {
          return stream.getPos();
        }

        @Override
        public void write(int b) throws IOException {
          stream.write(b);
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
          stream.write(b, off, len);
        }

        @Override
        public void flush() throws IOException {
          stream.flush();
        }

        @Override
        public void close() throws IOException {
          stream.close();
          CLOSES.incrementAndGet();
          if (closeLatencyMs > 0) {
            try {
              Thread.sleep(closeLatencyMs);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              throw new IOException(e);
            }
          }
        }
      };
    }
  }
}
