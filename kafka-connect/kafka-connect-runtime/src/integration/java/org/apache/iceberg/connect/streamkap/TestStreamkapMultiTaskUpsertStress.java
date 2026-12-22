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
package org.apache.iceberg.connect.streamkap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.connect.IcebergSinkConnector;
import org.apache.iceberg.connect.TestContext;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.formats.FormatModelRegistry;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.SnapshotUtil;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.TestFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Streamkap-owned (not upstream): stress test of the upsert sink with several tasks writing one
 * table in parallel, modeled on a production shape: a date-partitioned Postgres {@code
 * transactions} table, Debezium CDC through a topic router into one topic with 11 partitions, an
 * Iceberg connector with {@code tasks.max=7} (4 tasks own 2 partitions, 3 own 1), an upsert table
 * keyed by {@code id} (or a composite of two longs) and partitioned by {@code day(date)}, the
 * equality-delete resolver (ingest branch, then fast-forward of main), key-only deletes, parallel
 * writer close, compaction and snapshot expiry.
 *
 * <p>Every produced event is applied to an in-memory model in per-partition produce order (one
 * idempotent producer: Kafka keeps that order per partition). The main scenarios route every event
 * of an id to the same partition, so the final expected row per key is well defined;
 * cross-partition order is never assumed. After the sink drains (every source partition's committed
 * offset at its end offset, then branch heads quiet for longer than a commit timeout), the table is
 * read the way a query engine does ({@link IcebergGenerics}, position and equality deletes applied)
 * at main and at the ingest branch, and compared value by value with the model; then table
 * integrity is checked (every file reachable from the heads exists, partitions match the rows'
 * dates, main carries no equality delete, ancestry sequence numbers decrease, the control offsets
 * in snapshot summaries never go backwards, main is an ancestor of the ingest head).
 *
 * <p>Scenarios, each a dynamic test per key variant ({@code id}: identifier {@code id}; {@code
 * composite-off} / {@code composite-on}: identifier {@code (id, account_id)} with {@code
 * equality-delete-resolver.composite-long-keys} off / on):
 *
 * <ul>
 *   <li>stress: a backfill in PK order over all days (op=r), then a live mix (updates mostly on
 *       recent days, inserts, hard deletes with tombstones, delete then re-insert, bursts of
 *       updates of one key, insert+delete and delete+re-insert in one batch, duplicates), partition
 *       0 hotter, uneven partitions, while tasks and the connector restart, tasks.max goes 7 -> 3
 *       -> 11 -> 7, some partitions go idle and a re-snapshot replays op=r reads. Run {@code RUNS}
 *       times per variant with a fresh seed each.
 *   <li>edge: one key group per edge case, phases separated by commits, every group checked on its
 *       own (date move of an id, deletes whose before-image lacks the date, the same id on two
 *       partitions, ...).
 *   <li>late-answer: a worker answers START_COMMIT after the commit timed out; its files are
 *       committed with the next cycle's files of the same partition.
 *   <li>failed-commit-retry: a table commit fails (catalog unreachable) with v1 answered; the retry
 *       goes with the next cycle's v2 of the same keys.
 *   <li>first-commit-failover: the coordinator restarts before its first successful commit.
 * </ul>
 *
 * <p>Known bugs ({@code STRESS_KNOWN_BUGS=expect}, the default): each must still reproduce, is
 * logged as {@code KNOWN BUG ... still reproduces} and keeps the build green; one that stops
 * reproducing fails the build, so its check moves to the passing set with the fix. {@code =fail}
 * fails on them. Every other check fails the build. Duplicate (file, pos) pairs are advisory (WARN)
 * unless {@code STRESS_BQ_STRICT=true}.
 *
 * <p>Runs only in the {@code stressTest} Gradle task (tag {@code stress}). Profiles: {@code
 * STRESS_MODE=ci} (default, a GitHub ubuntu-24.04 runner: 4 vCPU / 16 GB), {@code nightly} (same
 * runner, larger, faults on), {@code stress} (a large box). Defaults below are ci / nightly /
 * stress. Scale: {@code STRESS_KEYS} (4000 / 8000 / 20000), {@code STRESS_DAYS} (120 / 240 / 365),
 * {@code STRESS_LIVE_SECONDS} (90 / 180 / 300), {@code STRESS_RATE} (events/s, 300 / 600 / 1000),
 * {@code STRESS_TASKS} (7), {@code STRESS_PARTITIONS} (11), {@code STRESS_RUNS} (1). Resources:
 * {@code STRESS_CONNECT_HEAP_MB} (6144 / 6144 / 9216), {@code STRESS_CONNECT_MEM_LIMIT} (1.5 x heap
 * + 512m), {@code STRESS_TEST_JVM_HEAP} (Gradle, 2g); derived from the Connect heap, each
 * overridable: {@code STRESS_KEY_CACHE_BYTES} (heap/8), {@code STRESS_DISTRIBUTED_KEY_CACHE_BYTES}
 * (heap/8 over the most tasks one JVM runs), {@code STRESS_RESOLVER_THREADS} (heap GB, 2..8),
 * {@code STRESS_DISTRIBUTED_THREADS} (heap/2 GB, 1..4), {@code STRESS_WRITER_CLOSE_THREADS} (4),
 * {@code STRESS_COMPACTION_THREADS} (heap/512 MB, 2..8); the effective values and the peak memory
 * per container are logged. Behavior: {@code STRESS_SEED} (empty: random, logged), {@code
 * STRESS_FAULTS} (false / true / true), {@code STRESS_EXTRA_CONFIG} (k=v,k2=v2 merged last into
 * every connector config), {@code STRESS_KNOWN_BUGS} (expect), {@code STRESS_SCENARIOS}
 * (stress,edge,late-answer,failed-commit-retry,first-commit-failover,resolve-chaos), {@code
 * STRESS_VARIANTS} (composite-on / id,composite-on / all three), {@code STRESS_EDGE_VARIANTS}
 * (id,composite-on / id,composite-on / all three), {@code STRESS_LATENCY_MS} and {@code
 * STRESS_LATENCY_JITTER_MS} (object store, 50 and 30), {@code STRESS_CATALOG_LATENCY_MS} and {@code
 * STRESS_CATALOG_LATENCY_JITTER_MS} (20 and 10), {@code STRESS_FAULT_PERIOD_SECONDS} (20), {@code
 * STRESS_COMMIT_INTERVAL_MS} (5000), {@code STRESS_COMMIT_TIMEOUT_MS} (20000 / 30000 / 30000),
 * {@code STRESS_DISRUPTIONS} (all, none, or a comma list of restart-task, restart-connector,
 * tasks-max, idle, resnapshot), {@code STRESS_EXPIRE_ASYNC} (seeded random), {@code
 * STRESS_BQ_STRICT} (false), {@code STRESS_KEEP_TABLES} (false). An OutOfMemoryError in Connect
 * fails that scenario with the heap and peak memory, and the Connect container is restarted so the
 * rest of the list runs. Correctness checks never scale: rows exact, no duplicate or resurrected
 * keys, main free of equality deletes at any sampled moment, integrity. Harness: {@code
 * ICEBERG_IT_PORT_OFFSET} (0 or random), {@code ICEBERG_IT_CONNECTOR_DIST}. The Connect log of each
 * run is saved under {@code build/stress-logs}.
 */
@Tag("stress")
public class TestStreamkapMultiTaskUpsertStress {

  private static final Logger LOG =
      LoggerFactory.getLogger(TestStreamkapMultiTaskUpsertStress.class);

  // STRESS_MODE: ci (default; a GitHub ubuntu-24.04 runner, 4 vCPU / 16 GB shared by Docker, the
  // Gradle JVM and the stack), nightly (same runner, larger and with faults), or stress (a large
  // box). The profile sizes keys, days, rate and the Connect heap together; scenarios are the same.
  private static final String MODE = mode();
  private static final boolean HEAVY = "stress".equals(MODE);
  // STRESS_SEED: empty = random; logged, and every dynamic test name carries its derived seed
  private static final long BASE_SEED =
      Long.parseLong(env("STRESS_SEED", String.valueOf(new Random().nextLong() & 0xFFFFFFFFL)));
  private static final boolean FAULTS =
      Boolean.parseBoolean(env("STRESS_FAULTS", String.valueOf(!"ci".equals(MODE))));
  // STRESS_KNOWN_BUGS: expect (default: a known bug must still reproduce, logged, build green) or
  // fail (known bugs fail the build like any other check)
  private static final boolean KNOWN_BUGS_FAIL =
      "fail".equalsIgnoreCase(env("STRESS_KNOWN_BUGS", "expect"));
  private static final int RUNS = envInt("STRESS_RUNS", 1);
  private static final List<String> VARIANTS =
      list(
          env(
              "STRESS_VARIANTS",
              byMode("composite-on", "id,composite-on", "id,composite-off,composite-on")));
  private static final List<String> EDGE_VARIANTS =
      list(
          env(
              "STRESS_EDGE_VARIANTS",
              byMode("id,composite-on", "id,composite-on", "id,composite-off,composite-on")));
  private static final Set<String> SCENARIOS =
      ImmutableSet.copyOf(
          list(
              env(
                  "STRESS_SCENARIOS",
                  "stress,edge,late-answer,failed-commit-retry,first-commit-failover,resolve-chaos")));
  private static final int KEYS = envInt("STRESS_KEYS", byMode(4_000, 8_000, 20_000));
  private static final int DAYS = envInt("STRESS_DAYS", byMode(120, 240, 365));
  private static final int LIVE_SECONDS = envInt("STRESS_LIVE_SECONDS", byMode(90, 180, 300));
  private static final int RATE = envInt("STRESS_RATE", byMode(300, 600, 1000));
  private static final int BACKFILL_SECONDS =
      envInt("STRESS_BACKFILL_SECONDS", byMode(30, 90, 180));
  private static final int LATENCY_MS = envInt("STRESS_LATENCY_MS", 50);
  private static final int JITTER_MS = envInt("STRESS_LATENCY_JITTER_MS", 30);
  private static final int CATALOG_LATENCY_MS = envInt("STRESS_CATALOG_LATENCY_MS", 20);
  private static final int CATALOG_JITTER_MS = envInt("STRESS_CATALOG_LATENCY_JITTER_MS", 10);
  private static final int FAULT_PERIOD_S = envInt("STRESS_FAULT_PERIOD_SECONDS", 20);
  private static final int COMMIT_INTERVAL_MS = envInt("STRESS_COMMIT_INTERVAL_MS", 5_000);
  private static final int COMMIT_TIMEOUT_MS =
      envInt("STRESS_COMMIT_TIMEOUT_MS", byMode(20_000, 30_000, 30_000));
  private static final Set<String> DISRUPTIONS = disruptions();
  private static final String EXPIRE_ASYNC = env("STRESS_EXPIRE_ASYNC", "random");
  private static final int TASKS = envInt("STRESS_TASKS", 7);
  private static final int PARTITIONS = envInt("STRESS_PARTITIONS", 11);
  // most tasks one Connect JVM runs at once (the tasks-max disruption goes to 11)
  private static final int MAX_TASKS =
      Math.max(TASKS, DISRUPTIONS.contains("tasks-max") ? 11 : TASKS);
  // resources: the Connect heap, and the sink's memory-hungry settings derived from it so they
  // scale together (each overridable)
  private static final int CONNECT_HEAP_MB =
      envInt("STRESS_CONNECT_HEAP_MB", byMode(6_144, 6_144, 9_216));
  private static final String CONNECT_MEM_LIMIT =
      env("STRESS_CONNECT_MEM_LIMIT", (CONNECT_HEAP_MB * 3 / 2 + 512) + "m");
  // central key cache 1/8 of the heap; all tasks' shard caches together another 1/8
  private static final long KEY_CACHE_BYTES =
      envLong("STRESS_KEY_CACHE_BYTES", CONNECT_HEAP_MB * 1024L * 1024 / 8);
  private static final long DISTRIBUTED_KEY_CACHE_BYTES =
      envLong("STRESS_DISTRIBUTED_KEY_CACHE_BYTES", CONNECT_HEAP_MB * 1024L * 1024 / 8 / MAX_TASKS);
  private static final int RESOLVER_THREADS =
      envInt("STRESS_RESOLVER_THREADS", clamp(CONNECT_HEAP_MB / 1024, 2, 8));
  private static final int DISTRIBUTED_THREADS =
      envInt("STRESS_DISTRIBUTED_THREADS", clamp(CONNECT_HEAP_MB / 2048, 1, 4));
  private static final int WRITER_CLOSE_THREADS =
      envInt("STRESS_WRITER_CLOSE_THREADS", CONNECT_HEAP_MB >= 2_048 ? 4 : 2);
  private static final int COMPACTION_THREADS =
      envInt("STRESS_COMPACTION_THREADS", clamp(CONNECT_HEAP_MB / 512, 2, 8));
  // STRESS_EXTRA_CONFIG: merged last into every connector config, e.g. a flag of another build
  private static final Map<String, String> EXTRA_CONFIG = extraConfig();
  // peak memory per stack container (docker stats), sampled through the whole class
  private static final Map<String, Long> PEAK_MEMORY_BYTES = Maps.newConcurrentMap();
  private static final ScheduledExecutorService MEMORY_SAMPLER =
      Executors.newSingleThreadScheduledExecutor();

  private static final String DB = "streamkap_stress";
  private static final String INGEST_BRANCH = "streamkap-ingest";
  private static final String OFFSETS_PREFIX = "kafka.connect.offsets.";
  private static final String COMMIT_ID_PROP = "kafka.connect.commit-id";
  private static final int CONTROL_MAX_BYTES = 16 * 1024 * 1024;
  private static final int FIRST_DAY = (int) LocalDate.of(2023, 1, 1).toEpochDay();
  private static final HttpClient HTTP = HttpClient.newHttpClient();

  private static final Schema SCHEMA_ID = schema(ImmutableSet.of(1));
  private static final Schema SCHEMA_COMPOSITE = schema(ImmutableSet.of(1, 2));

  private static TestContext context;
  private static Catalog catalog;
  private static Admin admin;

  // ---------------------------------------------------------------- lifecycle

  @BeforeAll
  public static void beforeAll() {
    Map<String, String> composeEnv = Maps.newHashMap();
    composeEnv.put(
        "CONNECT_HEAP_OPTS", env("CONNECT_HEAP_OPTS", "-Xms512M -Xmx" + CONNECT_HEAP_MB + "m"));
    composeEnv.put("ICEBERG_IT_CONNECT_MEM_LIMIT", CONNECT_MEM_LIMIT);
    context = TestContext.instance(composeEnv);
    context.setObjectStoreLatency(LATENCY_MS, JITTER_MS);
    context.setCatalogLatency(CATALOG_LATENCY_MS, CATALOG_JITTER_MS);
    catalog = context.initLocalCatalog();
    admin = context.initLocalAdmin();
    if (!((SupportsNamespaces) catalog).namespaceExists(Namespace.of(DB))) {
      ((SupportsNamespaces) catalog).createNamespace(Namespace.of(DB));
    }
    LOG.info(
        "Stress IT: mode={} base_seed={} runs={} variants={} scenarios={} keys={} days={} live_s={} rate={} latency_ms={} commit_interval_ms={} commit_timeout_ms={} disruptions={} expire_async={} tasks={} partitions={}",
        MODE,
        BASE_SEED,
        RUNS,
        VARIANTS,
        SCENARIOS,
        KEYS,
        DAYS,
        LIVE_SECONDS,
        RATE,
        LATENCY_MS,
        COMMIT_INTERVAL_MS,
        COMMIT_TIMEOUT_MS,
        DISRUPTIONS,
        EXPIRE_ASYNC,
        TASKS,
        PARTITIONS);
    LOG.info(
        "Stress IT: extra connector config {}, faults {}, latency {}+-{} ms, catalog latency {}+-{} ms, known bugs {}",
        EXTRA_CONFIG,
        FAULTS,
        LATENCY_MS,
        JITTER_MS,
        CATALOG_LATENCY_MS,
        CATALOG_JITTER_MS,
        KNOWN_BUGS_FAIL ? "fail" : "expect");
    LOG.info(
        "Stress IT: resources connect_heap_mb={} connect_mem_limit={} max_tasks={} key_cache_bytes={} distributed_key_cache_bytes={} resolver_threads={} distributed_threads={} writer_close_threads={} compaction_threads={} test_jvm_max_heap_mb={}",
        CONNECT_HEAP_MB,
        CONNECT_MEM_LIMIT,
        MAX_TASKS,
        KEY_CACHE_BYTES,
        DISTRIBUTED_KEY_CACHE_BYTES,
        RESOLVER_THREADS,
        DISTRIBUTED_THREADS,
        WRITER_CLOSE_THREADS,
        COMPACTION_THREADS,
        Runtime.getRuntime().maxMemory() / (1024 * 1024));
    MEMORY_SAMPLER.scheduleWithFixedDelay(
        TestStreamkapMultiTaskUpsertStress::sampleMemory, 5, 10, TimeUnit.SECONDS);
  }

  /** Peak memory of every container of this stack (the Connect container's compose project). */
  private static void sampleMemory() {
    try {
      String connect =
          exec("docker", "ps", "-q", "--filter", "publish=" + TestContext.CONNECT_PORT).trim();
      if (connect.isEmpty()) {
        return;
      }
      String project =
          exec(
                  "docker",
                  "inspect",
                  "-f",
                  "{{index .Config.Labels \"com.docker.compose.project\"}}",
                  connect.split("\\s+")[0])
              .trim();
      for (String id :
          exec("docker", "ps", "-q", "--filter", "label=com.docker.compose.project=" + project)
              .trim()
              .split("\\s+")) {
        String line =
            exec("docker", "stats", "--no-stream", "--format", "{{.Name}} {{.MemUsage}}", id)
                .trim();
        String[] parts = line.split("\\s+");
        if (parts.length >= 2) {
          String service = parts[0].replace(project + "-", "");
          PEAK_MEMORY_BYTES.merge(service, parseBytes(parts[1]), Math::max);
        }
      }
    } catch (RuntimeException e) {
      LOG.debug("memory sample failed", e);
    }
  }

  private static long parseBytes(String value) {
    Matcher matcher = Pattern.compile("([0-9.]+)\\s*([KMGT]?i?B)").matcher(value);
    if (!matcher.find()) {
      return 0;
    }
    double number = Double.parseDouble(matcher.group(1));
    switch (matcher.group(2).charAt(0)) {
      case 'K':
        return (long) (number * 1024);
      case 'M':
        return (long) (number * 1024 * 1024);
      case 'G':
        return (long) (number * 1024 * 1024 * 1024);
      case 'T':
        return (long) (number * 1024 * 1024 * 1024 * 1024);
      default:
        return (long) number;
    }
  }

  private static String peakMemory() {
    Map<String, String> peaks = new TreeMap<>();
    PEAK_MEMORY_BYTES.forEach((service, bytes) -> peaks.put(service, (bytes >> 20) + "MiB"));
    return peaks.toString();
  }

  @AfterAll
  public static void afterAll() throws Exception {
    MEMORY_SAMPLER.shutdownNow();
    LOG.info(
        "Stress IT: peak container memory {} (connect heap {} MB, limit {}), test JVM heap used {} MB of {} MB",
        peakMemory(),
        CONNECT_HEAP_MB,
        CONNECT_MEM_LIMIT,
        (Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory()) / (1024 * 1024),
        Runtime.getRuntime().maxMemory() / (1024 * 1024));
    if (context != null) {
      context.setObjectStoreLatencyMs(TestContext.DEFAULT_OBJECT_STORE_LATENCY_MS);
      context.setCatalogLatency(0, 0);
    }
    if (admin != null) {
      admin.close();
    }
    if (catalog instanceof AutoCloseable) {
      ((AutoCloseable) catalog).close();
    }
  }

  // ---------------------------------------------------------------- scenarios

  @TestFactory
  public Stream<DynamicTest> stress() {
    assumeTrue(SCENARIOS.contains("stress"), "stress scenario not selected");
    List<DynamicTest> tests = Lists.newArrayList();
    for (String variant : VARIANTS) {
      for (int run = 0; run < RUNS; run++) {
        long seed = BASE_SEED + 1_000L * run + variant.hashCode();
        int runNo = run;
        tests.add(
            DynamicTest.dynamicTest(
                "stress[" + variant + ", run " + run + ", seed " + seed + "]",
                () -> runStress(Variant.of(variant), seed, runNo)));
      }
    }
    return tests.stream();
  }

  @TestFactory
  public Stream<DynamicTest> edge() {
    assumeTrue(SCENARIOS.contains("edge"), "edge scenario not selected");
    return EDGE_VARIANTS.stream()
        .map(
            variant -> {
              long seed = BASE_SEED + 7 + variant.hashCode();
              return DynamicTest.dynamicTest(
                  "edge[" + variant + ", seed " + seed + "]",
                  () -> runEdge(Variant.of(variant), seed));
            });
  }

  @TestFactory
  public Stream<DynamicTest> lateAnswer() {
    assumeTrue(SCENARIOS.contains("late-answer"), "late-answer scenario not selected");
    return Stream.of(
        DynamicTest.dynamicTest(
            "late-answer[id, seed " + BASE_SEED + "]",
            () -> runLateAnswer(Variant.of("id"), BASE_SEED)));
  }

  @TestFactory
  public Stream<DynamicTest> resolveChaos() {
    assumeTrue(SCENARIOS.contains("resolve-chaos"), "resolve-chaos scenario not selected");
    return VARIANTS.stream()
        .map(
            variant -> {
              long seed = BASE_SEED + 31 + variant.hashCode();
              return DynamicTest.dynamicTest(
                  "resolve-chaos[" + variant + ", seed " + seed + "]",
                  () -> runResolveChaos(Variant.of(variant), seed));
            });
  }

  /**
   * Disruptions aimed at the resolve, each fired by the connector's own log line while traffic
   * keeps flowing, with compaction on every cycle (commit-threshold 1) so it overlaps the resolves:
   *
   * <ol>
   *   <li>a shard owner restarts while it computes (worker "computing shard(s)"), twice;
   *   <li>the coordinator's task restarts while it resolves ("Distributed resolve ... of table", or
   *       a central "Resolve progress" line with the flag off);
   *   <li>tasks.max 7 -> 3 while a resolve round is in flight, then back to 7 in the next one;
   *   <li>a task restarts while the object store resets most connections, so its close-on-revoke
   *       uploads fail;
   *   <li>a long resolve: object-store latency 150 +- 50 ms for a minute, the resolve outlasting
   *       the commit interval while traffic continues.
   * </ol>
   *
   * Each trigger that never shows up within its wait is noted and skipped, never a failure; the
   * correctness checks after the drain are the same as every scenario's.
   */
  private void runResolveChaos(Variant variant, long seed) throws Exception {
    Random rnd = new Random(seed);
    try (Run run = new Run("chaos", variant, seed, PARTITIONS, rnd)) {
      run.config.put("iceberg.tables.compaction.commit-threshold", 1);
      run.config.put("iceberg.tables.compaction.expire-async", rnd.nextBoolean());
      // a short distributed timeout keeps a lost owner's shards from stalling a round for long
      run.config.putIfAbsent(
          "iceberg.tables.equality-delete-resolver.distributed.timeout-ms", 60_000);
      run.createTable();
      run.start(TASKS);
      Workload work = new Workload(run, rnd, KEYS, DAYS);
      work.backfill();
      run.flush();
      Awaitility.await("first sink commit")
          .failFast("Connect ran out of heap", () -> run.oomSeen)
          .atMost(Duration.ofMinutes(HEAVY ? 15 : 5))
          .pollInterval(Duration.ofSeconds(1))
          .ignoreExceptions()
          .until(() -> headId(catalog.loadTable(run.tableId), INGEST_BRANCH) != null);
      run.note("first commit landed, traffic and resolve disruptions start");

      java.util.concurrent.atomic.AtomicBoolean stop =
          new java.util.concurrent.atomic.AtomicBoolean();
      Thread traffic =
          new Thread(
              () -> {
                while (!stop.get()) {
                  work.liveRound(RATE / 2, Collections.emptySet());
                  run.flush();
                  try {
                    Thread.sleep(500);
                  } catch (InterruptedException e) {
                    return;
                  }
                }
              },
              "stress-traffic");
      traffic.start();
      Duration wait = Duration.ofSeconds(HEAVY ? 240 : 90);
      Pattern shardLine =
          Pattern.compile(
              "Task \\S+-(\\d+): resolve request \\S+ for table \\S+ snapshot \\d+: computing shard");
      Pattern roundLine =
          Pattern.compile("Distributed resolve \\S+ of table|Resolve progress for table");
      try {
        // 1. a shard owner restarts mid-compute, twice
        for (int i = 0; i < 2; i++) {
          Matcher owner = run.awaitLog(shardLine, wait);
          if (owner == null) {
            run.note("trigger 1: no worker computed a shard within " + wait + ", skipped");
            break;
          }
          int task = Integer.parseInt(owner.group(1));
          run.note("trigger 1: task " + task + " computes a shard, restarting it");
          run.restartTask(task);
        }
        // 2. the coordinator's task restarts mid-resolve
        if (run.awaitLog(roundLine, wait) != null) {
          run.note("trigger 2: resolve in flight, restarting the coordinator task 0");
          run.restartTask(0);
        } else {
          run.note("trigger 2: no resolve within " + wait + ", skipped");
        }
        // 3. tasks.max change while a round is in flight, and back
        if (run.awaitLog(roundLine, wait) != null) {
          run.note("trigger 3: resolve in flight, tasks.max -> 3");
          run.setTasksMax(3);
        }
        if (run.awaitLog(roundLine, wait) != null) {
          run.note("trigger 3: resolve in flight, tasks.max -> " + TASKS);
          run.setTasksMax(TASKS);
        } else if (run.tasksMax != TASKS) {
          run.setTasksMax(TASKS);
        }
        // 4. a revoke whose close-on-revoke uploads fail
        int victim = 1 + rnd.nextInt(TASKS - 1);
        run.note("trigger 4: object store resets 60% of connections, restarting task " + victim);
        context.addObjectStoreToxic(
            "revoke-fault", "reset_peer", "downstream", 0.6, "{\"timeout\":0}");
        try {
          run.restartTask(victim);
          Thread.sleep(5_000);
        } finally {
          context.removeObjectStoreToxic("revoke-fault");
        }
        // 6. a resolve that fails while the compaction after it succeeds (commit-threshold 1)
        if (run.awaitLog(roundLine, wait) != null) {
          run.note("trigger 6: resolve in flight, object store resets every connection");
          context.addObjectStoreToxic(
              "resolve-fault", "reset_peer", "downstream", 1.0, "{\"timeout\":0}");
          try {
            Matcher failed =
                run.awaitLog(
                    Pattern.compile(
                        "Resolving equality deletes failed|Equality deletes resolved for table"),
                    Duration.ofSeconds(120));
            run.note(
                "trigger 6: "
                    + (failed == null ? "no resolve outcome" : failed.group())
                    + ", object store back");
          } finally {
            context.removeObjectStoreToxic("resolve-fault");
          }
        }
        // 5. a long resolve under a slow object store, traffic continuing
        run.note("trigger 5: object-store latency 150+-50 ms for 60 s");
        context.setObjectStoreLatency(150, 50);
        try {
          Thread.sleep(60_000);
        } finally {
          context.setObjectStoreLatency(LATENCY_MS, JITTER_MS);
        }
      } finally {
        stop.set(true);
        traffic.join(30_000);
      }
      run.flush();
      run.note(
          "traffic stopped: " + run.events.get() + " events, " + run.model.size() + " live keys");
      run.awaitDrained();
      run.verifyAndAssert(run.model);
    }
  }

  @TestFactory
  public Stream<DynamicTest> failedCommitRetry() {
    assumeTrue(
        SCENARIOS.contains("failed-commit-retry"), "failed-commit-retry scenario not selected");
    return Stream.of(
        DynamicTest.dynamicTest(
            "failed-commit-retry[id, seed " + BASE_SEED + "]",
            () -> runFailedCommitRetry(Variant.of("id"), BASE_SEED)));
  }

  /**
   * A table commit fails (REST catalog unreachable for one cycle) after the worker answered with
   * v1; the coordinator keeps the answer and retries with the next cycle, which carries v2 of the
   * same keys. No key may end with two live versions.
   */
  private void runFailedCommitRetry(Variant variant, long seed) throws Exception {
    Random rnd = new Random(seed);
    try (Run run = new Run("retry", variant, seed, 1, rnd)) {
      run.config.put("iceberg.control.commit.interval-ms", 8_000);
      run.config.put("iceberg.control.commit.timeout-ms", 60_000);
      run.config.put("iceberg.tables.compaction.enabled", false);
      run.createTable();
      run.start(1);
      int day = FIRST_DAY + 7;
      run.upsert(0, new Row(1, account(1), day, 1, 1, "warmup"), "c");
      run.flush();
      run.awaitCommitted("warmup");

      for (long id = 10; id < 60; id++) {
        run.upsert(0, new Row(id, account(id), day, 1, 1, "v1"), "c");
      }
      run.flush();
      Thread.sleep(1_500); // the writer is open (table loaded) before the catalog goes away
      run.note("REST catalog unreachable until a commit fails");
      context.setCatalogReachable(false);
      boolean failed;
      try {
        failed =
            awaitQuietly(
                Duration.ofSeconds(180),
                () -> run.logCount("Commit failed, will try again next cycle") > 0);
      } finally {
        context.setCatalogReachable(true);
      }
      // a harness precondition (the REST client may hang instead of failing): skip, not a finding
      assumeTrue(
          failed, "precondition not met: no commit failed while the catalog was unreachable");
      run.note("commit failed; catalog back, producing v2");
      for (long id = 10; id < 60; id++) {
        run.upsert(0, new Row(id, account(id), day, 2, 2, "v2"), "u");
      }
      run.flush();
      run.awaitDrained();
      run.verifyAndAssert(run.model);
    }
  }

  @TestFactory
  public Stream<DynamicTest> firstCommitFailover() {
    assumeTrue(
        SCENARIOS.contains("first-commit-failover"), "first-commit-failover scenario not selected");
    return Stream.of(
        DynamicTest.dynamicTest(
            "first-commit-failover[id, seed " + BASE_SEED + "]",
            () -> runFirstCommitFailover(Variant.of("id"), BASE_SEED)));
  }

  /**
   * The coordinator's control-topic group has no committed offset until its first successful
   * commit. A coordinator that fails over before that (rebalance, restart, a slow first backfill
   * commit) and comes back with {@code auto.offset.reset=latest} (the default) never reads the
   * DATA_WRITTEN events already in the topic, while the workers committed their source offsets with
   * them: the batch is lost. Task 0 (the coordinator, partition 0) gets no records, so the first
   * commit waits for its timeout while task 1's answer sits in the control topic.
   */
  private void runFirstCommitFailover(Variant variant, long seed) throws Exception {
    Random rnd = new Random(seed);
    try (Run run = new Run("failover", variant, seed, 2, rnd)) {
      run.config.put("iceberg.control.commit.interval-ms", 3_000);
      run.config.put("iceberg.control.commit.timeout-ms", 600_000);
      run.config.put("iceberg.tables.compaction.enabled", false);
      run.createTable();
      run.start(2);
      int day = FIRST_DAY + 3;
      for (long id = 1; id <= 400; id++) {
        if (partitionOf(id, 2) == 1) {
          run.upsert(1, new Row(id, account(id), day, id, 1, "first"), "c");
        }
      }
      run.flush();
      Awaitility.await("task 1 answered the first commit (source offsets committed with it)")
          .atMost(Duration.ofSeconds(90))
          .pollInterval(Duration.ofSeconds(1))
          .ignoreExceptions()
          .until(run::sourceCaughtUp);
      Thread.sleep(2_000);
      assertThat(headId(catalog.loadTable(run.tableId), INGEST_BRANCH))
          .as("precondition: nothing committed yet")
          .isNull();
      run.note("first commit pending (task 0 idle); restarting the connector");
      run.restartConnector();
      // records on both partitions now, so every commit completes
      for (long id = 401; id <= 800; id++) {
        run.upsert(partitionOf(id, 2), new Row(id, account(id), day, id, 1, "second"), "c");
      }
      run.flush();
      run.config.put("iceberg.control.commit.timeout-ms", 15_000);
      run.awaitDrained();
      Verification vr = run.verify(run.model, true);
      List<String> rowProblems =
          vr.hard.stream().filter(h -> h.startsWith("rows at ")).collect(Collectors.toList());
      vr.hard.removeAll(rowProblems);
      String missing =
          rowProblems.stream().filter(h -> h.contains("missing")).findFirst().orElse(null);
      knownBug(
          vr,
          "coordinator-failover-before-first-commit-loses-batch",
          "first-commit-failover",
          missing);
      rowProblems.stream().filter(h -> !h.contains("missing")).forEach(vr.hard::add);
      run.assertClean(vr);
    }
  }

  // ---------------------------------------------------------------- stress

  private void runStress(Variant variant, long seed, int runNo) throws Exception {
    Random rnd = new Random(seed);
    boolean expireAsync =
        "random".equals(EXPIRE_ASYNC) ? rnd.nextBoolean() : Boolean.parseBoolean(EXPIRE_ASYNC);
    try (Run run = new Run("stress", variant, seed, PARTITIONS, rnd)) {
      run.config.put("iceberg.tables.compaction.expire-async", expireAsync);
      LOG.info(
          "[{}] start: variant={} seed={} run={} expire_async={} keys={} days={}",
          run.name,
          variant.name,
          seed,
          runNo,
          expireAsync,
          KEYS,
          DAYS);
      run.createTable();
      run.start(TASKS);

      Workload work = new Workload(run, rnd, KEYS, DAYS);
      work.backfill();
      run.flush();
      LOG.info("[{}] backfill produced: {} events", run.name, run.events.get());
      // disruptions start after the first commit: a failover before it is its own scenario
      // (first-commit-failover), a known bug that would otherwise drown everything else
      Awaitility.await("first sink commit")
          .failFast("Connect ran out of heap", () -> run.oomSeen)
          .atMost(Duration.ofMinutes(HEAVY ? 15 : 5))
          .pollInterval(Duration.ofSeconds(1))
          .ignoreExceptions()
          .until(() -> headId(catalog.loadTable(run.tableId), INGEST_BRANCH) != null);
      run.note("first commit landed, live phase starts");

      Faults faults = FAULTS ? new Faults(run, new Random(seed ^ 0x5EED)) : null;
      List<Disruption> plan = disruptionPlan(rnd);
      LOG.info("[{}] disruption plan: {}", run.name, plan);
      long liveStart = System.currentTimeMillis();
      long liveEnd = liveStart + LIVE_SECONDS * 1000L;
      int next = 0;
      Set<Integer> idle = Collections.emptySet();
      long idleUntil = 0;
      while (System.currentTimeMillis() < liveEnd) {
        double progress = (System.currentTimeMillis() - liveStart) / (LIVE_SECONDS * 1000.0);
        while (next < plan.size() && plan.get(next).at <= progress) {
          Disruption disruption = plan.get(next++);
          run.note("disruption " + disruption);
          switch (disruption.what) {
            case "restart-task":
              run.restartTask(rnd.nextInt(run.tasksMax));
              break;
            case "restart-connector":
              run.restartConnector();
              break;
            case "tasks-max-3":
              run.setTasksMax(3);
              break;
            case "tasks-max-11":
              run.setTasksMax(11);
              break;
            case "tasks-max-7":
              run.setTasksMax(TASKS);
              break;
            case "idle":
              idle = idlePartitions(rnd);
              idleUntil = System.currentTimeMillis() + Math.max(10_000, LIVE_SECONDS * 150L);
              run.note("idle partitions " + idle + " until +" + (idleUntil - liveStart) + " ms");
              break;
            case "resnapshot":
              work.resnapshot(0.10);
              break;
            default:
              throw new IllegalStateException(disruption.what);
          }
        }
        if (System.currentTimeMillis() > idleUntil) {
          idle = Collections.emptySet();
        }
        work.liveRound(RATE / 2, idle);
        run.flush();
        Thread.sleep(500);
      }
      run.flush();
      if (faults != null) {
        faults.stop();
      }
      LOG.info(
          "[{}] live phase done: {} events, {} live keys, {} deleted keys",
          run.name,
          run.events.get(),
          run.model.size(),
          work.deleted.size());

      run.awaitDrained();
      run.verifyAndAssert(run.model);
    }
  }

  /**
   * Intermittent object-store faults while the live phase runs: every {@code
   * STRESS_FAULT_PERIOD_SECONDS} one Toxiproxy toxic (reset_peer, timeout, slow_close or
   * limit_data) on a share of the connections for a few seconds, so the S3 client retries and some
   * uploads, closes, commits, resolves and compactions fail. Removed before the drain.
   */
  private static final class Faults {
    private static final String NAME = "stress-fault";
    private final Run run;
    private final ScheduledExecutorService pool = Executors.newSingleThreadScheduledExecutor();
    private final Map<String, Integer> injected = new TreeMap<>();

    Faults(Run run, Random rnd) {
      this.run = run;
      pool.scheduleWithFixedDelay(
          () -> inject(rnd), FAULT_PERIOD_S, FAULT_PERIOD_S, TimeUnit.SECONDS);
    }

    private void inject(Random rnd) {
      String type;
      String stream;
      double toxicity;
      String attributes;
      switch (rnd.nextInt(4)) {
        case 0:
          type = "reset_peer";
          stream = "downstream";
          toxicity = 0.05 + rnd.nextDouble() * 0.15;
          attributes = "{\"timeout\":" + rnd.nextInt(200) + "}";
          break;
        case 1:
          type = "timeout";
          stream = "upstream";
          toxicity = 0.03 + rnd.nextDouble() * 0.07;
          attributes = "{\"timeout\":3000}";
          break;
        case 2:
          type = "slow_close";
          stream = "downstream";
          toxicity = 0.1 + rnd.nextDouble() * 0.2;
          attributes = "{\"delay\":1500}";
          break;
        default:
          type = "limit_data";
          stream = "downstream";
          toxicity = 0.02 + rnd.nextDouble() * 0.05;
          attributes = "{\"bytes\":" + (2_000 + rnd.nextInt(50_000)) + "}";
          break;
      }
      int seconds = 4 + rnd.nextInt(5);
      try {
        context.addObjectStoreToxic(NAME, type, stream, toxicity, attributes);
        injected.merge(type, 1, Integer::sum);
        run.note(
            String.format(
                Locale.ROOT,
                "fault %s toxicity %.2f %s for %d s",
                type,
                toxicity,
                attributes,
                seconds));
        Thread.sleep(seconds * 1000L);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      } catch (RuntimeException e) {
        LOG.warn("fault injection failed", e);
      } finally {
        context.removeObjectStoreToxic(NAME);
      }
    }

    void stop() {
      pool.shutdownNow();
      try {
        pool.awaitTermination(30, TimeUnit.SECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      context.removeObjectStoreToxic(NAME);
      run.note("faults stopped, injected " + injected);
    }
  }

  private static Set<Integer> idlePartitions(Random rnd) {
    // the last partitions are whole tasks under tasks.max=7 (range assignment: 8, 9, 10 alone)
    Set<Integer> idle = Sets.newTreeSet();
    idle.add(PARTITIONS - 1);
    idle.add(PARTITIONS - 2);
    idle.add(1 + rnd.nextInt(PARTITIONS - 3));
    return idle;
  }

  private static List<Disruption> disruptionPlan(Random rnd) {
    List<Disruption> plan = Lists.newArrayList();
    if (DISRUPTIONS.contains("restart-task")) {
      plan.add(new Disruption(jitter(rnd, 0.12), "restart-task"));
      plan.add(new Disruption(jitter(rnd, 0.72), "restart-task"));
    }
    if (DISRUPTIONS.contains("idle")) {
      plan.add(new Disruption(jitter(rnd, 0.20), "idle"));
    }
    if (DISRUPTIONS.contains("tasks-max")) {
      plan.add(new Disruption(0.30, "tasks-max-3"));
      plan.add(new Disruption(0.60, "tasks-max-11"));
      plan.add(new Disruption(0.84, "tasks-max-7"));
    }
    if (DISRUPTIONS.contains("resnapshot")) {
      plan.add(new Disruption(jitter(rnd, 0.42), "resnapshot"));
      plan.add(new Disruption(jitter(rnd, 0.90), "resnapshot"));
    }
    if (DISRUPTIONS.contains("restart-connector")) {
      plan.add(new Disruption(jitter(rnd, 0.52), "restart-connector"));
    }
    plan.sort(Comparator.comparingDouble(d -> d.at));
    return plan;
  }

  private static double jitter(Random rnd, double at) {
    return Math.max(0.01, Math.min(0.97, at + (rnd.nextDouble() - 0.5) * 0.08));
  }

  /** The producer side of the stress scenario, keeping {@link Run#model} in step. */
  private static final class Workload {
    private final Run run;
    private final Random rnd;
    private final int days;
    private final int lastDay;
    private final List<List<Long>> idsByPartition = Lists.newArrayList();
    private final Set<Long> deleted = Sets.newHashSet();
    private long nextId;

    Workload(Run run, Random rnd, int keys, int days) {
      this.run = run;
      this.rnd = rnd;
      this.days = days;
      this.lastDay = FIRST_DAY + days - 1;
      this.nextId = keys + 1;
      for (int part = 0; part < run.partitions; part++) {
        idsByPartition.add(Lists.newArrayList());
      }
    }

    /**
     * Snapshot reads in PK order; ids ascend with their date, like a table filled over time. Paced
     * over {@code STRESS_BACKFILL_SECONDS}, as a snapshot reader is: each commit then holds a slice
     * of the days, not all of them (an open writer per day and task costs ~2 MB of heap).
     */
    void backfill() {
      long keys = nextId - 1;
      long chunk = Math.max(1, keys / Math.max(1, 2L * BACKFILL_SECONDS));
      for (long id = 1; id <= keys; id++) {
        if (id % chunk == 0) {
          run.flush();
          try {
            Thread.sleep(500);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
          }
        }
        int date = FIRST_DAY + (int) ((id - 1) * days / keys);
        Row row = new Row(id, account(id), date, 100L * id, 1, "r");
        run.upsert(partitionOf(id, run.partitions), row, "r");
        idsByPartition.get(partitionOf(id, run.partitions)).add(id);
      }
    }

    /** Re-delivered snapshot reads (op=r) of a share of the live keys, current values, PK order. */
    void resnapshot(double share) {
      List<Long> ids = Lists.newArrayList(run.model.keySet());
      Collections.sort(ids);
      int sent = 0;
      for (long id : ids) {
        if (rnd.nextDouble() < share) {
          Row row = run.model.get(id);
          run.upsert(partitionOf(id, run.partitions), row, "r");
          sent++;
        }
      }
      run.note("resnapshot replayed " + sent + " op=r reads");
    }

    void liveRound(int events, Set<Integer> idle) {
      // uneven partitions: some sit out a round; partition 0 gets ~10% more
      boolean[] active = new boolean[run.partitions];
      double total = 0;
      double[] weight = new double[run.partitions];
      for (int part = 0; part < run.partitions; part++) {
        active[part] = !idle.contains(part) && rnd.nextDouble() < 0.85;
        weight[part] = active[part] ? (part == 0 ? 1.1 : 1.0) : 0;
        total += weight[part];
      }
      if (total == 0) {
        return;
      }
      for (int i = 0; i < events; i++) {
        double pick = rnd.nextDouble() * total;
        int part = 0;
        while (pick > weight[part]) {
          pick -= weight[part];
          part++;
        }
        oneOp(part);
      }
    }

    @SuppressWarnings("checkstyle:CyclomaticComplexity")
    private void oneOp(int part) {
      double op = rnd.nextDouble();
      if (op < 0.55) {
        Long id = pickLive(part);
        if (id != null) {
          update(id);
        }
      } else if (op < 0.70) {
        insertNew(part);
      } else if (op < 0.78) {
        Long id = pickLive(part);
        if (id != null) {
          delete(id, rnd.nextBoolean());
        }
      } else if (op < 0.83) {
        Long id = pickDeleted(part);
        if (id != null) {
          reinsert(id);
        }
      } else if (op < 0.90) {
        Long id = pickLive(part);
        if (id != null) {
          int burst = 3 + rnd.nextInt(4);
          for (int i = 0; i < burst; i++) {
            update(id);
          }
        }
      } else if (op < 0.95) {
        long id = insertNew(part);
        delete(id, rnd.nextBoolean());
      } else if (op < 0.98) {
        Long id = pickLive(part);
        if (id != null) {
          delete(id, false);
          reinsert(id);
        }
      } else {
        Long id = pickLive(part);
        if (id != null) {
          // duplicate delivery of the same event
          Row row = run.model.get(id);
          run.upsert(part, row, "u");
          run.upsert(part, row, "u");
        }
      }
    }

    /** A live id of partition part, 85% from the most recent ids (recent days). */
    private Long pickLive(int part) {
      List<Long> ids = idsByPartition.get(part);
      for (int attempt = 0; attempt < 8 && !ids.isEmpty(); attempt++) {
        int index;
        if (rnd.nextDouble() < 0.85) {
          int span = Math.max(1, ids.size() / 20);
          index = Math.max(0, ids.size() - 1 - rnd.nextInt(span));
        } else {
          index = rnd.nextInt(ids.size());
        }
        long id = ids.get(index);
        if (run.model.containsKey(id)) {
          return id;
        }
      }
      return null;
    }

    private Long pickDeleted(int part) {
      List<Long> ids = idsByPartition.get(part);
      for (int attempt = 0; attempt < 8 && !deleted.isEmpty() && !ids.isEmpty(); attempt++) {
        long id = ids.get(rnd.nextInt(ids.size()));
        if (deleted.contains(id)) {
          return id;
        }
      }
      return null;
    }

    private void update(long id) {
      Row old = run.model.get(id);
      Row row =
          new Row(
              id, old.account, old.date, old.amount + 1 + rnd.nextInt(1000), old.version + 1, "u");
      run.upsert(partitionOf(id, run.partitions), row, "u");
    }

    private long insertNew(int part) {
      long id;
      do {
        id = nextId++;
      } while (partitionOf(id, run.partitions) != part);
      int date = lastDay - rnd.nextInt(3);
      Row row = new Row(id, account(id), date, rnd.nextInt(100_000), 1, "c");
      run.upsert(part, row, "c");
      idsByPartition.get(part).add(id);
      return id;
    }

    private void reinsert(long id) {
      Row row = new Row(id, account(id), lastDay - rnd.nextInt(3), rnd.nextInt(100_000), 100, "c2");
      run.upsert(partitionOf(id, run.partitions), row, "c");
      deleted.remove(id);
    }

    /**
     * Hard delete with the full before-image (date present), optionally followed by a tombstone.
     */
    private void delete(long id, boolean tombstone) {
      Row old = run.model.get(id);
      int part = partitionOf(id, run.partitions);
      run.delete(part, old);
      if (tombstone) {
        run.tombstone(part, id);
      }
      deleted.add(id);
    }
  }

  // ---------------------------------------------------------------- edge cases

  private void runEdge(Variant variant, long seed) throws Exception {
    Random rnd = new Random(seed);
    try (Run run = new Run("edge", variant, seed, PARTITIONS, rnd)) {
      run.config.put("iceberg.control.commit.interval-ms", 3_000);
      run.config.put("iceberg.tables.compaction.expire-async", rnd.nextBoolean());
      run.createTable();
      run.start(TASKS);
      Edge edge = new Edge(run);

      edge.phase1();
      run.awaitCommitted("phase 1");
      edge.phase2();
      run.awaitCommitted("phase 2");
      edge.phase3();
      run.awaitCommitted("phase 3");
      // a restart re-delivers what is not committed; a re-snapshot replays op=r reads
      run.restartConnector();
      edge.phase4();
      run.awaitCommitted("phase 4");

      run.awaitDrained();
      // every id is in a group: the per-group checks replace the whole-table diff here
      Verification verification = run.verify(run.model, false);
      Map<String, String> groupProblems = edge.checkGroups(verification.mainRows);
      StringBuilder out = new StringBuilder("\n=== edge groups, ").append(run.name).append('\n');
      edge.groups.keySet().stream()
          .sorted()
          .forEach(
              group ->
                  out.append(
                      String.format(
                          Locale.ROOT,
                          "  %-34s %s%n",
                          group,
                          groupProblems.containsKey(group)
                              ? "FAIL " + groupProblems.get(group)
                              : "ok")));
      LOG.info("{}", out);
      for (String group : edge.groups.keySet()) {
        String knownBug = Edge.KNOWN_BUGS.get(group);
        String problem = groupProblems.get(group);
        if (knownBug == null) {
          if (problem != null) {
            verification.hard.add("edge group " + group + ": " + problem);
          }
        } else {
          knownBug(verification, knownBug, "edge group " + group, problem);
        }
      }
      run.assertClean(verification);
    }
  }

  /**
   * A known bug: with {@code STRESS_KNOWN_BUGS=expect} it must still reproduce (logged loudly, the
   * build stays green) and a check that stops reproducing fails, so its group moves to the passing
   * set with the fix; with {@code =fail} a reproduction fails like any other check.
   */
  private static void knownBug(Verification vr, String bug, String where, String problem) {
    if (problem == null) {
      String line =
          "KNOWN BUG "
              + bug
              + " no longer reproduces at "
              + where
              + ": fixed? move it to the passing set";
      LOG.warn("{}", line);
      if (!KNOWN_BUGS_FAIL) {
        vr.hard.add(line);
      }
    } else {
      String line = "KNOWN BUG " + bug + " still reproduces at " + where + ": " + problem;
      LOG.warn("{}", line);
      (KNOWN_BUGS_FAIL ? vr.hard : vr.warn).add(line);
    }
  }

  /** One key group per edge case; group ids live in disjoint ranges. */
  private static final class Edge {
    // group -> known bug; every other group must pass
    static final Map<String, String> KNOWN_BUGS =
        ImmutableMap.of(
            "05-date-move-across-commits", "date-move-update-leaves-old-day-copy",
            "06-date-move-in-one-commit", "date-move-update-leaves-old-day-copy",
            "07-delete-before-image-date-null", "delete-without-date-in-before-image",
            "08-delete-before-image-date-1970", "delete-without-date-in-before-image",
            "10-same-id-two-partitions-one-commit", "same-id-two-partitions-one-commit");
    private final Run run;
    // group -> ids; groups with ambiguous expectations are checked in checkGroups, not the model
    private final Map<String, Set<Long>> groups = new TreeMap<>();
    private final Map<Long, Set<String>> acceptable = Maps.newHashMap();
    private final Map<String, Integer> groupIndex = new LinkedHashMap<>();
    private final int day1 = FIRST_DAY + 10;
    private final int day2 = FIRST_DAY + 20;
    private final int day3 = FIRST_DAY + 30;
    private int fillerVersion = 0;

    Edge(Run run) {
      this.run = run;
    }

    private long id(String group, int index) {
      int gi = groupIndex.computeIfAbsent(group, k -> groupIndex.size());
      long id = 1_000_000L + 10_000L * gi + index;
      groups.computeIfAbsent(group, k -> Sets.newTreeSet()).add(id);
      return id;
    }

    private int part(long id) {
      return partitionOf(id, run.partitions);
    }

    private Row row(long id, int date, int version, String tag) {
      return new Row(id, account(id), date, 1000L + version, version, tag);
    }

    /** One record per partition, so every task has a worker and answers each commit. */
    private void fillers() {
      fillerVersion++;
      for (int part = 0; part < run.partitions; part++) {
        long id = 900_000L + part;
        groups.computeIfAbsent("00-filler", k -> Sets.newTreeSet()).add(id);
        run.upsert(part, row(id, day1, fillerVersion, "f"), "u");
      }
    }

    void phase1() {
      fillers();
      for (int i = 0; i < 20; i++) {
        long id = id("01-burst-updates-one-commit", i);
        for (int vr = 1; vr <= 6; vr++) {
          run.upsert(part(id), row(id, day1, vr, "b"), vr == 1 ? "c" : "u");
        }
        long gone = id("02-insert-delete-one-commit", i);
        run.upsert(part(gone), row(gone, day1, 1, "x"), "c");
        run.delete(part(gone), run.model.get(gone));
        long back = id("03-delete-then-reinsert-later", i);
        run.upsert(part(back), row(back, day1, 1, "a"), "c");
        long dr = id("04-delete-reinsert-one-commit", i);
        run.upsert(part(dr), row(dr, day1, 1, "a"), "c");
        long move = id("05-date-move-across-commits", i);
        run.upsert(part(move), row(move, day1, 1, "a"), "c");
        long moveIn = id("06-date-move-in-one-commit", i);
        run.upsert(part(moveIn), row(moveIn, day1, 1, "a"), "c");
        long nullDate = id("07-delete-before-image-date-null", i);
        run.upsert(part(nullDate), row(nullDate, day2, 1, "a"), "c");
        long epochDate = id("08-delete-before-image-date-1970", i);
        run.upsert(part(epochDate), row(epochDate, day2, 1, "a"), "c");
        long ts = id("09-delete-tombstone-redelivered", i);
        run.upsert(part(ts), row(ts, day2, 1, "a"), "c");
        // the same id on two partitions in one commit: no order between them
        long twoSame = id("10-same-id-two-partitions-one-commit", i);
        int pa = part(twoSame);
        int pb = (pa + 1 + i % (run.partitions - 1)) % run.partitions;
        run.sendRaw(pa, row(twoSame, day1, 1, "pa"), "u", false);
        run.sendRaw(pb, row(twoSame, day1, 2, "pb"), "u", false);
        acceptable.put(twoSame, ImmutableSet.of("pa", "pb"));
        long twoLater = id("11-same-id-two-partitions-later-commit", i);
        run.sendRaw(part(twoLater), row(twoLater, day1, 1, "first"), "c", false);
        run.model.put(twoLater, row(twoLater, day1, 1, "first"));
        long uu = id("12-update-update-one-commit-after-insert", i);
        run.upsert(part(uu), row(uu, day1, 1, "a"), "c");
        long full = id("13-delete-replica-identity-full", i);
        run.upsert(part(full), row(full, day2, 1, "a"), "c");
        long moveFull = id("14-date-move-as-delete-plus-insert", i);
        run.upsert(part(moveFull), row(moveFull, day1, 1, "a"), "c");
      }
      run.flush();
    }

    void phase2() {
      fillers();
      for (int i = 0; i < 20; i++) {
        long burst = id("01-burst-updates-one-commit", i);
        for (int vr = 7; vr <= 9; vr++) {
          run.upsert(part(burst), row(burst, day1, vr, "b"), "u");
        }
        long back = id("03-delete-then-reinsert-later", i);
        run.delete(part(back), run.model.get(back));
        long dr = id("04-delete-reinsert-one-commit", i);
        run.delete(part(dr), run.model.get(dr));
        run.tombstone(part(dr), dr);
        run.upsert(part(dr), row(dr, day1, 2, "again"), "c");
        long move = id("05-date-move-across-commits", i);
        run.upsert(part(move), row(move, day2, 2, "moved"), "u");
        long nullDate = id("07-delete-before-image-date-null", i);
        // REPLICA IDENTITY DEFAULT: the before-image has the key only, other columns null
        run.deleteKeyOnly(part(nullDate), nullDate, null);
        long epochDate = id("08-delete-before-image-date-1970", i);
        // a NOT NULL date column the before-image lacks: Debezium fills the default, 0
        run.deleteKeyOnly(part(epochDate), epochDate, 0);
        long ts = id("09-delete-tombstone-redelivered", i);
        run.delete(part(ts), run.model.get(ts));
        run.tombstone(part(ts), ts);
        long twoLater = id("11-same-id-two-partitions-later-commit", i);
        int other = (part(twoLater) + 1) % run.partitions;
        run.sendRaw(other, row(twoLater, day1, 2, "second"), "u", false);
        run.model.put(twoLater, row(twoLater, day1, 2, "second"));
        long uu = id("12-update-update-one-commit-after-insert", i);
        run.upsert(part(uu), row(uu, day1, 2, "u1"), "u");
        run.upsert(part(uu), row(uu, day1, 3, "u2"), "u");
        // REPLICA IDENTITY FULL: the before-image carries the real date (and every column)
        long full = id("13-delete-replica-identity-full", i);
        run.delete(part(full), run.model.get(full));
        // a row moving between date partitions of a partitioned Postgres table: Debezium emits a
        // delete on the old leaf (full before-image) and a create on the new one
        long moveFull = id("14-date-move-as-delete-plus-insert", i);
        run.delete(part(moveFull), run.model.get(moveFull));
        run.upsert(part(moveFull), row(moveFull, day2, 2, "moved"), "c");
      }
      run.flush();
    }

    void phase3() {
      fillers();
      for (int i = 0; i < 20; i++) {
        long back = id("03-delete-then-reinsert-later", i);
        run.upsert(part(back), row(back, day1, 3, "back"), "c");
        long moveIn = id("06-date-move-in-one-commit", i);
        run.upsert(part(moveIn), row(moveIn, day2, 2, "m2"), "u");
        run.upsert(part(moveIn), row(moveIn, day3, 3, "m3"), "u");
        long move = id("05-date-move-across-commits", i);
        run.upsert(part(move), row(move, day2, 3, "moved2"), "u");
      }
      run.flush();
    }

    /** After a connector restart: op=r re-delivery of current rows, deleted rows stay deleted. */
    void phase4() {
      fillers();
      for (String group :
          ImmutableList.of(
              "01-burst-updates-one-commit",
              "03-delete-then-reinsert-later",
              "12-update-update-one-commit-after-insert")) {
        for (long id : groups.get(group)) {
          Row row = run.model.get(id);
          if (row != null) {
            run.upsert(part(id), row, "r");
          }
        }
      }
      run.flush();
    }

    /** Per group: the model diff for its ids; group 10 accepts either partition's value. */
    Map<String, String> checkGroups(Map<Long, List<Row>> actual) {
      Map<String, String> problems = new TreeMap<>();
      for (Map.Entry<String, Set<Long>> group : groups.entrySet()) {
        List<String> issues = Lists.newArrayList();
        for (long id : group.getValue()) {
          List<Row> got = actual.getOrDefault(id, ImmutableList.of());
          Set<String> accept = acceptable.get(id);
          if (accept != null) {
            if (got.size() != 1 || !accept.contains(got.get(0).payload)) {
              issues.add(id + "=" + got + " (want exactly one of " + accept + ")");
            }
            continue;
          }
          Row want = run.model.get(id);
          if (want == null && !got.isEmpty()) {
            issues.add(id + "=" + got + " (want deleted)");
          } else if (want != null && (got.size() != 1 || !want.equals(got.get(0)))) {
            issues.add(id + "=" + got + " (want " + want + ")");
          }
        }
        if (!issues.isEmpty()) {
          problems.put(
              group.getKey(),
              issues.size()
                  + "/"
                  + group.getValue().size()
                  + " keys wrong, e.g. "
                  + issues.subList(0, Math.min(2, issues.size())));
        }
      }
      return problems;
    }
  }

  // ---------------------------------------------------------------- late answer

  /**
   * A worker slower than the commit timeout answers START_COMMIT after the coordinator committed
   * partially. Its DATA_WRITTEN sits in the coordinator's buffer and goes into the next table
   * commit together with that cycle's files of the same partition: one RowDelta, one data sequence
   * number, so the newer cycle's equality deletes do not apply to the older cycle's rows.
   */
  private void runLateAnswer(Variant variant, long seed) throws Exception {
    Random rnd = new Random(seed);
    try (Run run = new Run("late", variant, seed, 1, rnd)) {
      // a long interval: the late answer lands between two commits, v2 joins the next one
      run.config.put("iceberg.control.commit.interval-ms", 20_000);
      run.config.put("iceberg.control.commit.timeout-ms", 3_000);
      run.config.put("iceberg.tables.compaction.enabled", false);
      run.createTable();
      run.start(1);
      int day = FIRST_DAY + 5;
      run.upsert(0, new Row(1, account(1), day, 1, 1, "warmup"), "c");
      run.flush();
      run.awaitCommitted("warmup");

      // slow object store first: v1 is written locally, its upload happens at the next close
      run.note("object-store latency 4000 ms: the worker's close outlasts the 3 s commit timeout");
      context.setObjectStoreLatencyMs(4_000);
      try {
        for (long id = 10; id < 60; id++) {
          run.upsert(0, new Row(id, account(id), day, 1, 1, "v1"), "c");
        }
        run.flush();
        Awaitility.await("partial commit (timed out) while the worker closes v1")
            .atMost(Duration.ofSeconds(60))
            .pollInterval(Duration.ofMillis(500))
            .until(() -> run.logCount("timed out after") > 0);
      } finally {
        context.setObjectStoreLatency(LATENCY_MS, JITTER_MS);
      }
      run.note("commit timed out; latency back to " + LATENCY_MS + " ms, producing v2");
      for (long id = 10; id < 60; id++) {
        run.upsert(0, new Row(id, account(id), day, 2, 2, "v2"), "u");
      }
      run.flush();
      Awaitility.await("late DATA_WRITTEN for the timed-out commit")
          .atMost(Duration.ofSeconds(90))
          .pollInterval(Duration.ofSeconds(1))
          .until(
              () ->
                  run.logCount("Received commit response when no commit in progress") > 0
                      || run.logCount("Received late commit ready") > 0);
      run.note("late answer buffered by the coordinator");
      run.awaitDrained();
      // a normal check (fixed in Coordinator#commitToTable): v1 and v2 must not both be live
      run.verifyAndAssert(run.model);
    }
  }

  // ---------------------------------------------------------------- the run

  private enum Kind {
    ID,
    COMPOSITE
  }

  private static final class Variant {
    private final String name;
    private final Kind kind;
    private final boolean compositeLongKeys;

    private Variant(String name, Kind kind, boolean compositeLongKeys) {
      this.name = name;
      this.kind = kind;
      this.compositeLongKeys = compositeLongKeys;
    }

    static Variant of(String name) {
      switch (name) {
        case "id":
          return new Variant(name, Kind.ID, false);
        case "id-flag-on":
          return new Variant(name, Kind.ID, true);
        case "composite-off":
          return new Variant(name, Kind.COMPOSITE, false);
        case "composite-on":
          return new Variant(name, Kind.COMPOSITE, true);
        default:
          throw new IllegalArgumentException("Unknown variant " + name);
      }
    }
  }

  /** One connector + topic + table, its producer, model and observations. */
  private final class Run implements AutoCloseable {
    private final String name;
    private final Variant variant;
    private final long seed;
    private final int partitions;
    private final String connectorName;
    private final String topic;
    private final String controlTopic;
    private final TableIdentifier tableId;
    private final KafkaProducer<String, String> producer;
    private final Map<String, Object> config = new LinkedHashMap<>();
    private final Map<Long, Row> model = Maps.newHashMap();
    private final AtomicInteger events = new AtomicInteger();
    private final List<String> notes = Collections.synchronizedList(Lists.newArrayList());
    private final Map<String, Integer> taskFailures = Maps.newConcurrentMap();
    private final Instant startedAt = Instant.now();
    private final ScheduledExecutorService monitor = Executors.newSingleThreadScheduledExecutor();
    private volatile int tasksMax;
    private volatile boolean oom;
    // set by the task monitor as soon as an OutOfMemoryError shows up in the Connect log
    private volatile boolean oomSeen;
    private volatile Instant oomCheckedUntil = Instant.now();
    private volatile boolean logsSaved;
    // main heads seen with equality deletes while the run went on: snapshot id -> eq-delete rows
    private final Map<Long, Long> mainEqualityDeleteHeads = Maps.newConcurrentMap();
    private long lsn = 0;

    Run(String scenario, Variant variant, long seed, int partitions, Random rnd) throws Exception {
      String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
      this.name = scenario + "-" + variant.name + "-" + suffix;
      this.variant = variant;
      this.seed = seed;
      this.partitions = partitions;
      this.connectorName = "stress-" + name;
      this.topic = "stress-" + name;
      this.controlTopic = "control-stress-" + suffix;
      this.tableId = TableIdentifier.of(DB, "transactions_" + scenario + "_" + suffix);
      this.producer = context.initLocalProducer();
      admin
          .createTopics(
              ImmutableList.of(
                  new NewTopic(topic, partitions, (short) 1),
                  new NewTopic(controlTopic, 1, (short) 1)
                      .configs(
                          ImmutableMap.of(
                              "max.message.bytes", Integer.toString(CONTROL_MAX_BYTES)))))
          .all()
          .get(30, TimeUnit.SECONDS);
      baseConfig();
    }

    private void baseConfig() {
      config.put("topics", topic);
      config.put("connector.class", IcebergSinkConnector.class.getName());
      config.put("consumer.override.auto.offset.reset", "earliest");
      config.put("consumer.override.max.poll.interval.ms", 3_600_000);
      config.put("key.converter", "org.apache.kafka.connect.json.JsonConverter");
      config.put("key.converter.schemas.enable", false);
      config.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
      config.put("value.converter.schemas.enable", false);
      config.put("iceberg.control.topic", controlTopic);
      config.put("iceberg.control.commit.interval-ms", COMMIT_INTERVAL_MS);
      config.put("iceberg.control.commit.timeout-ms", COMMIT_TIMEOUT_MS);
      // not "earliest": a worker's control consumer is a fresh group on every start, and would
      // answer every START_COMMIT in the topic's history (production keeps the default, latest)
      config.put("iceberg.kafka.max.poll.interval.ms", 3_600_000);
      config.put("iceberg.kafka.max.request.size", CONTROL_MAX_BYTES);
      config.put("iceberg.tables", tableId.toString());
      config.put("iceberg.tables.auto-create-enabled", false);
      config.put(
          "iceberg.tables.default-id-columns", variant.kind == Kind.ID ? "id" : "id,account_id");
      // the production connector, scaled down in time
      config.put("iceberg.tables.upsert-mode-enabled", true);
      config.put("iceberg.tables.hard-delete-enabled", true);
      config.put("iceberg.tables.hard-delete-field", "__deleted");
      config.put("iceberg.tables.upsert-key-only-deletes", true);
      config.put("iceberg.tables.equality-delete-resolver.enabled", true);
      config.put("iceberg.tables.equality-delete-resolver.threads", RESOLVER_THREADS);
      config.put("iceberg.tables.equality-delete-resolver.key-cache-bytes", KEY_CACHE_BYTES);
      config.put(
          "iceberg.tables.equality-delete-resolver.distributed.key-cache-bytes",
          DISTRIBUTED_KEY_CACHE_BYTES);
      config.put(
          "iceberg.tables.equality-delete-resolver.distributed.threads", DISTRIBUTED_THREADS);
      config.put(
          "iceberg.tables.equality-delete-resolver.composite-long-keys", variant.compositeLongKeys);
      config.put("iceberg.tables.writer-close-threads", WRITER_CLOSE_THREADS);
      config.put("iceberg.tables.compaction.enabled", true);
      config.put("iceberg.tables.compaction.threads", COMPACTION_THREADS);
      config.put("iceberg.tables.compaction.commit-threshold", 2);
      config.put("iceberg.tables.compaction.min-small-files", 3);
      config.put("iceberg.tables.compaction.equality-delete-record-threshold", 500);
      config.put("iceberg.tables.compaction.expire-snapshots", true);
      config.put("iceberg.tables.compaction.retain-last", 2);
      config.put("iceberg.stats.log.interval-ms", 15_000);
      context.connectorCatalogProperties(true).forEach(config::put);
      config.putAll(EXTRA_CONFIG);
    }

    void createTable() {
      catalog.createTable(
          tableId,
          variant.kind == Kind.ID ? SCHEMA_ID : SCHEMA_COMPOSITE,
          PartitionSpec.builderFor(SCHEMA_ID).day("date").build(),
          ImmutableMap.of("format-version", "2"));
    }

    void start(int tasks) {
      this.tasksMax = tasks;
      config.putAll(EXTRA_CONFIG);
      config.put("tasks.max", tasks);
      // the worker answers 5xx while it is still joining its group
      Awaitility.await("connector " + connectorName + " created")
          .atMost(Duration.ofSeconds(120))
          .pollInterval(Duration.ofSeconds(2))
          .ignoreExceptions()
          .until(
              () -> rest("PUT", "/connectors/" + connectorName + "/config", config).status < 300);
      awaitRunning(Duration.ofSeconds(90));
      monitor.scheduleWithFixedDelay(this::checkTasks, 3, 3, TimeUnit.SECONDS);
      monitor.scheduleWithFixedDelay(this::sampleMain, 2, 2, TimeUnit.SECONDS);
      monitor.scheduleWithFixedDelay(this::checkOom, 5, 5, TimeUnit.SECONDS);
    }

    /**
     * BigQuery reads main at any moment, not only after the drain: with the resolver on, a main
     * head carrying equality deletes (snapshot summary total-equality-deletes) is recorded.
     */
    private void sampleMain() {
      try {
        Snapshot main = catalog.loadTable(tableId).snapshot(SnapshotRef.MAIN_BRANCH);
        if (main != null) {
          long eqRows = Long.parseLong(main.summary().getOrDefault("total-equality-deletes", "0"));
          if (eqRows > 0
              && mainEqualityDeleteHeads.putIfAbsent(main.snapshotId(), eqRows) == null) {
            note(
                "main head "
                    + main.snapshotId()
                    + " seq "
                    + main.sequenceNumber()
                    + " carries "
                    + eqRows
                    + " equality-delete rows");
          }
        }
      } catch (RuntimeException e) {
        LOG.debug("main sample failed", e);
      }
    }

    /** Waits fail fast once Connect logged an OutOfMemoryError: the worker is broken after it. */
    private void checkOom() {
      try {
        Instant until = Instant.now();
        String connect =
            exec("docker", "ps", "-q", "--filter", "publish=" + TestContext.CONNECT_PORT).trim();
        if (connect.isEmpty()) {
          return;
        }
        String logs =
            exec(
                "docker",
                "logs",
                "--since",
                oomCheckedUntil.minusSeconds(1).toString(),
                connect.split("\\s+")[0]);
        oomCheckedUntil = until;
        if (!oomSeen && logs.contains("OutOfMemoryError")) {
          oomSeen = true;
          note(
              "Connect logged an OutOfMemoryError (heap "
                  + CONNECT_HEAP_MB
                  + " MB, peak container memory "
                  + peakMemory()
                  + ")");
        }
      } catch (RuntimeException e) {
        LOG.debug("OOM check failed", e);
      }
    }

    /** A FAILED task is a finding: its trace is kept and the task restarted, like an operator. */
    private void checkTasks() {
      try {
        Response response = rest("GET", "/connectors/" + connectorName + "/status", null);
        if (response.status != 200) {
          return;
        }
        for (JsonNode task : TestContext.MAPPER.readTree(response.body).path("tasks")) {
          if (!"FAILED".equals(task.path("state").asText())) {
            continue;
          }
          String trace = task.path("trace").asText("?").replace('\n', ' ');
          String key = trace.substring(0, Math.min(200, trace.length()));
          taskFailures.merge(key, 1, Integer::sum);
          int id = task.path("id").asInt();
          note("task " + id + " FAILED: " + key + " -> restarting it");
          rest("POST", "/connectors/" + connectorName + "/tasks/" + id + "/restart", null);
        }
      } catch (IOException | RuntimeException e) {
        LOG.debug("status check failed", e);
      }
    }

    void restartTask(int task) {
      rest("POST", "/connectors/" + connectorName + "/tasks/" + task + "/restart", null);
      awaitRunning(Duration.ofSeconds(60));
    }

    void restartConnector() {
      rest(
          "POST",
          "/connectors/" + connectorName + "/restart?includeTasks=true&onlyFailed=false",
          null);
      awaitRunning(Duration.ofSeconds(90));
    }

    void setTasksMax(int tasks) {
      this.tasksMax = tasks;
      config.put("tasks.max", tasks);
      rest("PUT", "/connectors/" + connectorName + "/config", config);
      awaitRunning(Duration.ofSeconds(90));
    }

    private void awaitRunning(Duration max) {
      try {
        Awaitility.await("connector " + connectorName + " running")
            .atMost(max)
            .pollInterval(Duration.ofSeconds(1))
            .until(
                () -> {
                  Response response = rest("GET", "/connectors/" + connectorName + "/status", null);
                  if (response.status != 200) {
                    return false;
                  }
                  int running = count(response.body, "\"state\":\"RUNNING\"");
                  // connector + every task
                  return running >= 1 + tasksMax && !response.body.contains("UNASSIGNED");
                });
      } catch (RuntimeException e) {
        note("not all tasks RUNNING within " + max + ": " + e.getMessage());
      }
    }

    // --- producing, the model kept in step

    void upsert(int partition, Row row, String op) {
      sendRaw(partition, row, op, false);
      model.put(row.id, row);
    }

    void delete(int partition, Row before) {
      sendRaw(partition, before, "d", true);
      model.remove(before.id);
    }

    /** A delete whose before-image carries only the key; {@code date} is null or a default. */
    void deleteKeyOnly(int partition, long id, Integer date) {
      sendRaw(partition, new Row(id, account(id), date, null, null, null), "d", true);
      model.remove(id);
    }

    void tombstone(int partition, long id) {
      producer.send(new ProducerRecord<>(topic, partition, Long.toString(id), null));
      events.incrementAndGet();
    }

    void sendRaw(int partition, Row row, String op, boolean deleted) {
      StringBuilder json = new StringBuilder(160);
      json.append("{\"id\":").append(row.id);
      json.append(",\"account_id\":").append(row.account);
      json.append(",\"date\":").append(row.date == null ? "null" : row.date.toString());
      json.append(",\"amount\":").append(row.amount == null ? "null" : row.amount.toString());
      json.append(",\"version\":").append(row.version == null ? "null" : row.version.toString());
      json.append(",\"payload\":").append(row.payload == null ? "null" : "\"" + row.payload + "\"");
      json.append(",\"__op\":\"").append(op).append('"');
      json.append(",\"__deleted\":\"").append(deleted).append('"');
      json.append(",\"__lsn\":").append(++lsn);
      json.append('}');
      producer.send(new ProducerRecord<>(topic, partition, Long.toString(row.id), json.toString()));
      events.incrementAndGet();
    }

    void flush() {
      producer.flush();
    }

    void note(String what) {
      String line =
          String.format(
              Locale.ROOT, "+%ds %s", Duration.between(startedAt, Instant.now()).toSeconds(), what);
      notes.add(line);
      LOG.info("[{}] {}", name, line);
    }

    // --- waiting

    /** Every source partition's committed offset at its end offset. */
    boolean sourceCaughtUp() throws Exception {
      Map<TopicPartition, OffsetSpec> request = Maps.newHashMap();
      for (int part = 0; part < partitions; part++) {
        request.put(new TopicPartition(topic, part), OffsetSpec.latest());
      }
      Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> ends =
          admin.listOffsets(request).all().get(30, TimeUnit.SECONDS);
      Map<TopicPartition, OffsetAndMetadata> committed =
          admin
              .listConsumerGroupOffsets("connect-" + connectorName)
              .partitionsToOffsetAndMetadata()
              .get(30, TimeUnit.SECONDS);
      for (Map.Entry<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> end :
          ends.entrySet()) {
        OffsetAndMetadata got = committed.get(end.getKey());
        long at = got == null ? 0 : got.offset();
        if (at < end.getValue().offset()) {
          return false;
        }
      }
      return true;
    }

    /** Source caught up, then main and ingest heads unchanged for longer than a commit cycle. */
    void awaitDrained() {
      long start = System.currentTimeMillis();
      Awaitility.await("source offsets caught up for " + connectorName)
          .failFast("Connect ran out of heap", () -> oomSeen)
          .atMost(Duration.ofMinutes(HEAVY ? 40 : 15))
          .pollInterval(Duration.ofSeconds(2))
          .ignoreExceptions()
          .until(this::sourceCaughtUp);
      long caughtUp = System.currentTimeMillis();
      int interval = ((Number) config.get("iceberg.control.commit.interval-ms")).intValue();
      int timeout = ((Number) config.get("iceberg.control.commit.timeout-ms")).intValue();
      long quietMs = timeout + 2L * interval + 15_000;
      awaitQuiet(quietMs, Duration.ofMinutes(HEAVY ? 40 : 15));
      note(
          String.format(
              Locale.ROOT,
              "drained: source caught up in %d s, heads quiet %d s later",
              (caughtUp - start) / 1000,
              (System.currentTimeMillis() - caughtUp) / 1000));
    }

    private void awaitQuiet(long quietMs, Duration max) {
      String[] last = {null};
      long[] since = {System.currentTimeMillis()};
      Awaitility.await("heads quiet for " + quietMs + " ms")
          .failFast("Connect ran out of heap", () -> oomSeen)
          .failFast(
              "main can no longer be fast-forwarded: its head is not an ancestor of the ingest head"
                  + " (published data frozen)",
              this::mainDetached)
          .atMost(max)
          .pollInterval(Duration.ofSeconds(2))
          .ignoreExceptions()
          .until(
              () -> {
                Table table = catalog.loadTable(tableId);
                String heads = headId(table, null) + "/" + headId(table, INGEST_BRANCH);
                if (!heads.equals(last[0])) {
                  last[0] = heads;
                  since[0] = System.currentTimeMillis();
                  return false;
                }
                return System.currentTimeMillis() - since[0] >= quietMs
                    && Objects.equals(headId(table, null), headId(table, INGEST_BRANCH));
              });
    }

    /**
     * Main's head is neither the ingest head nor reachable from it: the sink's fast-forward can
     * never succeed again (published data frozen). Checked twice, 10 s apart, so a branch move in
     * flight is not mistaken for it.
     */
    private boolean mainDetached() {
      for (int check = 0; check < 2; check++) {
        Table table = catalog.loadTable(tableId);
        Long main = headId(table, null);
        Long ingest = headId(table, INGEST_BRANCH);
        if (main == null
            || ingest == null
            || main.equals(ingest)
            || SnapshotUtil.isAncestorOf(table, ingest, main)) {
          return false;
        }
        if (check == 0) {
          try {
            Thread.sleep(10_000);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
          }
        }
      }
      note("main head is no longer an ancestor of the ingest head: published data frozen");
      return true;
    }

    /** Source caught up and a new sink commit published to main since the call. */
    void awaitCommitted(String what) {
      Table before = catalog.loadTable(tableId);
      int commitsBefore = sinkCommits(before, INGEST_BRANCH);
      Long ingestBefore = headId(before, INGEST_BRANCH);
      Awaitility.await("source caught up after " + what)
          .failFast("Connect ran out of heap", () -> oomSeen)
          .atMost(Duration.ofMinutes(5))
          .pollInterval(Duration.ofSeconds(1))
          .ignoreExceptions()
          .until(this::sourceCaughtUp);
      Awaitility.await("commit published after " + what)
          .failFast("Connect ran out of heap", () -> oomSeen)
          .atMost(Duration.ofMinutes(5))
          .pollInterval(Duration.ofSeconds(1))
          .ignoreExceptions()
          .until(
              () -> {
                Table table = catalog.loadTable(tableId);
                Long ingest = headId(table, INGEST_BRANCH);
                return ingest != null
                    && !ingest.equals(ingestBefore)
                    && (sinkCommits(table, INGEST_BRANCH) > commitsBefore || ingestBefore == null)
                    && ingest.equals(headId(table, null));
              });
      int interval = ((Number) config.get("iceberg.control.commit.interval-ms")).intValue();
      awaitQuiet(2L * interval + 2_000, Duration.ofMinutes(5));
      note("committed: " + what);
    }

    // --- verification

    void verifyAndAssert(Map<Long, Row> expected) {
      assertClean(verify(expected, true));
    }

    @SuppressWarnings("checkstyle:CyclomaticComplexity")
    Verification verify(Map<Long, Row> expected, boolean rowDiff) {
      Table table = catalog.loadTable(tableId);
      Verification vr = new Verification();
      Snapshot main = table.snapshot(SnapshotRef.MAIN_BRANCH);
      Snapshot ingest = table.snapshot(INGEST_BRANCH);
      if (main == null || ingest == null) {
        vr.hard.add("missing branch head: main=" + main + " ingest=" + ingest);
        return vr;
      }
      vr.mainRows = readRows(table, main);
      String mainDiff = rowDiff ? diff(expected, vr.mainRows, table, main) : "";
      if (!mainDiff.isEmpty()) {
        vr.hard.add("rows at main vs model: " + mainDiff);
      }
      if (ingest.snapshotId() != main.snapshotId()) {
        vr.warn.add(
            "main " + main.snapshotId() + " != ingest " + ingest.snapshotId() + " after drain");
        String ingestDiff = rowDiff ? diff(expected, readRows(table, ingest), table, ingest) : "";
        if (!ingestDiff.isEmpty()) {
          vr.hard.add("rows at " + INGEST_BRANCH + " vs model: " + ingestDiff);
        }
      }
      boolean mainInIngestAncestry =
          SnapshotUtil.isAncestorOf(table, ingest.snapshotId(), main.snapshotId());
      if (!mainInIngestAncestry) {
        vr.hard.add("main head " + main.snapshotId() + " is not an ancestor of the ingest head");
      }
      boolean resolverOn = resolverOn();
      if (resolverOn && !mainEqualityDeleteHeads.isEmpty()) {
        vr.hard.add(
            "main exposed equality deletes to readers during the run (snapshot id -> rows): "
                + mainEqualityDeleteHeads);
      }
      integrity(table, main, "main", resolverOn, vr);
      for (String problem : bigQueryReadableProblems(table, main, resolverOn)) {
        (problem.startsWith(BQ_ADVISORY) && !BQ_STRICT ? vr.warn : vr.hard).add("main: " + problem);
      }
      if (ingest.snapshotId() != main.snapshotId()) {
        integrity(table, ingest, INGEST_BRANCH, false, vr);
      }
      retainedSnapshotsReadable(table, vr);
      vr.logCounts = logCounts();
      if (vr.hard.stream().anyMatch(h -> h.startsWith("rows at "))) {
        dumpEvidence(table);
      }
      int ooms = vr.logCounts.getOrDefault("OutOfMemoryError", 0);
      if (ooms > 0) {
        oom = true;
        vr.hard.add(
            String.format(
                Locale.ROOT,
                "Connect ran out of heap: %d OutOfMemoryError line(s), heap %d MB, peak container memory %s; raise STRESS_CONNECT_HEAP_MB or scale keys/days/tasks down (phases: %s)",
                ooms,
                CONNECT_HEAP_MB,
                peakMemory(),
                notes));
      }
      report(table, vr, expected);
      return vr;
    }

    private boolean resolverOn() {
      return Boolean.parseBoolean(
          String.valueOf(config.get("iceberg.tables.equality-delete-resolver.enabled")));
    }

    void assertClean(Verification vr) {
      assertThat(vr.hard)
          .as(
              "[%s] seed=%d: correctness and integrity problems (task failures: %s)",
              name, seed, taskFailures)
          .isEmpty();
    }

    /** The checks a reader depends on, for one branch head. */
    @SuppressWarnings("checkstyle:CyclomaticComplexity")
    private void integrity(
        Table table, Snapshot head, String label, boolean noEqualityDeletes, Verification vr) {
      FileIO io = table.io();
      Set<String> liveData = Sets.newHashSet();
      Set<String> referencedDeletes = Sets.newHashSet();
      int partitionMismatch = 0;
      List<String> mismatchExamples = Lists.newArrayList();
      try (CloseableIterable<FileScanTask> tasks =
          table.newScan().useSnapshot(head.snapshotId()).includeColumnStats().planFiles()) {
        for (FileScanTask task : tasks) {
          DataFile file = task.file();
          liveData.add(file.location());
          String bad = partitionVsDate(file);
          if (bad != null) {
            partitionMismatch++;
            if (mismatchExamples.size() < 3) {
              mismatchExamples.add(bad);
            }
          }
          for (DeleteFile delete : task.deletes()) {
            referencedDeletes.add(delete.location());
            if (noEqualityDeletes && delete.content() == FileContent.EQUALITY_DELETES) {
              vr.hard.add(
                  label
                      + ": live equality delete "
                      + delete.location()
                      + " applies to "
                      + file.location()
                      + " (the resolver must leave main without any)");
            }
          }
        }
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
      if (partitionMismatch > 0) {
        vr.hard.add(
            label
                + ": "
                + partitionMismatch
                + " data file(s) whose date bounds are outside their partition, e.g. "
                + mismatchExamples);
      }
      int missing = 0;
      for (String location : liveData) {
        if (!io.newInputFile(location).exists()) {
          missing++;
          if (missing <= 3) {
            vr.hard.add(label + ": live data file missing from storage: " + location);
          }
        }
      }
      // every delete file in the head's delete manifests
      int danglingEq = 0;
      int danglingPos = 0;
      long eqRowsLive = 0;
      for (ManifestFile manifest : head.deleteManifests(io)) {
        try (ManifestReader<DeleteFile> reader =
            ManifestFiles.readDeleteManifest(manifest, io, table.specs())) {
          for (DeleteFile delete : reader) {
            if (!io.newInputFile(delete.location()).exists()) {
              vr.hard.add(label + ": live delete file missing from storage: " + delete.location());
              continue;
            }
            if (delete.content() == FileContent.EQUALITY_DELETES) {
              eqRowsLive += delete.recordCount();
              if (!referencedDeletes.contains(delete.location())) {
                danglingEq++;
              }
            } else {
              if (!referencedDeletes.contains(delete.location())) {
                danglingPos++;
              }
            }
          }
        } catch (IOException e) {
          vr.hard.add(label + ": delete manifest unreadable " + manifest.path() + ": " + e);
        }
      }
      if (danglingEq + danglingPos > 0) {
        vr.warn.add(
            String.format(
                Locale.ROOT,
                "%s: dangling delete files (no live data file references them): %d equality, %d position",
                label,
                danglingEq,
                danglingPos));
      }
      vr.facts.put(label + ".live_data_files", String.valueOf(liveData.size()));
      vr.facts.put(label + ".live_eq_delete_rows", String.valueOf(eqRowsLive));

      // ancestry: sequence numbers strictly decrease, control offsets never go backwards
      Map<Integer, Long> newer = null;
      long newerSeq = Long.MAX_VALUE;
      int ancestors = 0;
      for (Snapshot snapshot : SnapshotUtil.ancestorsOf(head.snapshotId(), table::snapshot)) {
        ancestors++;
        if (snapshot.sequenceNumber() >= newerSeq) {
          vr.hard.add(
              label
                  + ": sequence number "
                  + snapshot.sequenceNumber()
                  + " of snapshot "
                  + snapshot.snapshotId()
                  + " not below its child's "
                  + newerSeq);
        }
        newerSeq = snapshot.sequenceNumber();
        Map<Integer, Long> offsets = controlOffsets(snapshot);
        if (offsets != null) {
          if (newer != null) {
            for (Map.Entry<Integer, Long> entry : offsets.entrySet()) {
              Long later = newer.get(entry.getKey());
              if (later != null && later < entry.getValue()) {
                vr.hard.add(
                    label
                        + ": control offsets went backwards at snapshot "
                        + snapshot.snapshotId()
                        + ": "
                        + offsets
                        + " then "
                        + newer);
              }
            }
          }
          newer = offsets;
        }
      }
      if (newer == null) {
        vr.hard.add(
            label
                + ": no snapshot in the head's ancestry carries "
                + OFFSETS_PREFIX
                + "* (a crash would replay commits)");
      }
      vr.facts.put(label + ".ancestors", String.valueOf(ancestors));
    }

    /** Every retained snapshot's manifests and live files exist: metadata loads after expiry. */
    @SuppressWarnings("checkstyle:CyclomaticComplexity")
    private void retainedSnapshotsReadable(Table table, Verification vr) {
      Table fresh = catalog.loadTable(tableId);
      FileIO io = fresh.io();
      Set<String> checked = Sets.newHashSet();
      int missing = 0;
      for (Snapshot snapshot : fresh.snapshots()) {
        for (ManifestFile manifest : snapshot.allManifests(io)) {
          if (!checked.add(manifest.path())) {
            continue;
          }
          if (!io.newInputFile(manifest.path()).exists()) {
            vr.hard.add(
                "retained snapshot "
                    + snapshot.snapshotId()
                    + ": manifest missing "
                    + manifest.path());
            continue;
          }
          if (manifest.content() == ManifestContent.DATA) {
            try (ManifestReader<DataFile> reader =
                ManifestFiles.read(manifest, io, fresh.specs())) {
              for (DataFile file : reader) {
                if (checked.add(file.location()) && !io.newInputFile(file.location()).exists()) {
                  if (++missing <= 3) {
                    vr.hard.add(
                        "retained snapshot "
                            + snapshot.snapshotId()
                            + ": data file missing "
                            + file.location());
                  }
                }
              }
            } catch (IOException e) {
              vr.hard.add("manifest unreadable " + manifest.path() + ": " + e);
            }
          }
        }
      }
      vr.facts.put(
          "retained_snapshots", String.valueOf(Lists.newArrayList(fresh.snapshots()).size()));
      // files under data/ that no retained snapshot references: failed uploads, expired
      // snapshots' files left behind; counted, never a failure
      Set<String> referenced = Sets.newHashSet();
      for (Snapshot snapshot : fresh.snapshots()) {
        for (ManifestFile manifest : snapshot.allManifests(io)) {
          try {
            if (manifest.content() == ManifestContent.DATA) {
              try (ManifestReader<DataFile> reader =
                  ManifestFiles.read(manifest, io, fresh.specs())) {
                reader.forEach(file -> referenced.add(file.location()));
              }
            } else {
              try (ManifestReader<DeleteFile> reader =
                  ManifestFiles.readDeleteManifest(manifest, io, fresh.specs())) {
                reader.forEach(file -> referenced.add(file.location()));
              }
            }
          } catch (IOException | RuntimeException e) {
            // reported by the existence checks above
          }
        }
      }
      if (io instanceof SupportsPrefixOperations) {
        long orphans = 0;
        for (FileInfo file :
            ((SupportsPrefixOperations) io).listPrefix(fresh.location() + "/data/")) {
          if (!referenced.contains(file.location())) {
            orphans++;
          }
        }
        vr.facts.put("orphan_data_files", String.valueOf(orphans));
      }
    }

    private Map<Integer, Long> controlOffsets(Snapshot snapshot) {
      for (Map.Entry<String, String> entry : snapshot.summary().entrySet()) {
        if (entry.getKey().startsWith(OFFSETS_PREFIX)) {
          Map<Integer, Long> offsets = new TreeMap<>();
          Matcher matcher = Pattern.compile("\"(\\d+)\":(\\d+)").matcher(entry.getValue());
          while (matcher.find()) {
            offsets.put(Integer.parseInt(matcher.group(1)), Long.parseLong(matcher.group(2)));
          }
          return offsets;
        }
      }
      return null;
    }

    /**
     * For a row mismatch: every control-topic event (offset, key, type, commit id, files) and every
     * retained snapshot's summary, to build/stress-logs/&lt;run&gt;.evidence.txt.
     */
    private void dumpEvidence(Table table) {
      StringBuilder out = new StringBuilder();
      out.append("== retained snapshots (seq, id, parent, op, summary)\n");
      List<Snapshot> snapshots = Lists.newArrayList(table.snapshots());
      snapshots.sort(Comparator.comparingLong(Snapshot::sequenceNumber));
      for (Snapshot snap : snapshots) {
        out.append(snap.sequenceNumber())
            .append(' ')
            .append(snap.snapshotId())
            .append(' ')
            .append(snap.parentId())
            .append(' ')
            .append(snap.operation())
            .append(' ')
            .append(snap.summary())
            .append('\n');
      }
      out.append("refs ").append(table.refs()).append('\n');
      out.append("== control topic ").append(controlTopic).append('\n');
      Map<String, Object> props = Maps.newHashMap();
      props.put("bootstrap.servers", TestContext.BOOTSTRAP_SERVERS);
      props.put("group.id", "evidence-" + UUID.randomUUID());
      props.put("auto.offset.reset", "earliest");
      props.put("isolation.level", "read_committed");
      try (org.apache.kafka.clients.consumer.KafkaConsumer<String, byte[]> consumer =
          new org.apache.kafka.clients.consumer.KafkaConsumer<>(
              props,
              new org.apache.kafka.common.serialization.StringDeserializer(),
              new org.apache.kafka.common.serialization.ByteArrayDeserializer())) {
        TopicPartition tp = new TopicPartition(controlTopic, 0);
        consumer.assign(ImmutableList.of(tp));
        consumer.seekToBeginning(ImmutableList.of(tp));
        long end = consumer.endOffsets(ImmutableList.of(tp)).get(tp);
        while (consumer.position(tp) < end) {
          for (org.apache.kafka.clients.consumer.ConsumerRecord<String, byte[]> rec :
              consumer.poll(Duration.ofSeconds(2))) {
            out.append(rec.offset()).append(' ').append(rec.key()).append(' ');
            try {
              org.apache.iceberg.connect.events.Event event =
                  org.apache.iceberg.connect.events.AvroUtil.decode(rec.value());
              out.append(event.isKnownType() ? event.type() : "unknown");
              Object payload = event.isKnownType() ? event.payload() : null;
              if (payload instanceof org.apache.iceberg.connect.events.DataWritten) {
                org.apache.iceberg.connect.events.DataWritten dw =
                    (org.apache.iceberg.connect.events.DataWritten) payload;
                out.append(' ')
                    .append(dw.commitId())
                    .append(" data=")
                    .append(dw.dataFiles() == null ? 0 : dw.dataFiles().size())
                    .append(" deletes=")
                    .append(dw.deleteFiles() == null ? 0 : dw.deleteFiles().size());
                if (dw.dataFiles() != null && !dw.dataFiles().isEmpty()) {
                  out.append(" first=").append(dw.dataFiles().get(0).location());
                }
              } else if (payload instanceof org.apache.iceberg.connect.events.DataComplete) {
                org.apache.iceberg.connect.events.DataComplete dc =
                    (org.apache.iceberg.connect.events.DataComplete) payload;
                out.append(' ').append(dc.commitId()).append(' ').append(dc.assignments());
              } else if (payload instanceof org.apache.iceberg.connect.events.StartCommit) {
                out.append(' ')
                    .append(((org.apache.iceberg.connect.events.StartCommit) payload).commitId());
              } else if (payload != null) {
                out.append(' ').append(payload);
              }
            } catch (RuntimeException e) {
              out.append("undecodable ").append(e);
            }
            out.append('\n');
          }
        }
      } catch (RuntimeException e) {
        out.append("control topic dump failed: ").append(e).append('\n');
      }
      try {
        java.nio.file.Path dir = java.nio.file.Paths.get("build", "stress-logs");
        java.nio.file.Files.createDirectories(dir);
        java.nio.file.Files.writeString(dir.resolve(name + ".evidence.txt"), out.toString());
      } catch (IOException e) {
        LOG.warn("evidence of {} not saved", name, e);
      }
    }

    private Map<String, Integer> logCounts() {
      String logs = connectLogs();
      logsSaved = true;
      // the Connect log of the run, kept for the CI artifact: build/stress-logs/<run>.log
      try {
        java.nio.file.Path dir = java.nio.file.Paths.get("build", "stress-logs");
        java.nio.file.Files.createDirectories(dir);
        java.nio.file.Files.writeString(dir.resolve(name + ".log"), logs);
      } catch (IOException e) {
        LOG.warn("Connect log of {} not saved", name, e);
      }
      Map<String, Integer> counts = new LinkedHashMap<>();
      for (String pattern : LOG_PATTERNS) {
        counts.put(pattern, count(logs, pattern));
      }
      return counts;
    }

    /**
     * The first connector log line after the call matching {@code pattern}, polled every 300 ms for
     * at most {@code max}; null when none showed up.
     */
    Matcher awaitLog(Pattern pattern, Duration max) {
      Instant since = Instant.now();
      long until = System.currentTimeMillis() + max.toMillis();
      while (System.currentTimeMillis() < until) {
        String container =
            exec("docker", "ps", "-q", "--filter", "publish=" + TestContext.CONNECT_PORT).trim();
        if (!container.isEmpty()) {
          String logs =
              exec("docker", "logs", "--since", since.toString(), container.split("\\s+")[0]);
          Matcher matcher = pattern.matcher(logs);
          if (matcher.find()) {
            return matcher;
          }
        }
        try {
          Thread.sleep(300);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          return null;
        }
      }
      return null;
    }

    int logCount(String pattern) {
      return count(connectLogs(), pattern);
    }

    private String connectLogs() {
      String container =
          exec("docker", "ps", "-q", "--filter", "publish=" + TestContext.CONNECT_PORT).trim();
      if (container.isEmpty()) {
        return "";
      }
      return exec("docker", "logs", "--since", startedAt.toString(), container.split("\\s+")[0]);
    }

    private void report(Table table, Verification vr, Map<Long, Row> expected) {
      StringBuilder out = new StringBuilder("\n=== stress run ").append(name).append(" ===\n");
      out.append(
          String.format(
              Locale.ROOT,
              "seed=%d variant=%s partitions=%d events=%d expected_rows=%d main_rows=%d%n",
              seed,
              variant.name,
              partitions,
              events.get(),
              expected.size(),
              vr.mainRows.size()));
      out.append("config: ")
          .append(
              Maps.filterKeys(
                  config,
                  k ->
                      k.startsWith("iceberg.tables.")
                          || k.startsWith("iceberg.control.")
                          || k.equals("tasks.max")))
          .append('\n');
      notes.forEach(n -> out.append("  ").append(n).append('\n'));
      out.append("connector log counts: ").append(vr.logCounts).append('\n');
      out.append("task failures: ").append(taskFailures).append('\n');
      out.append("facts: ").append(vr.facts).append('\n');
      out.append("peak container memory so far: ").append(peakMemory()).append('\n');
      Snapshot ingest = table.snapshot(INGEST_BRANCH);
      if (ingest != null) {
        int shown = 0;
        for (Snapshot s : SnapshotUtil.ancestorsOf(ingest.snapshotId(), table::snapshot)) {
          if (shown++ >= 6) {
            break;
          }
          Map<String, String> sum = s.summary();
          out.append(
              String.format(
                  Locale.ROOT,
                  "  ingest ancestor seq=%d op=%s +data=%s +eq=%s +pos=%s -data=%s commit=%s resolved=%s total-delete-files=%s%n",
                  s.sequenceNumber(),
                  s.operation(),
                  sum.getOrDefault("added-data-files", "0"),
                  sum.getOrDefault("added-equality-delete-files", "0"),
                  sum.getOrDefault("added-position-delete-files", "0"),
                  sum.getOrDefault("deleted-data-files", "0"),
                  sum.containsKey(COMMIT_ID_PROP) ? "sink" : "-",
                  sum.getOrDefault("streamkap.equality-deletes-resolved", "-"),
                  sum.getOrDefault("total-delete-files", "0")));
        }
      }
      vr.warn.forEach(w -> out.append("WARN ").append(w).append('\n'));
      vr.hard.forEach(h -> out.append("FAIL ").append(h).append('\n'));
      out.append(vr.hard.isEmpty() ? "RESULT: PASS" : "RESULT: FAIL").append('\n');
      LOG.info("{}", out);
      System.out.println(out);
    }

    @Override
    public void close() {
      monitor.shutdownNow();
      if (!logsSaved) {
        // a scenario that failed before verification: keep its Connect log too
        logCounts();
      }
      if (!oom && (oomSeen || logCount("OutOfMemoryError") > 0)) {
        oom = true;
        LOG.error(
            "[{}] Connect ran out of heap ({} MB) before verification", name, CONNECT_HEAP_MB);
      }
      if (oom) {
        // the worker survives an OOM broken (dead herder threads): restart it for the next scenario
        restartConnectWorker();
      }
      try {
        rest("DELETE", "/connectors/" + connectorName, null);
        Awaitility.await("connector deleted")
            .atMost(Duration.ofSeconds(60))
            .pollInterval(Duration.ofSeconds(1))
            .ignoreExceptions()
            .until(
                () -> rest("GET", "/connectors/" + connectorName + "/status", null).status == 404);
      } catch (RuntimeException e) {
        LOG.warn("connector {} not deleted", connectorName, e);
      }
      producer.close();
      try {
        admin.deleteTopics(ImmutableList.of(topic, controlTopic)).all().get(30, TimeUnit.SECONDS);
      } catch (Exception e) {
        LOG.warn("topics not deleted", e);
      }
      if (!Boolean.parseBoolean(env("STRESS_KEEP_TABLES", "false"))) {
        try {
          catalog.dropTable(tableId);
        } catch (RuntimeException e) {
          LOG.warn("table {} not dropped", tableId, e);
        }
      }
    }
  }

  private static final List<String> LOG_PATTERNS =
      ImmutableList.of(
          "Commit complete to table",
          "timed out after",
          "Received commit response when no commit in progress",
          "Received late commit ready",
          "Commit failed, will try again next cycle",
          "stale offsets",
          "Coordinator is terminated",
          "Resolved equality deletes for table",
          "Resolving equality deletes failed",
          "Could not fast-forward",
          "Compaction complete for table",
          "Compaction failed for table",
          "Compaction commit failed",
          "Removed ",
          "Expired ",
          "Snapshot expiry failed",
          "Snapshot expiration failed",
          "elected leader",
          "lost leader partition",
          "Nothing to commit",
          "OutOfMemoryError");

  private static final class Verification {
    private final List<String> hard = Lists.newArrayList();
    private final List<String> warn = Lists.newArrayList();
    private final Map<String, String> facts = new TreeMap<>();
    private Map<Long, List<Row>> mainRows = ImmutableMap.of();
    private Map<String, Integer> logCounts = ImmutableMap.of();
  }

  private static final class Disruption {
    private final double at;
    private final String what;

    Disruption(double at, String what) {
      this.at = at;
      this.what = what;
    }

    @Override
    public String toString() {
      return String.format(Locale.ROOT, "%.2f:%s", at, what);
    }
  }

  // ---------------------------------------------------------------- rows

  private static final class Row {
    private final long id;
    private final long account;
    private final Integer date;
    private final Long amount;
    private final Integer version;
    private final String payload;

    Row(long id, long account, Integer date, Number amount, Integer version, String payload) {
      this.id = id;
      this.account = account;
      this.date = date;
      this.amount = amount == null ? null : amount.longValue();
      this.version = version;
      this.payload = payload;
    }

    static Row of(Record record) {
      LocalDate date = (LocalDate) record.getField("date");
      return new Row(
          (Long) record.getField("id"),
          (Long) record.getField("account_id"),
          date == null ? null : (int) date.toEpochDay(),
          (Long) record.getField("amount"),
          (Integer) record.getField("version"),
          (String) record.getField("payload"));
    }

    @Override
    public boolean equals(Object o) {
      if (!(o instanceof Row)) {
        return false;
      }
      Row other = (Row) o;
      return id == other.id
          && account == other.account
          && Objects.equals(date, other.date)
          && Objects.equals(amount, other.amount)
          && Objects.equals(version, other.version)
          && Objects.equals(payload, other.payload);
    }

    @Override
    public int hashCode() {
      return Objects.hash(id, account, date, amount, version, payload);
    }

    @Override
    public String toString() {
      return String.format(
          Locale.ROOT,
          "{%s v%s %s %s}",
          date == null ? "null" : LocalDate.ofEpochDay(date),
          version,
          payload,
          amount);
    }
  }

  private static Schema schema(Set<Integer> identifierFieldIds) {
    return new Schema(
        ImmutableList.of(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "account_id", Types.LongType.get()),
            Types.NestedField.optional(3, "date", Types.DateType.get()),
            Types.NestedField.optional(4, "amount", Types.LongType.get()),
            Types.NestedField.optional(5, "version", Types.IntegerType.get()),
            Types.NestedField.optional(6, "payload", Types.StringType.get()),
            Types.NestedField.optional(7, "__op", Types.StringType.get()),
            Types.NestedField.optional(8, "__deleted", Types.StringType.get()),
            Types.NestedField.optional(9, "__lsn", Types.LongType.get())),
        identifierFieldIds);
  }

  /** The second key column of the composite variants: fixed per id, like an owning account. */
  private static long account(long id) {
    return 5_000_000_000L + (id % 977);
  }

  /** The topic router's partitioner: every event of an id on one partition. */
  private static int partitionOf(long id, int partitions) {
    long mixed = id * 0x9E3779B97F4A7C15L;
    return Math.floorMod((int) (mixed ^ (mixed >>> 32)), partitions);
  }

  private static Map<Long, List<Row>> readRows(Table table, Snapshot snapshot) {
    Map<Long, List<Row>> rows = Maps.newHashMap();
    try (CloseableIterable<Record> records =
        IcebergGenerics.read(table).useSnapshot(snapshot.snapshotId()).build()) {
      for (Record record : records) {
        Row row = Row.of(record);
        rows.computeIfAbsent(row.id, k -> Lists.newArrayListWithCapacity(1)).add(row);
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return rows;
  }

  /** Empty when equal; otherwise counts and examples of missing, resurrected, stale, duplicated. */
  private static String diff(
      Map<Long, Row> expected, Map<Long, List<Row>> actual, Table table, Snapshot snapshot) {
    List<Long> missing = Lists.newArrayList();
    List<String> wrong = Lists.newArrayList();
    List<String> duplicated = Lists.newArrayList();
    List<String> resurrected = Lists.newArrayList();
    List<Long> problemIds = Lists.newArrayList();
    expected.forEach(
        (id, want) -> {
          List<Row> got = actual.get(id);
          if (got == null) {
            missing.add(id);
            problemIds.add(id);
          } else if (got.size() > 1) {
            duplicated.add(id + "=" + got + " want " + want);
            problemIds.add(id);
          } else if (!want.equals(got.get(0))) {
            wrong.add(id + "=" + got.get(0) + " want " + want);
            problemIds.add(id);
          }
        });
    actual.forEach(
        (id, got) -> {
          if (!expected.containsKey(id)) {
            resurrected.add(id + "=" + got);
            problemIds.add(id);
          }
        });
    StringBuilder out = new StringBuilder();
    problems(out, "missing", missing);
    problems(out, "resurrected (deleted or never sent)", resurrected);
    problems(out, "stale or wrong values", wrong);
    problems(out, "duplicated", duplicated);
    if (out.length() > 0) {
      out.append("where: ");
      problemIds.stream()
          .sorted()
          .limit(3)
          .forEach(
              id ->
                  out.append(id)
                      .append(" in ")
                      .append(filesHolding(table, snapshot, id))
                      .append("; "));
    }
    return out.toString();
  }

  private static void problems(StringBuilder out, String what, List<?> items) {
    if (!items.isEmpty()) {
      out.append(
          String.format(
              Locale.ROOT,
              "%s: %d, e.g. %s; ",
              what,
              items.size(),
              items.subList(0, Math.min(4, items.size()))));
    }
  }

  /** The partitions and data sequence numbers of the live data files whose bounds hold the id. */
  private static List<String> filesHolding(Table table, Snapshot snapshot, long id) {
    List<String> files = Lists.newArrayList();
    try (CloseableIterable<FileScanTask> tasks =
        table
            .newScan()
            .useSnapshot(snapshot.snapshotId())
            .filter(Expressions.equal("id", id))
            .planFiles()) {
      for (FileScanTask task : tasks) {
        files.add(
            String.format(
                Locale.ROOT,
                "%s(seq %d, %d deletes)",
                task.file().partition().get(0, Integer.class) == null
                    ? "date_day=null"
                    : "date_day="
                        + LocalDate.ofEpochDay(task.file().partition().get(0, Integer.class)),
                task.file().dataSequenceNumber(),
                task.deletes().size()));
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return files;
  }

  /** Null when the file's date bounds sit in its day partition, else a description. */
  private static String partitionVsDate(DataFile file) {
    Integer day = file.partition().get(0, Integer.class);
    ByteBuffer lower = file.lowerBounds() == null ? null : file.lowerBounds().get(3);
    ByteBuffer upper = file.upperBounds() == null ? null : file.upperBounds().get(3);
    if (day == null) {
      return lower == null && upper == null
          ? null
          : file.location() + " partition null, date bounds set";
    }
    if (lower == null || upper == null) {
      return null; // metrics off or all-null column
    }
    int lo = Conversions.fromByteBuffer(Types.DateType.get(), lower);
    int hi = Conversions.fromByteBuffer(Types.DateType.get(), upper);
    return lo == day && hi == day
        ? null
        : String.format(
            Locale.ROOT,
            "%s partition %s bounds [%s, %s]",
            file.location(),
            LocalDate.ofEpochDay(day),
            LocalDate.ofEpochDay(lo),
            LocalDate.ofEpochDay(hi));
  }

  private static final Schema POSITION_DELETE_SCHEMA =
      new Schema(MetadataColumns.DELETE_FILE_PATH, MetadataColumns.DELETE_FILE_POS);

  /** BigQuery's documented caps for external Iceberg tables, per data file. */
  static final long BQ_MAX_EQUALITY_DELETE_ROWS_PER_FILE = 100_000;

  static final int BQ_MAX_DELETE_FILES_PER_FILE = 10_000;
  static final long BQ_MAX_METADATA_JSON_BYTES = 1024 * 1024;
  // problems that do not break a BigQuery read; hard failures with STRESS_BQ_STRICT=true
  static final String BQ_ADVISORY = "advisory: ";
  private static final boolean BQ_STRICT = Boolean.parseBoolean(env("STRESS_BQ_STRICT", "false"));
  // (file, pos) pairs held for the duplicate check; above it the check is skipped and logged
  private static final int BQ_MAX_TRACKED_POSITIONS = 5_000_000;

  /**
   * Fails unless BigQuery can read the table's main snapshot and gets the right rows, see {@link
   * #bigQueryReadableProblems}. With {@code resolverOn}, main must hold no equality delete.
   */
  static void assertBigQueryReadable(Table table, boolean resolverOn) {
    Snapshot main = table.snapshot(SnapshotRef.MAIN_BRANCH);
    assertThat(
            bigQueryReadableProblems(table, main, resolverOn).stream()
                .filter(problem -> BQ_STRICT || !problem.startsWith(BQ_ADVISORY))
                .collect(Collectors.toList()))
        .as("BigQuery readability of %s at main", table.name())
        .isEmpty();
  }

  /**
   * BigQuery readability invariants of one snapshot: format v2; with the resolver on, no equality
   * delete file reachable; per data file fewer than 100k applicable equality-delete rows and fewer
   * than 10k applicable delete files; every position delete names a data file live in the snapshot
   * (a target removed by an earlier or the same snapshot is not live) that exists in storage, at a
   * position below its record count; no (file, pos) pair in two delete files; current metadata.json
   * under 1 MB.
   */
  @SuppressWarnings("checkstyle:CyclomaticComplexity")
  static List<String> bigQueryReadableProblems(Table table, Snapshot snapshot, boolean resolverOn) {
    List<String> problems = Lists.newArrayList();
    if (snapshot == null) {
      problems.add("no snapshot");
      return problems;
    }
    TableMetadata metadata = ((HasTableOperations) table).operations().current();
    if (metadata.formatVersion() != 2) {
      problems.add("format version " + metadata.formatVersion() + ", BigQuery reads v2");
    }
    FileIO io = table.io();
    long metadataBytes = io.newInputFile(metadata.metadataFileLocation()).getLength();
    if (metadataBytes >= BQ_MAX_METADATA_JSON_BYTES) {
      problems.add("metadata.json " + metadataBytes + " bytes, at or over 1 MB");
    }
    Map<String, Long> liveRecords = Maps.newHashMap();
    int overEqRows = 0;
    int overDeleteFiles = 0;
    long maxEqRows = 0;
    int maxDeleteFiles = 0;
    try (CloseableIterable<FileScanTask> tasks =
        table.newScan().useSnapshot(snapshot.snapshotId()).planFiles()) {
      for (FileScanTask task : tasks) {
        liveRecords.put(task.file().location(), task.file().recordCount());
        long eqRows =
            task.deletes().stream()
                .filter(d -> d.content() == FileContent.EQUALITY_DELETES)
                .mapToLong(DeleteFile::recordCount)
                .sum();
        maxEqRows = Math.max(maxEqRows, eqRows);
        maxDeleteFiles = Math.max(maxDeleteFiles, task.deletes().size());
        overEqRows += eqRows >= BQ_MAX_EQUALITY_DELETE_ROWS_PER_FILE ? 1 : 0;
        overDeleteFiles += task.deletes().size() >= BQ_MAX_DELETE_FILES_PER_FILE ? 1 : 0;
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    if (overEqRows > 0) {
      problems.add(
          overEqRows
              + " data file(s) with >= 100k applicable equality-delete rows (max "
              + maxEqRows
              + ")");
    }
    if (overDeleteFiles > 0) {
      problems.add(
          overDeleteFiles
              + " data file(s) with >= 10k applicable delete files (max "
              + maxDeleteFiles
              + ")");
    }
    int eqFiles = 0;
    long badTarget = 0;
    long badPosition = 0;
    long duplicates = 0;
    boolean tracked = true;
    List<String> examples = Lists.newArrayList();
    Set<String> positions = Sets.newHashSet();
    Map<String, Boolean> exists = Maps.newHashMap();
    for (ManifestFile manifest : snapshot.deleteManifests(io)) {
      try (ManifestReader<DeleteFile> reader =
          ManifestFiles.readDeleteManifest(manifest, io, table.specs())) {
        for (DeleteFile delete : reader) {
          if (delete.content() == FileContent.EQUALITY_DELETES) {
            eqFiles++;
            continue;
          }
          try (CloseableIterable<Record> rows =
              FormatModelRegistry.<Record, Object>readBuilder(
                      delete.format(), Record.class, io.newInputFile(delete.location()))
                  .project(POSITION_DELETE_SCHEMA)
                  .build()) {
            for (Record row : rows) {
              String path = row.get(0).toString();
              long pos = (Long) row.get(1);
              Long records = liveRecords.get(path);
              boolean inStorage =
                  records != null && exists.computeIfAbsent(path, f -> io.newInputFile(f).exists());
              if (!inStorage) {
                badTarget++;
                if (examples.size() < 3) {
                  examples.add(
                      delete.location()
                          + " -> "
                          + path
                          + (records == null ? " (not live)" : " (missing)"));
                }
              } else if (pos < 0 || pos >= records) {
                badPosition++;
                if (examples.size() < 3) {
                  examples.add(delete.location() + " -> " + path + "@" + pos + " of " + records);
                }
              }
              if (tracked) {
                if (positions.size() >= BQ_MAX_TRACKED_POSITIONS) {
                  tracked = false;
                } else if (!positions.add(path + "#" + pos)) {
                  duplicates++;
                }
              }
            }
          }
        }
      } catch (IOException e) {
        problems.add("delete manifest unreadable " + manifest.path() + ": " + e);
      }
    }
    if (resolverOn && eqFiles > 0) {
      problems.add(
          eqFiles + " equality-delete file(s) reachable from the snapshot with the resolver on");
    }
    if (badTarget > 0) {
      problems.add(
          badTarget
              + " position delete(s) naming a data file not live or not in storage, e.g. "
              + examples);
    }
    if (badPosition > 0) {
      problems.add(
          badPosition
              + " position delete(s) beyond their data file's record count, e.g. "
              + examples);
    }
    if (duplicates > 0) {
      // valid Iceberg (readers apply positions as a set), but delete volume per data file grows
      problems.add(
          BQ_ADVISORY + duplicates + " duplicate (file, pos) pair(s) across position-delete files");
    }
    if (!tracked) {
      LOG.info(
          "BigQuery check: over {} positions, duplicate check skipped", BQ_MAX_TRACKED_POSITIONS);
    }
    return problems;
  }

  private static int sinkCommits(Table table, String ref) {
    Snapshot head = table.snapshot(ref);
    if (head == null) {
      return 0;
    }
    int commits = 0;
    for (Snapshot s : SnapshotUtil.ancestorsOf(head.snapshotId(), table::snapshot)) {
      if (s.summary().containsKey(COMMIT_ID_PROP)) {
        commits++;
      }
    }
    return commits;
  }

  private static Long headId(Table table, String ref) {
    Snapshot head = ref == null ? table.snapshot(SnapshotRef.MAIN_BRANCH) : table.snapshot(ref);
    return head == null ? null : head.snapshotId();
  }

  // ---------------------------------------------------------------- plumbing

  private static final class Response {
    private final int status;
    private final String body;

    Response(int status, String body) {
      this.status = status;
      this.body = body;
    }
  }

  private static Response rest(String method, String path, Object body) {
    try {
      HttpRequest.Builder request =
          HttpRequest.newBuilder(URI.create("http://localhost:" + TestContext.CONNECT_PORT + path))
              .timeout(Duration.ofSeconds(60))
              .header("Content-Type", "application/json");
      request.method(
          method,
          body == null
              ? HttpRequest.BodyPublishers.noBody()
              : HttpRequest.BodyPublishers.ofString(TestContext.MAPPER.writeValueAsString(body)));
      HttpResponse<String> response =
          HTTP.send(request.build(), HttpResponse.BodyHandlers.ofString());
      return new Response(response.statusCode(), response.body());
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RuntimeException(e);
    }
  }

  private static String exec(String... command) {
    try {
      Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
      byte[] out = process.getInputStream().readAllBytes();
      process.waitFor(60, TimeUnit.SECONDS);
      return new String(out, StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RuntimeException(e);
    }
  }

  private static int count(String text, String needle) {
    int count = 0;
    for (int at = text.indexOf(needle); at >= 0; at = text.indexOf(needle, at + needle.length())) {
      count++;
    }
    return count;
  }

  /** True once {@code condition} holds within {@code max}, false on timeout. */
  private static boolean awaitQuietly(
      Duration max, java.util.concurrent.Callable<Boolean> condition) {
    try {
      Awaitility.await().atMost(max).pollInterval(Duration.ofMillis(500)).until(condition);
      return true;
    } catch (org.awaitility.core.ConditionTimeoutException e) {
      return false;
    }
  }

  /** Restarts the Connect container and waits for its REST API (after an OOM). */
  private static void restartConnectWorker() {
    String connect =
        exec("docker", "ps", "-q", "--filter", "publish=" + TestContext.CONNECT_PORT).trim();
    if (connect.isEmpty()) {
      return;
    }
    LOG.warn("Restarting the Connect container {} after an OutOfMemoryError", connect);
    exec("docker", "restart", connect.split("\\s+")[0]);
    Awaitility.await("Connect REST after restart")
        .atMost(Duration.ofMinutes(3))
        .pollInterval(Duration.ofSeconds(2))
        .ignoreExceptions()
        .until(() -> rest("GET", "/connectors", null).status == 200);
  }

  private static String mode() {
    String mode = env("STRESS_MODE", "ci").toLowerCase(Locale.ROOT);
    if ("heavy".equals(mode)) {
      return "stress";
    }
    Preconditions.checkArgument(
        ImmutableSet.of("ci", "nightly", "stress").contains(mode),
        "STRESS_MODE must be ci, nightly or stress: %s",
        mode);
    return mode;
  }

  private static <T> T byMode(T ci, T nightly, T stress) {
    return "stress".equals(MODE) ? stress : "nightly".equals(MODE) ? nightly : ci;
  }

  private static int clamp(int value, int min, int max) {
    return Math.max(min, Math.min(max, value));
  }

  private static long envLong(String name, long defaultValue) {
    return Long.parseLong(env(name, String.valueOf(defaultValue)));
  }

  /** {@code STRESS_EXTRA_CONFIG}: {@code k=v,k2=v2}. */
  private static Map<String, String> extraConfig() {
    String value = env("STRESS_EXTRA_CONFIG", "");
    Map<String, String> extra = new LinkedHashMap<>();
    for (String pair : list(value)) {
      int eq = pair.indexOf('=');
      if (eq <= 0) {
        throw new IllegalArgumentException("STRESS_EXTRA_CONFIG entry without '=': " + pair);
      }
      extra.put(pair.substring(0, eq).trim(), pair.substring(eq + 1).trim());
    }
    return extra;
  }

  private static Set<String> disruptions() {
    String value = env("STRESS_DISRUPTIONS", "all");
    if ("all".equalsIgnoreCase(value)) {
      return ImmutableSet.of(
          "restart-task", "restart-connector", "tasks-max", "idle", "resnapshot");
    }
    if ("none".equalsIgnoreCase(value)) {
      return ImmutableSet.of();
    }
    return ImmutableSet.copyOf(list(value));
  }

  private static List<String> list(String value) {
    return Arrays.stream(value.split(","))
        .map(String::trim)
        .filter(s -> !s.isEmpty())
        .collect(Collectors.toList());
  }

  private static String env(String name, String defaultValue) {
    String value = System.getenv(name);
    return value == null || value.isBlank() ? defaultValue : value.trim();
  }

  private static int envInt(String name, int defaultValue) {
    return Integer.parseInt(env(name, String.valueOf(defaultValue)));
  }
}
