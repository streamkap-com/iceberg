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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import javax.management.remote.JMXConnector;
import javax.management.remote.JMXConnectorFactory;
import javax.management.remote.JMXServiceURL;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.connect.IcebergSinkConnector;
import org.apache.iceberg.connect.KafkaConnectUtils;
import org.apache.iceberg.connect.TestContext;
import org.apache.iceberg.connect.events.AvroUtil;
import org.apache.iceberg.connect.events.CommitComplete;
import org.apache.iceberg.connect.events.DataComplete;
import org.apache.iceberg.connect.events.DataWritten;
import org.apache.iceberg.connect.events.Event;
import org.apache.iceberg.connect.events.StartCommit;
import org.apache.iceberg.connect.events.TopicPartitionOffset;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.gcp.GCPProperties;
import org.apache.iceberg.gcp.gcs.GCSFileIO;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Types;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Streamkap-owned (not upstream): upload and commit behavior of the sink against real Google Cloud
 * Storage through {@code GCSFileIO}, the client, latency and connection handling the GCS tenants
 * get. Only correctness is asserted; timings are logged in summary blocks.
 *
 * <p>Gated twice: tagged {@code gcs}, so it runs only in the {@code gcsIntegrationTest} Gradle task
 * (never in {@code integrationTest} / {@code check}), and enabled only with {@code
 * ICEBERG_GCS_IT=true} plus a bucket and a readable credentials file; otherwise it skips.
 *
 * <p>Wiring: {@code docker/docker-compose.gcs.yml} is layered over the default stack. The REST
 * catalog fixture keeps its warehouse at {@code gs://<bucket>/<prefix>/warehouse} with {@code
 * GCSFileIO}; the fixture and the Connect worker read Application Default Credentials from the
 * mounted credentials file. The test JVM reads the table back through {@code GCSFileIO} with the
 * same file passed as {@code gcp.credentials-json}. Everything is written under a fresh prefix,
 * deleted at the end unless {@code ICEBERG_GCS_IT_KEEP=true}.
 *
 * <p>Probe: before the stack starts, small files written from the test JVM give the per-request
 * latency of this network (open = resumable session create, close = final upload) and how the GCS
 * client scales with threads on its own.
 *
 * <p>Scenario A, steady state with one hot partition per task: an upsert table partitioned by
 * {@code day(event_date)}, most keys on today, a key mix of inserts, updates and deletes of recent
 * keys, produced at a fixed rate while the connector runs. Per commit cycle: records consumed vs
 * produced, files and sizes by type, close time (DATA_COMPLETE - START_COMMIT, slowest task) and
 * commit time (COMMIT_COMPLETE - START_COMMIT), lag at the close, and, over JMX, where the task
 * threads spend the write and close phases (GCS client frames, Kafka poll, other) and their CPU.
 *
 * <p>Scenario B, many-partition close: the shape of {@code TestStreamkapWriterCloseLatency} (N
 * days, keys interleaved, all produced before the connector starts), one run per {@code
 * writer-close-threads} value, close seconds and ms per file x threads.
 *
 * <p>Knobs (env), defaults in parentheses: {@code ICEBERG_GCS_IT_BUCKET} (required), {@code
 * ICEBERG_GCS_IT_PROJECT} (unset), {@code ICEBERG_GCS_IT_CREDENTIALS_FILE}
 * (~/.config/gcloud/application_default_credentials.json), {@code ICEBERG_GCS_IT_PREFIX}
 * (it-writer-close/&lt;run-id&gt;), {@code ICEBERG_GCS_IT_KEEP} (false), {@code
 * ICEBERG_GCS_IT_SCENARIOS} (A,B), {@code ICEBERG_GCS_IT_PROBE_FILES} (64), {@code
 * ICEBERG_GCS_IT_SAMPLE_MS} (1000, 0 disables the JMX sampler); A: {@code _A_PARTITIONS} (3, also
 * tasks.max), {@code _A_RATE} (3000 rows/s per partition), {@code _A_SECONDS} (200), {@code
 * _A_COMMIT_INTERVAL_MS} (60000), {@code _A_TODAY_PCT} (95), {@code _A_PAST_DAYS} (3), {@code
 * _A_UPDATE_PCT} (30), {@code _A_DELETE_PCT} (1), {@code _A_RECENT_KEYS} (50000), {@code
 * _A_PAYLOAD_BYTES} (200), {@code _A_CLOSE_THREADS} (1); B: {@code _B_DAYS} (300), {@code
 * _B_KEYS_PER_DAY} (20), {@code _B_THREADS} (1,8,16,32), {@code _B_COMMIT_INTERVAL_MS} (60000),
 * {@code _B_VERIFY_DAYS} (10 sampled days read back, 0 = all). The Connect heap comes from {@code
 * CONNECT_HEAP_OPTS}.
 */
@Tag("gcs")
@EnabledIfEnvironmentVariable(named = "ICEBERG_GCS_IT", matches = "true")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class TestStreamkapGcsUploadCommit {

  private static final Logger LOG = LoggerFactory.getLogger(TestStreamkapGcsUploadCommit.class);

  private static final String DB = "streamkap_gcs_it";
  private static final String BOOTSTRAP_SERVERS = TestContext.BOOTSTRAP_SERVERS;
  private static final String COMPOSE_OVERRIDE = "./docker/docker-compose.gcs.yml";
  private static final String JMX_URL = "service:jmx:rmi:///jndi/rmi://localhost:19999/jmxrmi";
  private static final String GCS_FILE_IO = GCSFileIO.class.getName();
  // one DATA_WRITTEN event lists every file of the commit: above 1 MB for hundreds of days
  private static final int CONTROL_MAX_BYTES = 16 * 1024 * 1024;
  private static final LocalDate B_FIRST_DAY = LocalDate.of(2024, 1, 1);
  private static final char[] ALPHABET =
      "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789".toCharArray();

  private static final String BUCKET = env("ICEBERG_GCS_IT_BUCKET", null);
  private static final String PROJECT = env("ICEBERG_GCS_IT_PROJECT", null);
  private static final String CREDENTIALS_FILE =
      env(
          "ICEBERG_GCS_IT_CREDENTIALS_FILE",
          System.getProperty("user.home") + "/.config/gcloud/application_default_credentials.json");
  private static final String RUN_ID =
      LocalDateTime.now(ZoneOffset.UTC).format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"))
          + "-"
          + UUID.randomUUID().toString().substring(0, 6);
  private static final String PREFIX =
      env("ICEBERG_GCS_IT_PREFIX", "it-writer-close/" + RUN_ID).replaceAll("^/+|/+$", "");
  private static final boolean KEEP = Boolean.parseBoolean(env("ICEBERG_GCS_IT_KEEP", "false"));
  private static final Set<String> SCENARIOS =
      ImmutableSet.copyOf(
          Arrays.stream(env("ICEBERG_GCS_IT_SCENARIOS", "A,B").split(","))
              .map(s -> s.trim().toUpperCase(Locale.ROOT))
              .collect(Collectors.toList()));
  private static final int PROBE_FILES = envInt("ICEBERG_GCS_IT_PROBE_FILES", 64);
  private static final int SAMPLE_MS = envInt("ICEBERG_GCS_IT_SAMPLE_MS", 1000);

  private static final int A_PARTITIONS = envInt("ICEBERG_GCS_IT_A_PARTITIONS", 3);
  private static final int A_RATE = envInt("ICEBERG_GCS_IT_A_RATE", 3000);
  private static final int A_SECONDS = envInt("ICEBERG_GCS_IT_A_SECONDS", 200);
  private static final int A_COMMIT_INTERVAL_MS =
      envInt("ICEBERG_GCS_IT_A_COMMIT_INTERVAL_MS", 60_000);
  private static final int A_TODAY_PCT = envInt("ICEBERG_GCS_IT_A_TODAY_PCT", 95);
  private static final int A_PAST_DAYS = envInt("ICEBERG_GCS_IT_A_PAST_DAYS", 3);
  private static final int A_UPDATE_PCT = envInt("ICEBERG_GCS_IT_A_UPDATE_PCT", 30);
  private static final int A_DELETE_PCT = envInt("ICEBERG_GCS_IT_A_DELETE_PCT", 1);
  private static final int A_RECENT_KEYS = envInt("ICEBERG_GCS_IT_A_RECENT_KEYS", 50_000);
  private static final int A_PAYLOAD_BYTES = envInt("ICEBERG_GCS_IT_A_PAYLOAD_BYTES", 200);
  private static final int A_CLOSE_THREADS = envInt("ICEBERG_GCS_IT_A_CLOSE_THREADS", 1);

  private static final int B_DAYS = envInt("ICEBERG_GCS_IT_B_DAYS", 300);
  private static final int B_KEYS_PER_DAY = envInt("ICEBERG_GCS_IT_B_KEYS_PER_DAY", 20);
  private static final List<Integer> B_THREADS =
      Arrays.stream(env("ICEBERG_GCS_IT_B_THREADS", "1,8,16,32").split(","))
          .map(String::trim)
          .map(Integer::parseInt)
          .collect(Collectors.toList());
  private static final int B_COMMIT_INTERVAL_MS =
      envInt("ICEBERG_GCS_IT_B_COMMIT_INTERVAL_MS", 60_000);
  private static final int B_VERIFY_DAYS = envInt("ICEBERG_GCS_IT_B_VERIFY_DAYS", 10);

  private static final String CONTROL_TOPIC = "control-iceberg-gcs-" + RUN_ID;

  private static final Schema SCHEMA =
      new Schema(
          ImmutableList.of(
              Types.NestedField.required(1, "id", Types.LongType.get()),
              Types.NestedField.optional(2, "event_date", Types.DateType.get()),
              Types.NestedField.optional(3, "version", Types.IntegerType.get()),
              Types.NestedField.optional(4, "payload", Types.StringType.get()),
              Types.NestedField.optional(5, "__deleted", Types.StringType.get())),
          ImmutableSet.of(1));
  private static final PartitionSpec SPEC =
      PartitionSpec.builderFor(SCHEMA).day("event_date").build();

  private static TestContext context;
  private static GCSFileIO io;
  private static String credentialsJson;

  @BeforeAll
  public static void beforeAll() throws Exception {
    assumeTrue(BUCKET != null, "ICEBERG_GCS_IT_BUCKET is not set");
    Path credentials = Paths.get(CREDENTIALS_FILE).toAbsolutePath();
    assumeTrue(Files.isReadable(credentials), "credentials file not readable: " + credentials);
    Preconditions.checkArgument(!PREFIX.isEmpty(), "ICEBERG_GCS_IT_PREFIX must not be empty");
    credentialsJson = Files.readString(credentials, StandardCharsets.UTF_8);
    String warehouse = gcsRoot() + "warehouse";
    LOG.info(
        "GCS IT: run={} root={} project={} credentials={} scenarios={} keep={}",
        RUN_ID,
        gcsRoot(),
        PROJECT,
        credentials,
        SCENARIOS,
        KEEP);

    io = new GCSFileIO();
    io.initialize(gcsProperties());
    probe();

    Map<String, String> composeEnv = Maps.newHashMap();
    composeEnv.put("ICEBERG_GCS_IT_WAREHOUSE", warehouse);
    composeEnv.put("ICEBERG_GCS_IT_PROJECT", PROJECT == null ? "" : PROJECT);
    composeEnv.put("ICEBERG_GCS_IT_CREDENTIALS_FILE", credentials.toString());
    if (System.getenv("CONNECT_HEAP_OPTS") != null) {
      composeEnv.put("CONNECT_HEAP_OPTS", System.getenv("CONNECT_HEAP_OPTS"));
    }
    context = TestContext.instance(composeEnv, COMPOSE_OVERRIDE);

    try (Admin admin = context.initLocalAdmin()) {
      admin
          .createTopics(
              ImmutableList.of(
                  new NewTopic(CONTROL_TOPIC, 1, (short) 1)
                      .configs(
                          ImmutableMap.of(
                              "max.message.bytes", Integer.toString(CONTROL_MAX_BYTES)))))
          .all()
          .get(10, TimeUnit.SECONDS);
    }
    try (RESTCatalog catalog = catalog()) {
      if (!catalog.namespaceExists(Namespace.of(DB))) {
        catalog.createNamespace(Namespace.of(DB));
      }
    }
  }

  @AfterAll
  public static void afterAll() {
    if (io == null) {
      return;
    }
    try {
      if (KEEP) {
        LOG.info("GCS IT: keeping {}", gcsRoot());
      } else {
        io.deletePrefix(gcsRoot());
        LOG.info("GCS IT: deleted {}", gcsRoot());
      }
    } finally {
      io.close();
    }
  }

  // ---------------------------------------------------------------- probe

  /**
   * Per-request latency from this machine with the same client: serial small files (open is the
   * resumable session create, close the final upload), then the same files over 1/8/16/32 threads.
   */
  private static void probe() throws Exception {
    if (PROBE_FILES <= 0) {
      return;
    }
    byte[] small = new byte[1024];
    ThreadLocalRandom.current().nextBytes(small);
    String dir = gcsRoot() + "probe/";
    writeTimed(dir + "warmup", small); // client, token

    List<long[]> serial = Lists.newArrayList();
    for (int i = 0; i < Math.min(PROBE_FILES, 10); i++) {
      serial.add(writeTimed(dir + "serial-" + i, small));
    }
    byte[] big = new byte[8 * 1024 * 1024];
    ThreadLocalRandom.current().nextBytes(big);
    List<long[]> bigTimes = Lists.newArrayList();
    for (int i = 0; i < 3; i++) {
      bigTimes.add(writeTimed(dir + "big-" + i, big));
    }

    StringBuilder out = new StringBuilder();
    out.append(String.format(Locale.ROOT, "%nGCS probe from the test JVM (%s)%n", gcsRoot()));
    out.append(
        String.format(
            Locale.ROOT,
            "1 KiB serial x%d: open_ms median=%d min=%d max=%d  close_ms median=%d min=%d max=%d%n",
            serial.size(),
            median(serial, 0),
            min(serial, 0),
            max(serial, 0),
            median(serial, 1),
            min(serial, 1),
            max(serial, 1)));
    out.append(
        String.format(
            Locale.ROOT,
            "8 MiB serial x3: open_ms median=%d  write+close_ms median=%d (%.1f MB/s)%n",
            median(bigTimes, 0),
            median(bigTimes, 1),
            8.0 * 1000 / Math.max(1, median(bigTimes, 1))));
    out.append("threads  files  wall_ms  ms_per_file  ms_per_file_x_threads\n");
    for (int threads : ImmutableList.of(1, 8, 16, 32)) {
      ExecutorService pool = Executors.newFixedThreadPool(threads);
      try {
        long start = System.nanoTime();
        List<Future<long[]>> futures = Lists.newArrayList();
        for (int i = 0; i < PROBE_FILES; i++) {
          String location = dir + "t" + threads + "-" + i;
          futures.add(pool.submit(() -> writeTimed(location, small)));
        }
        for (Future<long[]> future : futures) {
          future.get();
        }
        long wallMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        out.append(
            String.format(
                Locale.ROOT,
                "%7d  %5d  %7d  %11.0f  %21.0f%n",
                threads,
                PROBE_FILES,
                wallMs,
                (double) wallMs / PROBE_FILES,
                (double) wallMs * threads / PROBE_FILES));
      } finally {
        pool.shutdownNow();
      }
    }
    LOG.info("{}", out);
  }

  /** {open ms, write + close ms} of one file. */
  private static long[] writeTimed(String location, byte[] data) {
    long start = System.nanoTime();
    try (PositionOutputStream out = io.newOutputFile(location).createOrOverwrite()) {
      long opened = System.nanoTime();
      out.write(data);
      out.close();
      long closed = System.nanoTime();
      return new long[] {
        TimeUnit.NANOSECONDS.toMillis(opened - start),
        TimeUnit.NANOSECONDS.toMillis(closed - opened)
      };
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  // ---------------------------------------------------------------- scenario A

  @Test
  @Order(1)
  public void testSteadyStateHotPartition() throws Exception {
    assumeTrue(SCENARIOS.contains("A"), "scenario A not selected");
    String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    String connectorName = "streamkap-gcs-steady-" + suffix;
    String topic = "streamkap-gcs-steady-" + suffix;
    TableIdentifier tableId = TableIdentifier.of(DB, "gcs_steady_" + suffix);
    LocalDate today = LocalDate.now(ZoneOffset.UTC);
    LOG.info(
        "GCS IT A: partitions={} ratePerPartition={} seconds={} commitIntervalMs={} todayPct={} pastDays={} updatePct={} deletePct={} recentKeys={} payloadBytes={} closeThreads={} today={}",
        A_PARTITIONS,
        A_RATE,
        A_SECONDS,
        A_COMMIT_INTERVAL_MS,
        A_TODAY_PCT,
        A_PAST_DAYS,
        A_UPDATE_PCT,
        A_DELETE_PCT,
        A_RECENT_KEYS,
        A_PAYLOAD_BYTES,
        A_CLOSE_THREADS,
        today);

    try (RESTCatalog catalog = catalog();
        Admin admin = context.initLocalAdmin();
        KafkaProducer<String, String> producer = producer()) {
      admin
          .createTopics(ImmutableList.of(new NewTopic(topic, A_PARTITIONS, (short) 1)))
          .all()
          .get(10, TimeUnit.SECONDS);
      catalog.createTable(tableId, SCHEMA, SPEC, ImmutableMap.of("format-version", "2"));
      ControlEvents events = new ControlEvents("connect-" + connectorName);
      TaskThreadSampler sampler = new TaskThreadSampler("task-thread-" + connectorName + "-");
      try {
        context.startConnector(
            connectorConfig(connectorName, topic, tableId, A_PARTITIONS, A_COMMIT_INTERVAL_MS)
                .config("iceberg.tables.writer-close-threads", A_CLOSE_THREADS));
        sampler.start();

        SteadyProducer steady = new SteadyProducer(producer, topic, today);
        steady.run();
        long total = steady.sent;
        LOG.info(
            "GCS IT A: produced {} records ({} keys, {} deleted) in {} s",
            total,
            steady.nextId,
            steady.deleted.cardinality(),
            A_SECONDS);

        Awaitility.await("commit covering all " + total + " records of " + connectorName)
            .atMost(Duration.ofSeconds(A_SECONDS * 3L + 900))
            .pollInterval(Duration.ofSeconds(2))
            .until(() -> events.completedCommitCovering(total) != null);
        sampler.close();

        List<CommitInfo> commits = events.completedCommits();
        LOG.info("{}", steadySummary(commits, steady, sampler));

        verifySteady(catalog.loadTable(tableId), steady);
      } finally {
        sampler.close();
        events.close();
        context.stopConnector(connectorName);
        admin.deleteTopics(ImmutableList.of(topic)).all().get(10, TimeUnit.SECONDS);
        catalog.dropTable(tableId);
      }
    }
  }

  /** Produces at a fixed rate for A_SECONDS and remembers the latest version of every key. */
  private class SteadyProducer {
    private final KafkaProducer<String, String> producer;
    private final String topic;
    private final String[] dates;
    private int[] versions = new int[1 << 16];
    private final BitSet deleted = new BitSet();
    private int nextId = 0;
    private long sent = 0;
    // {epoch ms, records sent so far}, one per tick, to interpolate the produced count
    private final List<long[]> progress = Lists.newArrayList();

    SteadyProducer(KafkaProducer<String, String> producer, String topic, LocalDate today) {
      this.producer = producer;
      this.topic = topic;
      this.dates = new String[A_PAST_DAYS + 1];
      for (int d = 0; d <= A_PAST_DAYS; d++) {
        dates[d] = today.minusDays(d).toString();
      }
    }

    void run() throws InterruptedException {
      ThreadLocalRandom random = ThreadLocalRandom.current();
      double perMs = (double) A_RATE * A_PARTITIONS / 1000;
      long startNanos = System.nanoTime();
      long durationMs = A_SECONDS * 1000L;
      progress.add(new long[] {System.currentTimeMillis(), 0});
      while (true) {
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        long target = (long) (Math.min(elapsedMs, durationMs) * perMs);
        while (sent < target) {
          sendOne(random);
          sent++;
        }
        progress.add(new long[] {System.currentTimeMillis(), sent});
        if (elapsedMs >= durationMs) {
          break;
        }
        Thread.sleep(50);
      }
      producer.flush();
    }

    private void sendOne(ThreadLocalRandom random) {
      int roll = random.nextInt(100);
      int id;
      boolean delete = false;
      if (nextId > 0 && roll < A_DELETE_PCT + A_UPDATE_PCT) {
        id = nextId - 1 - random.nextInt(Math.min(nextId, A_RECENT_KEYS));
        delete = roll < A_DELETE_PCT;
      } else {
        id = nextId++;
        if (id >= versions.length) {
          versions = Arrays.copyOf(versions, versions.length * 2);
        }
      }
      int version = versions[id] + 1;
      versions[id] = version;
      if (delete) {
        deleted.set(id);
      } else {
        deleted.clear(id);
      }
      producer.send(
          new ProducerRecord<>(
              topic,
              Integer.toString(id),
              value(id, dates[dayOffset(id)], version, payload(random), delete)));
    }

    long producedAt(long epochMs) {
      long[] previous = progress.get(0);
      if (epochMs <= previous[0]) {
        return 0;
      }
      for (long[] point : progress) {
        if (point[0] >= epochMs) {
          double fraction = (double) (epochMs - previous[0]) / Math.max(1, point[0] - previous[0]);
          return previous[1] + (long) (fraction * (point[1] - previous[1]));
        }
        previous = point;
      }
      return sent;
    }

    long startMs() {
      return progress.get(0)[0];
    }
  }

  /** Today for A_TODAY_PCT of the keys, else one of the A_PAST_DAYS before; fixed per key. */
  private static int dayOffset(long id) {
    long mixed = (id * 0x9E3779B97F4A7C15L) >>> 33;
    if (mixed % 100 < A_TODAY_PCT || A_PAST_DAYS == 0) {
      return 0;
    }
    return 1 + (int) ((mixed / 100) % A_PAST_DAYS);
  }

  private static String payload(ThreadLocalRandom random) {
    char[] chars = new char[A_PAYLOAD_BYTES];
    for (int i = 0; i < chars.length; i++) {
      chars[i] = ALPHABET[random.nextInt(ALPHABET.length)];
    }
    return new String(chars);
  }

  private static String value(long id, String date, int version, String payload, boolean deleted) {
    // alphanumeric payload and ISO dates: no JSON escaping needed
    return new StringBuilder(payload.length() + 96)
        .append("{\"id\":")
        .append(id)
        .append(",\"event_date\":\"")
        .append(date)
        .append("\",\"version\":")
        .append(version)
        .append(",\"payload\":\"")
        .append(payload)
        .append("\",\"__deleted\":\"")
        .append(deleted)
        .append("\"}")
        .toString();
  }

  private void verifySteady(Table table, SteadyProducer steady) throws IOException {
    BitSet seen = new BitSet(steady.nextId);
    long rows = 0;
    long duplicates = 0;
    long deletedPresent = 0;
    long staleVersions = 0;
    long start = System.nanoTime();
    try (CloseableIterable<Record> records = IcebergGenerics.read(table).build()) {
      for (Record record : records) {
        rows++;
        int id = (int) ((Number) record.getField("id")).longValue();
        if (seen.get(id)) {
          duplicates++;
        }
        seen.set(id);
        if (steady.deleted.get(id)) {
          deletedPresent++;
        } else if (((Number) record.getField("version")).intValue() != steady.versions[id]) {
          staleVersions++;
        }
      }
    }
    long expectedRows = steady.nextId - steady.deleted.cardinality();
    LOG.info(
        "GCS IT A: read back {} rows in {} s (expected {}, duplicates {}, deleted present {}, stale versions {})",
        rows,
        TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start),
        expectedRows,
        duplicates,
        deletedPresent,
        staleVersions);
    assertThat(duplicates).as("one row per key").isZero();
    assertThat(deletedPresent).as("deleted keys gone").isZero();
    assertThat(staleVersions).as("latest version per key").isZero();
    assertThat(rows).as("row count").isEqualTo(expectedRows);
  }

  private String steadySummary(
      List<CommitInfo> commits, SteadyProducer steady, TaskThreadSampler sampler) {
    StringBuilder out = new StringBuilder();
    out.append(
        String.format(
            Locale.ROOT,
            "%nGCS IT A summary: steady state, %d partition(s)/task(s), %d rows/s per partition (%d total), commit interval %d s, payload %d B, close threads %d%n",
            A_PARTITIONS,
            A_RATE,
            A_RATE * A_PARTITIONS,
            A_COMMIT_INTERVAL_MS / 1000,
            A_PAYLOAD_BYTES,
            A_CLOSE_THREADS));
    out.append(
        "cycle  t_s  consumed  cons_r/s  prod_r/s  lag_rec  age_s  data(n/MB/maxMB)  eq_del(n/MB/rows)  pos_del(n/MB)  close_s(min-max)  commit_s  write:gcs/poll/oth/cpu%  close:gcs/wait/oth/cpu%\n");
    Map<TopicPartition, Long> position = Maps.newHashMap();
    long previousPosition = 0;
    long previousStart = steady.startMs();
    long previousCloseEnd = steady.startMs();
    int cycle = 0;
    for (CommitInfo commit : commits) {
      for (TopicPartitionOffset offset : commit.offsets) {
        if (offset.offset() != null) {
          position.merge(
              new TopicPartition(offset.topic(), offset.partition()), offset.offset(), Math::max);
        }
      }
      long consumedPosition = position.values().stream().mapToLong(Long::longValue).sum();
      long consumed = consumedPosition - previousPosition;
      FileStats files = FileStats.of(commit.written);
      if (consumed == 0 && files.files() == 0) {
        previousStart = commit.startTs;
        previousCloseEnd = commit.maxDataCompleteTs();
        continue;
      }
      cycle++;
      long intervalMs = Math.max(1, commit.startTs - previousStart);
      long produced = steady.producedAt(commit.startTs) - steady.producedAt(previousStart);
      long lag = steady.producedAt(commit.startTs) - consumedPosition;
      long newestRecordTs =
          commit.offsets.stream()
              .filter(o -> o.timestamp() != null)
              .mapToLong(o -> o.timestamp().toInstant().toEpochMilli())
              .min()
              .orElse(commit.startTs);
      WindowStats write = sampler.window(previousCloseEnd, commit.startTs);
      WindowStats close = sampler.window(commit.startTs, commit.maxDataCompleteTs());
      out.append(
          String.format(
              Locale.ROOT,
              "%5d  %3d  %8d  %8.0f  %8.0f  %7d  %5.1f  %4d/%6.1f/%5.1f  %4d/%5.1f/%7d  %4d/%6.2f  %6.1f-%6.1f  %8.1f  %s  %s%n",
              cycle,
              (commit.startTs - steady.startMs()) / 1000,
              consumed,
              consumed * 1000.0 / intervalMs,
              produced * 1000.0 / intervalMs,
              lag,
              (commit.startTs - newestRecordTs) / 1000.0,
              files.dataFiles,
              files.dataBytes / 1e6,
              files.maxDataBytes / 1e6,
              files.eqFiles,
              files.eqBytes / 1e6,
              files.eqRows,
              files.posFiles,
              files.posBytes / 1e6,
              (commit.minDataCompleteTs() - commit.startTs) / 1000.0,
              (commit.maxDataCompleteTs() - commit.startTs) / 1000.0,
              (commit.completeTs - commit.startTs) / 1000.0,
              write,
              close));
      previousPosition = consumedPosition;
      previousStart = commit.startTs;
      previousCloseEnd = commit.maxDataCompleteTs();
    }
    out.append(
        "consumed/prod = records per s between START_COMMITs; lag_rec = produced - consumed at START_COMMIT; age_s = START_COMMIT - oldest partition's newest record; write/close = task-thread JMX samples (gcs = GCS client frames, poll = Kafka consumer, wait = waiting for close threads) and task-thread CPU\n");
    return out.toString();
  }

  // ---------------------------------------------------------------- scenario B

  @Test
  @Order(2)
  public void testManyPartitionCloseScaling() throws Exception {
    assumeTrue(SCENARIOS.contains("B"), "scenario B not selected");
    LOG.info(
        "GCS IT B: days={} keysPerDay={} threads={} commitIntervalMs={} verifyDays={}",
        B_DAYS,
        B_KEYS_PER_DAY,
        B_THREADS,
        B_COMMIT_INTERVAL_MS,
        B_VERIFY_DAYS);
    List<CloseRun> results = Lists.newArrayList();
    for (int threads : B_THREADS) {
      CloseRun result = closeRun(threads);
      LOG.info("GCS IT B run: {}", result);
      results.add(result);
    }

    StringBuilder out = new StringBuilder();
    out.append(
        String.format(
            Locale.ROOT,
            "%nGCS IT B summary: many-partition close on GCS (days=%d keysPerDay=%d)%n",
            B_DAYS,
            B_KEYS_PER_DAY));
    out.append(
        "threads  commits  close_s  commit_s  files  data  eq_del  pos_del  ms_per_file  ms_per_file_x_threads  speedup  write_s  write:gcs/poll/oth/cpu%\n");
    double serial = results.get(0).closeMs;
    for (CloseRun r : results) {
      out.append(
          String.format(
              Locale.ROOT,
              "%7d  %7d  %7.1f  %8.1f  %5d  %4d  %6d  %7d  %11.0f  %21.0f  %7.1f  %7.1f  %s%n",
              r.threads,
              r.commits,
              r.closeMs / 1000.0,
              r.commitMs / 1000.0,
              r.files.files(),
              r.files.dataFiles,
              r.files.eqFiles,
              r.files.posFiles,
              (double) r.closeMs / r.files.files(),
              (double) r.closeMs * r.threads / r.files.files(),
              serial / r.closeMs,
              r.writeMs / 1000.0,
              r.write));
    }
    out.append(
        "write_s = connector start to the first START_COMMIT with data; close/commit summed over the commits that carried data\n");
    LOG.info("{}", out);
  }

  private CloseRun closeRun(int threads) throws Exception {
    String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    String connectorName = "streamkap-gcs-close-" + threads + "-" + suffix;
    String topic = "streamkap-gcs-close-" + suffix;
    TableIdentifier tableId = TableIdentifier.of(DB, "gcs_close_t" + threads + "_" + suffix);

    try (RESTCatalog catalog = catalog();
        Admin admin = context.initLocalAdmin();
        KafkaProducer<String, String> producer = producer()) {
      admin
          .createTopics(ImmutableList.of(new NewTopic(topic, 1, (short) 1)))
          .all()
          .get(10, TimeUnit.SECONDS);
      catalog.createTable(tableId, SCHEMA, SPEC, ImmutableMap.of("format-version", "2"));
      Map<Long, Integer> expected = produceSnapshot(producer, topic);
      long produced = (long) B_DAYS * B_KEYS_PER_DAY + updatesAndDeletes();

      ControlEvents events = new ControlEvents("connect-" + connectorName);
      TaskThreadSampler sampler = new TaskThreadSampler("task-thread-" + connectorName + "-");
      try {
        long startMs = System.currentTimeMillis();
        context.startConnector(
            connectorConfig(connectorName, topic, tableId, 1, B_COMMIT_INTERVAL_MS)
                .config("iceberg.tables.writer-close-threads", threads));
        sampler.start();
        Awaitility.await("commit covering all " + produced + " records of " + connectorName)
            .atMost(Duration.ofMinutes(120))
            .pollInterval(Duration.ofSeconds(2))
            .until(() -> events.completedCommitCovering(produced) != null);
        sampler.close();

        CloseRun result = new CloseRun(threads);
        List<CommitInfo> withData =
            events.completedCommits().stream()
                .filter(c -> !c.written.isEmpty() && FileStats.of(c.written).files() > 0)
                .collect(Collectors.toList());
        List<DataWritten> written = Lists.newArrayList();
        for (CommitInfo commit : withData) {
          result.closeMs += commit.maxDataCompleteTs() - commit.startTs;
          result.commitMs += commit.completeTs - commit.startTs;
          written.addAll(commit.written);
        }
        result.commits = withData.size();
        result.files = FileStats.of(written);
        result.writeMs = withData.get(0).startTs - startMs;
        result.write = sampler.window(startMs, withData.get(0).startTs);

        Table table = catalog.loadTable(tableId);
        verifySnapshot(table, expected);
        assertThat(result.files.dataFiles)
            .as("at least one data file per day")
            .isGreaterThanOrEqualTo(B_DAYS);
        return result;
      } finally {
        sampler.close();
        events.close();
        context.stopConnector(connectorName);
        admin.deleteTopics(ImmutableList.of(topic)).all().get(10, TimeUnit.SECONDS);
        catalog.dropTable(tableId);
      }
    }
  }

  /** Records pass 2 and 3 of {@link #produceSnapshot} send. */
  private static long updatesAndDeletes() {
    long keys = (long) B_DAYS * B_KEYS_PER_DAY;
    long count = 0;
    for (long id = 0; id < keys; id++) {
      if ((id / B_DAYS) % 4 == 0) {
        count++;
      }
      if ((id / B_DAYS) % 5 == 1) {
        count++;
      }
    }
    return count;
  }

  /**
   * The {@code TestStreamkapWriterCloseLatency} shape: keys round robin over the days; pass 1
   * upserts every key, pass 2 updates every 4th round, pass 3 deletes the round after every 5th.
   */
  private Map<Long, Integer> produceSnapshot(KafkaProducer<String, String> producer, String topic) {
    int keys = B_DAYS * B_KEYS_PER_DAY;
    Map<Long, Integer> expected = Maps.newHashMap();
    String payload = "p".repeat(32);
    for (long id = 0; id < keys; id++) {
      sendSnapshot(producer, topic, id, 1, payload, false);
      expected.put(id, 1);
    }
    for (long id = 0; id < keys; id++) {
      if ((id / B_DAYS) % 4 == 0) {
        sendSnapshot(producer, topic, id, 2, payload, false);
        expected.put(id, 2);
      }
    }
    for (long id = 0; id < keys; id++) {
      if ((id / B_DAYS) % 5 == 1) {
        sendSnapshot(producer, topic, id, 3, payload, true);
        expected.remove(id);
      }
    }
    producer.flush();
    return expected;
  }

  private static LocalDate snapshotDay(long id) {
    return B_FIRST_DAY.plusDays(id % B_DAYS);
  }

  private void sendSnapshot(
      KafkaProducer<String, String> producer,
      String topic,
      long id,
      int version,
      String payload,
      boolean deleted) {
    producer.send(
        new ProducerRecord<>(
            topic,
            Long.toString(id),
            value(id, snapshotDay(id).toString(), version, payload, deleted)));
  }

  /** Reads back B_VERIFY_DAYS evenly spread days (all with 0) and compares with the expected. */
  private void verifySnapshot(Table table, Map<Long, Integer> expected) throws IOException {
    List<String> days = Lists.newArrayList();
    int step = B_VERIFY_DAYS <= 0 || B_VERIFY_DAYS >= B_DAYS ? 1 : B_DAYS / B_VERIFY_DAYS;
    for (int d = 0; d < B_DAYS; d += step) {
      days.add(B_FIRST_DAY.plusDays(d).toString());
    }
    Set<String> daySet = ImmutableSet.copyOf(days);
    Map<Long, Integer> expectedOnDays =
        expected.entrySet().stream()
            .filter(e -> daySet.contains(snapshotDay(e.getKey()).toString()))
            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    Map<Long, List<Integer>> actual = Maps.newHashMap();
    try (CloseableIterable<Record> records =
        IcebergGenerics.read(table)
            .where(Expressions.in("event_date", days.toArray(new Object[0])))
            .build()) {
      for (Record record : records) {
        actual
            .computeIfAbsent(
                ((Number) record.getField("id")).longValue(), id -> Lists.newArrayList())
            .add(((Number) record.getField("version")).intValue());
      }
    }
    assertThat(actual.values()).allSatisfy(versions -> assertThat(versions).hasSize(1));
    Map<Long, Integer> flat =
        actual.entrySet().stream()
            .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().get(0)));
    assertThat(flat).as("rows of %d sampled day(s)", days.size()).isEqualTo(expectedOnDays);
  }

  private static class CloseRun {
    private final int threads;
    private long closeMs;
    private long commitMs;
    private long writeMs;
    private int commits;
    private FileStats files;
    private WindowStats write;

    CloseRun(int threads) {
      this.threads = threads;
    }

    @Override
    public String toString() {
      return String.format(
          Locale.ROOT,
          "threads=%d commits=%d closeMs=%d commitMs=%d writeMs=%d files=%d (data=%d eqDel=%d posDel=%d) dataRows=%d write=%s",
          threads,
          commits,
          closeMs,
          commitMs,
          writeMs,
          files.files(),
          files.dataFiles,
          files.eqFiles,
          files.posFiles,
          files.dataRows,
          write);
    }
  }

  // ---------------------------------------------------------------- shared

  private static String gcsRoot() {
    return "gs://" + BUCKET + "/" + PREFIX + "/";
  }

  private static Map<String, String> gcsProperties() {
    ImmutableMap.Builder<String, String> props = ImmutableMap.builder();
    // the test JVM authenticates through our gcp.credentials-json (works for a service-account key
    // and for a gcloud authorized_user file); the containers use the mounted file as ADC
    props.put(GCPProperties.GCP_CREDENTIALS_JSON, credentialsJson);
    if (PROJECT != null) {
      props.put(GCPProperties.GCS_PROJECT_ID, PROJECT);
    }
    return props.build();
  }

  private static RESTCatalog catalog() {
    RESTCatalog catalog = new RESTCatalog();
    catalog.initialize(
        "local",
        ImmutableMap.<String, String>builder()
            .putAll(gcsProperties())
            .put("uri", TestContext.LOCAL_CATALOG_URI)
            .put("io-impl", GCS_FILE_IO)
            .build());
    return catalog;
  }

  private static KafkaProducer<String, String> producer() {
    return new KafkaProducer<>(
        ImmutableMap.of(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
            BOOTSTRAP_SERVERS,
            ProducerConfig.CLIENT_ID_CONFIG,
            UUID.randomUUID().toString(),
            ProducerConfig.LINGER_MS_CONFIG,
            10,
            ProducerConfig.COMPRESSION_TYPE_CONFIG,
            "lz4"),
        new StringSerializer(),
        new StringSerializer());
  }

  private static KafkaConnectUtils.Config connectorConfig(
      String connectorName, String topic, TableIdentifier tableId, int tasks, int intervalMs) {
    KafkaConnectUtils.Config config =
        new KafkaConnectUtils.Config(connectorName)
            .config("topics", topic)
            .config("connector.class", IcebergSinkConnector.class.getName())
            .config("tasks.max", tasks)
            .config("consumer.override.auto.offset.reset", "earliest")
            // a serial close of hundreds of files blocks the task thread for minutes
            .config("consumer.override.max.poll.interval.ms", 3_600_000)
            .config("key.converter", "org.apache.kafka.connect.json.JsonConverter")
            .config("key.converter.schemas.enable", false)
            .config("value.converter", "org.apache.kafka.connect.json.JsonConverter")
            .config("value.converter.schemas.enable", false)
            .config("iceberg.control.topic", CONTROL_TOPIC)
            .config("iceberg.control.commit.interval-ms", intervalMs)
            .config("iceberg.control.commit.timeout-ms", Integer.MAX_VALUE)
            .config("iceberg.kafka.auto.offset.reset", "earliest")
            .config("iceberg.kafka.max.poll.interval.ms", 3_600_000)
            .config("iceberg.kafka.max.request.size", CONTROL_MAX_BYTES)
            .config("iceberg.tables", tableId.toString())
            .config("iceberg.tables.auto-create-enabled", false)
            .config("iceberg.tables.default-id-columns", "id")
            .config("iceberg.tables.upsert-mode-enabled", true)
            .config("iceberg.tables.hard-delete-enabled", true)
            .config("iceberg.tables.hard-delete-field", "__deleted")
            .config("iceberg.catalog.type", "rest")
            .config("iceberg.catalog.uri", "http://iceberg:8181")
            .config("iceberg.catalog.io-impl", GCS_FILE_IO);
    // credentials: GOOGLE_APPLICATION_CREDENTIALS in the Connect container (docker-compose.gcs.yml)
    if (PROJECT != null) {
      config.config("iceberg.catalog." + GCPProperties.GCS_PROJECT_ID, PROJECT);
    }
    return config;
  }

  /** One commit as seen on the control topic. */
  private static class CommitInfo {
    private Long startTs;
    private final List<Long> dataCompleteTs = Lists.newArrayList();
    private final List<TopicPartitionOffset> offsets = Lists.newArrayList();
    private final List<DataWritten> written = Lists.newArrayList();
    private Long completeTs;

    long maxDataCompleteTs() {
      return dataCompleteTs.stream().mapToLong(Long::longValue).max().orElse(startTs);
    }

    long minDataCompleteTs() {
      return dataCompleteTs.stream().mapToLong(Long::longValue).min().orElse(startTs);
    }

    boolean complete() {
      return startTs != null && completeTs != null && !dataCompleteTs.isEmpty();
    }
  }

  /** Follows the control topic in the background and groups one connector's events by commit. */
  private static class ControlEvents implements AutoCloseable {
    private final String groupId;
    private final Map<UUID, CommitInfo> commits = Maps.newHashMap();
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final Thread thread;

    ControlEvents(String groupId) {
      this.groupId = groupId;
      this.thread = new Thread(this::follow, "control-events-" + groupId);
      thread.setDaemon(true);
      thread.start();
    }

    private void follow() {
      try (KafkaConsumer<String, byte[]> consumer =
          new KafkaConsumer<>(
              ImmutableMap.of(
                  ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                  BOOTSTRAP_SERVERS,
                  ConsumerConfig.ISOLATION_LEVEL_CONFIG,
                  "read_committed",
                  ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG,
                  CONTROL_MAX_BYTES),
              new StringDeserializer(),
              new ByteArrayDeserializer())) {
        List<TopicPartition> partitions =
            consumer.partitionsFor(CONTROL_TOPIC).stream()
                .map(p -> new TopicPartition(CONTROL_TOPIC, p.partition()))
                .collect(Collectors.toList());
        consumer.assign(partitions);
        consumer.seekToBeginning(partitions);
        while (running.get()) {
          for (ConsumerRecord<String, byte[]> record : consumer.poll(Duration.ofMillis(500))) {
            Event event = AvroUtil.decode(record.value());
            if (event.groupId().equals(groupId)) {
              add(event);
            }
          }
        }
      } catch (RuntimeException e) {
        LOG.error("control topic follower failed", e);
      }
    }

    private synchronized void add(Event event) {
      long ts = event.timestamp().toInstant().toEpochMilli();
      switch (event.type()) {
        case START_COMMIT:
          commit(((StartCommit) event.payload()).commitId()).startTs = ts;
          break;
        case DATA_WRITTEN:
          DataWritten written = (DataWritten) event.payload();
          commit(written.commitId()).written.add(written);
          break;
        case DATA_COMPLETE:
          DataComplete complete = (DataComplete) event.payload();
          CommitInfo info = commit(complete.commitId());
          info.dataCompleteTs.add(ts);
          info.offsets.addAll(complete.assignments());
          break;
        case COMMIT_COMPLETE:
          commit(((CommitComplete) event.payload()).commitId()).completeTs = ts;
          break;
        default:
      }
    }

    private CommitInfo commit(UUID id) {
      return commits.computeIfAbsent(id, k -> new CommitInfo());
    }

    synchronized List<CommitInfo> completedCommits() {
      List<CommitInfo> result =
          commits.values().stream().filter(CommitInfo::complete).collect(Collectors.toList());
      result.sort(Comparator.comparingLong(c -> c.startTs));
      return result;
    }

    /** The first completed commit whose consumed positions add up to {@code total} records. */
    synchronized CommitInfo completedCommitCovering(long total) {
      Map<TopicPartition, Long> position = Maps.newHashMap();
      for (CommitInfo commit : completedCommits()) {
        for (TopicPartitionOffset offset : commit.offsets) {
          if (offset.offset() != null) {
            position.merge(
                new TopicPartition(offset.topic(), offset.partition()), offset.offset(), Math::max);
          }
        }
        if (position.values().stream().mapToLong(Long::longValue).sum() >= total) {
          return commit;
        }
      }
      return null;
    }

    @Override
    public void close() throws InterruptedException {
      running.set(false);
      thread.join(10_000);
    }
  }

  /** File counts and sizes by content type over some DATA_WRITTEN events. */
  private static class FileStats {
    private int dataFiles;
    private long dataBytes;
    private long maxDataBytes;
    private long dataRows;
    private int eqFiles;
    private long eqBytes;
    private long eqRows;
    private int posFiles;
    private long posBytes;

    static FileStats of(List<DataWritten> events) {
      FileStats stats = new FileStats();
      for (DataWritten event : events) {
        for (DataFile file : event.dataFiles()) {
          stats.dataFiles++;
          stats.dataBytes += file.fileSizeInBytes();
          stats.maxDataBytes = Math.max(stats.maxDataBytes, file.fileSizeInBytes());
          stats.dataRows += file.recordCount();
        }
        for (DeleteFile file : event.deleteFiles()) {
          if (file.content() == FileContent.EQUALITY_DELETES) {
            stats.eqFiles++;
            stats.eqBytes += file.fileSizeInBytes();
            stats.eqRows += file.recordCount();
          } else {
            stats.posFiles++;
            stats.posBytes += file.fileSizeInBytes();
          }
        }
      }
      return stats;
    }

    int files() {
      return dataFiles + eqFiles + posFiles;
    }
  }

  private enum Activity {
    GCS,
    POLL,
    CLOSE_WAIT,
    OTHER
  }

  /** Where the task threads were in a time window, and their CPU use. */
  private static class WindowStats {
    private final int samples;
    private final Map<Activity, Integer> counts;
    private final double cpuPct;

    WindowStats(int samples, Map<Activity, Integer> counts, double cpuPct) {
      this.samples = samples;
      this.counts = counts;
      this.cpuPct = cpuPct;
    }

    private long pct(Activity activity) {
      return samples == 0 ? 0 : Math.round(100.0 * counts.getOrDefault(activity, 0) / samples);
    }

    @Override
    public String toString() {
      if (samples == 0) {
        return String.format(Locale.ROOT, "%23s", "-");
      }
      return String.format(
          Locale.ROOT,
          "%3d/%3d/%3d/%3.0f (n=%4d)",
          pct(Activity.GCS),
          pct(Activity.POLL) + pct(Activity.CLOSE_WAIT),
          pct(Activity.OTHER),
          cpuPct,
          samples);
    }
  }

  /**
   * Samples the connector's task threads over JMX (the Connect image ships a JRE without jcmd):
   * full stacks, classified by the frames, plus per-thread CPU time.
   */
  private static class TaskThreadSampler implements AutoCloseable {
    private final String threadPrefix;
    private final List<Object[]> samples = Collections.synchronizedList(Lists.newArrayList());
    private ScheduledExecutorService scheduler;
    private JMXConnector connector;
    private ThreadMXBean threads;

    TaskThreadSampler(String threadPrefix) {
      this.threadPrefix = threadPrefix;
    }

    void start() {
      if (SAMPLE_MS <= 0) {
        return;
      }
      try {
        connector = JMXConnectorFactory.connect(new JMXServiceURL(JMX_URL));
        threads =
            ManagementFactory.newPlatformMXBeanProxy(
                connector.getMBeanServerConnection(),
                ManagementFactory.THREAD_MXBEAN_NAME,
                ThreadMXBean.class);
      } catch (IOException e) {
        LOG.warn("JMX sampler disabled: {}", e.toString());
        return;
      }
      scheduler = Executors.newSingleThreadScheduledExecutor();
      scheduler.scheduleAtFixedRate(this::sample, 0, SAMPLE_MS, TimeUnit.MILLISECONDS);
    }

    private void sample() {
      try {
        long ts = System.currentTimeMillis();
        for (ThreadInfo info : threads.dumpAllThreads(false, false)) {
          if (info != null && info.getThreadName().startsWith(threadPrefix)) {
            samples.add(
                new Object[] {
                  ts,
                  info.getThreadName(),
                  classify(info.getStackTrace()),
                  threads.getThreadCpuTime(info.getThreadId())
                });
          }
        }
      } catch (RuntimeException e) {
        LOG.debug("JMX sample failed: {}", e.toString());
      }
    }

    private static Activity classify(StackTraceElement[] stack) {
      for (StackTraceElement frame : stack) {
        String cls = frame.getClassName();
        if (cls.startsWith("com.google.cloud.storage")
            || cls.startsWith("com.google.api.client")
            || cls.startsWith("com.google.auth")
            || cls.startsWith("com.google.api.gax")) {
          return Activity.GCS;
        }
      }
      for (StackTraceElement frame : stack) {
        if ("closeInParallel".equals(frame.getMethodName())) {
          return Activity.CLOSE_WAIT;
        }
        if (frame.getClassName().startsWith("org.apache.kafka.clients.consumer")) {
          return Activity.POLL;
        }
      }
      return Activity.OTHER;
    }

    WindowStats window(long fromMs, long toMs) {
      List<Object[]> inWindow;
      synchronized (samples) {
        inWindow =
            samples.stream()
                .filter(s -> (long) s[0] >= fromMs && (long) s[0] < toMs)
                .collect(Collectors.toList());
      }
      Map<Activity, Integer> counts = Maps.newEnumMap(Activity.class);
      Map<String, long[]> cpu =
          Maps.newHashMap(); // thread -> {first ts, first cpu, last ts, last cpu}
      for (Object[] s : inWindow) {
        counts.merge((Activity) s[2], 1, Integer::sum);
        long ts = (long) s[0];
        long cpuNanos = (long) s[3];
        cpu.merge(
            (String) s[1],
            new long[] {ts, cpuNanos, ts, cpuNanos},
            (a, b) -> new long[] {a[0], a[1], b[2], b[3]});
      }
      double cpuPct =
          cpu.values().stream()
              .filter(v -> v[2] > v[0])
              .mapToDouble(v -> 100.0 * (v[3] - v[1]) / ((v[2] - v[0]) * 1_000_000.0))
              .average()
              .orElse(0);
      return new WindowStats(inWindow.size(), counts, cpuPct);
    }

    @Override
    public void close() {
      if (scheduler != null) {
        scheduler.shutdownNow();
        try {
          scheduler.awaitTermination(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        scheduler = null;
      }
      if (connector != null) {
        try {
          connector.close();
        } catch (IOException e) {
          LOG.debug("JMX close failed: {}", e.toString());
        }
        connector = null;
      }
    }
  }

  private static long median(List<long[]> values, int index) {
    long[] sorted = values.stream().mapToLong(v -> v[index]).sorted().toArray();
    return sorted[sorted.length / 2];
  }

  private static long min(List<long[]> values, int index) {
    return values.stream().mapToLong(v -> v[index]).min().orElse(0);
  }

  private static long max(List<long[]> values, int index) {
    return values.stream().mapToLong(v -> v[index]).max().orElse(0);
  }

  private static String env(String name, String defaultValue) {
    String value = System.getenv(name);
    return value == null || value.isBlank() ? defaultValue : value.trim();
  }

  private static int envInt(String name, int defaultValue) {
    String value = System.getenv(name);
    return value == null || value.isBlank() ? defaultValue : Integer.parseInt(value.trim());
  }
}
