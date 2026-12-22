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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.connect.IcebergSinkConnector;
import org.apache.iceberg.connect.TestContext;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Streamkap-owned (not upstream): the distributed equality-delete resolve (phase 1) end to end.
 * Three tasks over six partitions write a day-partitioned upsert table keyed by (id, account_id);
 * every commit's equality deletes are resolved by the three workers that answered it, one shard
 * each, and committed by the coordinator. Every test compares main, value by value, with a model of
 * the produced events and checks it BigQuery-readable; the failure tests restart a worker, or the
 * coordinator's task, while a resolve runs.
 *
 * <p>Knobs (env): {@code ICEBERG_DR_KEYS} (3000), {@code ICEBERG_DR_DAYS} (60), {@code
 * ICEBERG_DR_SEED} (random, logged), {@code ICEBERG_DR_LATENCY_MS} (object-store latency, 50).
 */
public class TestStreamkapDistributedResolve {
  private static final Logger LOG = LoggerFactory.getLogger(TestStreamkapDistributedResolve.class);

  private static final int KEYS = envInt("ICEBERG_DR_KEYS", 3_000);
  private static final int DAYS = envInt("ICEBERG_DR_DAYS", 60);
  private static final int LATENCY_MS = envInt("ICEBERG_DR_LATENCY_MS", 50);
  private static final long SEED =
      Long.parseLong(
          System.getenv()
              .getOrDefault("ICEBERG_DR_SEED", String.valueOf(new Random().nextInt(1_000_000))));
  private static final String DB = "streamkap_dr";
  private static final String INGEST = "streamkap-ingest";
  private static final int PARTITIONS = 6;
  private static final int TASKS = 3;
  private static final int COMMIT_INTERVAL_MS = 4_000;
  private static final int COMMIT_TIMEOUT_MS = 30_000;
  private static final int FIRST_DAY = (int) LocalDate.of(2024, 1, 1).toEpochDay();
  private static final HttpClient HTTP = HttpClient.newHttpClient();
  private static final Pattern WORKER_COMPUTING =
      Pattern.compile(
          "Task (\\S+)-(\\d+): resolve request (\\S+) for table \\S+ snapshot \\d+: computing");
  private static final Pattern COORDINATOR_REQUEST =
      Pattern.compile("Distributed resolve (\\S+) of table \\S+ snapshot \\d+:");
  private static final Pattern LEADER = Pattern.compile("Task (\\S+)-(\\d+) elected leader");

  private static final Schema SCHEMA =
      new Schema(
          ImmutableList.of(
              Types.NestedField.required(1, "id", Types.LongType.get()),
              Types.NestedField.required(2, "account_id", Types.LongType.get()),
              Types.NestedField.optional(3, "date", Types.DateType.get()),
              Types.NestedField.optional(4, "version", Types.IntegerType.get()),
              Types.NestedField.optional(5, "payload", Types.StringType.get()),
              Types.NestedField.optional(6, "__op", Types.StringType.get()),
              Types.NestedField.optional(7, "__deleted", Types.StringType.get())),
          ImmutableSet.of(1, 2));

  private TestContext context;
  private Catalog catalog;
  private Admin admin;
  private KafkaProducer<String, String> producer;
  private String connectorName;
  private String topic;
  private String controlTopic;
  private TableIdentifier tableId;
  private Map<String, Object> config;
  private Random random;
  private Instant testStart;
  // id -> the row main must hold (absent: deleted)
  private final Map<Long, String> model = Maps.newHashMap();
  private final Map<Long, Integer> versions = Maps.newHashMap();

  @BeforeEach
  public void before() throws Exception {
    context = TestContext.instance();
    context.setObjectStoreLatencyMs(LATENCY_MS);
    catalog = context.initLocalCatalog();
    producer = context.initLocalProducer();
    admin = context.initLocalAdmin();
    String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    connectorName = "streamkap-dr-" + suffix;
    topic = "streamkap-dr-" + suffix;
    controlTopic = "control-dr-" + suffix;
    tableId = TableIdentifier.of(DB, "dr_" + suffix);
    admin
        .createTopics(
            ImmutableList.of(
                new NewTopic(topic, PARTITIONS, (short) 1),
                new NewTopic(controlTopic, 1, (short) 1)
                    .configs(ImmutableMap.of("max.message.bytes", "16777216"))))
        .all()
        .get(30, TimeUnit.SECONDS);
    if (!((SupportsNamespaces) catalog).namespaceExists(Namespace.of(DB))) {
      ((SupportsNamespaces) catalog).createNamespace(Namespace.of(DB));
    }
    catalog.createTable(
        tableId,
        SCHEMA,
        PartitionSpec.builderFor(SCHEMA).day("date").build(),
        ImmutableMap.of("format-version", "2"));
    random = new Random(SEED);
    testStart = Instant.now();
    LOG.info("Distributed resolve IT seed {} keys {} days {}", SEED, KEYS, DAYS);
    config = baseConfig();
  }

  @AfterEach
  public void after() throws Exception {
    context.stopConnector(connectorName);
    admin.deleteTopics(ImmutableList.of(topic, controlTopic)).all().get(30, TimeUnit.SECONDS);
    catalog.dropTable(tableId);
    if (catalog instanceof AutoCloseable) {
      ((AutoCloseable) catalog).close();
    }
    producer.close();
    admin.close();
  }

  /**
   * Inserts over every day, then waves of updates and deletes on random keys: each resolve is
   * computed by the three workers, none locally, and main matches the model.
   */
  @Test
  public void testWorkersResolveEveryCommitAndMainIsExact() {
    start(ImmutableMap.of());
    load();
    for (int wave = 0; wave < 3; wave++) {
      updateWave(0.3, 0.03);
      awaitDrained();
    }
    Table table = assertExact();
    List<Map<String, String>> resolves = resolveSummaries(table);
    LOG.info("Resolves on {}: {}", INGEST, resolves);
    assertThat(resolves).isNotEmpty();
    assertThat(resolves)
        .anySatisfy(
            summary ->
                assertThat(summary)
                    .containsEntry("streamkap.resolve-shards", String.valueOf(TASKS))
                    .containsEntry("streamkap.resolve-shards-local", "0"));
    long local =
        resolves.stream()
            .mapToLong(s -> Long.parseLong(s.getOrDefault("streamkap.resolve-shards-local", "0")))
            .sum();
    assertThat(local).as("shards computed by the coordinator").isZero();
  }

  /**
   * A worker restarted while it computes its shard (a rebalance mid-resolve): it reports its shards
   * as not computed, the coordinator computes them at once (the timeout here is 10 min, so only the
   * report can make this test pass in time), and main stays exact.
   */
  @Test
  public void testWorkerRestartedMidResolveFallsBackLocallyAndMainIsExact() {
    start(
        ImmutableMap.of(
            "iceberg.tables.equality-delete-resolver.distributed.timeout-ms", 600_000,
            "iceberg.tables.equality-delete-resolver.distributed.threads", 1));
    load();
    boolean fellBack = false;
    for (int attempt = 0; attempt < 6 && !fellBack; attempt++) {
      int coordinatorTask = coordinatorTask();
      Instant since = Instant.now();
      updateWave(0.4, 0.02);
      Integer task =
          awaitLog(
              since,
              WORKER_COMPUTING,
              matcher ->
                  matcher.group(1).equals(connectorName)
                      && Integer.parseInt(matcher.group(2)) != coordinatorTask,
              matcher -> Integer.parseInt(matcher.group(2)));
      if (task != null) {
        LOG.info("Restarting task {} while it computes its shard", task);
        rest("POST", "/connectors/" + connectorName + "/tasks/" + task + "/restart");
      }
      awaitDrained();
      fellBack =
          resolveSummaries(catalog.loadTable(tableId)).stream()
              .anyMatch(s -> !"0".equals(s.getOrDefault("streamkap.resolve-shards-local", "0")));
    }
    assertThat(fellBack).as("a resolve with a shard computed by the coordinator").isTrue();
    assertExact();
  }

  /**
   * The coordinator's task restarted while its workers compute (the coordinator moves): the round
   * is lost, the branch keeps its equality deletes, the next leader resolves them, main is exact.
   */
  @Test
  public void testCoordinatorRestartedMidResolveAndMainIsExact() {
    start(ImmutableMap.of("iceberg.tables.equality-delete-resolver.distributed.threads", 1));
    load();
    boolean restarted = false;
    for (int attempt = 0; attempt < 4 && !restarted; attempt++) {
      int coordinatorTask = coordinatorTask();
      Instant since = Instant.now();
      updateWave(0.4, 0.02);
      String request = awaitLog(since, COORDINATOR_REQUEST, matcher -> true, m -> m.group(1));
      if (request != null) {
        LOG.info("Restarting coordinator task {} during resolve {}", coordinatorTask, request);
        rest("POST", "/connectors/" + connectorName + "/tasks/" + coordinatorTask + "/restart");
        restarted = true;
        // a lost round is resolved by the next commit that carries equality deletes, not by an
        // idle cycle (as with the flag off): traffic continues
        Awaitility.await("source caught up")
            .atMost(Duration.ofMinutes(15))
            .pollInterval(Duration.ofSeconds(2))
            .ignoreExceptions()
            .until(this::sourceCaughtUp);
        updateWave(0.05, 0.01);
      }
      awaitDrained();
    }
    assertThat(restarted).isTrue();
    assertExact();
  }

  // ---- connector ----

  private Map<String, Object> baseConfig() {
    Map<String, Object> props = Maps.newLinkedHashMap();
    props.put("topics", topic);
    props.put("connector.class", IcebergSinkConnector.class.getName());
    props.put("tasks.max", TASKS);
    props.put("consumer.override.auto.offset.reset", "earliest");
    props.put("consumer.override.max.poll.interval.ms", 3_600_000);
    props.put("key.converter", "org.apache.kafka.connect.json.JsonConverter");
    props.put("key.converter.schemas.enable", false);
    props.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
    props.put("value.converter.schemas.enable", false);
    props.put("iceberg.control.topic", controlTopic);
    props.put("iceberg.control.commit.interval-ms", COMMIT_INTERVAL_MS);
    props.put("iceberg.control.commit.timeout-ms", COMMIT_TIMEOUT_MS);
    props.put("iceberg.kafka.max.poll.interval.ms", 3_600_000);
    props.put("iceberg.kafka.max.request.size", 16_777_216);
    props.put("iceberg.tables", tableId.toString());
    props.put("iceberg.tables.auto-create-enabled", false);
    props.put("iceberg.tables.default-id-columns", "id,account_id");
    props.put("iceberg.tables.upsert-mode-enabled", true);
    props.put("iceberg.tables.hard-delete-enabled", true);
    props.put("iceberg.tables.hard-delete-field", "__deleted");
    props.put("iceberg.tables.upsert-key-only-deletes", true);
    props.put("iceberg.tables.equality-delete-resolver.enabled", true);
    props.put("iceberg.tables.equality-delete-resolver.threads", 2);
    props.put("iceberg.tables.equality-delete-resolver.composite-long-keys", true);
    props.put("iceberg.tables.equality-delete-resolver.distributed", true);
    props.put("iceberg.tables.equality-delete-resolver.distributed.threads", 2);
    props.put("iceberg.stats.log.interval-ms", 15_000);
    context.connectorCatalogProperties().forEach(props::put);
    return props;
  }

  private void start(Map<String, Object> extra) {
    config.putAll(extra);
    Awaitility.await("connector created")
        .atMost(Duration.ofMinutes(2))
        .pollInterval(Duration.ofSeconds(2))
        .ignoreExceptions()
        .until(() -> rest("PUT", "/connectors/" + connectorName + "/config", config) < 300);
    Awaitility.await("tasks running")
        .atMost(Duration.ofMinutes(2))
        .pollInterval(Duration.ofSeconds(1))
        .ignoreExceptions()
        .until(() -> countRunning() >= 1 + TASKS);
  }

  private int countRunning() throws IOException, InterruptedException {
    HttpResponse<String> response =
        HTTP.send(
            HttpRequest.newBuilder(
                    URI.create(
                        "http://localhost:"
                            + TestContext.CONNECT_PORT
                            + "/connectors/"
                            + connectorName
                            + "/status"))
                .build(),
            HttpResponse.BodyHandlers.ofString());
    return response.body().split("\"state\":\"RUNNING\"", -1).length - 1;
  }

  private static int rest(String method, String path) {
    return rest(method, path, null);
  }

  private static int rest(String method, String path, Object body) {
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
      return HTTP.send(request.build(), HttpResponse.BodyHandlers.ofString()).statusCode();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RuntimeException(e);
    }
  }

  // ---- producing, the model kept in step ----

  private void load() {
    for (long id = 0; id < KEYS; id++) {
      upsert(id, "r");
    }
    producer.flush();
    awaitDrained();
  }

  private void updateWave(double updateShare, double deleteShare) {
    for (long id = 0; id < KEYS; id++) {
      double roll = random.nextDouble();
      if (roll < deleteShare) {
        if (model.containsKey(id)) {
          send(id, "d", true);
          model.remove(id);
        } else {
          upsert(id, "c");
        }
      } else if (roll < deleteShare + updateShare) {
        upsert(id, "u");
      }
    }
    producer.flush();
  }

  private void upsert(long id, String op) {
    versions.merge(id, 1, Integer::sum);
    model.put(id, row(id));
    send(id, op, false);
  }

  /** A fixed day per id (a date move is a known, separate gap of upsert). */
  private static int dayOf(long id) {
    return FIRST_DAY + (int) Math.floorMod(id * 7919L, DAYS);
  }

  private static long account(long id) {
    return 5_000_000_000L + (id % 977);
  }

  private String row(long id) {
    return id
        + "|"
        + account(id)
        + "|"
        + LocalDate.ofEpochDay(dayOf(id))
        + "|"
        + versions.get(id)
        + "|p"
        + id
        + "v"
        + versions.get(id);
  }

  private void send(long id, String op, boolean deleted) {
    int version = versions.getOrDefault(id, 0);
    String json =
        String.format(
            Locale.ROOT,
            "{\"id\":%d,\"account_id\":%d,\"date\":%d,\"version\":%d,\"payload\":\"p%dv%d\",\"__op\":\"%s\",\"__deleted\":\"%s\"}",
            id,
            account(id),
            dayOf(id),
            version,
            id,
            version,
            op,
            deleted);
    // every event of an id on one partition, in order
    producer.send(
        new ProducerRecord<>(
            topic, (int) Math.floorMod(id, (long) PARTITIONS), Long.toString(id), json));
  }

  // ---- waiting and checking ----

  private boolean sourceCaughtUp() throws Exception {
    Map<TopicPartition, OffsetSpec> request = Maps.newHashMap();
    for (int p = 0; p < PARTITIONS; p++) {
      request.put(new TopicPartition(topic, p), OffsetSpec.latest());
    }
    Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> ends =
        admin.listOffsets(request).all().get(30, TimeUnit.SECONDS);
    Map<TopicPartition, OffsetAndMetadata> committed =
        admin
            .listConsumerGroupOffsets("connect-" + connectorName)
            .partitionsToOffsetAndMetadata()
            .get(30, TimeUnit.SECONDS);
    for (Map.Entry<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> end : ends.entrySet()) {
      OffsetAndMetadata at = committed.get(end.getKey());
      if ((at == null ? 0 : at.offset()) < end.getValue().offset()) {
        return false;
      }
    }
    return true;
  }

  private void awaitDrained() {
    Awaitility.await("source caught up")
        .atMost(Duration.ofMinutes(15))
        .pollInterval(Duration.ofSeconds(2))
        .ignoreExceptions()
        .until(this::sourceCaughtUp);
    long quietMs = COMMIT_TIMEOUT_MS + 2L * COMMIT_INTERVAL_MS + 10_000;
    String[] last = {null};
    long[] since = {System.currentTimeMillis()};
    Awaitility.await("heads quiet")
        .atMost(Duration.ofMinutes(20))
        .pollInterval(Duration.ofSeconds(2))
        .ignoreExceptions()
        .until(
            () -> {
              Table table = catalog.loadTable(tableId);
              Long main =
                  table.currentSnapshot() == null ? null : table.currentSnapshot().snapshotId();
              Long ingest =
                  table.snapshot(INGEST) == null ? null : table.snapshot(INGEST).snapshotId();
              String heads = main + "/" + ingest;
              if (!heads.equals(last[0])) {
                last[0] = heads;
                since[0] = System.currentTimeMillis();
                return false;
              }
              return System.currentTimeMillis() - since[0] >= quietMs
                  && ingest != null
                  && Objects.equals(main, ingest);
            });
  }

  private Table assertExact() {
    Table table = catalog.loadTable(tableId);
    Map<Long, List<String>> actual = Maps.newHashMap();
    try (CloseableIterable<Record> records = IcebergGenerics.read(table).build()) {
      for (Record record : records) {
        long id = (Long) record.getField("id");
        String row =
            id
                + "|"
                + record.getField("account_id")
                + "|"
                + record.getField("date")
                + "|"
                + record.getField("version")
                + "|"
                + record.getField("payload");
        actual.computeIfAbsent(id, k -> Lists.newArrayList()).add(row);
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    List<String> problems = Lists.newArrayList();
    for (Map.Entry<Long, String> entry : model.entrySet()) {
      List<String> rows = actual.get(entry.getKey());
      if (rows == null) {
        problems.add("missing " + entry.getValue());
      } else if (rows.size() > 1) {
        problems.add("duplicated " + rows);
      } else if (!rows.get(0).equals(entry.getValue())) {
        problems.add("stale " + rows.get(0) + " expected " + entry.getValue());
      }
    }
    actual.keySet().stream()
        .filter(id -> !model.containsKey(id))
        .forEach(id -> problems.add("resurrected " + actual.get(id)));
    assertThat(problems.stream().limit(20).collect(Collectors.toList()))
        .as("main vs model (%d problem(s), seed %d)", problems.size(), SEED)
        .isEmpty();
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(table.snapshot(INGEST).snapshotId());
    TestStreamkapMultiTaskUpsertStress.assertBigQueryReadable(table, true);
    return table;
  }

  /** Summaries of the resolve commits on the ingest branch (those with resolve-shards). */
  private static List<Map<String, String>> resolveSummaries(Table table) {
    List<Map<String, String>> summaries = Lists.newArrayList();
    for (Snapshot snapshot :
        SnapshotUtil.ancestorsOf(table.snapshot(INGEST).snapshotId(), table::snapshot)) {
      if (snapshot.summary().containsKey("streamkap.resolve-shards")) {
        summaries.add(snapshot.summary());
      }
    }
    return summaries;
  }

  private int coordinatorTask() {
    List<String> log = connectorLog(testStart);
    int task = -1;
    for (String line : log) {
      Matcher matcher = LEADER.matcher(line);
      if (matcher.find() && matcher.group(1).equals(connectorName)) {
        task = Integer.parseInt(matcher.group(2));
      }
    }
    return task;
  }

  /** The first log line since {@code since} matching, mapped; null when none within 2 min. */
  private <T> T awaitLog(
      Instant since,
      Pattern pattern,
      java.util.function.Predicate<Matcher> accept,
      java.util.function.Function<Matcher, T> map) {
    long until = System.currentTimeMillis() + 120_000;
    while (System.currentTimeMillis() < until) {
      for (String line : connectorLog(since)) {
        Matcher matcher = pattern.matcher(line);
        if (matcher.find() && accept.test(matcher)) {
          return map.apply(matcher);
        }
      }
      try {
        Thread.sleep(200);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return null;
      }
    }
    return null;
  }

  private static List<String> connectorLog(Instant since) {
    String container =
        run("docker", "ps", "-q", "--filter", "publish=" + TestContext.CONNECT_PORT).trim();
    assertThat(container).as("Connect container").isNotEmpty();
    String log =
        run(
            "docker",
            "logs",
            "--since",
            since.minusSeconds(1).toString(),
            container.lines().findFirst().orElseThrow());
    return log.lines().collect(Collectors.toList());
  }

  private static String run(String... command) {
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

  private static int envInt(String name, int defaultValue) {
    String value = System.getenv(name);
    return value == null || value.isBlank() ? defaultValue : Integer.parseInt(value.trim());
  }
}
