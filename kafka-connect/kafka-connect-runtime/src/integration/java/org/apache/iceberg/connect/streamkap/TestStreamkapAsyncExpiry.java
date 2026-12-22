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
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.connect.IcebergSinkConnector;
import org.apache.iceberg.connect.KafkaConnectUtils;
import org.apache.iceberg.connect.TestContext;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.util.SnapshotUtil;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Streamkap-owned (not upstream), STR-5214: {@code iceberg.tables.compaction.expire-async} expires
 * snapshots on its own thread while the coordinator keeps committing, with the equality-delete
 * resolver on (sink commits to the resolver branch, resolved, then published to main), through
 * Kafka Connect, a REST catalog and an object store behind the {@link TestContext} latency proxy.
 *
 * <p>Not covered here: a sink commit landing while an expiry runs. At this scale an expiry takes
 * ~0.7 s and a commit cycle seconds, and the latency proxy slows both alike, so they never overlap;
 * {@code TestCoordinator#testAsyncExpiryDoesNotBlockCommits} proves it with a parked expiry. The
 * connector log is read with the {@code docker} CLI from the Connect container on the Connect port.
 */
public class TestStreamkapAsyncExpiry {

  private static final String DB = "streamkap_it";
  private static final int ROWS = 5_000;
  private static final String RESOLVER_BRANCH = "streamkap-ingest";
  private static final int RETAIN_LAST = 10;
  private static final HttpClient HTTP = HttpClient.newHttpClient();
  private static final Pattern COMMIT_COMPLETE =
      Pattern.compile("Commit ([0-9a-f-]{36}) complete, committed to [1-9]");
  private static final Pattern EXPIRY_SUBMITTED =
      Pattern.compile("Compaction run after commit ([0-9a-f-]{36}) done for [1-9]");
  private static final Pattern EXPIRY_DONE =
      Pattern.compile("Snapshot expiry after commit ([0-9a-f-]{36}) done");

  private TestContext context;
  private Catalog catalog;
  private Admin admin;
  private KafkaProducer<String, String> producer;
  private String connectorName;
  private String topic;
  private String controlTopic;
  private TableIdentifier tableId;
  private Instant testStart;

  @BeforeEach
  public void before() {
    context = TestContext.instance();
    catalog = context.initLocalCatalog();
    producer = context.initLocalProducer();
    admin = context.initLocalAdmin();
    String suffix = UUID.randomUUID().toString().replace("-", "");
    connectorName = "streamkap-asyncexpire-" + suffix;
    topic = "streamkap-asyncexpire-" + suffix;
    // own control topic: the restart test re-reads it from the start
    controlTopic = "control-asyncexpire-" + suffix;
    tableId = TableIdentifier.of(DB, "asyncexpire_" + suffix);
    createTopic(topic);
    createTopic(controlTopic);
    ((SupportsNamespaces) catalog).createNamespace(Namespace.of(DB));
    testStart = Instant.now().minusSeconds(5);
  }

  @AfterEach
  public void after() throws Exception {
    context.setObjectStoreLatencyMs(TestContext.DEFAULT_OBJECT_STORE_LATENCY_MS);
    context.stopConnector(connectorName);
    admin.deleteTopics(ImmutableList.of(topic, controlTopic)).all().get(10, TimeUnit.SECONDS);
    catalog.dropTable(tableId);
    ((SupportsNamespaces) catalog).dropNamespace(Namespace.of(DB));
    if (catalog instanceof AutoCloseable) {
      ((AutoCloseable) catalog).close();
    }
    producer.close();
    admin.close();
  }

  /**
   * Updates, deletes and re-inserts keep arriving (one batch a second, 1 s commits) with compaction
   * and expiry after every commit, the expiry on its own thread. The row set on main is exact; old
   * snapshots are gone; no expiry fails and none leaves the head without sink offsets.
   */
  @Test
  public void testRowsStayExactWithAsyncExpiry() throws InterruptedException {
    Map<Long, String> expected = Maps.newHashMap();
    upsertRange(expected, 0, 2L * ROWS, 2, "p1");
    context.startConnector(connectorConfig(asyncExpiry()));
    awaitRows(null, expected);
    long phase1 = headSeq(null);

    Random random = new Random(5214);
    List<Long> deleted = Lists.newArrayList();
    for (int round = 0; round < 30; round++) {
      sendRound(expected, random, deleted, round);
      Thread.sleep(1_000);
    }

    awaitRows(null, expected);
    awaitExpiredBefore(phase1);
    List<String> log = connectorLog();
    assertThat(log.stream().filter(line -> EXPIRY_DONE.matcher(line).find()).count())
        .as("expiries run off the coordinator thread; log summary: %s", summary(log))
        .isPositive();
    assertThat(log)
        .as("connector log")
        .noneMatch(line -> line.contains("Snapshot expiry failed"))
        .noneMatch(line -> line.contains("without sink offsets"));
  }

  /**
   * The connector is deleted while an expiry is in flight (the expiry thread outlives the task in
   * the worker JVM), then restarted from an empty coordinator consumer group, so the new
   * coordinator re-reads every past DataWritten event while the old expiry may still be running.
   * Nothing is lost, nothing is committed twice: the sink adds exactly the rows sent after the
   * restart.
   */
  @Test
  public void testRestartDuringExpiryNeitherDuplicatesNorLosesRows() throws InterruptedException {
    Map<Long, String> expected = Maps.newHashMap();
    upsertRange(expected, 0, 2L * ROWS, 2, "p1");
    context.startConnector(connectorConfig(asyncExpiry()));
    awaitRows(null, expected);

    // a slower store stretches each expiry over seconds, so the stop can land inside one
    context.setObjectStoreLatencyMs(300);
    Random random = new Random(5215);
    List<Long> deleted = Lists.newArrayList();
    for (int round = 0; round < 10; round++) {
      sendRound(expected, random, deleted, round);
      Thread.sleep(1_000);
    }
    // stop only once everything sent is committed (so the count after the restart is exact) and
    // the expiry submitted after the last data commit is still running
    String inFlight = null;
    for (int probe = 0; inFlight == null && probe < 20; probe++) {
      upsert(expected, probe, "probe" + probe);
      producer.flush();
      awaitRows(null, expected);
      long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
      while (inFlight == null && System.nanoTime() < until) {
        inFlight = expiryInFlight(connectorLog());
        if (inFlight == null) {
          Thread.sleep(100);
        }
      }
    }
    assertThat(inFlight).as("an expiry in flight after a committed probe").isNotNull();
    stopConnectorAndWait();
    context.setObjectStoreLatencyMs(TestContext.DEFAULT_OBJECT_STORE_LATENCY_MS);

    deleteCoordinatorConsumerGroup();
    Long beforeRestart = headId(catalog.loadTable(tableId), RESOLVER_BRANCH);
    // compaction off after the restart: expiry would drop the history added-records is summed over
    Map<String, Object> noCompaction = Maps.newHashMap();
    noCompaction.put("iceberg.tables.equality-delete-resolver.enabled", true);
    context.startConnector(connectorConfig(noCompaction));

    int sentAfterRestart = sendAfterRestart(expected);
    awaitRows(null, expected);

    Table table = catalog.loadTable(tableId);
    assertThat(addedRecordsSince(table, RESOLVER_BRANCH, beforeRestart))
        .as("records the sink added after the restart (replayed commits must be skipped)")
        .isEqualTo(sentAfterRestart);
  }

  // --- scenario helpers ---

  private static Map<String, Object> asyncExpiry() {
    Map<String, Object> config = Maps.newHashMap();
    config.put("iceberg.tables.equality-delete-resolver.enabled", true);
    config.put("iceberg.tables.compaction.enabled", true);
    config.put("iceberg.tables.compaction.commit-threshold", 1);
    config.put("iceberg.tables.compaction.min-small-files", 2);
    config.put("iceberg.tables.compaction.expire-snapshots", true);
    config.put("iceberg.tables.compaction.expire-async", true);
    // more retained snapshots: each expiry reads more manifests, as on a long-lived table
    config.put("iceberg.tables.compaction.retain-last", RETAIN_LAST);
    return config;
  }

  /** Upserts over the whole key range, deletes, and re-inserts of deleted keys, then a flush. */
  private void sendRound(Map<Long, String> expected, Random random, List<Long> deleted, int round) {
    for (int i = 0; i < 500; i++) {
      upsert(expected, random.nextInt(2 * ROWS), "r" + round);
    }
    for (int i = 0; i < 100; i++) {
      long id = random.nextInt(2 * ROWS);
      delete(expected, id);
      deleted.add(id);
    }
    for (int i = 0; i < 25; i++) {
      upsert(expected, deleted.get(random.nextInt(deleted.size())), "back" + round);
    }
    producer.flush();
  }

  /** New keys above the range, plus updates and deletes of old keys; returns rows added. */
  private int sendAfterRestart(Map<Long, String> expected) {
    upsertRange(expected, 2L * ROWS, 2L * ROWS + 2_000, 1, "n");
    for (long id = 0; id < 100; id++) {
      upsert(expected, id, "u");
    }
    for (long id = 100; id < 200; id++) {
      delete(expected, id);
    }
    producer.flush();
    return 2_000 + 100;
  }

  private KafkaConnectUtils.Config connectorConfig(Map<String, Object> extra) {
    KafkaConnectUtils.Config config =
        new KafkaConnectUtils.Config(connectorName)
            .config("topics", topic)
            .config("connector.class", IcebergSinkConnector.class.getName())
            .config("tasks.max", 1)
            .config("consumer.override.auto.offset.reset", "earliest")
            .config("key.converter", "org.apache.kafka.connect.json.JsonConverter")
            .config("key.converter.schemas.enable", false)
            .config("value.converter", "org.apache.kafka.connect.json.JsonConverter")
            .config("value.converter.schemas.enable", false)
            .config("iceberg.control.topic", controlTopic)
            .config("iceberg.control.commit.interval-ms", 1000)
            .config("iceberg.control.commit.timeout-ms", Integer.MAX_VALUE)
            .config("iceberg.kafka.auto.offset.reset", "earliest")
            .config("iceberg.tables", tableId.toString())
            .config("iceberg.tables.auto-create-enabled", true)
            .config("iceberg.tables.default-id-columns", "id")
            // the Streamkap upsert shape: every row is an upsert, __deleted=true is a hard delete
            .config("iceberg.tables.upsert-mode-enabled", true)
            .config("iceberg.tables.hard-delete-enabled", true)
            .config("iceberg.tables.hard-delete-field", "__deleted");
    context.connectorCatalogProperties().forEach(config::config);
    extra.forEach(config::config);
    return config;
  }

  // --- producing, with the expected row set kept in step ---

  private void upsertRange(
      Map<Long, String> expected, long fromInclusive, long toExclusive, long step, String tag) {
    for (long id = fromInclusive; id < toExclusive; id += step) {
      upsert(expected, id, tag);
    }
    producer.flush();
  }

  private void upsert(Map<Long, String> expected, long id, String tag) {
    String payload = tag + "-" + id;
    send(id, payload, false);
    expected.put(id, payload);
  }

  private void delete(Map<Long, String> expected, long id) {
    send(id, "deleted-" + id, true);
    expected.remove(id);
  }

  private void send(long id, String payload, boolean deleted) {
    try {
      String value =
          TestContext.MAPPER.writeValueAsString(
              ImmutableMap.of(
                  "id", id, "payload", payload, "__deleted", Boolean.toString(deleted)));
      producer.send(new ProducerRecord<>(topic, Long.toString(id), value));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  // --- connector log ---

  /** The Connect container log since the test started. */
  private List<String> connectorLog() {
    String container =
        run("docker", "ps", "-q", "--filter", "publish=" + TestContext.CONNECT_PORT).trim();
    assertThat(container)
        .as("Connect container publishing port %d", TestContext.CONNECT_PORT)
        .isNotEmpty();
    String log =
        run(
            "docker",
            "logs",
            "--since",
            testStart.toString(),
            container.lines().findFirst().orElseThrow());
    try {
      // the raw log, for a failed run
      java.nio.file.Files.writeString(
          java.nio.file.Path.of("build", "async-expiry-connect.log"),
          "container: " + container + "\n" + log);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    // the IT image's log pattern has no connector context; one connector runs at a time
    return log.lines().collect(Collectors.toList());
  }

  /** The commit id of an expiry submitted and not yet done, or null. */
  private static String expiryInFlight(List<String> log) {
    List<String> submitted = Lists.newArrayList();
    List<String> done = Lists.newArrayList();
    for (String line : log) {
      Matcher started = EXPIRY_SUBMITTED.matcher(line);
      if (started.find()) {
        submitted.add(started.group(1));
      }
      Matcher finished = EXPIRY_DONE.matcher(line);
      if (finished.find()) {
        done.add(finished.group(1));
      }
    }
    submitted.removeAll(done);
    return submitted.isEmpty() ? null : submitted.get(submitted.size() - 1);
  }

  private static String summary(List<String> log) {
    return String.format(
        Locale.ROOT,
        "%d commits complete, %d expiries submitted, %d expiries done",
        log.stream().filter(l -> COMMIT_COMPLETE.matcher(l).find()).count(),
        log.stream().filter(l -> EXPIRY_SUBMITTED.matcher(l).find()).count(),
        log.stream().filter(l -> EXPIRY_DONE.matcher(l).find()).count());
  }

  private static String run(String... command) {
    try {
      Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
      byte[] out = process.getInputStream().readAllBytes();
      assertThat(process.waitFor(60, TimeUnit.SECONDS)).as("%s finished", command[0]).isTrue();
      return new String(out, StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RuntimeException(e);
    }
  }

  // --- waiting ---

  private void awaitRows(String ref, Map<Long, String> expected) {
    Awaitility.await()
        .atMost(Duration.ofMinutes(5))
        .pollInterval(Duration.ofSeconds(2))
        .untilAsserted(
            () ->
                assertThat(diff(expected, readRows(ref)))
                    .as("row set on %s vs expected", ref == null ? "main" : ref)
                    .isEmpty());
  }

  private void awaitExpiredBefore(long seq) {
    Awaitility.await()
        .atMost(Duration.ofMinutes(2))
        .pollInterval(Duration.ofSeconds(2))
        .untilAsserted(
            () ->
                assertThat(
                        Lists.newArrayList(catalog.loadTable(tableId).snapshots()).stream()
                            .mapToLong(Snapshot::sequenceNumber)
                            .min()
                            .orElse(0))
                    .as("oldest retained snapshot sequence number (phase-1 commit expired)")
                    .isGreaterThan(seq));
  }

  private void stopConnectorAndWait() {
    context.stopConnector(connectorName);
    HttpRequest request =
        HttpRequest.newBuilder(
                URI.create(
                    String.format(
                        Locale.ROOT,
                        "http://localhost:%d/connectors/%s/status",
                        TestContext.CONNECT_PORT,
                        connectorName)))
            .GET()
            .build();
    Awaitility.await()
        .atMost(Duration.ofSeconds(60))
        .pollInterval(Duration.ofSeconds(1))
        .until(
            () -> HTTP.send(request, HttpResponse.BodyHandlers.discarding()).statusCode() == 404);
  }

  /** The coordinator's control-topic group; gone, the next coordinator re-reads from earliest. */
  private void deleteCoordinatorConsumerGroup() {
    String group = "connect-" + connectorName + "-coord";
    Awaitility.await()
        .atMost(Duration.ofSeconds(60))
        .pollInterval(Duration.ofSeconds(2))
        .ignoreExceptions() // GroupNotEmptyException until the stopped task left the group
        .until(
            () -> {
              admin.deleteConsumerGroups(ImmutableList.of(group)).all().get(10, TimeUnit.SECONDS);
              return true;
            });
  }

  // --- reading ---

  private Map<Long, List<String>> readRows(String ref) {
    if (!catalog.tableExists(tableId)) {
      return ImmutableMap.of();
    }
    Table table = catalog.loadTable(tableId);
    Snapshot head = head(table, ref);
    if (head == null) {
      return ImmutableMap.of();
    }
    try (CloseableIterable<Record> records =
        IcebergGenerics.read(table).useSnapshot(head.snapshotId()).build()) {
      return Lists.newArrayList(records).stream()
          .collect(
              Collectors.groupingBy(
                  record -> ((Number) record.getField("id")).longValue(),
                  Collectors.mapping(
                      record -> String.valueOf(record.getField("payload")), Collectors.toList())));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Empty when equal; otherwise the first few missing, resurrected, stale and duplicated keys. */
  private static String diff(Map<Long, String> expected, Map<Long, List<String>> actual) {
    List<String> problems = Lists.newArrayList();
    expected.forEach(
        (id, payload) -> {
          List<String> got = actual.get(id);
          if (got == null) {
            problems.add("missing " + id);
          } else if (got.size() > 1) {
            problems.add("duplicated " + id + "=" + got);
          } else if (!payload.equals(got.get(0))) {
            problems.add("stale " + id + "=" + got.get(0) + " (expected " + payload + ")");
          }
        });
    actual.forEach(
        (id, got) -> {
          if (!expected.containsKey(id)) {
            problems.add("not expected " + id + "=" + got);
          }
        });
    return problems.isEmpty()
        ? ""
        : problems.size()
            + " problem(s), e.g. "
            + problems.subList(0, Math.min(10, problems.size()));
  }

  private static Snapshot head(Table table, String ref) {
    return ref == null ? table.currentSnapshot() : table.snapshot(ref);
  }

  private static Long headId(Table table, String ref) {
    Snapshot head = head(table, ref);
    return head == null ? null : head.snapshotId();
  }

  private long headSeq(String ref) {
    Snapshot head = head(catalog.loadTable(tableId), ref);
    return head == null ? 0 : head.sequenceNumber();
  }

  /** Sum of added-records over the ref's ancestry, newer than the given snapshot. */
  private static long addedRecordsSince(Table table, String ref, Long snapshotId) {
    long sum = 0;
    Snapshot head = head(table, ref);
    if (head == null) {
      return sum;
    }
    for (Snapshot snapshot : SnapshotUtil.ancestorsOf(head.snapshotId(), table::snapshot)) {
      if (snapshotId != null && snapshot.snapshotId() == snapshotId) {
        break;
      }
      if (!DataOperations.REPLACE.equals(snapshot.operation())) {
        sum += Long.parseLong(snapshot.summary().getOrDefault("added-records", "0"));
      }
    }
    return sum;
  }

  private void createTopic(String name) {
    try {
      admin
          .createTopics(ImmutableList.of(new NewTopic(name, 1, (short) 1)))
          .all()
          .get(10, TimeUnit.SECONDS);
    } catch (InterruptedException | ExecutionException | TimeoutException e) {
      throw new RuntimeException(e);
    }
  }
}
