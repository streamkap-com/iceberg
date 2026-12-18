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
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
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
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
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
 * Streamkap-owned (not upstream), STR-5214: the delete-aware compactor, end to end through Kafka
 * Connect, a REST catalog and an object store.
 *
 * <p>Upsert mode writes an equality delete per row. When key ranges overlap (interleaved keys:
 * phase 1 even ids, phase 2 odd ids over the same range), every later equality delete applies to
 * the older data files, and readers (BigQuery caps it at 100,000 per data file) must apply them
 * all. The compactor rewrites a data file once its applied deletes cross a threshold, whatever its
 * size, and drops the delete files nothing references anymore.
 *
 * <p>"Applied" is measured the way a reader sees it: {@link FileScanTask#deletes()} from {@code
 * table.newScan().planFiles()}.
 */
public class TestStreamkapDeleteAwareCompaction {

  private static final String DB = "streamkap_it";
  private static final int ROWS = 10_000;
  private static final int EQ_DELETE_THRESHOLD = 1_000;
  private static final String BRANCH = "streamkap_branch";
  private static final String COMMIT_ID_PROP = "kafka.connect.commit-id";
  private static final String OFFSETS_PROP_PREFIX = "kafka.connect.offsets.";
  private static final HttpClient HTTP = HttpClient.newHttpClient();

  private TestContext context;
  private Catalog catalog;
  private Admin admin;
  private KafkaProducer<String, String> producer;
  private String connectorName;
  private String topic;
  private String controlTopic;
  private TableIdentifier tableId;

  @BeforeEach
  public void before() {
    context = TestContext.instance();
    catalog = context.initLocalCatalog();
    producer = context.initLocalProducer();
    admin = context.initLocalAdmin();
    String suffix = UUID.randomUUID().toString().replace("-", "");
    connectorName = "streamkap-dacompact-" + suffix;
    topic = "streamkap-dacompact-" + suffix;
    // own control topic: the offsets-replay test re-reads it from the start
    controlTopic = "control-dacompact-" + suffix;
    tableId = TableIdentifier.of(DB, "dacompact_" + suffix);
    createTopic(topic, 1);
    createTopic(controlTopic, 1);
    ((SupportsNamespaces) catalog).createNamespace(Namespace.of(DB));
  }

  @AfterEach
  public void after() throws Exception {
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
   * Contract 1: every data file counts as full size ({@code target-file-size-bytes=1}), so only the
   * applied-equality-delete criterion can select the phase-1 file, which carries ROWS applied
   * equality deletes after phase 2.
   */
  @Test
  public void testFullSizeFileOverEqualityDeleteThresholdIsRewritten() {
    Map<Long, String> expected = Maps.newHashMap();
    upsertRange(expected, 0, 2L * ROWS, 2, "p1");
    context.startConnector(connectorConfig(deleteAwareCompaction(1L)));
    awaitRows(null, expected);
    long phase1 = headSeq(null);

    upsertRange(expected, 1, 2L * ROWS, 2, "p2");
    awaitCompactionAfter(null, phase1);
    awaitRows(null, expected);

    Table table = catalog.loadTable(tableId);
    report(table, null);
    awaitMaxAppliedEqualityDeletesBelowThreshold(null);
  }

  /**
   * Contract 1: the delete-file criterion. Three delete-only commits (10 keys each, spread over the
   * key range so none is pruned by bounds) each add one delete file to the phase-1 file; with
   * {@code delete-file-threshold=3} and an unreachable record threshold, the third one selects it.
   */
  @Test
  public void testFileOverDeleteFileThresholdIsRewritten() {
    Map<String, Object> compaction = deleteAwareCompaction(1L);
    compaction.put("iceberg.tables.compaction.equality-delete-record-threshold", 1_000_000);
    compaction.put("iceberg.tables.compaction.delete-file-threshold", 3);

    Map<Long, String> expected = Maps.newHashMap();
    upsertRange(expected, 0, ROWS, 2, "p1");
    context.startConnector(connectorConfig(compaction));
    awaitRows(null, expected);
    long phase1 = headSeq(null);

    for (int round = 0; round < 3; round++) {
      for (int j = 0; j < 10; j++) {
        delete(expected, 2L * (j * 499L + round + 1));
      }
      producer.flush();
      awaitRows(null, expected); // one commit per round
    }

    awaitCompactionAfter(null, phase1);
    awaitRows(null, expected);
    report(catalog.loadTable(tableId), null);
    Awaitility.await()
        .atMost(Duration.ofMinutes(2))
        .pollInterval(Duration.ofSeconds(2))
        .untilAsserted(
            () ->
                assertThat(maxAppliedDeleteFiles(catalog.loadTable(tableId), null))
                    .as("max delete files applied to one live data file")
                    .isLessThan(3));
  }

  /**
   * Contract 1: a partition holding a single data file is rewritten when its deletes are over the
   * threshold (no second file to merge it with; size criterion and {@code min-small-files=2} would
   * skip it). Phase 2 is delete-only: 2,000 hard deletes, no new data file.
   */
  @Test
  public void testSingleFilePartitionWithDeletesIsRewritten() {
    Map<Long, String> expected = Maps.newHashMap();
    upsertRange(expected, 0, 2L * ROWS, 2, "p1");
    context.startConnector(connectorConfig(deleteAwareCompaction(null)));
    awaitRows(null, expected);
    long phase1 = headSeq(null);
    assertThat(planFiles(catalog.loadTable(tableId), null))
        .as("precondition: phase 1 is a single live data file")
        .hasSize(1);

    for (long id = 0; id < 2L * ROWS; id += 10) {
      delete(expected, id); // every 5th even key: 2,000 deletes spread over the range
    }
    producer.flush();

    awaitCompactionAfter(null, phase1);
    awaitRows(null, expected);
    report(catalog.loadTable(tableId), null);
    awaitMaxAppliedEqualityDeletesBelowThreshold(null);
  }

  /**
   * Contract 2: after compaction no live data file is over the threshold, and the delete files no
   * live data file references (the phase-2 equality deletes, already applied by the rewrite; the
   * phase-1 ones, which never applied to anything) are gone from the current snapshot. Runs on the
   * default target size, so today's size-only compactor also rewrites here: the difference is what
   * it leaves behind.
   */
  @Test
  public void testCompactionDropsDeleteFilesNoLiveDataFileReferences() {
    Map<Long, String> expected = Maps.newHashMap();
    upsertRange(expected, 0, 2L * ROWS, 2, "p1");
    context.startConnector(connectorConfig(deleteAwareCompaction(null)));
    awaitRows(null, expected);
    long phase1 = headSeq(null);

    upsertRange(expected, 1, 2L * ROWS, 2, "p2");
    awaitCompactionAfter(null, phase1);
    awaitRows(null, expected);

    report(catalog.loadTable(tableId), null);
    awaitMaxAppliedEqualityDeletesBelowThreshold(null);
    Awaitility.await()
        .atMost(Duration.ofMinutes(2))
        .pollInterval(Duration.ofSeconds(2))
        .untilAsserted(
            () -> {
              Table table = catalog.loadTable(tableId);
              assertThat(danglingDeleteFiles(table, null))
                  .as("delete files in the current snapshot that no live data file references")
                  .isEmpty();
              assertThat(totalDeleteFiles(head(table, null)))
                  .as("total-delete-files of the current snapshot vs the max before compaction")
                  .isLessThan(maxTotalDeleteFiles(table, null));
            });
  }

  /**
   * Contract 3: exact row set after compaction, across three commits.
   *
   * <ul>
   *   <li>commit A: insert + delete of key 1 and two versions of key 3 in the same commit (position
   *       deletes)
   *   <li>commit B: odd keys (equality deletes over the A file), update of keys 0 and 3, delete of
   *       key 2 (applied by the first compaction)
   *   <li>commit C: update of every odd key, update of key 3, delete of key 4, re-insert of key 2
   *       (a second compaction rewrites the already-compacted file)
   * </ul>
   */
  @Test
  public void testRowsExactAfterCompactionAcrossCommits() {
    Map<Long, String> expected = Maps.newHashMap();
    // commit A
    upsertRange(expected, 0, 2L * ROWS, 2, "a");
    upsert(expected, 1, "ghost");
    delete(expected, 1);
    upsert(expected, 3, "v1");
    upsert(expected, 3, "v2");
    producer.flush();
    context.startConnector(connectorConfig(deleteAwareCompaction(1L)));
    awaitRows(null, expected);
    long commitA = headSeq(null);

    // commit B
    upsertRange(expected, 5, 2L * ROWS, 2, "b");
    upsert(expected, 3, "v3");
    upsert(expected, 0, "u0");
    delete(expected, 2);
    producer.flush();
    awaitCompactionAfter(null, commitA);
    awaitRows(null, expected);
    long commitB = headSeq(null);

    // commit C
    upsertRange(expected, 5, 2L * ROWS, 2, "c");
    upsert(expected, 3, "v4");
    delete(expected, 4);
    upsert(expected, 2, "back");
    producer.flush();
    awaitCompactionAfter(null, commitB);
    awaitRows(null, expected);

    Table table = catalog.loadTable(tableId);
    report(table, null);
    Map<Long, List<String>> rows = readRows(null);
    assertThat(rows).doesNotContainKeys(1L, 4L);
    // payloads are "<tag>-<id>"
    assertThat(rows.get(3L)).containsExactly("v4-3");
    assertThat(rows.get(2L)).containsExactly("back-2");
    assertThat(rows.get(0L)).containsExactly("u0-0");
    awaitMaxAppliedEqualityDeletesBelowThreshold(null);
  }

  /**
   * Contract 4: updates and deletes keep flowing (one batch every ~2s, over several 5s commits)
   * while compaction rewrites the files they apply to. Whatever the sink commits after a compaction
   * started must still apply: final row set exact, nothing resurrected, no duplicates.
   */
  @Test
  public void testDeletesCommittedWhileCompactingStillApply() throws InterruptedException {
    Map<Long, String> expected = Maps.newHashMap();
    upsertRange(expected, 0, 2L * ROWS, 2, "p1");
    context.startConnector(connectorConfig(deleteAwareCompaction(1L)));
    awaitRows(null, expected);
    long phase1 = headSeq(null);

    // phase 2 makes the phase-1 file qualify; the stream below starts without waiting for it
    upsertRange(expected, 1, 2L * ROWS, 2, "p2");
    Random random = new Random(5214);
    List<Long> deleted = Lists.newArrayList();
    for (int round = 0; round < 12; round++) {
      for (int i = 0; i < 1_000; i++) {
        upsert(expected, random.nextInt(2 * ROWS), "r" + round);
      }
      for (int i = 0; i < 200; i++) {
        long id = random.nextInt(2 * ROWS);
        delete(expected, id);
        deleted.add(id);
      }
      for (int i = 0; i < 50; i++) {
        upsert(expected, deleted.get(random.nextInt(deleted.size())), "back" + round);
      }
      producer.flush();
      Thread.sleep(2_000);
    }

    awaitCompactionAfter(null, phase1);
    awaitRows(null, expected);

    Table table = catalog.loadTable(tableId);
    report(table, null);
    // compaction and sink commits interleaved: some sink commit landed after the first rewrite
    long firstReplace =
        ancestry(table, null).stream()
            .filter(s -> DataOperations.REPLACE.equals(s.operation()))
            .mapToLong(Snapshot::sequenceNumber)
            .min()
            .orElseThrow();
    assertThat(latestSinkCommitSeq(null))
        .as("a sink commit after the first compaction")
        .isGreaterThan(firstReplace);
    awaitMaxAppliedEqualityDeletesBelowThreshold(null);
  }

  /**
   * Contract 5, plain restart: compaction + snapshot expiry ({@code retain-last=1}), stop, restart
   * (compaction off so the post-restart history is kept), more rows. Nothing lost, nothing
   * duplicated, and the sink adds exactly the rows sent after the restart (an upsert replay would
   * hide duplicates in the row set but not in {@code added-records}).
   */
  @Test
  public void testRestartAfterCompactionAndExpiryNeitherDuplicatesNorLosesRows() {
    Map<Long, String> expected = Maps.newHashMap();
    compactAndExpire(expected);

    stopConnectorAndWait();
    long beforeRestart = head(catalog.loadTable(tableId), null).snapshotId();
    context.startConnector(connectorConfig(ImmutableMap.of()));

    int sentAfterRestart = sendAfterRestart(expected);
    awaitRows(null, expected);

    Table table = catalog.loadTable(tableId);
    report(table, null);
    assertThat(addedRecordsSince(table, beforeRestart))
        .as("records the sink added after the restart")
        .isEqualTo(sentAfterRestart);
  }

  /**
   * Contract 5, commit recovery: the sink offsets in the snapshot summary are what stop a restarted
   * coordinator from re-committing data files it already committed (crash between the table commit
   * and the control-topic offset commit). Expiry must not drop them. The crash is simulated by
   * deleting the coordinator's control-topic consumer group while the connector is stopped, so the
   * restarted coordinator re-reads every past DataWritten event.
   */
  @Test
  public void testExpiryKeepsSinkOffsetsSoReplayedCommitsAreSkipped() {
    Map<Long, String> expected = Maps.newHashMap();
    compactAndExpire(expected);

    Table expiredTable = catalog.loadTable(tableId);
    boolean offsetsSurvivedExpiry =
        ancestry(expiredTable, null).stream()
            .flatMap(s -> s.summary().keySet().stream())
            .anyMatch(k -> k.startsWith(OFFSETS_PROP_PREFIX));
    long beforeRestart = head(expiredTable, null).snapshotId();

    stopConnectorAndWait();
    deleteCoordinatorConsumerGroup();
    context.startConnector(connectorConfig(ImmutableMap.of()));

    int sentAfterRestart = sendAfterRestart(expected);
    awaitRows(null, expected);

    Table table = catalog.loadTable(tableId);
    report(table, null);
    assertThat(addedRecordsSince(table, beforeRestart))
        .as("records the sink added after the restart (replayed commits must be skipped)")
        .isEqualTo(sentAfterRestart);
    assertThat(offsetsSurvivedExpiry)
        .as("snapshot with %s* still in the current ancestry after expiry", OFFSETS_PROP_PREFIX)
        .isTrue();
  }

  /**
   * Contract 6: with {@code default-commit-branch}, compaction plans, rewrites and commits on that
   * branch; main is untouched.
   */
  @Test
  public void testCompactionReadsAndCommitsToTheConfiguredBranch() {
    Map<String, Object> compaction = deleteAwareCompaction(1L);
    compaction.put("iceberg.tables.default-commit-branch", BRANCH);

    Map<Long, String> expected = Maps.newHashMap();
    upsertRange(expected, 0, 2L * ROWS, 2, "p1");
    context.startConnector(connectorConfig(compaction));
    awaitRows(BRANCH, expected);
    long phase1 = headSeq(BRANCH);
    Long mainBefore = headId(catalog.loadTable(tableId), null);

    upsertRange(expected, 1, 2L * ROWS, 2, "p2");
    awaitCompactionAfter(BRANCH, phase1);
    awaitRows(BRANCH, expected);

    Table table = catalog.loadTable(tableId);
    report(table, BRANCH);
    awaitMaxAppliedEqualityDeletesBelowThreshold(BRANCH);
    table = catalog.loadTable(tableId);
    assertThat(headId(table, null)).as("main head").isEqualTo(mainBefore);
    long replacesOnBranch = countReplaces(ancestry(table, BRANCH));
    long replacesInTable = countReplaces(Lists.newArrayList(table.snapshots()));
    assertThat(replacesInTable)
        .as("REPLACE snapshots in the table vs on the branch")
        .isEqualTo(replacesOnBranch);
  }

  // --- scenario helpers ---

  /** Interleaved phases on the small-file path with expiry on; returns once both are done. */
  private void compactAndExpire(Map<Long, String> expected) {
    Map<String, Object> compaction = deleteAwareCompaction(null);
    compaction.put("iceberg.tables.compaction.expire-snapshots", true);
    compaction.put("iceberg.tables.compaction.retain-last", 1);

    upsertRange(expected, 0, ROWS, 2, "p1");
    context.startConnector(connectorConfig(compaction));
    awaitRows(null, expected);
    long phase1 = headSeq(null);

    upsertRange(expected, 1, ROWS, 2, "p2");
    awaitCompactionAfter(null, phase1);
    awaitRows(null, expected);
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
                    .isGreaterThan(phase1));
    report(catalog.loadTable(tableId), null);
  }

  /** New keys above the range, plus updates and deletes of old keys; returns rows added. */
  private int sendAfterRestart(Map<Long, String> expected) {
    upsertRange(expected, ROWS, ROWS + 5_000L, 1, "n");
    for (long id = 0; id < 100; id++) {
      upsert(expected, id, "u");
    }
    for (long id = 100; id < 200; id++) {
      delete(expected, id);
    }
    producer.flush();
    return 5_000 + 100;
  }

  private static Map<String, Object> deleteAwareCompaction(Long targetFileSizeBytes) {
    Map<String, Object> config = Maps.newHashMap();
    config.put("iceberg.tables.compaction.enabled", true);
    config.put("iceberg.tables.compaction.commit-threshold", 1);
    config.put("iceberg.tables.compaction.min-small-files", 2);
    config.put("iceberg.tables.compaction.expire-snapshots", false);
    config.put("iceberg.tables.compaction.equality-delete-record-threshold", EQ_DELETE_THRESHOLD);
    if (targetFileSizeBytes != null) {
      // 1 byte: every data file counts as "full size", like 128 MB files in production
      config.put("iceberg.tables.compaction.target-file-size-bytes", targetFileSizeBytes);
    }
    return config;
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
            .config("iceberg.control.commit.interval-ms", 5000)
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
      // one partition, one idempotent producer: order is kept without waiting per record
      producer.send(new ProducerRecord<>(topic, Long.toString(id), value));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  // --- waiting ---

  private void awaitRows(String ref, Map<Long, String> expected) {
    Awaitility.await()
        .atMost(Duration.ofMinutes(3))
        .pollInterval(Duration.ofSeconds(2))
        .untilAsserted(
            () ->
                assertThat(diff(expected, readRows(ref)))
                    .as("row set on %s vs expected", ref == null ? "main" : ref)
                    .isEmpty());
  }

  /** Waits for a compaction (REPLACE) snapshot committed after the given sequence number. */
  private void awaitCompactionAfter(String ref, long afterSeq) {
    Awaitility.await()
        .atMost(Duration.ofMinutes(2))
        .pollInterval(Duration.ofSeconds(2))
        .untilAsserted(
            () -> {
              List<Snapshot> ancestry =
                  catalog.tableExists(tableId)
                      ? ancestry(catalog.loadTable(tableId), ref)
                      : ImmutableList.of();
              assertThat(
                      ancestry.stream()
                          .filter(s -> DataOperations.REPLACE.equals(s.operation()))
                          .filter(s -> s.sequenceNumber() > afterSeq)
                          .count())
                  .as(
                      "compaction (REPLACE) snapshots on %s after seq %d; operations: %s",
                      ref == null ? "main" : ref,
                      afterSeq,
                      ancestry.stream()
                          .map(s -> s.sequenceNumber() + ":" + s.operation())
                          .collect(Collectors.toList()))
                  .isPositive();
            });
  }

  private void awaitMaxAppliedEqualityDeletesBelowThreshold(String ref) {
    Awaitility.await()
        .atMost(Duration.ofMinutes(2))
        .pollInterval(Duration.ofSeconds(2))
        .untilAsserted(
            () ->
                assertThat(maxAppliedEqualityDeletes(catalog.loadTable(tableId), ref))
                    .as("max equality-delete rows applied to one live data file")
                    .isLessThan(EQ_DELETE_THRESHOLD));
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
    List<String> missing = Lists.newArrayList();
    List<String> wrong = Lists.newArrayList();
    List<String> duplicated = Lists.newArrayList();
    List<String> resurrected = Lists.newArrayList();
    expected.forEach(
        (id, payload) -> {
          List<String> got = actual.get(id);
          if (got == null) {
            missing.add(String.valueOf(id));
          } else if (got.size() > 1) {
            duplicated.add(id + "=" + got);
          } else if (!payload.equals(got.get(0))) {
            wrong.add(id + "=" + got.get(0) + " (expected " + payload + ")");
          }
        });
    actual.forEach(
        (id, got) -> {
          if (!expected.containsKey(id)) {
            resurrected.add(id + "=" + got);
          }
        });
    StringBuilder out = new StringBuilder();
    appendProblems(out, "missing", missing);
    appendProblems(out, "not expected (deleted or never sent)", resurrected);
    appendProblems(out, "stale version", wrong);
    appendProblems(out, "duplicated", duplicated);
    return out.toString();
  }

  private static void appendProblems(StringBuilder out, String what, List<String> keys) {
    if (!keys.isEmpty()) {
      out.append(
          String.format(
              Locale.ROOT,
              "%s: %d, e.g. %s; ",
              what,
              keys.size(),
              keys.subList(0, Math.min(10, keys.size()))));
    }
  }

  private static Snapshot head(Table table, String ref) {
    return ref == null ? table.currentSnapshot() : table.snapshot(ref);
  }

  private static Long headId(Table table, String ref) {
    Snapshot head = head(table, ref);
    return head == null ? null : head.snapshotId();
  }

  private static List<Snapshot> ancestry(Table table, String ref) {
    Snapshot head = head(table, ref);
    if (head == null) {
      return ImmutableList.of();
    }
    return Lists.newArrayList(SnapshotUtil.ancestorsOf(head.snapshotId(), table::snapshot));
  }

  /** Sequence number of the ref's head (sink commit or compaction), the baseline for "after". */
  private long headSeq(String ref) {
    Snapshot head = head(catalog.loadTable(tableId), ref);
    return head == null ? 0 : head.sequenceNumber();
  }

  private long latestSinkCommitSeq(String ref) {
    return ancestry(catalog.loadTable(tableId), ref).stream()
        .filter(s -> s.summary().containsKey(COMMIT_ID_PROP))
        .mapToLong(Snapshot::sequenceNumber)
        .max()
        .orElse(0);
  }

  private static long countReplaces(List<Snapshot> snapshots) {
    return snapshots.stream().filter(s -> DataOperations.REPLACE.equals(s.operation())).count();
  }

  /** Sum of added-records over the current ancestry, newer than the given snapshot. */
  private static long addedRecordsSince(Table table, long snapshotId) {
    long sum = 0;
    for (Snapshot snapshot : ancestry(table, null)) {
      if (snapshot.snapshotId() == snapshotId) {
        break;
      }
      if (!DataOperations.REPLACE.equals(snapshot.operation())) {
        sum += Long.parseLong(snapshot.summary().getOrDefault("added-records", "0"));
      }
    }
    return sum;
  }

  private static List<FileScanTask> planFiles(Table table, String ref) {
    if (head(table, ref) == null) {
      return ImmutableList.of();
    }
    TableScan scan = ref == null ? table.newScan() : table.newScan().useRef(ref);
    try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
      return Lists.newArrayList(tasks);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static long appliedEqualityDeletes(FileScanTask task) {
    return task.deletes().stream()
        .filter(d -> d.content() == FileContent.EQUALITY_DELETES)
        .mapToLong(DeleteFile::recordCount)
        .sum();
  }

  private static long maxAppliedEqualityDeletes(Table table, String ref) {
    return planFiles(table, ref).stream()
        .mapToLong(TestStreamkapDeleteAwareCompaction::appliedEqualityDeletes)
        .max()
        .orElse(0);
  }

  private static long maxAppliedDeleteFiles(Table table, String ref) {
    return planFiles(table, ref).stream().mapToLong(t -> t.deletes().size()).max().orElse(0);
  }

  /** Delete files live in the ref's head snapshot that no planned data file references. */
  private static Set<String> danglingDeleteFiles(Table table, String ref) {
    Set<String> live = Sets.newHashSet();
    Snapshot head = head(table, ref);
    if (head == null) {
      return live;
    }
    for (ManifestFile manifest : head.deleteManifests(table.io())) {
      try (ManifestReader<DeleteFile> reader =
          ManifestFiles.readDeleteManifest(manifest, table.io(), table.specs())) {
        for (DeleteFile file : reader) {
          live.add(file.location());
        }
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
    for (FileScanTask task : planFiles(table, ref)) {
      task.deletes().forEach(d -> live.remove(d.location()));
    }
    return live;
  }

  private static long totalDeleteFiles(Snapshot snapshot) {
    return Long.parseLong(snapshot.summary().getOrDefault("total-delete-files", "0"));
  }

  private static long maxTotalDeleteFiles(Table table, String ref) {
    return ancestry(table, ref).stream()
        .mapToLong(TestStreamkapDeleteAwareCompaction::totalDeleteFiles)
        .max()
        .orElse(0);
  }

  /** Per commit in the ref's ancestry: what was added; per live data file: what applies to it. */
  private static void report(Table table, String ref) {
    StringBuilder out =
        new StringBuilder("\n=== ")
            .append(table.name())
            .append(" @ ")
            .append(ref == null ? "main" : ref)
            .append(" ===\n");
    for (Snapshot snapshot : Lists.reverse(ancestry(table, ref))) {
      Map<String, String> s = snapshot.summary();
      out.append(
          String.format(
              Locale.ROOT,
              "snapshot seq=%d op=%s data files +%s -%s rows=%s | eq-delete files +%s rows=%s | pos-delete files +%s rows=%s | total delete files=%s%n",
              snapshot.sequenceNumber(),
              snapshot.operation(),
              s.getOrDefault("added-data-files", "0"),
              s.getOrDefault("deleted-data-files", "0"),
              s.getOrDefault("added-records", "0"),
              s.getOrDefault("added-equality-delete-files", "0"),
              s.getOrDefault("added-equality-deletes", "0"),
              s.getOrDefault("added-position-delete-files", "0"),
              s.getOrDefault("added-position-deletes", "0"),
              s.getOrDefault("total-delete-files", "0")));
    }
    for (FileScanTask task : planFiles(table, ref)) {
      out.append(
          String.format(
              Locale.ROOT,
              "live data file seq=%d rows=%d bytes=%d | applied delete files=%d, applied eq-delete rows=%d%n",
              task.file().dataSequenceNumber(),
              task.file().recordCount(),
              task.file().fileSizeInBytes(),
              task.deletes().size(),
              appliedEqualityDeletes(task)));
    }
    out.append("dangling delete files: ").append(danglingDeleteFiles(table, ref).size());
    System.out.println(out);
  }

  private void createTopic(String name, int partitions) {
    try {
      admin
          .createTopics(ImmutableList.of(new NewTopic(name, partitions, (short) 1)))
          .all()
          .get(10, TimeUnit.SECONDS);
    } catch (InterruptedException | ExecutionException | TimeoutException e) {
      throw new RuntimeException(e);
    }
  }
}
