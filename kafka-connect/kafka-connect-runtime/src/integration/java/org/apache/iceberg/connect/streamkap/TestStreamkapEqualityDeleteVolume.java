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
import java.time.Duration;
import java.util.List;
import java.util.Map;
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
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Streamkap-owned (not upstream): how many equality deletes the upsert sink writes for a
 * snapshot-shaped load (every key new), and how many of them apply to each committed data file.
 *
 * <p>BigQuery rejects a data file with more than 100,000 applied equality deletes ("Too many
 * equality constraints for data file"). The per-data-file count here is the same quantity: {@link
 * FileScanTask#deletes()} is the set of delete files a reader must apply to that data file
 * (sequence number + partition scoping from the spec).
 *
 * <p>Row count per phase: {@code -Dstreamkap.it.rows=110000} (default), above BigQuery's cap.
 */
public class TestStreamkapEqualityDeleteVolume {

  private static final String DB = "streamkap_it";
  private static final int ROWS = Integer.getInteger("streamkap.it.rows", 110_000);
  private static final long BIGQUERY_EQ_DELETE_CAP = 100_000L;
  // iceberg.tables.compaction.equality-delete-record-threshold default
  private static final long DEFAULT_EQ_DELETE_RECORD_THRESHOLD = 50_000L;

  private TestContext context;
  private Catalog catalog;
  private Admin admin;
  private KafkaProducer<String, String> producer;
  private String connectorName;
  private String topic;
  private TableIdentifier tableId;

  @BeforeEach
  public void before() {
    context = TestContext.instance();
    catalog = context.initLocalCatalog();
    producer = context.initLocalProducer();
    admin = context.initLocalAdmin();
    String suffix = UUID.randomUUID().toString().replace("-", "");
    connectorName = "streamkap-eqdel-" + suffix;
    topic = "streamkap-eqdel-" + suffix;
    tableId = TableIdentifier.of(DB, "eqdel_" + suffix);
    createTopic(topic, 1);
    ((SupportsNamespaces) catalog).createNamespace(Namespace.of(DB));
  }

  @AfterEach
  public void after() throws Exception {
    context.stopConnector(connectorName);
    admin.deleteTopics(ImmutableList.of(topic)).all().get(10, TimeUnit.SECONDS);
    catalog.dropTable(tableId);
    ((SupportsNamespaces) catalog).dropNamespace(Namespace.of(DB));
    if (catalog instanceof AutoCloseable) {
      ((AutoCloseable) catalog).close();
    }
    producer.close();
    admin.close();
  }

  /**
   * Upsert mode, two snapshot-shaped phases of new, increasing keys: every row writes one equality
   * delete, but the phase-2 delete file's key range [ROWS, 2*ROWS) does not overlap the phase-1
   * data file's [0, ROWS), so the planner prunes it by column bounds and nothing applies.
   */
  @Test
  public void testSnapshotUpsertWritesOneEqualityDeletePerNewKey() {
    sendRange(0, ROWS, 1, "r");
    context.startConnector(connectorConfig(ImmutableMap.of()));
    awaitTotalRecords(ROWS);

    sendRange(ROWS, 2L * ROWS, 1, "r");
    awaitTotalRecords(2L * ROWS);

    Table table = catalog.loadTable(tableId);
    report(table);

    // every key was new, yet each one cost an equality delete (no position deletes: no repeats)
    assertThat(sumSummary(table, "added-equality-deletes")).isEqualTo(2L * ROWS);
    assertThat(sumSummary(table, "added-position-deletes")).isZero();
    // disjoint key ranges: pruned by bounds, the old file has nothing applied
    assertThat(maxAppliedEqualityDeletes(table)).isZero();
  }

  /**
   * Same volume, interleaved keys (phase 1 even ids, phase 2 odd ids over the same range), the
   * shape of random/UUID keys or parallel-snapshot chunks landing out of order: the key ranges
   * overlap, so every phase-2 equality delete applies to the phase-1 data file.
   */
  @Test
  public void testInterleavedKeysApplyEveryEqualityDeleteToOlderFiles() {
    sendRange(0, 2L * ROWS, 2, "r");
    context.startConnector(connectorConfig(ImmutableMap.of()));
    awaitTotalRecords(ROWS);

    sendRange(1, 2L * ROWS, 2, "r");
    awaitTotalRecords(2L * ROWS);

    Table table = catalog.loadTable(tableId);
    report(table);

    assertThat(sumSummary(table, "added-equality-deletes")).isEqualTo(2L * ROWS);
    assertThat(maxAppliedEqualityDeletes(table)).isGreaterThanOrEqualTo(ROWS);
    assertThat(maxAppliedEqualityDeletes(table)).isGreaterThan(BIGQUERY_EQ_DELETE_CAP);
  }

  /**
   * The interleaved shape above, plus updates of old keys, with the equality-delete resolver on:
   * the sink commits to the resolver branch, each commit's equality deletes become position
   * deletes, then main fast-forwards. Readers of main see no equality-delete file at all, so
   * BigQuery's 100k cap cannot be hit, and the rows are exact.
   */
  @Test
  public void testResolverKeepsMainFreeOfEqualityDeletes() {
    sendRange(0, 2L * ROWS, 2, "r");
    context.startConnector(
        connectorConfig(
            ImmutableMap.of(
                "iceberg.tables.equality-delete-resolver.enabled",
                true,
                "iceberg.tables.equality-delete-resolver.threads",
                4)));
    awaitTotalRecords(ROWS);

    sendRange(1, 2L * ROWS, 2, "r");
    sendRange(0, 2L * ROWS, 10, "u");
    awaitTotalRecords(2L * ROWS + ROWS / 5);

    Table table = catalog.loadTable(tableId);
    report(table);

    assertThat(table.snapshot("streamkap-ingest")).isNotNull();
    assertThat(table.currentSnapshot().snapshotId())
        .isEqualTo(table.snapshot("streamkap-ingest").snapshotId());
    assertThat(liveEqualityDeleteFiles(table)).isZero();
    assertThat(maxAppliedEqualityDeletes(table)).isZero();
    List<Long> ids = readIds(table);
    assertThat(ids).hasSize((int) (2L * ROWS));
    assertThat(ids).doesNotHaveDuplicates();
  }

  /**
   * The resolver shape above with {@code iceberg.tables.upsert-key-only-deletes}: every equality
   * delete file the sink wrote holds only the id column, the resolver still turns them into
   * position deletes, and the rows are exact.
   */
  @Test
  public void testKeyOnlyDeletesWithResolver() {
    sendRange(0, 2L * ROWS, 2, "r");
    context.startConnector(
        connectorConfig(
            ImmutableMap.of(
                "iceberg.tables.upsert-key-only-deletes",
                true,
                "iceberg.tables.equality-delete-resolver.enabled",
                true,
                "iceberg.tables.equality-delete-resolver.threads",
                4)));
    awaitTotalRecords(ROWS);

    sendRange(1, 2L * ROWS, 2, "r");
    sendRange(0, 2L * ROWS, 10, "u");
    awaitTotalRecords(2L * ROWS + ROWS / 5);

    Table table = catalog.loadTable(tableId);
    report(table);

    int idFieldId = table.schema().findField("id").fieldId();
    List<DeleteFile> written = Lists.newArrayList();
    for (Snapshot snapshot : table.snapshots()) {
      for (DeleteFile delete : snapshot.addedDeleteFiles(table.io())) {
        if (delete.content() == FileContent.EQUALITY_DELETES) {
          written.add(delete);
        }
      }
    }
    assertThat(written).isNotEmpty();
    assertThat(written)
        .allSatisfy(d -> assertThat(d.valueCounts().keySet()).containsExactly(idFieldId));
    assertThat(liveEqualityDeleteFiles(table)).isZero();
    List<Long> ids = readIds(table);
    assertThat(ids).hasSize((int) (2L * ROWS));
    assertThat(ids).doesNotHaveDuplicates();
  }

  /**
   * Increasing keys again, but phase 2 also carries one update of an old row (id 0), as a streaming
   * change during a snapshot would: the phase-2 delete file's range now starts at 0, overlaps the
   * phase-1 file, and all of its rows apply, not just the one that matches.
   */
  @Test
  public void testOneOldKeyUpdateMakesTheWholeCommitApply() {
    sendRange(0, ROWS, 1, "r");
    context.startConnector(connectorConfig(ImmutableMap.of()));
    awaitTotalRecords(ROWS);

    sendRange(0, 1, 1, "u");
    sendRange(ROWS, 2L * ROWS, 1, "r");
    awaitTotalRecords(2L * ROWS + 1);

    Table table = catalog.loadTable(tableId);
    report(table);

    assertThat(maxAppliedEqualityDeletes(table)).isGreaterThanOrEqualTo(ROWS + 1L);
    assertThat(maxAppliedEqualityDeletes(table)).isGreaterThan(BIGQUERY_EQ_DELETE_CAP);
  }

  /**
   * Same load with {@code iceberg.tables.cdc-field=__op}: snapshot reads ({@code r}) are plain
   * inserts, so no equality deletes at all.
   */
  @Test
  public void testCdcFieldSnapshotReadsWriteNoEqualityDeletes() {
    sendRange(0, 2L * ROWS, 2, "r");
    context.startConnector(connectorConfig(ImmutableMap.of("iceberg.tables.cdc-field", "__op")));
    awaitTotalRecords(ROWS);

    sendRange(1, 2L * ROWS, 2, "r");
    awaitTotalRecords(2L * ROWS);

    Table table = catalog.loadTable(tableId);
    report(table);

    assertThat(sumSummary(table, "added-equality-deletes")).isZero();
    assertThat(maxAppliedEqualityDeletes(table)).isZero();
  }

  /**
   * Compaction on, every commit, every data file at or above the target size: the phase-1 file is
   * still rewritten, because its applied equality deletes (ROWS) are over the default {@code
   * equality-delete-record-threshold}; afterwards no live file is over it, and every key is there
   * once.
   */
  @Test
  public void testFullSizeFileOverloadedWithDeletesIsRewritten() {
    Map<String, Object> compaction =
        ImmutableMap.of(
            "iceberg.tables.compaction.enabled", true,
            "iceberg.tables.compaction.commit-threshold", 1,
            "iceberg.tables.compaction.min-small-files", 2,
            // every data file counts as "full size", like 128 MB files in production
            "iceberg.tables.compaction.target-file-size-bytes", 1,
            "iceberg.tables.compaction.expire-snapshots", false);

    sendRange(0, 2L * ROWS, 2, "r");
    context.startConnector(connectorConfig(compaction));
    awaitTotalRecords(ROWS);

    sendRange(1, 2L * ROWS, 2, "r");
    awaitTotalRecords(2L * ROWS);

    Awaitility.await()
        .atMost(Duration.ofMinutes(3))
        .pollInterval(Duration.ofSeconds(2))
        .untilAsserted(
            () -> {
              Table current = catalog.loadTable(tableId);
              assertThat(operations(current)).contains(DataOperations.REPLACE);
              assertThat(maxAppliedEqualityDeletes(current))
                  .isLessThan(DEFAULT_EQ_DELETE_RECORD_THRESHOLD);
            });

    Table table = catalog.loadTable(tableId);
    report(table);

    assertThat(maxAppliedEqualityDeletes(table)).isLessThan(BIGQUERY_EQ_DELETE_CAP);
    // every key once, none lost: phase 1 even ids, phase 2 odd ids over [0, 2*ROWS)
    List<Long> ids = readIds(table);
    assertThat(ids).hasSize(2 * ROWS);
    assertThat(Sets.newHashSet(ids)).hasSize(2 * ROWS);
    assertThat(ids.stream().mapToLong(Long::longValue).min().orElse(-1)).isZero();
    assertThat(ids.stream().mapToLong(Long::longValue).max().orElse(-1)).isEqualTo(2L * ROWS - 1);
  }

  private static List<Long> readIds(Table table) {
    try (CloseableIterable<Record> records = IcebergGenerics.read(table).select("id").build()) {
      List<Long> ids = Lists.newArrayList();
      records.forEach(record -> ids.add(((Number) record.getField("id")).longValue()));
      return ids;
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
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

  private void sendRange(long fromInclusive, long toExclusive, long step, String op) {
    try {
      for (long id = fromInclusive; id < toExclusive; id += step) {
        String value =
            TestContext.MAPPER.writeValueAsString(
                ImmutableMap.of(
                    "id", id, "payload", "row-" + id, "__deleted", "false", "__op", op));
        producer.send(new ProducerRecord<>(topic, Long.toString(id), value));
      }
      producer.flush();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private void awaitTotalRecords(long expected) {
    Awaitility.await()
        .atMost(Duration.ofMinutes(5))
        .pollInterval(Duration.ofSeconds(2))
        .until(
            () -> {
              if (!catalog.tableExists(tableId)) {
                return false;
              }
              Snapshot current = catalog.loadTable(tableId).currentSnapshot();
              return current != null
                  && Long.parseLong(current.summary().getOrDefault("total-records", "0"))
                      >= expected;
            });
  }

  private static long sumSummary(Table table, String key) {
    long sum = 0;
    for (Snapshot snapshot : table.snapshots()) {
      sum += Long.parseLong(snapshot.summary().getOrDefault(key, "0"));
    }
    return sum;
  }

  private static List<String> operations(Table table) {
    return Lists.newArrayList(table.snapshots()).stream()
        .map(Snapshot::operation)
        .collect(Collectors.toList());
  }

  /** Equality-delete files live in the current snapshot, applied to anything or not. */
  private static long liveEqualityDeleteFiles(Table table) {
    long count = 0;
    for (ManifestFile manifest : table.currentSnapshot().deleteManifests(table.io())) {
      try (ManifestReader<DeleteFile> reader =
          ManifestFiles.readDeleteManifest(manifest, table.io(), table.specs())) {
        for (DeleteFile delete : reader) {
          if (delete.content() == FileContent.EQUALITY_DELETES) {
            count++;
          }
        }
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
    return count;
  }

  /** Max over data files of the equality-delete rows a reader must apply to that file. */
  private static long maxAppliedEqualityDeletes(Table table) {
    long max = 0;
    for (FileScanTask task : planFiles(table)) {
      max = Math.max(max, appliedEqualityDeletes(task));
    }
    return max;
  }

  private static long appliedEqualityDeletes(FileScanTask task) {
    return task.deletes().stream()
        .filter(d -> d.content() == FileContent.EQUALITY_DELETES)
        .mapToLong(DeleteFile::recordCount)
        .sum();
  }

  private static List<FileScanTask> planFiles(Table table) {
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      return Lists.newArrayList(tasks);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Per commit: what was added; per live data file: what a reader must apply to it. */
  private static void report(Table table) {
    StringBuilder out = new StringBuilder("\n=== ").append(table.name()).append(" ===\n");
    for (Snapshot snapshot : table.snapshots()) {
      Map<String, String> s = snapshot.summary();
      out.append(
          String.format(
              "snapshot seq=%d op=%s data files=%s rows=%s | eq-delete files=%s rows=%s | pos-delete files=%s rows=%s%n",
              snapshot.sequenceNumber(),
              snapshot.operation(),
              s.getOrDefault("added-data-files", "0"),
              s.getOrDefault("added-records", "0"),
              s.getOrDefault("added-equality-delete-files", "0"),
              s.getOrDefault("added-equality-deletes", "0"),
              s.getOrDefault("added-position-delete-files", "0"),
              s.getOrDefault("added-position-deletes", "0")));
      for (DeleteFile delete : snapshot.addedDeleteFiles(table.io())) {
        out.append(
            String.format(
                "  + %s rows=%d bytes=%d eqFieldIds=%s%n",
                delete.content(),
                delete.recordCount(),
                delete.fileSizeInBytes(),
                delete.equalityFieldIds()));
      }
      for (org.apache.iceberg.DataFile data : snapshot.addedDataFiles(table.io())) {
        out.append(
            String.format(
                "  + DATA rows=%d bytes=%d%n", data.recordCount(), data.fileSizeInBytes()));
      }
    }
    for (FileScanTask task : planFiles(table)) {
      out.append(
          String.format(
              "live data file seq=%d rows=%d bytes=%d | applied delete files=%d, applied eq-delete rows=%d%n",
              task.file().dataSequenceNumber(),
              task.file().recordCount(),
              task.file().fileSizeInBytes(),
              task.deletes().size(),
              appliedEqualityDeletes(task)));
    }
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
