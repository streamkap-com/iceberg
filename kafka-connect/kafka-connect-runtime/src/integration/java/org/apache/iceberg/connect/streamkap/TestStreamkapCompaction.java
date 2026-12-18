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
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Streamkap-owned (not upstream): compaction ({@code TableCompactor}, Streamkap fork) on an upsert
 * table keeps deletes applied, end to end through Kafka Connect.
 *
 * <p>Within one commit the delta writer turns a delete of a row it already wrote into a position
 * delete. A compaction that ignores position deletes brings that row back (insert + delete in one
 * commit) or keeps every version of a key updated several times in one commit.
 */
public class TestStreamkapCompaction {

  private static final String DB = "streamkap_it";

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
    connectorName = "streamkap-compaction-" + suffix;
    topic = "streamkap-compaction-" + suffix;
    tableId = TableIdentifier.of(DB, "compaction_" + suffix);
    // one partition, one task: every record of a phase lands in the same commit and data file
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

  @Test
  public void testCompactionKeepsDeletesAppliedInUpsertMode() {
    // phase 1, produced before the connector starts so it is read and committed as one batch
    send(1, "a", false);
    send(2, "b", false);
    send(3, "c", false);
    send(4, "d", false);
    send(10, "ghost", false); // inserted ...
    send(10, "ghost", true); // ... and deleted in the same commit -> position delete
    send(20, "v1", false); // updated three times in the same commit -> position deletes
    send(20, "v2", false);
    send(20, "v3", false);
    producer.flush();

    context.startConnector(connectorConfig());

    Awaitility.await()
        .atMost(Duration.ofSeconds(60))
        .pollInterval(Duration.ofSeconds(1))
        .until(() -> catalog.tableExists(tableId) && snapshots().size() >= 1);
    // baseline: deletes applied at read time (merge-on-read), or already by a delete-aware
    // compaction of the phase-1 file (its position deletes and dangling equality deletes)
    Map<Long, List<String>> beforeCompaction = readRows();
    assertThat(beforeCompaction).doesNotContainKey(10L);
    assertThat(beforeCompaction.get(20L)).containsExactly("v3");
    assertThat(beforeCompaction.keySet()).containsExactlyInAnyOrder(1L, 2L, 3L, 4L, 20L);

    // phase 2: a second data file (compaction needs 2 small files) and a delete across commits
    long phase1Commit = latestSinkCommitSeq();
    send(5, "e", false);
    send(1, "a", true);
    producer.flush();

    // a compaction after the phase-2 sink commit, not one of phase 1
    Awaitility.await()
        .atMost(Duration.ofSeconds(90))
        .pollInterval(Duration.ofSeconds(1))
        .until(
            () -> {
              long phase2Commit = latestSinkCommitSeq();
              return phase2Commit > phase1Commit
                  && snapshots().stream()
                      .anyMatch(
                          s ->
                              DataOperations.REPLACE.equals(s.operation())
                                  && s.sequenceNumber() > phase2Commit);
            });

    Map<Long, List<String>> rows = readRows();
    assertThat(rows).doesNotContainKey(10L); // same-commit delete stays applied
    assertThat(rows.get(20L)).containsExactly("v3"); // only the latest version of the key
    assertThat(rows).doesNotContainKey(1L); // delete from a later commit stays applied
    assertThat(rows.keySet()).containsExactlyInAnyOrder(2L, 3L, 4L, 5L, 20L);
  }

  private KafkaConnectUtils.Config connectorConfig() {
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
            .config("iceberg.tables.hard-delete-field", "__deleted")
            .config("iceberg.tables.compaction.enabled", true)
            .config("iceberg.tables.compaction.commit-threshold", 1)
            .config("iceberg.tables.compaction.min-small-files", 2)
            .config("iceberg.tables.compaction.expire-snapshots", false);
    context.connectorCatalogProperties().forEach(config::config);
    return config;
  }

  private void send(long id, String payload, boolean deleted) {
    try {
      String value =
          TestContext.MAPPER.writeValueAsString(
              ImmutableMap.of(
                  "id", id, "payload", payload, "__deleted", Boolean.toString(deleted)));
      producer.send(new ProducerRecord<>(topic, Long.toString(id), value)).get();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    } catch (InterruptedException | ExecutionException e) {
      throw new RuntimeException(e);
    }
  }

  private List<Snapshot> snapshots() {
    return Lists.newArrayList(catalog.loadTable(tableId).snapshots());
  }

  /** Sequence number of the newest sink (non-compaction) commit. */
  private long latestSinkCommitSeq() {
    return snapshots().stream()
        .filter(s -> !DataOperations.REPLACE.equals(s.operation()))
        .mapToLong(Snapshot::sequenceNumber)
        .max()
        .orElse(0);
  }

  private Map<Long, List<String>> readRows() {
    Table table = catalog.loadTable(tableId);
    try (CloseableIterable<Record> records = IcebergGenerics.read(table).build()) {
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
