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
import java.time.LocalDate;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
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
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Types;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Streamkap-owned (not upstream): how much {@code iceberg.tables.writer-close-threads} speeds up a
 * commit end to end through Kafka Connect when every object-store request has network latency.
 *
 * <p>Gated: runs only with {@code WRITER_CLOSE_LATENCY_IT=true} and {@code
 * COMPOSE_PROFILES=latency} (starts the Toxiproxy service of {@code docker/docker-compose.yml} in
 * front of the object store; Testcontainers runs the local {@code docker compose}, which inherits
 * the variable). Only the connector's S3 endpoint goes through the proxy; the REST catalog fixture
 * and the test's own reads go straight to the object store.
 *
 * <p>Shape: an upsert table partitioned by {@code day(event_date)}, keys interleaved over the days
 * (a key-ordered snapshot), all produced before the connector starts so the first commit covers all
 * of it. Per day the commit closes a data file, an equality delete file (the upsert of every new
 * key) and a position delete file (updates and deletes of keys written earlier in the same commit).
 *
 * <p>Close time is read from the control topic: the worker's DATA_COMPLETE timestamp minus the
 * coordinator's START_COMMIT timestamp, both stamped in the same Connect JVM. Only correctness is
 * asserted; timings are logged.
 *
 * <p>Knobs (env): {@code WRITER_CLOSE_LATENCY_DAYS} (300), {@code
 * WRITER_CLOSE_LATENCY_KEYS_PER_DAY} (20), {@code WRITER_CLOSE_LATENCY_MS} (150, added to every
 * object-store response), {@code WRITER_CLOSE_LATENCY_THREADS} ("1,8,16,32"), {@code
 * WRITER_CLOSE_LATENCY_COMMIT_INTERVAL_MS} (60000), {@code WRITER_CLOSE_LATENCY_MAX_CONNECTIONS}
 * (unset: the AWS SDK Apache client default, 50).
 *
 * <p>A file close is one PutObject, which waits for two responses (the SDK sends {@code Expect:
 * 100-continue}, then the result), so 150 ms costs ~0.3 s per file, the per-file close time seen
 * writing to GCS from AWS.
 */
@EnabledIfEnvironmentVariable(named = "WRITER_CLOSE_LATENCY_IT", matches = "true")
public class TestStreamkapWriterCloseLatency {

  private static final Logger LOG = LoggerFactory.getLogger(TestStreamkapWriterCloseLatency.class);

  private static final String DB = "streamkap_close_it";
  private static final String TOXIPROXY_API = "http://localhost:8474";
  private static final String PROXY_NAME = "object-store";
  private static final int PROXY_PORT = 9100;
  private static final String CONTROL_TOPIC = "control-iceberg";
  private static final String BOOTSTRAP_SERVERS = "localhost:29092";
  private static final LocalDate FIRST_DAY = LocalDate.of(2024, 1, 1);
  private static final HttpClient HTTP = HttpClient.newHttpClient();
  // one DATA_WRITTEN event lists every file of the commit (~2190 at 730 days): above 1 MB
  private static final int CONTROL_MAX_BYTES = 16 * 1024 * 1024;

  private static final int DAYS = envInt("WRITER_CLOSE_LATENCY_DAYS", 300);
  private static final int KEYS_PER_DAY = envInt("WRITER_CLOSE_LATENCY_KEYS_PER_DAY", 20);
  private static final int LATENCY_MS = envInt("WRITER_CLOSE_LATENCY_MS", 150);
  private static final int COMMIT_INTERVAL_MS =
      envInt("WRITER_CLOSE_LATENCY_COMMIT_INTERVAL_MS", 60_000);
  private static final String MAX_CONNECTIONS =
      System.getenv("WRITER_CLOSE_LATENCY_MAX_CONNECTIONS");
  private static final List<Integer> THREADS =
      List.of(System.getenv().getOrDefault("WRITER_CLOSE_LATENCY_THREADS", "1,8,16,32").split(","))
          .stream()
          .map(String::trim)
          .map(Integer::parseInt)
          .collect(Collectors.toList());

  private static final Schema SCHEMA =
      new Schema(
          ImmutableList.of(
              Types.NestedField.required(1, "id", Types.LongType.get()),
              Types.NestedField.optional(2, "event_date", Types.DateType.get()),
              Types.NestedField.optional(3, "payload", Types.StringType.get()),
              Types.NestedField.optional(4, "__deleted", Types.StringType.get())),
          ImmutableSet.of(1));
  private static final PartitionSpec SPEC =
      PartitionSpec.builderFor(SCHEMA).day("event_date").build();

  private static TestContext context;

  @BeforeAll
  public static void beforeAll() throws Exception {
    context = TestContext.instance();
    try (Admin admin = context.initLocalAdmin()) {
      if (!admin.listTopics().names().get(10, TimeUnit.SECONDS).contains(CONTROL_TOPIC)) {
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
    }
    Awaitility.await("Toxiproxy API at " + TOXIPROXY_API + " (run with COMPOSE_PROFILES=latency)")
        .atMost(Duration.ofSeconds(60))
        .pollInterval(Duration.ofSeconds(1))
        .ignoreExceptions()
        .until(() -> http("GET", "/version", null) == 200);
    http("DELETE", "/proxies/" + PROXY_NAME, null);
    int created =
        http(
            "POST",
            "/proxies",
            String.format(
                Locale.ROOT,
                "{\"name\":\"%s\",\"listen\":\"0.0.0.0:%d\",\"upstream\":\"object-store:9000\",\"enabled\":true}",
                PROXY_NAME,
                PROXY_PORT));
    assertThat(created).isEqualTo(201);
    // delays every response from the object store by LATENCY_MS
    int toxic =
        http(
            "POST",
            "/proxies/" + PROXY_NAME + "/toxics",
            String.format(
                Locale.ROOT,
                "{\"name\":\"latency\",\"type\":\"latency\",\"stream\":\"downstream\",\"toxicity\":1.0,\"attributes\":{\"latency\":%d,\"jitter\":0}}",
                LATENCY_MS));
    assertThat(toxic).isEqualTo(200);
  }

  @AfterAll
  public static void afterAll() {
    http("DELETE", "/proxies/" + PROXY_NAME, null);
  }

  @Test
  public void testWriterCloseThreadsUnderObjectStoreLatency() throws Exception {
    LOG.info(
        "writer-close latency IT: days={} keysPerDay={} latencyMs={} threads={} commitIntervalMs={} maxConnections={}",
        DAYS,
        KEYS_PER_DAY,
        LATENCY_MS,
        THREADS,
        COMMIT_INTERVAL_MS,
        MAX_CONNECTIONS == null ? "default" : MAX_CONNECTIONS);
    List<RunResult> results = Lists.newArrayList();
    for (int threads : THREADS) {
      RunResult result = run(threads);
      LOG.info("writer-close latency IT run: {}", result);
      results.add(result);
    }

    StringBuilder table = new StringBuilder();
    table.append(
        String.format(
            Locale.ROOT,
            "%nwriter-close latency IT summary (days=%d keysPerDay=%d latencyMs=%d)%n",
            DAYS,
            KEYS_PER_DAY,
            LATENCY_MS));
    table.append(
        "threads  close_s  commit_s  files  data  eq_del  pos_del  rows_written  speedup  ms_per_file_x_threads\n");
    double serial = results.get(0).closeMs;
    for (RunResult r : results) {
      table.append(
          String.format(
              Locale.ROOT,
              "%7d  %7.1f  %8.1f  %5d  %4d  %6d  %7d  %12d  %7.1f  %21.0f%n",
              r.threads,
              r.closeMs / 1000.0,
              r.commitMs / 1000.0,
              r.files(),
              r.dataFiles,
              r.eqDeleteFiles,
              r.posDeleteFiles,
              r.rowsWritten,
              serial / r.closeMs,
              (double) r.closeMs * r.threads / r.files()));
    }
    LOG.info("{}", table);
  }

  private RunResult run(int threads) throws Exception {
    String suffix = UUID.randomUUID().toString().replace("-", "");
    String connectorName = "streamkap-close-latency-" + threads + "-" + suffix;
    String topic = "streamkap-close-latency-" + suffix;
    TableIdentifier tableId = TableIdentifier.of(DB, "close_latency_t" + threads + "_" + suffix);

    Catalog catalog = context.initLocalCatalog();
    try (Admin admin = context.initLocalAdmin();
        KafkaProducer<String, String> producer = context.initLocalProducer()) {
      // one partition, one task
      createTopic(admin, topic);
      if (!((SupportsNamespaces) catalog).namespaceExists(Namespace.of(DB))) {
        ((SupportsNamespaces) catalog).createNamespace(Namespace.of(DB));
      }
      catalog.createTable(tableId, SCHEMA, SPEC, ImmutableMap.of("format-version", "2"));

      Map<Long, String> expected = produce(producer, topic);
      long startNanos = System.nanoTime();
      try {
        context.startConnector(connectorConfig(connectorName, topic, tableId, threads));

        Awaitility.await("first snapshot of " + tableId)
            .atMost(Duration.ofMinutes(90))
            .pollInterval(Duration.ofSeconds(2))
            .until(() -> catalog.loadTable(tableId).currentSnapshot() != null);
        long runMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

        Table table = catalog.loadTable(tableId);
        Map<Long, List<String>> rows = readRows(table);
        assertThat(rows.values()).allSatisfy(versions -> assertThat(versions).hasSize(1));
        Map<Long, String> actual =
            rows.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().get(0)));
        assertThat(actual).hasSize(expected.size()).isEqualTo(expected);

        RunResult result = readControlEvents("connect-" + connectorName, threads);
        result.tableRows = actual.size();
        result.runMs = runMs;
        assertThat(result.dataFiles)
            .as("one data file per day: one commit covers all data")
            .isEqualTo(DAYS);
        return result;
      } finally {
        context.stopConnector(connectorName);
        admin.deleteTopics(ImmutableList.of(topic)).all().get(10, TimeUnit.SECONDS);
        catalog.dropTable(tableId);
      }
    } finally {
      if (catalog instanceof AutoCloseable) {
        ((AutoCloseable) catalog).close();
      }
    }
  }

  /**
   * Keys go round robin over the days, so every commit touches every day partition. Pass 1 upserts
   * every key (equality deletes), pass 2 updates every 4th round and pass 3 deletes the round after
   * every 5th; both hit keys written earlier in the same commit (position deletes).
   */
  private Map<Long, String> produce(KafkaProducer<String, String> producer, String topic) {
    int keys = DAYS * KEYS_PER_DAY;
    Map<Long, String> expected = Maps.newHashMap();
    for (long id = 0; id < keys; id++) {
      send(producer, topic, id, "v1-" + id, false);
      expected.put(id, "v1-" + id);
    }
    for (long id = 0; id < keys; id++) {
      if ((id / DAYS) % 4 == 0) {
        send(producer, topic, id, "v2-" + id, false);
        expected.put(id, "v2-" + id);
      }
    }
    for (long id = 0; id < keys; id++) {
      if ((id / DAYS) % 5 == 1) {
        send(producer, topic, id, "gone-" + id, true);
        expected.remove(id);
      }
    }
    producer.flush();
    return expected;
  }

  private void send(
      KafkaProducer<String, String> producer,
      String topic,
      long id,
      String payload,
      boolean deleted) {
    try {
      String value =
          TestContext.MAPPER.writeValueAsString(
              ImmutableMap.of(
                  "id",
                  id,
                  "event_date",
                  FIRST_DAY.plusDays(id % DAYS).toString(),
                  "payload",
                  payload,
                  "__deleted",
                  Boolean.toString(deleted)));
      producer.send(new ProducerRecord<>(topic, Long.toString(id), value));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private KafkaConnectUtils.Config connectorConfig(
      String connectorName, String topic, TableIdentifier tableId, int threads) {
    KafkaConnectUtils.Config config =
        new KafkaConnectUtils.Config(connectorName)
            .config("topics", topic)
            .config("connector.class", IcebergSinkConnector.class.getName())
            .config("tasks.max", 1)
            .config("consumer.override.auto.offset.reset", "earliest")
            // a serial close of hundreds of files blocks the task thread for minutes
            .config("consumer.override.max.poll.interval.ms", 3_600_000)
            .config("key.converter", "org.apache.kafka.connect.json.JsonConverter")
            .config("key.converter.schemas.enable", false)
            .config("value.converter", "org.apache.kafka.connect.json.JsonConverter")
            .config("value.converter.schemas.enable", false)
            .config("iceberg.control.commit.interval-ms", COMMIT_INTERVAL_MS)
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
            .config("iceberg.tables.writer-close-threads", threads);
    context.connectorCatalogProperties().forEach(config::config);
    // only the connector's object-store traffic goes through the latency proxy
    config.config("iceberg.catalog.s3.endpoint", "http://toxiproxy:" + PROXY_PORT);
    if (MAX_CONNECTIONS != null) {
      config.config("iceberg.catalog.http-client.apache.max-connections", MAX_CONNECTIONS);
    }
    return config;
  }

  /** Reads this connector's control events until the commit that carried data has completed. */
  private RunResult readControlEvents(String connectGroupId, int threads) {
    RunResult result = new RunResult(threads);
    Map<UUID, Long> startTs = Maps.newHashMap();
    Map<UUID, Long> dataCompleteTs = Maps.newHashMap();
    Map<UUID, Long> commitCompleteTs = Maps.newHashMap();
    Map<UUID, List<DataWritten>> written = Maps.newHashMap();

    try (KafkaConsumer<String, byte[]> consumer =
        new KafkaConsumer<>(
            ImmutableMap.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                BOOTSTRAP_SERVERS,
                ConsumerConfig.ISOLATION_LEVEL_CONFIG,
                "read_committed",
                ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG,
                16 * 1024 * 1024),
            new StringDeserializer(),
            new ByteArrayDeserializer())) {
      List<TopicPartition> partitions =
          consumer.partitionsFor(CONTROL_TOPIC).stream()
              .map(p -> new TopicPartition(CONTROL_TOPIC, p.partition()))
              .collect(Collectors.toList());
      consumer.assign(partitions);
      consumer.seekToBeginning(partitions);

      Awaitility.await("COMMIT_COMPLETE of the commit with data for " + connectGroupId)
          .atMost(Duration.ofMinutes(5))
          .pollInterval(Duration.ZERO)
          .until(
              () -> {
                for (ConsumerRecord<String, byte[]> record :
                    consumer.poll(Duration.ofMillis(500))) {
                  Event event = AvroUtil.decode(record.value());
                  if (!event.groupId().equals(connectGroupId)) {
                    continue;
                  }
                  long ts = event.timestamp().toInstant().toEpochMilli();
                  switch (event.type()) {
                    case START_COMMIT:
                      startTs.put(((StartCommit) event.payload()).commitId(), ts);
                      break;
                    case DATA_WRITTEN:
                      DataWritten dataWritten = (DataWritten) event.payload();
                      written
                          .computeIfAbsent(dataWritten.commitId(), id -> Lists.newArrayList())
                          .add(dataWritten);
                      break;
                    case DATA_COMPLETE:
                      dataCompleteTs.put(((DataComplete) event.payload()).commitId(), ts);
                      break;
                    case COMMIT_COMPLETE:
                      commitCompleteTs.put(((CommitComplete) event.payload()).commitId(), ts);
                      break;
                    default:
                  }
                }
                return written.keySet().stream()
                    .anyMatch(
                        id ->
                            hasFiles(written.get(id))
                                && commitCompleteTs.containsKey(id)
                                && startTs.containsKey(id)
                                && dataCompleteTs.containsKey(id));
              });
    }

    List<UUID> withData =
        written.keySet().stream()
            .filter(id -> hasFiles(written.get(id)))
            .collect(Collectors.toList());
    assertThat(withData).as("exactly one commit carried data").hasSize(1);
    UUID commitId = withData.get(0);
    result.closeMs = dataCompleteTs.get(commitId) - startTs.get(commitId);
    result.commitMs = commitCompleteTs.get(commitId) - startTs.get(commitId);
    for (DataWritten dataWritten : written.get(commitId)) {
      for (DataFile file : dataWritten.dataFiles()) {
        result.dataFiles++;
        result.rowsWritten += file.recordCount();
      }
      for (DeleteFile file : dataWritten.deleteFiles()) {
        if (file.content() == FileContent.EQUALITY_DELETES) {
          result.eqDeleteFiles++;
        } else {
          result.posDeleteFiles++;
        }
      }
    }
    return result;
  }

  private static boolean hasFiles(List<DataWritten> events) {
    return events.stream().anyMatch(e -> !e.dataFiles().isEmpty() || !e.deleteFiles().isEmpty());
  }

  private Map<Long, List<String>> readRows(Table table) {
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

  private static void createTopic(Admin admin, String name) {
    try {
      admin
          .createTopics(ImmutableList.of(new NewTopic(name, 1, (short) 1)))
          .all()
          .get(10, TimeUnit.SECONDS);
    } catch (InterruptedException | ExecutionException | TimeoutException e) {
      throw new RuntimeException(e);
    }
  }

  private static int http(String method, String path, String body) {
    try {
      HttpRequest.Builder request =
          HttpRequest.newBuilder(URI.create(TOXIPROXY_API + path))
              .timeout(Duration.ofSeconds(10))
              .header("Content-Type", "application/json");
      request.method(
          method,
          body == null
              ? HttpRequest.BodyPublishers.noBody()
              : HttpRequest.BodyPublishers.ofString(body));
      return HTTP.send(request.build(), HttpResponse.BodyHandlers.discarding()).statusCode();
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

  private static class RunResult {
    private final int threads;
    private long closeMs;
    private long commitMs;
    private long runMs;
    private int dataFiles;
    private int eqDeleteFiles;
    private int posDeleteFiles;
    private long rowsWritten;
    private int tableRows;

    RunResult(int threads) {
      this.threads = threads;
    }

    int files() {
      return dataFiles + eqDeleteFiles + posDeleteFiles;
    }

    @Override
    public String toString() {
      return String.format(
          Locale.ROOT,
          "threads=%d closeMs=%d commitMs=%d runMs=%d files=%d (data=%d eqDel=%d posDel=%d) rowsWritten=%d tableRows=%d",
          threads,
          closeMs,
          commitMs,
          runMs,
          files(),
          dataFiles,
          eqDeleteFiles,
          posDeleteFiles,
          rowsWritten,
          tableRows);
    }
  }
}
