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
package org.apache.iceberg.connect;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.provider.FileConfigProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class TestIcebergSinkConfig {

  @Test
  public void testGetVersion() {
    String version = IcebergSinkConfig.version();
    assertThat(version).isNotNull();
  }

  @Test
  public void testInvalid() {
    Map<String, String> props =
        ImmutableMap.of(
            "topics", "source-topic",
            "iceberg.catalog.type", "rest",
            "iceberg.tables", "db.landing",
            "iceberg.tables.dynamic-enabled", "true");
    assertThatThrownBy(() -> new IcebergSinkConfig(props))
        .isInstanceOf(ConfigException.class)
        .hasMessage("Cannot specify both static and dynamic table names");
  }

  @Test
  public void testRegexRouteWithoutReplacement() {
    Map<String, String> props =
        ImmutableMap.<String, String>builder()
            .put("topics", "source-topic")
            .put("iceberg.catalog.type", "rest")
            .put("iceberg.tables.dynamic-enabled", "true")
            .put("iceberg.tables.route-field", ".*")
            .put("iceberg.tables.route-field-is-regex", "true")
            .build();
    assertThatThrownBy(() -> new IcebergSinkConfig(props))
        .isInstanceOf(ConfigException.class)
        .hasMessage("Must specify a replacement string when using regex route field");
  }

  @Test
  public void testHardDeleteConfig() {
    Map<String, String> props =
        ImmutableMap.<String, String>builder()
            .put("iceberg.catalog.type", "rest")
            .put("topics", "source-topic")
            .put("iceberg.tables", "db.landing")
            .put("iceberg.tables.hard-delete-enabled", "true")
            .build();
    IcebergSinkConfig config = new IcebergSinkConfig(props);
    assertThat(config.hardDeleteEnabled()).isTrue();
    assertThat(config.hardDeleteField()).isEqualTo("__deleted");
  }

  @Test
  public void testWriterCloseThreads() {
    Map<String, String> props =
        ImmutableMap.of(
            "topics", "source-topic",
            "iceberg.catalog.type", "rest",
            "iceberg.tables", "db.landing");
    assertThat(new IcebergSinkConfig(props).writerCloseThreads()).isEqualTo(1);

    Map<String, String> withThreads =
        ImmutableMap.<String, String>builder()
            .putAll(props)
            .put("iceberg.tables.writer-close-threads", "16")
            .build();
    assertThat(new IcebergSinkConfig(withThreads).writerCloseThreads()).isEqualTo(16);

    Map<String, String> zeroThreads =
        ImmutableMap.<String, String>builder()
            .putAll(props)
            .put("iceberg.tables.writer-close-threads", "0")
            .build();
    assertThatThrownBy(() -> new IcebergSinkConfig(zeroThreads))
        .isInstanceOf(ConfigException.class)
        .hasMessageContaining("iceberg.tables.writer-close-threads");
  }

  @Test
  public void testCompactionThreads() {
    Map<String, String> props =
        ImmutableMap.of(
            "topics", "source-topic",
            "iceberg.catalog.type", "rest",
            "iceberg.tables", "db.landing");
    assertThat(new IcebergSinkConfig(props).compactionThreads()).isEqualTo(1);

    Map<String, String> withThreads =
        ImmutableMap.<String, String>builder()
            .putAll(props)
            .put("iceberg.tables.compaction.threads", "8")
            .build();
    assertThat(new IcebergSinkConfig(withThreads).compactionThreads()).isEqualTo(8);

    Map<String, String> zeroThreads =
        ImmutableMap.<String, String>builder()
            .putAll(props)
            .put("iceberg.tables.compaction.threads", "0")
            .build();
    assertThatThrownBy(() -> new IcebergSinkConfig(zeroThreads))
        .isInstanceOf(ConfigException.class)
        .hasMessageContaining("iceberg.tables.compaction.threads");
  }

  @Test
  public void testEqualityDeleteResolverDefaultsOff() {
    Map<String, String> props =
        ImmutableMap.of(
            "topics", "source-topic",
            "iceberg.catalog.type", "rest",
            "iceberg.tables", "db.landing");
    IcebergSinkConfig config = new IcebergSinkConfig(props);
    assertThat(config.equalityDeleteResolverEnabled()).isFalse();
    assertThat(config.equalityDeleteResolverThreads()).isEqualTo(8);
    assertThat(config.equalityDeleteResolverBranch()).isEqualTo("streamkap-ingest");

    Map<String, String> on =
        ImmutableMap.<String, String>builder()
            .putAll(props)
            .put("iceberg.tables.equality-delete-resolver.enabled", "true")
            .put("iceberg.tables.equality-delete-resolver.threads", "32")
            .build();
    assertThat(new IcebergSinkConfig(on).equalityDeleteResolverEnabled()).isTrue();
    assertThat(new IcebergSinkConfig(on).equalityDeleteResolverThreads()).isEqualTo(32);
  }

  @Test
  public void testTableConfigFromParallelCommitterThreads() throws Exception {
    Map<String, String> props =
        ImmutableMap.of(
            "topics", "source-topic",
            "iceberg.catalog.type", "rest",
            "iceberg.tables", "db.a,db.b,db.c");
    for (int run = 0; run < 50; run++) {
      IcebergSinkConfig config = new IcebergSinkConfig(props);
      java.util.concurrent.ExecutorService pool =
          java.util.concurrent.Executors.newFixedThreadPool(16);
      java.util.concurrent.CountDownLatch start = new java.util.concurrent.CountDownLatch(1);
      java.util.List<java.util.concurrent.Future<?>> futures = new java.util.ArrayList<>();
      for (int i = 0; i < 64; i++) {
        String table = "db.t" + (i % 16);
        futures.add(
            pool.submit(
                () -> {
                  start.await();
                  return config.tableConfig(table);
                }));
      }
      start.countDown();
      for (java.util.concurrent.Future<?> future : futures) {
        assertThat(future.get()).isNotNull();
      }
      pool.shutdown();
    }
  }

  @Test
  public void testHardDeleteCustomField() {
    Map<String, String> props =
        ImmutableMap.<String, String>builder()
            .put("iceberg.catalog.type", "rest")
            .put("topics", "source-topic")
            .put("iceberg.tables", "db.landing")
            .put("iceberg.tables.hard-delete-enabled", "true")
            .put("iceberg.tables.hard-delete-field", "__removed")
            .build();
    IcebergSinkConfig config = new IcebergSinkConfig(props);
    assertThat(config.hardDeleteEnabled()).isTrue();
    assertThat(config.hardDeleteField()).isEqualTo("__removed");
  }

  @Test
  public void testCdcFieldConfig() {
    Map<String, String> props =
        ImmutableMap.<String, String>builder()
            .put("iceberg.catalog.type", "rest")
            .put("topics", "source-topic")
            .put("iceberg.tables", "db.landing")
            .put("iceberg.tables.cdc-field", "__op")
            .build();
    IcebergSinkConfig config = new IcebergSinkConfig(props);
    assertThat(config.tablesCdcField()).isEqualTo("__op");
    assertThat(config.upsertModeEnabled()).isFalse();
  }

  @Test
  public void testUpsertModeConfig() {
    Map<String, String> props =
        ImmutableMap.<String, String>builder()
            .put("iceberg.catalog.type", "rest")
            .put("topics", "source-topic")
            .put("iceberg.tables", "db.landing")
            .put("iceberg.tables.upsert-mode-enabled", "true")
            .build();
    IcebergSinkConfig config = new IcebergSinkConfig(props);
    assertThat(config.upsertModeEnabled()).isTrue();
  }

  @Test
  public void testGetDefault() {
    Map<String, String> props =
        ImmutableMap.of(
            "iceberg.catalog.type", "rest",
            "topics", "source-topic",
            "iceberg.tables", "db.landing");
    IcebergSinkConfig config = new IcebergSinkConfig(props);
    assertThat(config.commitIntervalMs()).isEqualTo(300_000);
  }

  @Test
  public void testStringToList() {
    List<String> result = IcebergSinkConfig.stringToList(null, ",");
    assertThat(result).isEmpty();

    result = IcebergSinkConfig.stringToList("", ",");
    assertThat(result).isEmpty();

    result = IcebergSinkConfig.stringToList("one ", ",");
    assertThat(result).contains("one");

    result = IcebergSinkConfig.stringToList("one, two", ",");
    assertThat(result).contains("one", "two");

    result = IcebergSinkConfig.stringToList("bucket(id, 4)", ",");
    assertThat(result).contains("bucket(id", "4)");

    result =
        IcebergSinkConfig.stringToList("bucket(id, 4)", IcebergSinkConfig.COMMA_NO_PARENS_REGEX);
    assertThat(result).contains("bucket(id, 4)");

    result =
        IcebergSinkConfig.stringToList(
            "bucket(id, 4), type", IcebergSinkConfig.COMMA_NO_PARENS_REGEX);
    assertThat(result).contains("bucket(id, 4)", "type");
  }

  @Test
  public void testStringWithParensToList() {}

  @Test
  public void testCheckClassName() {
    Boolean result =
        IcebergSinkConfig.checkClassName("org.apache.kafka.connect.cli.ConnectDistributed");
    assertThat(result).isTrue();

    result = IcebergSinkConfig.checkClassName("org.apache.kafka.connect.cli.ConnectStandalone");
    assertThat(result).isTrue();

    result = IcebergSinkConfig.checkClassName("some.other.package.ConnectDistributed");
    assertThat(result).isTrue();

    result = IcebergSinkConfig.checkClassName("some.other.package.ConnectStandalone");
    assertThat(result).isTrue();

    result = IcebergSinkConfig.checkClassName("some.package.ConnectDistributedWrapper");
    assertThat(result).isTrue();

    result = IcebergSinkConfig.checkClassName("org.apache.kafka.clients.producer.KafkaProducer");
    assertThat(result).isFalse();
  }

  @Test
  public void testDebeziumTemporalTypesFlagDefaultsOff() {
    Map<String, String> props =
        ImmutableMap.of(
            "iceberg.catalog.type", "rest", "topics", "source-topic", "iceberg.tables", "db.t");
    assertThat(new IcebergSinkConfig(props).debeziumTemporalTypesEnabled()).isFalse();

    Map<String, String> enabled =
        ImmutableMap.<String, String>builder()
            .putAll(props)
            .put("iceberg.tables.debezium-temporal-types-enabled", "true")
            .build();
    assertThat(new IcebergSinkConfig(enabled).debeziumTemporalTypesEnabled()).isTrue();
  }

  @Test
  public void testPartitionByExplicitVsDefault() {
    Map<String, String> props =
        ImmutableMap.<String, String>builder()
            .put("iceberg.catalog.type", "rest")
            .put("topics", "source-topic")
            .put("iceberg.tables", "db.a,db.b")
            .put("iceberg.tables.default-partition-by", "day(ts)")
            .put("iceberg.table.db.a.partition-by", "hour(ts), id")
            .build();
    IcebergSinkConfig config = new IcebergSinkConfig(props);

    assertThat(config.tableConfig("db.a").partitionBy()).containsExactly("hour(ts)", "id");
    assertThat(config.tableConfig("db.a").partitionByExplicit()).isTrue();
    assertThat(config.tableConfig("db.b").partitionBy()).containsExactly("day(ts)");
    assertThat(config.tableConfig("db.b").partitionByExplicit()).isFalse();
  }

  @Test
  public void testResolveWorkerProps(@TempDir Path dir) throws IOException {
    Path secrets = dir.resolve("secrets.properties");
    Files.write(secrets, "password=resolved".getBytes(StandardCharsets.UTF_8));
    Map<String, String> workerProps =
        ImmutableMap.<String, String>builder()
            .put("bootstrap.servers", "localhost:9092")
            .put("sasl.jaas.config", "login password=\"${file:" + secrets + ":password}\";")
            .put("config.providers", "file, other")
            .put("config.providers.file.class", FileConfigProvider.class.getName())
            // not referenced, so it must not be loaded
            .put("config.providers.other.class", "example.MissingProvider")
            .put("config.providers.other.param.key", "value")
            .build();

    assertThat(IcebergSinkConfig.resolveWorkerProps(workerProps))
        .isEqualTo(
            ImmutableMap.of(
                "bootstrap.servers",
                "localhost:9092",
                "sasl.jaas.config",
                "login password=\"resolved\";"));
    assertThat(IcebergSinkConfig.resolveWorkerProps(ImmutableMap.of())).isEmpty();
  }
}
