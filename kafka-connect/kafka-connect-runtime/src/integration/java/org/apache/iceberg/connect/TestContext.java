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

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.File;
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
import java.util.UUID;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.awaitility.Awaitility;
import org.testcontainers.containers.ComposeContainer;
import org.testcontainers.containers.wait.strategy.Wait;

public class TestContext {

  private static volatile TestContext instance;

  public static final ObjectMapper MAPPER = new ObjectMapper();
  public static final int CONNECT_PORT = 8083;

  private static final int S3_PORT = 9000;
  private static final int CATALOG_PORT = 8181;
  private static final String BOOTSTRAP_SERVERS = "localhost:29092";
  private static final String AWS_ACCESS_KEY = "admin";
  private static final String AWS_SECRET_KEY = "password";
  private static final String AWS_REGION = "us-east-1";

  // Streamkap: the connector reaches the object store through Toxiproxy, with a latency added to
  // every response, so request-count-bound costs (file closes, manifest reads, snapshot expiry)
  // show up as they do against GCS or S3 instead of a ~1 ms local store
  private static final String TOXIPROXY_API = "http://localhost:8474";
  private static final String PROXY_NAME = "object-store";
  private static final int PROXY_PORT = 9100;
  private static final HttpClient HTTP = HttpClient.newHttpClient();

  /**
   * Latency added to every object-store response the connector sees, env {@code
   * ICEBERG_IT_OBJECT_STORE_LATENCY_MS}, 0 for none. 50 ms: a same-region cloud request.
   */
  public static final int DEFAULT_OBJECT_STORE_LATENCY_MS =
      Integer.parseInt(
          System.getenv().getOrDefault("ICEBERG_IT_OBJECT_STORE_LATENCY_MS", "50").trim());

  public static synchronized TestContext instance() {
    if (instance == null) {
      instance = new TestContext(ImmutableMap.of());
    }
    return instance;
  }

  /**
   * Streamkap: the stack with extra compose override files (e.g. {@code
   * docker/docker-compose.gcs.yml}) and variables for their interpolation. Only the first call of a
   * JVM starts the stack, so a class that needs overrides runs in its own Gradle task.
   */
  public static synchronized TestContext instance(
      Map<String, String> composeEnv, String... overrideFiles) {
    if (instance == null) {
      instance = new TestContext(composeEnv, overrideFiles);
    }
    return instance;
  }

  private TestContext(Map<String, String> composeEnv, String... overrideFiles) {
    List<File> files = Lists.newArrayList(new File("./docker/docker-compose.yml"));
    for (String overrideFile : overrideFiles) {
      files.add(new File(overrideFile));
    }
    ComposeContainer container =
        new ComposeContainer(files)
            .withEnv(composeEnv)
            .withStartupTimeout(Duration.ofMinutes(2))
            .waitingFor("connect", Wait.forHttp("/connectors"))
            .waitingFor("iceberg", Wait.forHealthcheck());
    container.start();
    initObjectStoreProxy();
  }

  private void initObjectStoreProxy() {
    Awaitility.await("Toxiproxy API at " + TOXIPROXY_API)
        .atMost(Duration.ofSeconds(60))
        .pollInterval(Duration.ofSeconds(1))
        .ignoreExceptions()
        .until(() -> toxiproxy("GET", "/version", null) == 200);
    toxiproxy("DELETE", "/proxies/" + PROXY_NAME, null);
    int created =
        toxiproxy(
            "POST",
            "/proxies",
            String.format(
                Locale.ROOT,
                "{\"name\":\"%s\",\"listen\":\"0.0.0.0:%d\",\"upstream\":\"object-store:9000\",\"enabled\":true}",
                PROXY_NAME,
                PROXY_PORT));
    if (created != 201) {
      throw new IllegalStateException("Toxiproxy proxy not created: HTTP " + created);
    }
    setObjectStoreLatencyMs(DEFAULT_OBJECT_STORE_LATENCY_MS);
  }

  /**
   * Streamkap: sets the latency added to every object-store response the connector sees, open
   * connections included; 0 removes it. Restore {@link #DEFAULT_OBJECT_STORE_LATENCY_MS} after.
   */
  public void setObjectStoreLatencyMs(int latencyMs) {
    toxiproxy("DELETE", "/proxies/" + PROXY_NAME + "/toxics/latency", null);
    if (latencyMs <= 0) {
      return;
    }
    int status =
        toxiproxy(
            "POST",
            "/proxies/" + PROXY_NAME + "/toxics",
            String.format(
                Locale.ROOT,
                "{\"name\":\"latency\",\"type\":\"latency\",\"stream\":\"downstream\",\"toxicity\":1.0,\"attributes\":{\"latency\":%d,\"jitter\":0}}",
                latencyMs));
    if (status != 200) {
      throw new IllegalStateException("Toxiproxy latency not set: HTTP " + status);
    }
  }

  private static int toxiproxy(String method, String path, String body) {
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

  public void startConnector(KafkaConnectUtils.Config config) {
    KafkaConnectUtils.startConnector(config);
    KafkaConnectUtils.ensureConnectorRunning(config.getName());
  }

  public void stopConnector(String name) {
    KafkaConnectUtils.stopConnector(name);
  }

  public Catalog initLocalCatalog() {
    String localCatalogUri = "http://localhost:" + CATALOG_PORT;
    RESTCatalog result = new RESTCatalog();
    result.initialize(
        "local",
        ImmutableMap.<String, String>builder()
            .put(CatalogProperties.URI, localCatalogUri)
            .put(CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.aws.s3.S3FileIO")
            .put("s3.endpoint", "http://localhost:" + S3_PORT)
            .put("s3.access-key-id", AWS_ACCESS_KEY)
            .put("s3.secret-access-key", AWS_SECRET_KEY)
            .put("s3.path-style-access", "true")
            .put("client.region", AWS_REGION)
            .build());
    return result;
  }

  public Map<String, Object> connectorCatalogProperties() {
    return ImmutableMap.<String, Object>builder()
        .put(
            "iceberg.catalog." + CatalogUtil.ICEBERG_CATALOG_TYPE,
            CatalogUtil.ICEBERG_CATALOG_TYPE_REST)
        .put("iceberg.catalog." + CatalogProperties.URI, "http://iceberg:" + CATALOG_PORT)
        .put(
            "iceberg.catalog." + CatalogProperties.FILE_IO_IMPL,
            "org.apache.iceberg.aws.s3.S3FileIO")
        // Streamkap: through the latency proxy
        .put("iceberg.catalog.s3.endpoint", "http://toxiproxy:" + PROXY_PORT)
        .put("iceberg.catalog.s3.access-key-id", AWS_ACCESS_KEY)
        .put("iceberg.catalog.s3.secret-access-key", AWS_SECRET_KEY)
        .put("iceberg.catalog.s3.path-style-access", true)
        .put("iceberg.catalog.client.region", AWS_REGION)
        .build();
  }

  public KafkaProducer<String, String> initLocalProducer() {
    return new KafkaProducer<>(
        ImmutableMap.of(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
            BOOTSTRAP_SERVERS,
            ProducerConfig.CLIENT_ID_CONFIG,
            UUID.randomUUID().toString()),
        new StringSerializer(),
        new StringSerializer());
  }

  public Admin initLocalAdmin() {
    return Admin.create(
        ImmutableMap.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS));
  }
}
