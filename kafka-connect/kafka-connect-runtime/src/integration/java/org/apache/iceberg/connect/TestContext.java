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
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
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

  /**
   * Streamkap: added to every host port the stack publishes, env {@code ICEBERG_IT_PORT_OFFSET}: an
   * integer (default 0: 8083, 8181, 9000, 9001, 29092, 8474) or {@code random}, a free block picked
   * at startup, so two IT runs on one machine do not collide on the hard-coded ports.
   */
  private static final int PORT_OFFSET = portOffset();

  public static final int CONNECT_PORT = 8083 + PORT_OFFSET;

  private static final int S3_PORT = 9000 + PORT_OFFSET;
  private static final int S3_CONSOLE_PORT = 9001 + PORT_OFFSET;
  private static final int CATALOG_PORT = 8181 + PORT_OFFSET;
  private static final int KAFKA_PORT = 29092 + PORT_OFFSET;
  private static final int TOXIPROXY_PORT = 8474 + PORT_OFFSET;
  // inside the compose network, independent of the host ports
  private static final int CATALOG_CONTAINER_PORT = 8181;
  public static final String BOOTSTRAP_SERVERS = "localhost:" + KAFKA_PORT;
  public static final String LOCAL_CATALOG_URI = "http://localhost:" + CATALOG_PORT;
  private static final String AWS_ACCESS_KEY = "admin";
  private static final String AWS_SECRET_KEY = "password";
  private static final String AWS_REGION = "us-east-1";

  // Streamkap: the connector reaches the object store through Toxiproxy, with a latency added to
  // every response, so request-count-bound costs (file closes, manifest reads, snapshot expiry)
  // show up as they do against GCS or S3 instead of a ~1 ms local store
  private static final String TOXIPROXY_API = "http://localhost:" + TOXIPROXY_PORT;
  private static final String PROXY_NAME = "object-store";
  private static final int PROXY_PORT = 9100;
  // Streamkap: an optional second proxy in front of the REST catalog, for connectors that opt in
  private static final String CATALOG_PROXY_NAME = "catalog";
  private static final int CATALOG_PROXY_PORT = 8182;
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

  private static int portOffset() {
    String value = System.getenv().getOrDefault("ICEBERG_IT_PORT_OFFSET", "0").trim();
    if (!"random".equalsIgnoreCase(value)) {
      return Integer.parseInt(value);
    }
    for (int attempt = 0; attempt < 50; attempt++) {
      // every port below 32768: Linux (the Docker VM) hands out 32768+ as ephemeral ports and
      // macOS 49152+, so a published port there can be taken between this check and compose up
      int offset = 100 * ThreadLocalRandom.current().nextInt(10, 37);
      if (free(8083 + offset)
          && free(8181 + offset)
          && free(9000 + offset)
          && free(9001 + offset)
          && free(29092 + offset)
          && free(8474 + offset)) {
        return offset;
      }
    }
    throw new IllegalStateException("No free port block for ICEBERG_IT_PORT_OFFSET=random");
  }

  private static boolean free(int port) {
    try (ServerSocket socket = new ServerSocket(port)) {
      socket.setReuseAddress(true);
      return true;
    } catch (IOException e) {
      return false;
    }
  }

  /** Compose variables for the host ports of docker-compose.yml. */
  private static Map<String, String> portEnv() {
    Map<String, String> env = Maps.newHashMap();
    env.put("ICEBERG_IT_CONNECT_PORT", String.valueOf(CONNECT_PORT));
    env.put("ICEBERG_IT_S3_PORT", String.valueOf(S3_PORT));
    env.put("ICEBERG_IT_S3_CONSOLE_PORT", String.valueOf(S3_CONSOLE_PORT));
    env.put("ICEBERG_IT_CATALOG_PORT", String.valueOf(CATALOG_PORT));
    env.put("ICEBERG_IT_KAFKA_PORT", String.valueOf(KAFKA_PORT));
    env.put("ICEBERG_IT_TOXIPROXY_PORT", String.valueOf(TOXIPROXY_PORT));
    env.put("ICEBERG_IT_CONNECTOR_DIST", connectorDist());
    return env;
  }

  /**
   * Streamkap: the connector distribution the Connect container mounts, env {@code
   * ICEBERG_IT_CONNECTOR_DIST}. Docker VMs (colima, Docker Desktop) share only the home directory
   * with the host, so a checkout elsewhere (e.g. under /tmp) would mount an empty plugin dir: such
   * a dist is mirrored to ~/.cache/iceberg-it-dist/&lt;hash of its path&gt; first.
   */
  private static String connectorDist() {
    String configured = System.getenv("ICEBERG_IT_CONNECTOR_DIST");
    if (configured != null && !configured.isBlank()) {
      return configured.trim();
    }
    Path dist =
        Paths.get("build/install/iceberg-kafka-connect-runtime-hive").toAbsolutePath().normalize();
    Path home = Paths.get(System.getProperty("user.home")).toAbsolutePath().normalize();
    try {
      if (dist.toRealPath().startsWith(home.toRealPath())) {
        return dist.toString();
      }
      Path mirror =
          home.resolve(".cache/iceberg-it-dist")
              .resolve(Integer.toHexString(dist.toString().hashCode()))
              .resolve(dist.getFileName());
      if (Files.exists(mirror)) {
        try (java.util.stream.Stream<Path> old = Files.walk(mirror)) {
          old.sorted(java.util.Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
        }
      }
      try (java.util.stream.Stream<Path> files = Files.walk(dist)) {
        for (Path source : (Iterable<Path>) files::iterator) {
          Path target = mirror.resolve(dist.relativize(source).toString());
          if (Files.isDirectory(source)) {
            Files.createDirectories(target);
          } else {
            Files.copy(source, target, StandardCopyOption.REPLACE_EXISTING);
          }
        }
      }
      return mirror.toString();
    } catch (IOException e) {
      throw new UncheckedIOException("Cannot prepare the connector dist " + dist, e);
    }
  }

  private TestContext(Map<String, String> extraComposeEnv, String... overrideFiles) {
    Map<String, String> composeEnv = portEnv();
    composeEnv.putAll(extraComposeEnv);
    List<File> files = Lists.newArrayList(new File("./docker/docker-compose.yml"));
    for (String overrideFile : overrideFiles) {
      files.add(new File(overrideFile));
    }
    ComposeContainer container =
        new ComposeContainer(files)
            .withEnv(composeEnv)
            .withStartupTimeout(Duration.ofMinutes(2))
            .waitingFor("iceberg", Wait.forHealthcheck());
    container.start();
    // Streamkap: polled on the published port, which a port offset moves away from the
    // container's 8083 (the compose wait strategy only resolves host == container ports)
    Awaitility.await("Kafka Connect REST on port " + CONNECT_PORT)
        .atMost(Duration.ofMinutes(2))
        .pollInterval(Duration.ofSeconds(1))
        .ignoreExceptions()
        .until(
            () ->
                HTTP.send(
                            HttpRequest.newBuilder(
                                    URI.create("http://localhost:" + CONNECT_PORT + "/connectors"))
                                .timeout(Duration.ofSeconds(5))
                                .build(),
                            HttpResponse.BodyHandlers.discarding())
                        .statusCode()
                    == 200);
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
    toxiproxy("DELETE", "/proxies/" + CATALOG_PROXY_NAME, null);
    int catalogCreated =
        toxiproxy(
            "POST",
            "/proxies",
            String.format(
                Locale.ROOT,
                "{\"name\":\"%s\",\"listen\":\"0.0.0.0:%d\",\"upstream\":\"iceberg:%d\",\"enabled\":true}",
                CATALOG_PROXY_NAME,
                CATALOG_PROXY_PORT,
                CATALOG_CONTAINER_PORT));
    if (catalogCreated != 201) {
      throw new IllegalStateException(
          "Toxiproxy catalog proxy not created: HTTP " + catalogCreated);
    }
  }

  /**
   * Streamkap: latency with jitter (uniform +-jitter) on every object-store response the connector
   * sees; 0 removes it.
   */
  public void setObjectStoreLatency(int latencyMs, int jitterMs) {
    setLatency(PROXY_NAME, latencyMs, jitterMs);
  }

  /**
   * Streamkap: cuts (false) or restores (true) a proxied connector's REST catalog connection: open
   * connections are closed and new ones refused while disabled.
   */
  public void setCatalogReachable(boolean reachable) {
    int status =
        toxiproxy("POST", "/proxies/" + CATALOG_PROXY_NAME, "{\"enabled\":" + reachable + "}");
    if (status != 200) {
      throw new IllegalStateException("Toxiproxy catalog proxy not toggled: HTTP " + status);
    }
  }

  /** Streamkap: latency with jitter on every REST catalog response a proxied connector sees. */
  public void setCatalogLatency(int latencyMs, int jitterMs) {
    setLatency(CATALOG_PROXY_NAME, latencyMs, jitterMs);
  }

  private static void setLatency(String proxy, int latencyMs, int jitterMs) {
    toxiproxy("DELETE", "/proxies/" + proxy + "/toxics/latency", null);
    if (latencyMs <= 0) {
      return;
    }
    int status =
        toxiproxy(
            "POST",
            "/proxies/" + proxy + "/toxics",
            String.format(
                Locale.ROOT,
                "{\"name\":\"latency\",\"type\":\"latency\",\"stream\":\"downstream\",\"toxicity\":1.0,\"attributes\":{\"latency\":%d,\"jitter\":%d}}",
                latencyMs,
                Math.max(0, jitterMs)));
    if (status != 200) {
      throw new IllegalStateException("Toxiproxy latency not set on " + proxy + ": HTTP " + status);
    }
  }

  /**
   * Streamkap: adds a Toxiproxy toxic (e.g. {@code reset_peer}, {@code timeout}, {@code
   * slow_close}, {@code limit_data}) to the object-store proxy; {@code attributes} is a JSON
   * object. Toxicity below 1 hits only that share of connections, so clients retry and some calls
   * fail.
   */
  public void addObjectStoreToxic(
      String name, String type, String stream, double toxicity, String attributes) {
    int status =
        toxiproxy(
            "POST",
            "/proxies/" + PROXY_NAME + "/toxics",
            String.format(
                Locale.ROOT,
                "{\"name\":\"%s\",\"type\":\"%s\",\"stream\":\"%s\",\"toxicity\":%s,\"attributes\":%s}",
                name,
                type,
                stream,
                Double.toString(toxicity),
                attributes));
    if (status != 200) {
      throw new IllegalStateException("Toxiproxy toxic " + name + " not added: HTTP " + status);
    }
  }

  /** Streamkap: removes a toxic added with {@link #addObjectStoreToxic}; absent is fine. */
  public void removeObjectStoreToxic(String name) {
    toxiproxy("DELETE", "/proxies/" + PROXY_NAME + "/toxics/" + name, null);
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
    return connectorCatalogProperties(false);
  }

  /**
   * Streamkap: as {@link #connectorCatalogProperties()}; with {@code catalogViaProxy} the connector
   * reaches the REST catalog through its Toxiproxy proxy ({@link #setCatalogLatency}).
   */
  public Map<String, Object> connectorCatalogProperties(boolean catalogViaProxy) {
    return ImmutableMap.<String, Object>builder()
        .put(
            "iceberg.catalog." + CatalogUtil.ICEBERG_CATALOG_TYPE,
            CatalogUtil.ICEBERG_CATALOG_TYPE_REST)
        .put(
            "iceberg.catalog." + CatalogProperties.URI,
            catalogViaProxy
                ? "http://toxiproxy:" + CATALOG_PROXY_PORT
                : "http://iceberg:" + CATALOG_CONTAINER_PORT)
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
