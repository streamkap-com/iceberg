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
package org.apache.iceberg.connect.data;

import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/**
 * {@link TestEqualityDeleteResolverPerf}'s worst case against a real GCS bucket: data, delete and
 * metadata files go through GCSFileIO (the catalog pointer stays in an in-memory SQLite JDBC
 * catalog, so only bucket access is needed). Measures write, resolve and publish per cycle with
 * object-store latency. Runs only with ICEBERG_GCS_IT=true and ICEBERG_GCS_IT_BUCKET; credentials
 * from ICEBERG_GCS_IT_CREDENTIALS_FILE (default: gcloud application default credentials).
 * Everything goes under gs://BUCKET/ICEBERG_GCS_IT_PREFIX (default it-eq-resolver/RUN) and is
 * purged at the end unless ICEBERG_GCS_IT_KEEP=true. Size: ICEBERG_GCS_IT_RESOLVER_ROWS (7.5M, 5
 * min at 25k rows/s), _COMMITS (6), _UPDATE_PCT (5), _THREADS (8).
 */
@Tag("gcs")
@EnabledIfEnvironmentVariable(named = "ICEBERG_GCS_IT", matches = "true")
public class TestEqualityDeleteResolverGcs {

  private static final String RUN_ID =
      DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss").format(java.time.LocalDateTime.now())
          + "-"
          + UUID.randomUUID().toString().substring(0, 8);

  @Test
  public void resolveEveryCommitOnTodaysPartitionOnGcs() throws Exception {
    String bucket = env("ICEBERG_GCS_IT_BUCKET", null);
    assumeTrue(bucket != null && !bucket.isEmpty(), "ICEBERG_GCS_IT_BUCKET not set");
    Path credentials =
        Path.of(
            env(
                "ICEBERG_GCS_IT_CREDENTIALS_FILE",
                System.getProperty("user.home")
                    + "/.config/gcloud/application_default_credentials.json"));
    assumeTrue(Files.isReadable(credentials), "credentials file not readable: " + credentials);
    String prefix =
        env("ICEBERG_GCS_IT_PREFIX", "it-eq-resolver/" + RUN_ID).replaceAll("^/+|/+$", "");
    boolean keep = Boolean.parseBoolean(env("ICEBERG_GCS_IT_KEEP", "false"));
    int rows = Integer.parseInt(env("ICEBERG_GCS_IT_RESOLVER_ROWS", "7500000"));
    int commits = Integer.parseInt(env("ICEBERG_GCS_IT_RESOLVER_COMMITS", "6"));
    int updatePct = Integer.parseInt(env("ICEBERG_GCS_IT_RESOLVER_UPDATE_PCT", "5"));
    int threads = Integer.parseInt(env("ICEBERG_GCS_IT_RESOLVER_THREADS", "8"));

    Map<String, String> props = Maps.newHashMap();
    props.put(CatalogUtil.ICEBERG_CATALOG_TYPE, CatalogUtil.ICEBERG_CATALOG_TYPE_JDBC);
    props.put(CatalogProperties.URI, "jdbc:sqlite:file:" + RUN_ID + "?mode=memory&cache=shared");
    props.put("jdbc.schema-version", "V1");
    props.put(CatalogProperties.WAREHOUSE_LOCATION, "gs://" + bucket + "/" + prefix);
    props.put(CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.gcp.gcs.GCSFileIO");
    props.put("gcp.credentials-json", Files.readString(credentials, StandardCharsets.UTF_8));
    String project = env("ICEBERG_GCS_IT_PROJECT", null);
    if (project != null) {
      props.put("gcs.project-id", project);
    }
    Catalog catalog =
        CatalogUtil.buildIcebergCatalog(
            "gcs_it", props, new org.apache.hadoop.conf.Configuration());
    ((SupportsNamespaces) catalog).createNamespace(Namespace.of("it"));
    TableIdentifier identifier = TableIdentifier.of("it", "transactions");
    Table table =
        catalog.createTable(
            identifier,
            TestEqualityDeleteResolverPerf.SCHEMA,
            PartitionSpec.builderFor(TestEqualityDeleteResolverPerf.SCHEMA).day("date").build(),
            ImmutableMap.of("format-version", "2"));

    Path out = Path.of(env("PERF_OUT", "build/perf")).toAbsolutePath();
    Files.createDirectories(out);
    Path reportFile = out.resolve("resolver-gcs-" + RUN_ID + ".txt");
    List<String> report = Lists.newArrayList();
    report.add(
        String.format(
            "params gs://%s/%s tasks="
                + System.getenv().getOrDefault("PERF_TASKS", "10")
                + " rows/commit=%d commits=%d update=%d%% resolve-threads=%d cpus=%d max-heap=%dMB",
            bucket,
            prefix,
            rows,
            commits,
            updatePct,
            threads,
            Runtime.getRuntime().availableProcessors(),
            Runtime.getRuntime().maxMemory() >> 20));
    try {
      long expected =
          TestEqualityDeleteResolverPerf.runWorstCase(
              table, rows, commits, updatePct, threads, report);
      TestEqualityDeleteResolverPerf.finish(table, expected, report, reportFile);
    } finally {
      if (!keep) {
        catalog.dropTable(identifier, true);
      }
    }
  }

  private static String env(String name, String defaultValue) {
    String value = System.getenv(name);
    return value == null || value.isEmpty() ? defaultValue : value;
  }
}
