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

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.iceberg.IcebergBuild;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.base.Splitter;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.json.JsonConverterConfig;
import org.apache.kafka.connect.storage.ConverterConfig;
import org.apache.kafka.connect.storage.ConverterType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class IcebergSinkConfig extends AbstractConfig {

  private static final Logger LOG = LoggerFactory.getLogger(IcebergSinkConfig.class.getName());

  public static final String INTERNAL_TRANSACTIONAL_SUFFIX_PROP =
      "iceberg.coordinator.transactional.suffix";
  private static final String ROUTE_REGEX = "route-regex";
  private static final String ID_COLUMNS = "id-columns";
  private static final String PARTITION_BY = "partition-by";
  private static final String COMMIT_BRANCH = "commit-branch";

  private static final String CATALOG_PROP_PREFIX = "iceberg.catalog.";
  private static final String HADOOP_PROP_PREFIX = "iceberg.hadoop.";
  private static final String KAFKA_PROP_PREFIX = "iceberg.kafka.";
  private static final String TABLE_PROP_PREFIX = "iceberg.table.";
  private static final String AUTO_CREATE_PROP_PREFIX = "iceberg.tables.auto-create-props.";
  private static final String WRITE_PROP_PREFIX = "iceberg.tables.write-props.";

  private static final String CATALOG_NAME_PROP = "iceberg.catalog";
  private static final String TABLES_PROP = "iceberg.tables";
  private static final String TABLES_DYNAMIC_PROP = "iceberg.tables.dynamic-enabled";
  private static final String TABLES_ROUTE_FIELD_PROP = "iceberg.tables.route-field";
  private static final String TABLES_ROUTE_FIELD_IS_REGEX_PROP =
      "iceberg.tables.route-field-is-regex";
  private static final String TABLES_ROUTE_FIELD_REGEX_REPLACEMENT_PROP =
      "iceberg.tables.route-field.replacement";
  private static final String TABLES_CDC_FIELD_PROP = "iceberg.tables.cdc-field";
  private static final String TABLES_UPSERT_MODE_ENABLED_PROP =
      "iceberg.tables.upsert-mode-enabled";
  private static final String TABLES_HARD_DELETE_ENABLED_PROP =
      "iceberg.tables.hard-delete-enabled";
  private static final String TABLES_HARD_DELETE_FIELD_PROP = "iceberg.tables.hard-delete-field";
  private static final String TABLES_DEFAULT_COMMIT_BRANCH = "iceberg.tables.default-commit-branch";
  private static final String TABLES_DEFAULT_ID_COLUMNS = "iceberg.tables.default-id-columns";
  private static final String TABLES_DEFAULT_PARTITION_BY = "iceberg.tables.default-partition-by";
  private static final String TABLES_AUTO_CREATE_ENABLED_PROP =
      "iceberg.tables.auto-create-enabled";
  private static final String TABLES_EVOLVE_SCHEMA_ENABLED_PROP =
      "iceberg.tables.evolve-schema-enabled";
  private static final String TABLES_SCHEMA_FORCE_OPTIONAL_PROP =
      "iceberg.tables.schema-force-optional";
  private static final String TABLES_SCHEMA_CASE_INSENSITIVE_PROP =
      "iceberg.tables.schema-case-insensitive";
  private static final String TABLES_DEBEZIUM_TEMPORAL_TYPES_ENABLED_PROP =
      "iceberg.tables.debezium-temporal-types-enabled";
  private static final String TABLES_WRITER_CLOSE_THREADS_PROP =
      "iceberg.tables.writer-close-threads";
  private static final int TABLES_WRITER_CLOSE_THREADS_DEFAULT = 1;
  private static final String TABLES_UPSERT_KEY_ONLY_DELETES_PROP =
      "iceberg.tables.upsert-key-only-deletes";
  private static final String STATS_LOG_INTERVAL_MS_PROP = "iceberg.stats.log.interval-ms";
  private static final long STATS_LOG_INTERVAL_MS_DEFAULT = 60_000L;
  private static final String CONTROL_TOPIC_PROP = "iceberg.control.topic";
  private static final String CONTROL_GROUP_ID_PREFIX_PROP = "iceberg.control.group-id-prefix";
  private static final String COMMIT_INTERVAL_MS_PROP = "iceberg.control.commit.interval-ms";
  private static final int COMMIT_INTERVAL_MS_DEFAULT = 300_000;
  private static final String COMMIT_TIMEOUT_MS_PROP = "iceberg.control.commit.timeout-ms";
  private static final String COMMIT_PER_CYCLE_SNAPSHOTS_PROP =
      "iceberg.control.commit.per-cycle-snapshots";
  private static final int COMMIT_TIMEOUT_MS_DEFAULT = 30_000;
  private static final String COMMIT_THREADS_PROP = "iceberg.control.commit.threads";
  private static final String CONNECT_GROUP_ID_PROP = "iceberg.connect.group-id";
  private static final String TRANSACTIONAL_PREFIX_PROP =
      "iceberg.coordinator.transactional.prefix";
  private static final String HADOOP_CONF_DIR_PROP = "iceberg.hadoop-conf-dir";

  private static final String NAME_PROP = "name";
  private static final String TASK_ID = "task.id";
  private static final String BOOTSTRAP_SERVERS_PROP = "bootstrap.servers";

  private static final String DEFAULT_CATALOG_NAME = "iceberg";
  private static final String DEFAULT_CONTROL_TOPIC = "control-iceberg";
  public static final String DEFAULT_CONTROL_GROUP_PREFIX = "cg-control-";

  public static final int SCHEMA_UPDATE_RETRIES = 2; // 3 total attempts
  public static final int CREATE_TABLE_RETRIES = 2; // 3 total attempts

  private static final String TABLES_COMPACTION_ENABLED_PROP = "iceberg.tables.compaction.enabled";
  private static final String TABLES_COMPACTION_TARGET_FILE_SIZE_BYTES_PROP =
      "iceberg.tables.compaction.target-file-size-bytes";
  private static final long TABLES_COMPACTION_TARGET_FILE_SIZE_BYTES_DEFAULT =
      128L * 1024 * 1024; // 128 MB
  private static final String TABLES_COMPACTION_MIN_SMALL_FILES_PROP =
      "iceberg.tables.compaction.min-small-files";
  private static final int TABLES_COMPACTION_MIN_SMALL_FILES_DEFAULT = 5;
  private static final String TABLES_COMPACTION_MAX_FILES_PER_RUN_PROP =
      "iceberg.tables.compaction.max-files-per-run";
  private static final int TABLES_COMPACTION_MAX_FILES_PER_RUN_DEFAULT = 100;
  private static final String TABLES_COMPACTION_COMMIT_THRESHOLD_PROP =
      "iceberg.tables.compaction.commit-threshold";
  private static final int TABLES_COMPACTION_COMMIT_THRESHOLD_DEFAULT = 5;
  private static final String TABLES_COMPACTION_EXPIRE_SNAPSHOTS_PROP =
      "iceberg.tables.compaction.expire-snapshots";
  private static final String TABLES_COMPACTION_EXPIRE_ASYNC_PROP =
      "iceberg.tables.compaction.expire-async";
  private static final String TABLES_COMPACTION_RETAIN_LAST_PROP =
      "iceberg.tables.compaction.retain-last";
  private static final int TABLES_COMPACTION_RETAIN_LAST_DEFAULT = 1;
  private static final String TABLES_COMPACTION_EQUALITY_DELETE_RECORD_THRESHOLD_PROP =
      "iceberg.tables.compaction.equality-delete-record-threshold";
  private static final long TABLES_COMPACTION_EQUALITY_DELETE_RECORD_THRESHOLD_DEFAULT = 50_000L;
  private static final String TABLES_COMPACTION_DELETE_FILE_THRESHOLD_PROP =
      "iceberg.tables.compaction.delete-file-threshold";
  private static final int TABLES_COMPACTION_DELETE_FILE_THRESHOLD_DEFAULT = 1_000;
  private static final String TABLES_COMPACTION_MAX_REWRITE_BYTES_PROP =
      "iceberg.tables.compaction.max-rewrite-bytes";
  private static final String TABLES_COMPACTION_THREADS_PROP = "iceberg.tables.compaction.threads";
  private static final String TABLES_EQ_DELETE_RESOLVER_ENABLED_PROP =
      "iceberg.tables.equality-delete-resolver.enabled";
  private static final String TABLES_EQ_DELETE_RESOLVER_THREADS_PROP =
      "iceberg.tables.equality-delete-resolver.threads";
  private static final String TABLES_EQ_DELETE_RESOLVER_BRANCH_PROP =
      "iceberg.tables.equality-delete-resolver.branch";
  private static final String TABLES_EQ_DELETE_RESOLVER_KEY_CACHE_BYTES_PROP =
      "iceberg.tables.equality-delete-resolver.key-cache-bytes";
  private static final String TABLES_EQ_DELETE_RESOLVER_COMPOSITE_LONG_KEYS_PROP =
      "iceberg.tables.equality-delete-resolver.composite-long-keys";
  private static final String TABLES_EQ_DELETE_RESOLVER_DISTRIBUTED_PROP =
      "iceberg.tables.equality-delete-resolver.distributed";
  private static final String TABLES_EQ_DELETE_RESOLVER_DISTRIBUTED_TIMEOUT_MS_PROP =
      "iceberg.tables.equality-delete-resolver.distributed.timeout-ms";
  private static final String TABLES_EQ_DELETE_RESOLVER_DISTRIBUTED_THREADS_PROP =
      "iceberg.tables.equality-delete-resolver.distributed.threads";
  private static final String TABLES_EQ_DELETE_RESOLVER_DISTRIBUTED_ACK_TIMEOUT_MS_PROP =
      "iceberg.tables.equality-delete-resolver.distributed.ack-timeout-ms";
  private static final String TABLES_EQ_DELETE_RESOLVER_DISTRIBUTED_KEY_CACHE_BYTES_PROP =
      "iceberg.tables.equality-delete-resolver.distributed.key-cache-bytes";
  private static final int TABLES_COMPACTION_THREADS_DEFAULT = 1;

  private static final String COORDINATOR_EXECUTOR_KEEP_ALIVE_TIMEOUT_MS =
      "iceberg.coordinator-executor-keep-alive-timeout-ms";

  @VisibleForTesting static final String COMMA_NO_PARENS_REGEX = ",(?![^()]*+\\))";

  public static final ConfigDef CONFIG_DEF = newConfigDef();

  public static String version() {
    return IcebergBuild.version();
  }

  private static ConfigDef newConfigDef() {
    ConfigDef configDef = new ConfigDef();
    configDef.define(
        TABLES_PROP,
        ConfigDef.Type.LIST,
        null,
        Importance.HIGH,
        "Comma-delimited list of destination tables");
    configDef.define(
        TABLES_DYNAMIC_PROP,
        ConfigDef.Type.BOOLEAN,
        false,
        Importance.MEDIUM,
        "Enable dynamic routing to tables based on a record value");
    configDef.define(
        TABLES_ROUTE_FIELD_PROP,
        ConfigDef.Type.STRING,
        null,
        Importance.MEDIUM,
        "Source record field for routing records to tables");
    configDef.define(
        TABLES_ROUTE_FIELD_IS_REGEX_PROP,
        ConfigDef.Type.BOOLEAN,
        false,
        Importance.MEDIUM,
        "If true, the route field value is treated as a regex matched against the record topic");
    configDef.define(
        TABLES_ROUTE_FIELD_REGEX_REPLACEMENT_PROP,
        ConfigDef.Type.STRING,
        null,
        Importance.MEDIUM,
        "Replacement string used with the route field regex to produce the table name");
    configDef.define(
        TABLES_CDC_FIELD_PROP,
        ConfigDef.Type.STRING,
        null,
        Importance.MEDIUM,
        "Source record field containing the CDC operation type (e.g. I, U, D)");
    configDef.define(
        TABLES_UPSERT_MODE_ENABLED_PROP,
        ConfigDef.Type.BOOLEAN,
        false,
        Importance.MEDIUM,
        "Set to true to treat all records as upserts (UPDATE operations)");
    configDef.define(
        TABLES_HARD_DELETE_ENABLED_PROP,
        ConfigDef.Type.BOOLEAN,
        false,
        Importance.MEDIUM,
        "Set to true to treat records with the hard-delete field set to true as deletes");
    configDef.define(
        TABLES_HARD_DELETE_FIELD_PROP,
        ConfigDef.Type.STRING,
        "__deleted",
        Importance.MEDIUM,
        "Record field name that indicates a delete when its value is true");
    configDef.define(
        TABLES_DEFAULT_COMMIT_BRANCH,
        ConfigDef.Type.STRING,
        null,
        Importance.MEDIUM,
        "Default branch for commits");
    configDef.define(
        TABLES_DEFAULT_ID_COLUMNS,
        ConfigDef.Type.STRING,
        null,
        Importance.MEDIUM,
        "Default ID columns for tables, comma-separated");
    configDef.define(
        TABLES_DEFAULT_PARTITION_BY,
        ConfigDef.Type.STRING,
        null,
        Importance.MEDIUM,
        "Default partition spec to use when creating tables, comma-separated");
    configDef.define(
        TABLES_AUTO_CREATE_ENABLED_PROP,
        ConfigDef.Type.BOOLEAN,
        false,
        Importance.MEDIUM,
        "Set to true to automatically create destination tables, false otherwise");
    configDef.define(
        TABLES_SCHEMA_FORCE_OPTIONAL_PROP,
        ConfigDef.Type.BOOLEAN,
        false,
        Importance.MEDIUM,
        "Set to true to set columns as optional during table create and evolution, false to respect schema");
    configDef.define(
        TABLES_DEBEZIUM_TEMPORAL_TYPES_ENABLED_PROP,
        ConfigDef.Type.BOOLEAN,
        false,
        Importance.MEDIUM,
        "Set to true to create timestamp, timestamptz and date columns for Debezium temporal "
            + "types (io.debezium.time.ZonedTimestamp, Timestamp, MicroTimestamp, NanoTimestamp, "
            + "Date) when creating tables or adding columns, false to keep them as string/long/int");
    configDef.define(
        TABLES_SCHEMA_CASE_INSENSITIVE_PROP,
        ConfigDef.Type.BOOLEAN,
        false,
        Importance.MEDIUM,
        "Set to true to look up table columns by case-insensitive name, false for case-sensitive");
    configDef.define(
        TABLES_EVOLVE_SCHEMA_ENABLED_PROP,
        ConfigDef.Type.BOOLEAN,
        false,
        Importance.MEDIUM,
        "Set to true to add any missing record fields to the table schema, false otherwise");
    configDef.define(
        TABLES_WRITER_CLOSE_THREADS_PROP,
        ConfigDef.Type.INT,
        TABLES_WRITER_CLOSE_THREADS_DEFAULT,
        ConfigDef.Range.atLeast(1),
        Importance.LOW,
        "Threads used to close the per-partition writers of a partitioned upsert/CDC table, "
            + "default is 1 (serial). Each close is a final object store upload, so a value above 1 "
            + "shortens commits and task stops for tables that write to many partitions");
    configDef.define(
        TABLES_UPSERT_KEY_ONLY_DELETES_PROP,
        ConfigDef.Type.BOOLEAN,
        false,
        Importance.LOW,
        "Set to true to write the equality deletes of upsert/CDC updates and deletes with only "
            + "the id (equality) columns, false (default) to write the full row. Readers apply "
            + "both the same way; key-only delete files are smaller and cheaper to write");
    configDef.define(
        STATS_LOG_INTERVAL_MS_PROP,
        ConfigDef.Type.LONG,
        STATS_LOG_INTERVAL_MS_DEFAULT,
        ConfigDef.Range.atLeast(0),
        Importance.LOW,
        "Interval of the throttled INFO stats lines (task write path, file closes, control "
            + "topic), default 60000; 0 turns them off. Per-commit summary lines are not throttled");
    configDef.define(
        CATALOG_NAME_PROP,
        ConfigDef.Type.STRING,
        DEFAULT_CATALOG_NAME,
        Importance.MEDIUM,
        "Iceberg catalog name");
    configDef.define(
        CONTROL_TOPIC_PROP,
        ConfigDef.Type.STRING,
        DEFAULT_CONTROL_TOPIC,
        Importance.MEDIUM,
        "Name of the control topic");
    configDef.define(
        CONTROL_GROUP_ID_PREFIX_PROP,
        ConfigDef.Type.STRING,
        DEFAULT_CONTROL_GROUP_PREFIX,
        Importance.LOW,
        "Prefix of the control consumer group");
    configDef.define(
        CONNECT_GROUP_ID_PROP,
        ConfigDef.Type.STRING,
        null,
        Importance.LOW,
        "Name of the Connect consumer group, should not be set under normal conditions");
    configDef.define(
        COMMIT_INTERVAL_MS_PROP,
        ConfigDef.Type.INT,
        COMMIT_INTERVAL_MS_DEFAULT,
        Importance.MEDIUM,
        "Coordinator interval for performing Iceberg table commits, in millis");
    configDef.define(
        COMMIT_TIMEOUT_MS_PROP,
        ConfigDef.Type.INT,
        COMMIT_TIMEOUT_MS_DEFAULT,
        Importance.MEDIUM,
        "Coordinator time to wait for worker responses before committing, in millis");
    configDef.define(
        COMMIT_PER_CYCLE_SNAPSHOTS_PROP,
        ConfigDef.Type.BOOLEAN,
        false,
        Importance.LOW,
        "Commit files left from earlier commit cycles (a failed commit, answers after a timeout, a "
            + "replay after a coordinator restart) in their own snapshots, oldest first, before the "
            + "current cycle, so each cycle keeps its own sequence number and upsert deletes of a "
            + "newer cycle apply to an older cycle's rows; off commits them all in one snapshot");
    configDef.define(
        COMMIT_THREADS_PROP,
        ConfigDef.Type.INT,
        Runtime.getRuntime().availableProcessors() * 2,
        Importance.MEDIUM,
        "Coordinator threads to use for table commits, default is (cores * 2)");
    configDef.define(
        TRANSACTIONAL_PREFIX_PROP,
        ConfigDef.Type.STRING,
        null,
        Importance.LOW,
        "Optional prefix of the transactional id for the coordinator");
    configDef.define(
        HADOOP_CONF_DIR_PROP,
        ConfigDef.Type.STRING,
        null,
        Importance.MEDIUM,
        "If specified, Hadoop config files in this directory will be loaded");
    configDef.define(
        COORDINATOR_EXECUTOR_KEEP_ALIVE_TIMEOUT_MS,
        ConfigDef.Type.LONG,
        120000L,
        Importance.LOW,
        "config to control coordinator executor keep alive time");
    configDef.define(
        TABLES_COMPACTION_ENABLED_PROP,
        ConfigDef.Type.BOOLEAN,
        false,
        Importance.MEDIUM,
        "Set to true to enable lightweight compaction of small data files after commits");
    configDef.define(
        TABLES_COMPACTION_TARGET_FILE_SIZE_BYTES_PROP,
        ConfigDef.Type.LONG,
        TABLES_COMPACTION_TARGET_FILE_SIZE_BYTES_DEFAULT,
        Importance.MEDIUM,
        "Target file size in bytes for compaction. Files smaller than this are candidates for merging.");
    configDef.define(
        TABLES_COMPACTION_MIN_SMALL_FILES_PROP,
        ConfigDef.Type.INT,
        TABLES_COMPACTION_MIN_SMALL_FILES_DEFAULT,
        Importance.LOW,
        "Minimum number of small files required before triggering compaction");
    configDef.define(
        TABLES_COMPACTION_MAX_FILES_PER_RUN_PROP,
        ConfigDef.Type.INT,
        TABLES_COMPACTION_MAX_FILES_PER_RUN_DEFAULT,
        Importance.LOW,
        "Maximum number of small files to compact in a single run");
    configDef.define(
        TABLES_COMPACTION_COMMIT_THRESHOLD_PROP,
        ConfigDef.Type.INT,
        TABLES_COMPACTION_COMMIT_THRESHOLD_DEFAULT,
        Importance.LOW,
        "Number of Iceberg commits between compaction checks");
    configDef.define(
        TABLES_COMPACTION_EXPIRE_SNAPSHOTS_PROP,
        ConfigDef.Type.BOOLEAN,
        false,
        Importance.MEDIUM,
        "Set to true to expire old snapshots and delete unreferenced data files after compaction");
    configDef.define(
        TABLES_COMPACTION_EXPIRE_ASYNC_PROP,
        ConfigDef.Type.BOOLEAN,
        false,
        Importance.LOW,
        "Set to true to expire snapshots on a separate thread after the compaction rewrite, so "
            + "commits continue during expiry; the next compaction run is skipped while it is "
            + "still running. Default false expires on the coordinator thread and blocks commits");
    configDef.define(
        TABLES_COMPACTION_RETAIN_LAST_PROP,
        ConfigDef.Type.INT,
        TABLES_COMPACTION_RETAIN_LAST_DEFAULT,
        Importance.MEDIUM,
        "Number of most recent snapshots to retain when expiring snapshots after compaction");
    configDef.define(
        TABLES_COMPACTION_EQUALITY_DELETE_RECORD_THRESHOLD_PROP,
        ConfigDef.Type.LONG,
        TABLES_COMPACTION_EQUALITY_DELETE_RECORD_THRESHOLD_DEFAULT,
        ConfigDef.Range.atLeast(1),
        Importance.LOW,
        "Rewrite a data file regardless of its size once the equality-delete rows applied to it "
            + "reach this count");
    configDef.define(
        TABLES_COMPACTION_DELETE_FILE_THRESHOLD_PROP,
        ConfigDef.Type.INT,
        TABLES_COMPACTION_DELETE_FILE_THRESHOLD_DEFAULT,
        ConfigDef.Range.atLeast(1),
        Importance.LOW,
        "Rewrite a data file regardless of its size once the delete files applied to it reach "
            + "this count");
    configDef.define(
        TABLES_COMPACTION_MAX_REWRITE_BYTES_PROP,
        ConfigDef.Type.LONG,
        Long.MAX_VALUE,
        ConfigDef.Range.atLeast(1),
        Importance.LOW,
        "Maximum bytes of data files to rewrite in a single compaction run");
    configDef.define(
        TABLES_EQ_DELETE_RESOLVER_ENABLED_PROP,
        ConfigDef.Type.BOOLEAN,
        false,
        Importance.LOW,
        "Commit to the equality-delete-resolver branch, turn its equality deletes into position "
            + "deletes after every commit, then fast-forward the commit branch (main by default), "
            + "so readers never see an equality delete (BigQuery fails past 100k per data file)");
    configDef.define(
        TABLES_EQ_DELETE_RESOLVER_THREADS_PROP,
        ConfigDef.Type.INT,
        8,
        ConfigDef.Range.atLeast(1),
        Importance.LOW,
        "Threads the equality-delete resolver uses to scan data files' key columns");
    configDef.define(
        TABLES_EQ_DELETE_RESOLVER_KEY_CACHE_BYTES_PROP,
        ConfigDef.Type.LONG,
        1L << 30,
        ConfigDef.Range.atLeast(0),
        Importance.LOW,
        "Heap the equality-delete resolver may use to cache data files' key columns, so a later "
            + "resolve reads only files it has not seen; 0 disables");
    configDef.define(
        TABLES_EQ_DELETE_RESOLVER_COMPOSITE_LONG_KEYS_PROP,
        ConfigDef.Type.BOOLEAN,
        false,
        Importance.LOW,
        "Give equality keys of two or more integral columns (int, long, date, time, timestamp) "
            + "the equality-delete resolver's fast path: primitive key sets, cached key columns, "
            + "bounds pruning per key column, and a key-column cache that keeps a stable share "
            + "of a sweep larger than itself instead of thrashing");
    configDef.define(
        TABLES_EQ_DELETE_RESOLVER_DISTRIBUTED_PROP,
        ConfigDef.Type.BOOLEAN,
        false,
        Importance.LOW,
        "Spread the equality-delete resolver's compute over the tasks that answered the commit: "
            + "each resolves the Iceberg partitions of its shard on its own thread and returns a "
            + "delete manifest, and the coordinator commits them in one snapshot, computing "
            + "unanswered shards itself. Turn on only once every Connect worker runs a version "
            + "that knows the resolve control events; turn off and wait one commit before a "
            + "rollback");
    configDef.define(
        TABLES_EQ_DELETE_RESOLVER_DISTRIBUTED_TIMEOUT_MS_PROP,
        ConfigDef.Type.LONG,
        900_000L,
        ConfigDef.Range.atLeast(1),
        Importance.LOW,
        "How long the coordinator waits for the tasks' shards of a distributed resolve before it "
            + "computes the missing ones itself");
    configDef.define(
        TABLES_EQ_DELETE_RESOLVER_DISTRIBUTED_THREADS_PROP,
        ConfigDef.Type.INT,
        4,
        ConfigDef.Range.atLeast(1),
        Importance.LOW,
        "Threads each task uses to compute its shard of a distributed resolve");
    configDef.define(
        TABLES_EQ_DELETE_RESOLVER_DISTRIBUTED_ACK_TIMEOUT_MS_PROP,
        ConfigDef.Type.LONG,
        60_000L,
        ConfigDef.Range.atLeast(1),
        Importance.LOW,
        "How long the coordinator waits for a task to acknowledge its shards of a distributed "
            + "resolve before it computes them itself; a task restarted after it answered the "
            + "commit never acknowledges. At most distributed.timeout-ms");
    configDef.define(
        TABLES_EQ_DELETE_RESOLVER_DISTRIBUTED_KEY_CACHE_BYTES_PROP,
        ConfigDef.Type.LONG,
        256L * 1024 * 1024,
        ConfigDef.Range.atLeast(0),
        Importance.LOW,
        "Heap each task's distributed-resolve shard may use to cache data files' key columns; a "
            + "shard reads about 1/shards of the table, so this is per task, and a pod holds up to "
            + "its task count times this on top of the coordinator's key-cache-bytes; 0 disables");
    configDef.define(
        TABLES_EQ_DELETE_RESOLVER_BRANCH_PROP,
        ConfigDef.Type.STRING,
        "streamkap-ingest",
        Importance.LOW,
        "Branch the sink and the compactor commit to when the equality-delete resolver is enabled; "
            + "created from the commit branch head when missing");
    configDef.define(
        TABLES_COMPACTION_THREADS_PROP,
        ConfigDef.Type.INT,
        TABLES_COMPACTION_THREADS_DEFAULT,
        ConfigDef.Range.atLeast(1),
        Importance.LOW,
        "Threads used to rewrite file groups in a compaction run, default is 1 (serial, on the "
            + "coordinator thread). Groups are per partition, so a value above 1 shortens compaction "
            + "of tables that touch many partitions; each thread holds one group's writer and deletes");
    return configDef;
  }

  private final Map<String, String> originalProps;
  private final Map<String, String> catalogProps;
  private final Map<String, String> hadoopProps;
  private final Map<String, String> kafkaProps;
  private final Map<String, String> autoCreateProps;
  private final Map<String, String> writeProps;
  // the coordinator commits tables on parallel committer threads, all reading this cache
  private final Map<String, TableSinkConfig> tableConfigMap = Maps.newConcurrentMap();
  private final JsonConverter jsonConverter;

  public IcebergSinkConfig(Map<String, String> originalProps) {
    super(CONFIG_DEF, originalProps);
    this.originalProps = originalProps;

    this.catalogProps = PropertyUtil.propertiesWithPrefix(originalProps, CATALOG_PROP_PREFIX);
    this.hadoopProps = PropertyUtil.propertiesWithPrefix(originalProps, HADOOP_PROP_PREFIX);

    this.kafkaProps = Maps.newHashMap(loadWorkerProps());
    kafkaProps.putAll(PropertyUtil.propertiesWithPrefix(originalProps, KAFKA_PROP_PREFIX));

    this.autoCreateProps =
        PropertyUtil.propertiesWithPrefix(originalProps, AUTO_CREATE_PROP_PREFIX);
    this.writeProps = PropertyUtil.propertiesWithPrefix(originalProps, WRITE_PROP_PREFIX);

    this.jsonConverter = new JsonConverter();
    jsonConverter.configure(
        ImmutableMap.of(
            JsonConverterConfig.SCHEMAS_ENABLE_CONFIG,
            false,
            ConverterConfig.TYPE_CONFIG,
            ConverterType.VALUE.getName()));

    validate();
  }

  private void validate() {
    checkState(!catalogProps().isEmpty(), "Must specify Iceberg catalog properties");
    if (tables() != null) {
      checkState(!dynamicTablesEnabled(), "Cannot specify both static and dynamic table names");
    } else if (dynamicTablesEnabled()) {
      checkState(
          tablesRouteField() != null, "Must specify a route field if using dynamic table names");
    } else {
      throw new ConfigException("Must specify table name(s)");
    }

    if (tablesRouteFieldIsRegex()) {
      checkState(
          tablesRouteFieldRegexReplacement() != null,
          "Must specify a replacement string when using regex route field");
    }
  }

  private void checkState(boolean condition, String msg) {
    if (!condition) {
      throw new ConfigException(msg);
    }
  }

  public String connectorName() {
    return originalProps.get(NAME_PROP);
  }

  public String taskId() {
    return originalProps.get(TASK_ID);
  }

  public String transactionalSuffix() {
    // this is for internal use and is not part of the config definition...
    return originalProps.get(INTERNAL_TRANSACTIONAL_SUFFIX_PROP);
  }

  public Map<String, String> catalogProps() {
    return catalogProps;
  }

  public Map<String, String> hadoopProps() {
    return hadoopProps;
  }

  public Map<String, String> kafkaProps() {
    return kafkaProps;
  }

  public Map<String, String> autoCreateProps() {
    return autoCreateProps;
  }

  public Map<String, String> writeProps() {
    return writeProps;
  }

  public String catalogName() {
    return getString(CATALOG_NAME_PROP);
  }

  public List<String> tables() {
    return getList(TABLES_PROP);
  }

  public boolean dynamicTablesEnabled() {
    return getBoolean(TABLES_DYNAMIC_PROP);
  }

  public String tablesRouteField() {
    return getString(TABLES_ROUTE_FIELD_PROP);
  }

  public boolean tablesRouteFieldIsRegex() {
    return getBoolean(TABLES_ROUTE_FIELD_IS_REGEX_PROP);
  }

  public String tablesRouteFieldRegexReplacement() {
    return getString(TABLES_ROUTE_FIELD_REGEX_REPLACEMENT_PROP);
  }

  public String tablesCdcField() {
    return getString(TABLES_CDC_FIELD_PROP);
  }

  public boolean upsertModeEnabled() {
    return getBoolean(TABLES_UPSERT_MODE_ENABLED_PROP);
  }

  public boolean hardDeleteEnabled() {
    return getBoolean(TABLES_HARD_DELETE_ENABLED_PROP);
  }

  public String hardDeleteField() {
    return getString(TABLES_HARD_DELETE_FIELD_PROP);
  }

  public String tablesDefaultCommitBranch() {
    return getString(TABLES_DEFAULT_COMMIT_BRANCH);
  }

  public String tablesDefaultIdColumns() {
    return getString(TABLES_DEFAULT_ID_COLUMNS);
  }

  public String tablesDefaultPartitionBy() {
    return getString(TABLES_DEFAULT_PARTITION_BY);
  }

  public long keepAliveTimeoutInMs() {
    return getLong(COORDINATOR_EXECUTOR_KEEP_ALIVE_TIMEOUT_MS);
  }

  public TableSinkConfig tableConfig(String tableName) {
    return tableConfigMap.computeIfAbsent(
        tableName,
        notUsed -> {
          Map<String, String> tableConfig =
              PropertyUtil.propertiesWithPrefix(originalProps, TABLE_PROP_PREFIX + tableName + ".");

          String routeRegexStr = tableConfig.get(ROUTE_REGEX);
          Pattern routeRegex = routeRegexStr == null ? null : Pattern.compile(routeRegexStr);

          String idColumnsStr = tableConfig.getOrDefault(ID_COLUMNS, tablesDefaultIdColumns());
          List<String> idColumns = stringToList(idColumnsStr, ",");

          String partitionByStr =
              tableConfig.getOrDefault(PARTITION_BY, tablesDefaultPartitionBy());
          List<String> partitionBy = stringToList(partitionByStr, COMMA_NO_PARENS_REGEX);

          String commitBranch =
              tableConfig.getOrDefault(COMMIT_BRANCH, tablesDefaultCommitBranch());

          return new TableSinkConfig(
              routeRegex,
              idColumns,
              partitionBy,
              commitBranch,
              tableConfig.containsKey(PARTITION_BY));
        });
  }

  @VisibleForTesting
  static List<String> stringToList(String value, String regex) {
    if (value == null || value.isEmpty()) {
      return ImmutableList.of();
    }

    return Arrays.stream(value.split(regex)).map(String::trim).collect(Collectors.toList());
  }

  public String controlTopic() {
    return getString(CONTROL_TOPIC_PROP);
  }

  public String controlGroupIdPrefix() {
    return getString(CONTROL_GROUP_ID_PREFIX_PROP);
  }

  public String connectGroupId() {
    String result = getString(CONNECT_GROUP_ID_PROP);
    if (result != null) {
      return result;
    }

    String connectorName = connectorName();
    Preconditions.checkNotNull(connectorName, "Connector name cannot be null");
    return "connect-" + connectorName;
  }

  public int commitIntervalMs() {
    return getInt(COMMIT_INTERVAL_MS_PROP);
  }

  public int commitTimeoutMs() {
    return getInt(COMMIT_TIMEOUT_MS_PROP);
  }

  public boolean commitPerCycleSnapshots() {
    return getBoolean(COMMIT_PER_CYCLE_SNAPSHOTS_PROP);
  }

  public int commitThreads() {
    return getInt(COMMIT_THREADS_PROP);
  }

  public String transactionalPrefix() {
    String result = getString(TRANSACTIONAL_PREFIX_PROP);
    if (result != null) {
      return result;
    }

    return "";
  }

  public String hadoopConfDir() {
    return getString(HADOOP_CONF_DIR_PROP);
  }

  public boolean autoCreateEnabled() {
    return getBoolean(TABLES_AUTO_CREATE_ENABLED_PROP);
  }

  public boolean evolveSchemaEnabled() {
    return getBoolean(TABLES_EVOLVE_SCHEMA_ENABLED_PROP);
  }

  public boolean schemaForceOptional() {
    return getBoolean(TABLES_SCHEMA_FORCE_OPTIONAL_PROP);
  }

  public boolean debeziumTemporalTypesEnabled() {
    return getBoolean(TABLES_DEBEZIUM_TEMPORAL_TYPES_ENABLED_PROP);
  }

  public boolean schemaCaseInsensitive() {
    return getBoolean(TABLES_SCHEMA_CASE_INSENSITIVE_PROP);
  }

  public int writerCloseThreads() {
    return getInt(TABLES_WRITER_CLOSE_THREADS_PROP);
  }

  public long statsLogIntervalMs() {
    return getLong(STATS_LOG_INTERVAL_MS_PROP);
  }

  public boolean upsertKeyOnlyDeletes() {
    return getBoolean(TABLES_UPSERT_KEY_ONLY_DELETES_PROP);
  }

  public boolean compactionEnabled() {
    return getBoolean(TABLES_COMPACTION_ENABLED_PROP);
  }

  public long compactionTargetFileSizeBytes() {
    return getLong(TABLES_COMPACTION_TARGET_FILE_SIZE_BYTES_PROP);
  }

  public int compactionMinSmallFiles() {
    return getInt(TABLES_COMPACTION_MIN_SMALL_FILES_PROP);
  }

  public int compactionMaxFilesPerRun() {
    return getInt(TABLES_COMPACTION_MAX_FILES_PER_RUN_PROP);
  }

  public int compactionCommitThreshold() {
    return getInt(TABLES_COMPACTION_COMMIT_THRESHOLD_PROP);
  }

  public boolean compactionExpireSnapshots() {
    return getBoolean(TABLES_COMPACTION_EXPIRE_SNAPSHOTS_PROP);
  }

  public boolean compactionExpireAsync() {
    return getBoolean(TABLES_COMPACTION_EXPIRE_ASYNC_PROP);
  }

  public int compactionRetainLast() {
    return getInt(TABLES_COMPACTION_RETAIN_LAST_PROP);
  }

  public long compactionEqualityDeleteRecordThreshold() {
    return getLong(TABLES_COMPACTION_EQUALITY_DELETE_RECORD_THRESHOLD_PROP);
  }

  public int compactionDeleteFileThreshold() {
    return getInt(TABLES_COMPACTION_DELETE_FILE_THRESHOLD_PROP);
  }

  public long compactionMaxRewriteBytes() {
    return getLong(TABLES_COMPACTION_MAX_REWRITE_BYTES_PROP);
  }

  public int compactionThreads() {
    return getInt(TABLES_COMPACTION_THREADS_PROP);
  }

  public boolean equalityDeleteResolverEnabled() {
    return getBoolean(TABLES_EQ_DELETE_RESOLVER_ENABLED_PROP);
  }

  public int equalityDeleteResolverThreads() {
    return getInt(TABLES_EQ_DELETE_RESOLVER_THREADS_PROP);
  }

  public long equalityDeleteResolverKeyCacheBytes() {
    return getLong(TABLES_EQ_DELETE_RESOLVER_KEY_CACHE_BYTES_PROP);
  }

  public boolean equalityDeleteResolverCompositeLongKeys() {
    return getBoolean(TABLES_EQ_DELETE_RESOLVER_COMPOSITE_LONG_KEYS_PROP);
  }

  public boolean equalityDeleteResolverDistributed() {
    return getBoolean(TABLES_EQ_DELETE_RESOLVER_DISTRIBUTED_PROP);
  }

  public long equalityDeleteResolverDistributedTimeoutMs() {
    return getLong(TABLES_EQ_DELETE_RESOLVER_DISTRIBUTED_TIMEOUT_MS_PROP);
  }

  public int equalityDeleteResolverDistributedThreads() {
    return getInt(TABLES_EQ_DELETE_RESOLVER_DISTRIBUTED_THREADS_PROP);
  }

  public long equalityDeleteResolverDistributedAckTimeoutMs() {
    return getLong(TABLES_EQ_DELETE_RESOLVER_DISTRIBUTED_ACK_TIMEOUT_MS_PROP);
  }

  public long equalityDeleteResolverDistributedKeyCacheBytes() {
    return getLong(TABLES_EQ_DELETE_RESOLVER_DISTRIBUTED_KEY_CACHE_BYTES_PROP);
  }

  public String equalityDeleteResolverBranch() {
    return getString(TABLES_EQ_DELETE_RESOLVER_BRANCH_PROP);
  }

  public JsonConverter jsonConverter() {
    return jsonConverter;
  }

  @VisibleForTesting
  static boolean checkClassName(String className) {
    return (className.matches(".*\\.ConnectDistributed.*")
        || className.matches(".*\\.ConnectStandalone.*"));
  }

  /**
   * This method attempts to load the Kafka Connect worker properties, which are not exposed to
   * connectors. It does this by parsing the Java command used to launch the worker, extracting the
   * name of the properties file, and then loading the file. <br>
   * The sink uses these properties, if available, when initializing its internal Kafka clients. By
   * doing this, Kafka-related properties only need to be set in the worker properties and do not
   * need to be duplicated in the sink config. <br>
   * If the worker properties cannot be loaded, then Kafka-related properties must be set via the
   * `iceberg.kafka.*` sink configs.
   *
   * @return The Kafka Connect worker properties
   */
  private Map<String, String> loadWorkerProps() {
    String javaCmd = System.getProperty("sun.java.command");
    if (javaCmd != null && !javaCmd.isEmpty()) {
      List<String> args = Splitter.on(' ').splitToList(javaCmd);
      if (args.size() > 1 && checkClassName(args.get(0))) {
        Properties result = new Properties();
        try (InputStream in = Files.newInputStream(Paths.get(args.get(1)))) {
          result.load(in);
          // sanity check that this is the config we want
          if (result.containsKey(BOOTSTRAP_SERVERS_PROP)) {
            return Maps.fromProperties(result);
          }
        } catch (Exception e) {
          // NO-OP
        }
      }
    }
    LOG.info(
        "Worker properties not loaded, using only {}* properties for Kafka clients",
        KAFKA_PROP_PREFIX);
    return ImmutableMap.of();
  }
}
