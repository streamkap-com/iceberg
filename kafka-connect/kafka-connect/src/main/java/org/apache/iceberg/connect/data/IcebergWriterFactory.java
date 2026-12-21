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

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.connect.TableSinkConfig;
import org.apache.iceberg.connect.events.TableReference;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types.StructType;
import org.apache.iceberg.util.Tasks;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class IcebergWriterFactory {

  private static final Logger LOG = LoggerFactory.getLogger(IcebergWriterFactory.class);

  private final Catalog catalog;
  private final IcebergSinkConfig config;
  // tables whose layout this task already logged; a replaced table has a new UUID and logs again
  private final Set<UUID> loggedTables = Sets.newConcurrentHashSet();

  private final TaskStats stats;

  IcebergWriterFactory(Catalog catalog, IcebergSinkConfig config) {
    this(catalog, config, TaskStats.DISABLED);
  }

  IcebergWriterFactory(Catalog catalog, IcebergSinkConfig config, TaskStats stats) {
    this.catalog = catalog;
    this.config = config;
    this.stats = stats;
  }

  RecordWriter createWriter(String tableName, SinkRecord sample, boolean ignoreMissingTable) {
    TableIdentifier identifier = TableIdentifier.parse(tableName);
    Table table;
    try {
      table = catalog.loadTable(identifier);
    } catch (NoSuchTableException nst) {
      if (config.autoCreateEnabled()) {
        table = autoCreateTable(tableName, sample);
      } else if (ignoreMissingTable) {
        return new NoOpWriter();
      } else {
        throw nst;
      }
    }

    UUID tableUuid = table.uuid();
    if (tableUuid == null || loggedTables.add(tableUuid)) {
      LOG.info("Writing to table {}: {}", identifier, describe(table));
    }
    if (tableUuid == null) {
      LOG.warn(
          "Table {} does not have a UUID, this may cause issues with commit coordination on table replace",
          identifier);
    }
    TableReference tableReference = TableReference.of(catalog.name(), identifier, tableUuid);

    List<String> keyFieldNames = extractKeyFieldsFromRecord(sample);
    return new IcebergWriter(table, tableReference, config, keyFieldNames, stats);
  }

  @VisibleForTesting
  static List<String> extractKeyFieldsFromRecord(SinkRecord record) {
    if (record.keySchema() != null && record.keySchema().fields() != null) {
      return record.keySchema().fields().stream().map(Field::name).collect(Collectors.toList());
    }
    return Collections.emptyList();
  }

  @VisibleForTesting
  Table autoCreateTable(String tableName, SinkRecord sample) {
    StructType structType;
    if (sample.valueSchema() == null) {
      Type type = SchemaUtils.inferIcebergType(sample.value(), config);
      if (type == null) {
        throw new DataException("Unable to create table from empty object");
      }
      structType = type.asStructType();
    } else {
      structType = SchemaUtils.toIcebergType(sample.valueSchema(), config).asStructType();
    }

    org.apache.iceberg.Schema schema = new org.apache.iceberg.Schema(structType.fields());
    TableIdentifier identifier = TableIdentifier.parse(tableName);

    createNamespaceIfNotExist(catalog, identifier.namespace());

    PartitionSpec partitionSpec = partitionSpec(tableName, identifier, schema);
    AtomicReference<Table> result = new AtomicReference<>();
    Tasks.range(1)
        .retry(IcebergSinkConfig.CREATE_TABLE_RETRIES)
        .run(
            notUsed -> {
              try {
                result.set(
                    catalog.createTable(
                        identifier, schema, partitionSpec, config.autoCreateProps()));
                LOG.info(
                    "Created table {}: {}, properties {}",
                    identifier,
                    describe(result.get()),
                    config.autoCreateProps());
              } catch (AlreadyExistsException e) {
                LOG.info("Table {} was created concurrently, loading it", identifier, e);
                result.set(catalog.loadTable(identifier));
              } catch (NoSuchNamespaceException e) {
                // Some REST catalogs (e.g. Polaris) reject createTable if the namespace
                // doesn't exist, even though createNamespaceIfNotExist was already called.
                // Retry namespace creation with explicit existence check, then rethrow
                // so the Tasks retry loop attempts createTable again.
                LOG.warn(
                    "Namespace {} does not exist when creating table {}, retrying namespace creation",
                    identifier.namespace(),
                    identifier,
                    e);
                ensureNamespaceExists(catalog, identifier.namespace());
                throw e;
              }
            });
    return result.get();
  }

  /** One-line table layout for DDL logs: the facts that decide how the sink writes. */
  static String describe(Table table) {
    if (table == null) {
      return "unknown";
    }
    try {
      return describeLayout(table);
    } catch (RuntimeException e) {
      // a log line must never fail a write
      return "layout unavailable (" + e + ")";
    }
  }

  private static String describeLayout(Table table) {
    String formatVersion;
    try {
      formatVersion = String.valueOf(TableUtil.formatVersion(table));
    } catch (RuntimeException e) {
      formatVersion = "unknown";
    }
    String spec =
        table.spec().isUnpartitioned()
            ? "unpartitioned"
            : table.spec().fields().stream()
                .map(f -> f.transform() + "(" + table.schema().findColumnName(f.sourceId()) + ")")
                .collect(Collectors.joining(", ", "[", "]"));
    return String.format(
        Locale.ROOT,
        "uuid %s, format v%s, partition spec %s, identifier fields %s, %d columns, location %s",
        table.uuid(),
        formatVersion,
        spec,
        table.schema().identifierFieldNames(),
        table.schema().columns().size(),
        table.location());
  }

  /**
   * Builds the partition spec for a new table.
   *
   * <p>A spec set for this table with its own {@code partition-by} must apply, so any failure is
   * rethrown and fails the task rather than silently creating an unpartitioned table.
   *
   * <p>A spec from {@code default-partition-by} applies to every table, so a table that does not
   * have one of the referenced columns is created unpartitioned (logged). If the columns exist but
   * the spec still cannot be built (e.g. {@code day()} on a string or long column), the failure is
   * rethrown.
   */
  private PartitionSpec partitionSpec(
      String tableName, TableIdentifier identifier, org.apache.iceberg.Schema schema) {
    TableSinkConfig tableConfig = config.tableConfig(tableName);
    List<String> partitionBy = tableConfig.partitionBy();
    if (partitionBy == null || partitionBy.isEmpty()) {
      return PartitionSpec.unpartitioned();
    }

    if (!tableConfig.partitionByExplicit()) {
      List<String> missing =
          SchemaUtils.partitionSourceColumns(partitionBy).stream()
              .filter(column -> schema.findField(column) == null)
              .collect(Collectors.toList());
      if (!missing.isEmpty()) {
        LOG.warn(
            "Default partition spec {} references columns {} that table {} does not have, "
                + "table will be unpartitioned",
            partitionBy,
            missing,
            identifier);
        return PartitionSpec.unpartitioned();
      }
    }

    try {
      return SchemaUtils.createPartitionSpec(schema, partitionBy);
    } catch (RuntimeException e) {
      throw new DataException(
          String.format(
              Locale.ROOT,
              "Unable to create %s partition spec %s for table %s: %s",
              tableConfig.partitionByExplicit() ? "table" : "default",
              partitionBy,
              identifier,
              e.getMessage()),
          e);
    }
  }

  /**
   * Ensures a namespace exists by checking existence and creating if missing. This is the safe
   * fallback for REST catalogs like Polaris that may reject blind create-if-not-exists calls.
   */
  @VisibleForTesting
  static void ensureNamespaceExists(Catalog catalog, Namespace identifierNamespace) {
    if (!(catalog instanceof SupportsNamespaces)) {
      return;
    }

    SupportsNamespaces nsCatalog = (SupportsNamespaces) catalog;
    String[] levels = identifierNamespace.levels();
    for (int index = 0; index < levels.length; index++) {
      Namespace namespace = Namespace.of(Arrays.copyOfRange(levels, 0, index + 1));
      try {
        if (!nsCatalog.namespaceExists(namespace)) {
          LOG.info("Creating namespace {}", namespace);
          nsCatalog.createNamespace(namespace);
        }
      } catch (AlreadyExistsException ex) {
        // Race condition — another task created it between exists check and create
      } catch (ForbiddenException ex) {
        LOG.warn(
            "Insufficient permissions to create namespace {}. "
                + "If the namespace already exists, this is safe to ignore. "
                + "Otherwise, table creation will fail.",
            namespace,
            ex);
      } catch (Exception ex) {
        LOG.error("Failed to create namespace {}", namespace, ex);
        throw ex;
      }
    }
  }

  @VisibleForTesting
  static void createNamespaceIfNotExist(Catalog catalog, Namespace identifierNamespace) {
    if (!(catalog instanceof SupportsNamespaces)) {
      return;
    }

    SupportsNamespaces nsCatalog = (SupportsNamespaces) catalog;
    String[] levels = identifierNamespace.levels();
    for (int index = 0; index < levels.length; index++) {
      Namespace namespace = Namespace.of(Arrays.copyOfRange(levels, 0, index + 1));
      try {
        nsCatalog.createNamespace(namespace);
      } catch (AlreadyExistsException | ForbiddenException ex) {
        // Ignoring the error as forcefully creating the namespace even if it exists
        // to avoid double namespaceExists() check.
      } catch (NoSuchNamespaceException ex) {
        // Some REST catalogs (e.g. Polaris, Tabular) return 404 when creating a namespace
        // if the parent namespace doesn't exist. Fall back to checking existence and creating
        // with explicit parent validation.
        LOG.warn("Failed to create namespace {} directly, attempting fallback", namespace, ex);
        try {
          if (!nsCatalog.namespaceExists(namespace)) {
            nsCatalog.createNamespace(namespace);
          }
        } catch (Exception fallbackEx) {
          LOG.warn("Fallback namespace creation also failed for {}", namespace, fallbackEx);
        }
      }
    }
  }
}
