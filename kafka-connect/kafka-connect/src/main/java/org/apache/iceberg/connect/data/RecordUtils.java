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

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.connect.events.TableReference;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.FileWriterFactory;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.io.TaskWriter;
import org.apache.iceberg.io.UnpartitionedWriter;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.base.Splitter;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.relocated.com.google.common.primitives.Ints;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Struct;

class RecordUtils {

  @SuppressWarnings("unchecked")
  static Object extractFromRecordValue(Object recordValue, String fieldName) {
    List<String> fields = Splitter.on('.').splitToList(fieldName);
    if (recordValue instanceof Struct) {
      return valueFromStruct((Struct) recordValue, fields);
    } else if (recordValue instanceof Map) {
      return valueFromMap((Map<String, ?>) recordValue, fields);
    } else {
      throw new UnsupportedOperationException(
          "Cannot extract value from type: " + recordValue.getClass().getName());
    }
  }

  private static Object valueFromStruct(Struct parent, List<String> fields) {
    Struct struct = parent;
    for (int idx = 0; idx < fields.size() - 1; idx++) {
      Object value = fieldValueFromStruct(struct, fields.get(idx));
      if (value == null) {
        return null;
      }
      Preconditions.checkState(value instanceof Struct, "Expected a struct type");
      struct = (Struct) value;
    }
    return fieldValueFromStruct(struct, fields.get(fields.size() - 1));
  }

  private static Object fieldValueFromStruct(Struct struct, String fieldName) {
    Field structField = struct.schema().field(fieldName);
    if (structField == null) {
      return null;
    }
    return struct.get(structField);
  }

  @SuppressWarnings("unchecked")
  private static Object valueFromMap(Map<String, ?> parent, List<String> fields) {
    Map<String, ?> map = parent;
    for (int idx = 0; idx < fields.size() - 1; idx++) {
      Object value = map.get(fields.get(idx));
      if (value == null) {
        return null;
      }
      Preconditions.checkState(value instanceof Map, "Expected a map type");
      map = (Map<String, ?>) value;
    }
    return map.get(fields.get(fields.size() - 1));
  }

  public static TaskWriter<Record> createTableWriter(
      Table table, TableReference tableReference, IcebergSinkConfig config) {
    return createTableWriter(table, tableReference, config, null);
  }

  public static TaskWriter<Record> createTableWriter(
      Table table,
      TableReference tableReference,
      IcebergSinkConfig config,
      List<String> keyFieldNames) {
    return createTableWriter(table, tableReference, config, keyFieldNames, TaskStats.DISABLED);
  }

  /** As above; with stats enabled every file close is timed into the task's close stats. */
  static TaskWriter<Record> createTableWriter(
      Table table,
      TableReference tableReference,
      IcebergSinkConfig config,
      List<String> keyFieldNames,
      TaskStats stats) {
    Map<String, String> tableProps = Maps.newHashMap(table.properties());
    tableProps.putAll(config.writeProps());

    String formatStr =
        tableProps.getOrDefault(
            TableProperties.DEFAULT_FILE_FORMAT, TableProperties.DEFAULT_FILE_FORMAT_DEFAULT);
    FileFormat format = FileFormat.fromString(formatStr);

    long targetFileSize =
        PropertyUtil.propertyAsLong(
            tableProps,
            TableProperties.WRITE_TARGET_FILE_SIZE_BYTES,
            TableProperties.WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT);

    Set<Integer> identifierFieldIds = table.schema().identifierFieldIds();

    // Priority: key fields from record > config id-columns > table identifier fields
    if (keyFieldNames != null && !keyFieldNames.isEmpty()) {
      Set<Integer> keyFieldIds =
          keyFieldNames.stream()
              .map(colName -> table.schema().findField(colName))
              .filter(field -> field != null)
              .map(NestedField::fieldId)
              .collect(Collectors.toSet());
      if (!keyFieldIds.isEmpty()) {
        identifierFieldIds = keyFieldIds;
      }
    }

    if (identifierFieldIds == null || identifierFieldIds.isEmpty()) {
      // fall back to config id-columns
      List<String> idCols = config.tableConfig(tableReference.identifier().name()).idColumns();
      if (!idCols.isEmpty()) {
        identifierFieldIds =
            idCols.stream()
                .map(
                    colName -> {
                      NestedField field = table.schema().findField(colName);
                      if (field == null) {
                        throw new IllegalArgumentException("ID column not found: " + colName);
                      }
                      return field.fieldId();
                    })
                .collect(Collectors.toSet());
      }
    }

    String cdcField = config.tablesCdcField();
    boolean upsertMode = config.upsertModeEnabled();
    boolean hardDelete = config.hardDeleteEnabled();
    String hardDeleteField = config.hardDeleteField();
    boolean keyOnlyDeletes = config.upsertKeyOnlyDeletes();
    boolean isDeltaMode = cdcField != null || upsertMode || hardDelete;

    FileWriterFactory<Record> writerFactory;
    if (identifierFieldIds == null || identifierFieldIds.isEmpty()) {
      writerFactory =
          new GenericFileWriterFactory.Builder(table)
              .dataSchema(table.schema())
              .dataFileFormat(format)
              .writerProperties(tableProps)
              .build();
    } else {
      GenericFileWriterFactory.Builder builder =
          new GenericFileWriterFactory.Builder(table)
              .dataSchema(table.schema())
              .dataFileFormat(format)
              .equalityFieldIds(Ints.toArray(identifierFieldIds))
              .deleteFileFormat(format)
              .writerProperties(tableProps);
      if (isDeltaMode && !keyOnlyDeletes) {
        // Delta writers pass the full row to delete(), so the eq delete schema must match
        builder.equalityDeleteRowSchema(table.schema());
      } else {
        // key-only deletes pass the row's key projection to deleteKey()
        builder.equalityDeleteRowSchema(
            TypeUtil.select(table.schema(), Sets.newHashSet(identifierFieldIds)));
      }
      writerFactory = builder.build();
    }
    writerFactory = stats.timed(writerFactory);

    // (partition ID + task ID + operation ID) must be unique
    OutputFileFactory fileFactory =
        OutputFileFactory.builderFor(table, 1, System.currentTimeMillis())
            .defaultSpec(table.spec())
            .operationId(UUID.randomUUID().toString())
            .format(format)
            .build();

    TaskWriter<Record> writer;
    if (isDeltaMode) {
      // Delta writers for CDC/upsert mode — produces equality delete files
      if (table.spec().isUnpartitioned()) {
        writer =
            new UnpartitionedDeltaWriter(
                table.spec(),
                format,
                writerFactory,
                fileFactory,
                table.io(),
                targetFileSize,
                table.schema(),
                identifierFieldIds,
                upsertMode,
                hardDelete,
                hardDeleteField,
                keyOnlyDeletes);
      } else {
        writer =
            new PartitionedDeltaWriter(
                table.spec(),
                format,
                writerFactory,
                fileFactory,
                table.io(),
                targetFileSize,
                table.schema(),
                identifierFieldIds,
                upsertMode,
                hardDelete,
                hardDeleteField,
                keyOnlyDeletes,
                config.writerCloseThreads());
      }
    } else if (table.spec().isUnpartitioned()) {
      writer =
          new UnpartitionedWriter<>(
              table.spec(), format, writerFactory, fileFactory, table.io(), targetFileSize);
    } else {
      writer =
          new PartitionedAppendWriter(
              table.spec(),
              format,
              writerFactory,
              fileFactory,
              table.io(),
              targetFileSize,
              table.schema());
    }
    return writer;
  }

  private RecordUtils() {}
}
