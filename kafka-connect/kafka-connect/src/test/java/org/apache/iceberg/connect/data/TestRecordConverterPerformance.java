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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import org.apache.iceberg.Table;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Types;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Measures RecordConverter cost per record on a wide table. It only reports ns/record and never
 * asserts on timing.
 */
@Tag("performance")
public class TestRecordConverterPerformance {

  private static final Logger LOG = LoggerFactory.getLogger(TestRecordConverterPerformance.class);

  private static final int COLUMNS = 70;
  private static final int WARMUP_RECORDS = 50_000;
  private static final int BENCHMARK_RECORDS = 200_000;

  // non-asserting measurement; run with RECORD_CONVERTER_BENCH=true
  @EnabledIfEnvironmentVariable(named = "RECORD_CONVERTER_BENCH", matches = "true")
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void measureWideRecordConvert(boolean caseInsensitive) {
    // case-insensitive: record names differ in case from the table names, the lookup's real job;
    // case-sensitive baseline: exact names, so both modes convert every value
    String recordPrefix = caseInsensitive ? "Column_" : "column_";
    List<Types.NestedField> tableFields = Lists.newArrayList();
    SchemaBuilder connectSchemaBuilder = SchemaBuilder.struct();
    for (int i = 0; i < COLUMNS; i++) {
      tableFields.add(Types.NestedField.optional(i + 1, "column_" + i, Types.LongType.get()));
      connectSchemaBuilder.field(recordPrefix + i, Schema.OPTIONAL_INT64_SCHEMA);
    }
    Schema connectSchema = connectSchemaBuilder.build();
    Struct struct = new Struct(connectSchema);
    Map<String, Object> map = Maps.newLinkedHashMap();
    for (int i = 0; i < COLUMNS; i++) {
      struct.put(recordPrefix + i, (long) i);
      map.put(recordPrefix + i, (long) i);
    }

    // a real config, not a Mockito mock: a mock records every per-field call and runs out of heap
    IcebergSinkConfig config =
        new IcebergSinkConfig(
            ImmutableMap.of(
                "topics",
                "perf_topic",
                "iceberg.tables",
                "db.perf_table",
                "iceberg.catalog.catalog-impl",
                "unused",
                "iceberg.tables.schema-case-insensitive",
                String.valueOf(caseInsensitive)));
    Table table = mock(Table.class);
    when(table.schema()).thenReturn(new org.apache.iceberg.Schema(tableFields));
    when(table.properties()).thenReturn(ImmutableMap.of());
    RecordConverter converter = new RecordConverter(table, config);

    run(converter, struct, WARMUP_RECORDS);
    run(converter, map, WARMUP_RECORDS);

    long structNs = run(converter, struct, BENCHMARK_RECORDS);
    long mapNs = run(converter, map, BENCHMARK_RECORDS);

    String msg =
        String.format(
            "RecordConverter caseInsensitive=%s columns=%d records=%d: struct %d ns/record, map %d ns/record",
            caseInsensitive,
            COLUMNS,
            BENCHMARK_RECORDS,
            structNs / BENCHMARK_RECORDS,
            mapNs / BENCHMARK_RECORDS);
    LOG.info(msg);
    System.out.println(msg);

    Record check = converter.convert(struct);
    assertThat(check.getField("column_7")).isEqualTo(7L);
  }

  private static long run(RecordConverter converter, Object data, int records) {
    long sink = 0;
    long start = System.nanoTime();
    for (int i = 0; i < records; i++) {
      Record record = converter.convert(data);
      sink += record.size();
    }
    long elapsed = System.nanoTime() - start;
    assertThat(sink).isPositive();
    return elapsed;
  }
}
