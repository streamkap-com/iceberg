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
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import org.apache.iceberg.Table;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types.DateType;
import org.apache.iceberg.types.Types.IntegerType;
import org.apache.iceberg.types.Types.ListType;
import org.apache.iceberg.types.Types.LongType;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.types.Types.StringType;
import org.apache.iceberg.types.Types.TimestampType;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class TestDebeziumTemporalTypes {

  private static final Schema ZONED_TIMESTAMP =
      SchemaBuilder.string().name(DebeziumTemporal.ZONED_TIMESTAMP).build();
  private static final Schema ZONED_TIME =
      SchemaBuilder.string().name("io.debezium.time.ZonedTime").build();
  private static final Schema TIMESTAMP_MILLIS =
      SchemaBuilder.int64().name(DebeziumTemporal.TIMESTAMP).build();
  private static final Schema TIMESTAMP_MICROS =
      SchemaBuilder.int64().name(DebeziumTemporal.MICRO_TIMESTAMP).build();
  private static final Schema TIMESTAMP_NANOS =
      SchemaBuilder.int64().name(DebeziumTemporal.NANO_TIMESTAMP).build();
  private static final Schema MICRO_TIME =
      SchemaBuilder.int64().name("io.debezium.time.MicroTime").build();
  private static final Schema DATE = SchemaBuilder.int32().name(DebeziumTemporal.DATE).build();

  // Debezium PostgreSQL infinity sentinels (see DebeziumTemporal javadoc)
  private static final long PG_TS_POS_INFINITY = 9223372036825200000L;
  private static final long PG_TS_NEG_INFINITY = -9223372036832400000L;
  private static final int PG_DATE_POS_INFINITY = 2146033979;
  private static final int PG_DATE_NEG_INFINITY = -2147472691;

  private static final Instant INSTANT = Instant.parse("2024-03-10T12:34:56.123456789Z");
  private static final OffsetDateTime INSTANT_MICROS_UTC =
      OffsetDateTime.parse("2024-03-10T12:34:56.123456Z");
  private static final OffsetDateTime INSTANT_MILLIS_UTC =
      OffsetDateTime.parse("2024-03-10T12:34:56.123Z");

  private static final OffsetDateTime MAX_TS = OffsetDateTime.parse("9999-12-31T23:59:59.999999Z");
  private static final OffsetDateTime MIN_TS = OffsetDateTime.parse("0001-01-01T00:00:00Z");

  private static IcebergSinkConfig config(boolean enabled) {
    IcebergSinkConfig config = mock(IcebergSinkConfig.class);
    when(config.debeziumTemporalTypesEnabled()).thenReturn(enabled);
    return config;
  }

  private static long epochMicros() {
    return INSTANT.getEpochSecond() * 1_000_000L + INSTANT.getNano() / 1000;
  }

  private static long epochNanos() {
    return INSTANT.getEpochSecond() * 1_000_000_000L + INSTANT.getNano();
  }

  // ---- type mapping ----

  @Test
  public void testTypeMappingFlagOff() {
    IcebergSinkConfig config = config(false);
    assertThat(SchemaUtils.toIcebergType(ZONED_TIMESTAMP, config)).isEqualTo(StringType.get());
    assertThat(SchemaUtils.toIcebergType(TIMESTAMP_MILLIS, config)).isEqualTo(LongType.get());
    assertThat(SchemaUtils.toIcebergType(TIMESTAMP_MICROS, config)).isEqualTo(LongType.get());
    assertThat(SchemaUtils.toIcebergType(TIMESTAMP_NANOS, config)).isEqualTo(LongType.get());
    assertThat(SchemaUtils.toIcebergType(DATE, config)).isEqualTo(IntegerType.get());
  }

  @Test
  public void testTypeMappingFlagOn() {
    IcebergSinkConfig config = config(true);
    assertThat(SchemaUtils.toIcebergType(ZONED_TIMESTAMP, config))
        .isEqualTo(TimestampType.withZone());
    assertThat(SchemaUtils.toIcebergType(TIMESTAMP_MILLIS, config))
        .isEqualTo(TimestampType.withoutZone());
    assertThat(SchemaUtils.toIcebergType(TIMESTAMP_MICROS, config))
        .isEqualTo(TimestampType.withoutZone());
    assertThat(SchemaUtils.toIcebergType(TIMESTAMP_NANOS, config))
        .isEqualTo(TimestampType.withoutZone());
    assertThat(SchemaUtils.toIcebergType(DATE, config)).isEqualTo(DateType.get());

    // not mapped: time-of-day types and plain primitives
    assertThat(SchemaUtils.toIcebergType(MICRO_TIME, config)).isEqualTo(LongType.get());
    assertThat(SchemaUtils.toIcebergType(ZONED_TIME, config)).isEqualTo(StringType.get());
    assertThat(SchemaUtils.toIcebergType(Schema.STRING_SCHEMA, config)).isEqualTo(StringType.get());
    assertThat(SchemaUtils.toIcebergType(Schema.INT64_SCHEMA, config)).isEqualTo(LongType.get());
    assertThat(SchemaUtils.toIcebergType(Schema.INT32_SCHEMA, config)).isEqualTo(IntegerType.get());

    Type listType =
        SchemaUtils.toIcebergType(SchemaBuilder.array(TIMESTAMP_MICROS).build(), config);
    assertThat(listType.asListType().elementType()).isEqualTo(TimestampType.withoutZone());
  }

  // ---- value conversion ----

  private static Record convert(Type columnType, Schema fieldSchema, Object value) {
    Table table = mock(Table.class);
    when(table.schema())
        .thenReturn(new org.apache.iceberg.Schema(NestedField.required(1, "col", columnType)));
    RecordConverter converter = new RecordConverter(table, config(true));
    Schema schema = SchemaBuilder.struct().field("col", fieldSchema).build();
    return converter.convert(new Struct(schema).put("col", value));
  }

  private static Object convertedValue(Type columnType, Schema fieldSchema, Object value) {
    return convert(columnType, fieldSchema, value).getField("col");
  }

  @Test
  public void testZonedTimestampUtc() {
    assertThat(
            convertedValue(
                TimestampType.withZone(), ZONED_TIMESTAMP, "2024-03-10T12:34:56.123456Z"))
        .isEqualTo(INSTANT_MICROS_UTC);
  }

  @Test
  public void testZonedTimestampNonUtcOffsetAndFraction() {
    // fractional seconds with a colon offset used to fail the legacy parser
    assertThat(
            convertedValue(
                TimestampType.withZone(), ZONED_TIMESTAMP, "2024-03-10T23:30:00.5+05:30"))
        .isEqualTo(OffsetDateTime.parse("2024-03-10T18:00:00.5Z"));
    assertThat(
            convertedValue(TimestampType.withZone(), ZONED_TIMESTAMP, "2024-03-10T01:02:03-08:00"))
        .isEqualTo(OffsetDateTime.parse("2024-03-10T09:02:03Z"));
    // result is normalised to UTC, not just instant-equal
    OffsetDateTime result =
        (OffsetDateTime)
            convertedValue(
                TimestampType.withZone(), ZONED_TIMESTAMP, "2024-03-10T01:02:03.000001-08:00");
    assertThat(result.getOffset()).isEqualTo(ZoneOffset.UTC);
  }

  @Test
  public void testZonedTimestampIntoZonelessColumnUsesUtc() {
    assertThat(
            convertedValue(
                TimestampType.withoutZone(), ZONED_TIMESTAMP, "2024-03-10T23:30:00+05:30"))
        .isEqualTo(LocalDateTime.parse("2024-03-10T18:00:00"));
  }

  @Test
  public void testZonedTimestampInfinity() {
    assertThat(convertedValue(TimestampType.withZone(), ZONED_TIMESTAMP, "infinity"))
        .isEqualTo(MAX_TS);
    assertThat(convertedValue(TimestampType.withZone(), ZONED_TIMESTAMP, "-infinity"))
        .isEqualTo(MIN_TS);
    assertThat(convertedValue(TimestampType.withoutZone(), ZONED_TIMESTAMP, "infinity"))
        .isEqualTo(MAX_TS.toLocalDateTime());
  }

  // today's parseZonedTimestamp, kept inline as the reference for the fast path
  private static OffsetDateTime referenceParseZonedTimestamp(String value) {
    String str = value.trim();
    OffsetDateTime infinity = DebeziumTemporal.infinityOrNull(str);
    if (infinity != null) {
      return infinity;
    }
    OffsetDateTime parsed =
        OffsetDateTime.parse(str, DateTimeFormatter.ISO_OFFSET_DATE_TIME)
            .withOffsetSameInstant(ZoneOffset.UTC);
    if (parsed.isBefore(DebeziumTemporal.MIN_TIMESTAMP)) {
      return DebeziumTemporal.MIN_TIMESTAMP;
    } else if (parsed.isAfter(DebeziumTemporal.MAX_TIMESTAMP)) {
      return DebeziumTemporal.MAX_TIMESTAMP;
    }
    return parsed;
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        // fraction widths 0-9
        "2024-03-10T12:34:56Z",
        "2024-03-10T12:34:56.1Z",
        "2024-03-10T12:34:56.12Z",
        "2024-03-10T12:34:56.123Z",
        "2024-03-10T12:34:56.1234Z",
        "2024-03-10T12:34:56.12345Z",
        "2024-03-10T12:34:56.123456Z",
        "2024-03-10T12:34:56.1234567Z",
        "2024-03-10T12:34:56.12345678Z",
        "2024-03-10T12:34:56.123456789Z",
        "2024-03-10T12:34:56.000000Z",
        // offsets
        "2024-03-10T23:30:00.5+05:30",
        "2024-03-10T01:02:03-08:00",
        "2024-03-10T01:02:03.000001-08:00",
        "2024-03-10T01:02:03+14:00",
        "2024-03-10T01:02:03+00:00",
        "2024-03-10T01:02:03-00:00",
        "2024-03-10T01:02:03-00:30",
        "2024-03-10T01:02:03+18:00",
        "2024-03-10T01:02:03-18:00",
        "2024-03-10T01:02:03+05:45:30",
        // day / year rollover through the offset, leap day
        "2024-12-31T23:30:00-01:00",
        "2024-01-01T00:30:00+01:00",
        "2024-02-29T12:00:00Z",
        // case and whitespace
        "2024-03-10t12:34:56Z",
        "2024-03-10T12:34:56z",
        "2024-03-10t12:34:56.123456z",
        "  2024-03-10T12:34:56.123456Z",
        "2024-03-10T12:34:56.123456Z  ",
        "\t2024-03-10T12:34:56.123456Z\n",
        // shapes the fast path leaves to the JDK parser
        "2024-03-10T12:34Z",
        "2024-03-10T12:34+05:30",
        "2024-03-10T12:34:56.Z",
        "2024-03-10T12:34:56+05",
        // bounds and clamping
        "0000-01-01T00:00:00Z",
        "+10000-01-01T00:00:00Z",
        "9999-12-31T23:59:59.999999Z",
        "9999-12-31T23:59:59.999999999Z",
        "9999-12-31T23:59:59.999999-01:00",
        "9999-12-31T23:30:00+01:00",
        "0001-01-01T00:00:00Z",
        "0001-01-01T00:00:00.000001Z",
        "0001-01-01T00:00:00+01:00",
        "0001-01-01T00:30:00-01:00",
        "1969-12-31T23:59:59.999999999Z",
        "1970-01-01T00:00:00Z",
        // infinity
        "infinity",
        "-infinity",
        "+infinity",
        "Infinity",
        " -infinity "
      })
  public void testParseZonedTimestampMatchesReference(String value) {
    OffsetDateTime expected = referenceParseZonedTimestamp(value);
    OffsetDateTime actual = DebeziumTemporal.parseZonedTimestamp(value);
    assertThat(actual).isEqualTo(expected);
    assertThat(actual.getOffset()).isSameAs(ZoneOffset.UTC);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "2024-02-30T00:00:00Z",
        "2023-02-29T00:00:00Z",
        "2024-13-01T00:00:00Z",
        "2024-00-01T00:00:00Z",
        "2024-01-00T00:00:00Z",
        "2024-01-01T24:00:00Z",
        "2024-01-01T00:60:00Z",
        "2024-12-31T23:59:60Z",
        "2024-01-01T00:00:00+19:00",
        "2024-01-01T00:00:00-18:01",
        "2024-01-01T00:00:00+05:60",
        "2024-01-01T00:00:00+0530",
        "2024-01-01T00:00:00",
        "2024-01-01T00:00:00.1234567890Z",
        "2024-01-01 00:00:00Z",
        "2024-01-01T00:00:00 Z",
        "2024-1-01T00:00:00Z",
        "10000-01-01T00:00:00Z",
        "2024-01-01T00:00:00ZZ",
        "2024-01-01T00:00:00+05:30x",
        "2024-01-01T0a:00:00Z",
        "2024-01-01T00:00:00.12a4Z",
        "garbage",
        "",
        "   ",
        "2024-01-01T00:00:00\u0660Z"
      })
  public void testParseZonedTimestampInvalidThrowsLikeReference(String value) {
    Throwable expected = catchThrowable(() -> referenceParseZonedTimestamp(value));
    assertThat(expected).as("reference must reject %s", value).isNotNull();
    Throwable actual = catchThrowable(() -> DebeziumTemporal.parseZonedTimestamp(value));
    assertThat(actual).isExactlyInstanceOf(expected.getClass());
    assertThat(actual).hasMessage(expected.getMessage());
  }

  // non-asserting measurement; run with ZONED_TIMESTAMP_BENCH=true
  @Test
  @EnabledIfEnvironmentVariable(named = "ZONED_TIMESTAMP_BENCH", matches = "true")
  public void measureParseZonedTimestamp() {
    String value = "2026-12-17T21:21:23.123456Z";
    int n = 1_000_000;
    long sink = 0;
    for (int round = 0; round < 5; round++) {
      long start = System.nanoTime();
      for (int i = 0; i < n; i++) {
        sink += DebeziumTemporal.parseZonedTimestamp(value).getNano();
      }
      long elapsed = System.nanoTime() - start;
      System.out.printf(
          "parseZonedTimestamp round %d: %.1f ns/op (N=%d, java %s)%n",
          round, elapsed / (double) n, n, System.getProperty("java.version"));
    }
    System.out.println("sink " + sink);
  }

  @Test
  public void testInfinityWithoutSchemaDoesNotCrash() {
    // schemaless records go through the legacy parser, which used to throw on charAt(10)
    Table table = mock(Table.class);
    when(table.schema())
        .thenReturn(
            new org.apache.iceberg.Schema(
                NestedField.optional(1, "tsz", TimestampType.withZone()),
                NestedField.optional(2, "ts", TimestampType.withoutZone())));
    RecordConverter converter = new RecordConverter(table, config(false));
    Record record = converter.convert(ImmutableMap.of("tsz", "infinity", "ts", "-infinity"));
    assertThat(record.getField("tsz")).isEqualTo(MAX_TS);
    assertThat(record.getField("ts")).isEqualTo(MIN_TS.toLocalDateTime());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testIntegerTimestampScaling(boolean withZone) {
    Type type = withZone ? TimestampType.withZone() : TimestampType.withoutZone();
    Object expectedMicros = withZone ? INSTANT_MICROS_UTC : INSTANT_MICROS_UTC.toLocalDateTime();
    Object expectedMillis = withZone ? INSTANT_MILLIS_UTC : INSTANT_MILLIS_UTC.toLocalDateTime();

    assertThat(convertedValue(type, TIMESTAMP_MILLIS, INSTANT.toEpochMilli()))
        .isEqualTo(expectedMillis);
    assertThat(convertedValue(type, TIMESTAMP_MICROS, epochMicros())).isEqualTo(expectedMicros);
    // nanos are truncated to micros
    assertThat(convertedValue(type, TIMESTAMP_NANOS, epochNanos())).isEqualTo(expectedMicros);
  }

  @Test
  public void testNegativeNanosFloorToMicros() {
    // 1 ns before the epoch is the micro before the epoch, not the epoch itself
    assertThat(convertedValue(TimestampType.withoutZone(), TIMESTAMP_NANOS, -1L))
        .isEqualTo(LocalDateTime.parse("1969-12-31T23:59:59.999999"));
  }

  @Test
  public void testIntegerTimestampInfinitySentinels() {
    Type type = TimestampType.withoutZone();
    LocalDateTime max = MAX_TS.toLocalDateTime();
    LocalDateTime min = MIN_TS.toLocalDateTime();
    assertThat(convertedValue(type, TIMESTAMP_MICROS, PG_TS_POS_INFINITY)).isEqualTo(max);
    assertThat(convertedValue(type, TIMESTAMP_MICROS, PG_TS_NEG_INFINITY)).isEqualTo(min);
    // millis * 1000 would overflow
    assertThat(convertedValue(type, TIMESTAMP_MILLIS, PG_TS_POS_INFINITY)).isEqualTo(max);
    assertThat(convertedValue(type, TIMESTAMP_MILLIS, PG_TS_NEG_INFINITY)).isEqualTo(min);
    assertThat(convertedValue(type, TIMESTAMP_NANOS, Long.MAX_VALUE)).isEqualTo(max);
    assertThat(convertedValue(type, TIMESTAMP_NANOS, Long.MIN_VALUE)).isEqualTo(min);
    assertThat(convertedValue(TimestampType.withZone(), TIMESTAMP_MICROS, PG_TS_POS_INFINITY))
        .isEqualTo(MAX_TS);
  }

  @Test
  public void testDate() {
    assertThat(convertedValue(DateType.get(), DATE, 19792))
        .isEqualTo(LocalDate.parse("2024-03-10"));
    assertThat(convertedValue(DateType.get(), DATE, -1)).isEqualTo(LocalDate.parse("1969-12-31"));
    assertThat(convertedValue(DateType.get(), DATE, PG_DATE_POS_INFINITY))
        .isEqualTo(LocalDate.parse("9999-12-31"));
    assertThat(convertedValue(DateType.get(), DATE, PG_DATE_NEG_INFINITY))
        .isEqualTo(LocalDate.parse("0001-01-01"));
  }

  @Test
  public void testListOfMicroTimestamps() {
    Type listType = ListType.ofRequired(2, TimestampType.withoutZone());
    Schema listSchema = SchemaBuilder.array(TIMESTAMP_MICROS).build();
    assertThat(convertedValue(listType, listSchema, ImmutableList.of(epochMicros())))
        .isEqualTo(ImmutableList.of(INSTANT_MICROS_UTC.toLocalDateTime()));
  }

  @Test
  public void testExistingStringAndNumberColumnsUnchanged() {
    // tables created before the flag was turned on keep string/long/int columns
    Table table = mock(Table.class);
    when(table.schema())
        .thenReturn(
            new org.apache.iceberg.Schema(
                NestedField.required(1, "zoned", StringType.get()),
                NestedField.required(2, "zoned_inf", StringType.get()),
                NestedField.required(3, "millis", LongType.get()),
                NestedField.required(4, "micros", LongType.get()),
                NestedField.required(5, "nanos", LongType.get()),
                NestedField.required(6, "date", IntegerType.get()),
                NestedField.required(7, "micros_list", ListType.ofRequired(8, LongType.get()))));
    RecordConverter converter = new RecordConverter(table, config(true));

    Schema schema =
        SchemaBuilder.struct()
            .field("zoned", ZONED_TIMESTAMP)
            .field("zoned_inf", ZONED_TIMESTAMP)
            .field("millis", TIMESTAMP_MILLIS)
            .field("micros", TIMESTAMP_MICROS)
            .field("nanos", TIMESTAMP_NANOS)
            .field("date", DATE)
            .field("micros_list", SchemaBuilder.array(TIMESTAMP_MICROS).build())
            .build();
    Struct struct =
        new Struct(schema)
            .put("zoned", "2024-03-10T23:30:00.5+05:30")
            .put("zoned_inf", "infinity")
            .put("millis", INSTANT.toEpochMilli())
            .put("micros", epochMicros())
            .put("nanos", epochNanos())
            .put("date", 19792)
            .put("micros_list", ImmutableList.of(epochMicros()));

    SchemaUpdate.Consumer updates = new SchemaUpdate.Consumer();
    Record record = converter.convert(struct, updates);

    assertThat(record.getField("zoned")).isEqualTo("2024-03-10T23:30:00.5+05:30");
    assertThat(record.getField("zoned_inf")).isEqualTo("infinity");
    assertThat(record.getField("millis")).isEqualTo(INSTANT.toEpochMilli());
    assertThat(record.getField("micros")).isEqualTo(epochMicros());
    assertThat(record.getField("nanos")).isEqualTo(epochNanos());
    assertThat(record.getField("date")).isEqualTo(19792);
    assertThat(record.getField("micros_list")).isEqualTo(ImmutableList.of(epochMicros()));
    assertThat(updates.empty()).isTrue();
  }

  @Test
  public void testNewColumnOnExistingTableGetsTemporalType() {
    Table table = mock(Table.class);
    when(table.schema())
        .thenReturn(new org.apache.iceberg.Schema(NestedField.required(1, "id", LongType.get())));
    RecordConverter converter = new RecordConverter(table, config(true));
    Schema schema =
        SchemaBuilder.struct()
            .field("id", Schema.INT64_SCHEMA)
            .field("created_at", ZONED_TIMESTAMP)
            .build();
    SchemaUpdate.Consumer updates = new SchemaUpdate.Consumer();
    converter.convert(
        new Struct(schema).put("id", 1L).put("created_at", "2024-03-10T12:34:56Z"), updates);

    Map<String, Type> added = Maps.newHashMap();
    updates.addColumns().forEach(col -> added.put(col.name(), col.type()));
    assertThat(added).containsEntry("created_at", TimestampType.withZone());
  }
}
