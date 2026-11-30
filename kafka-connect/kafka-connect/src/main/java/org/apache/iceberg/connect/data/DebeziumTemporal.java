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

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Locale;
import org.apache.iceberg.util.DateTimeUtil;

/**
 * Debezium temporal logical types (io.debezium.time.*), handled by schema name so the sink does not
 * depend on Debezium.
 *
 * <p>Values outside 0001-01-01 .. 9999-12-31T23:59:59.999999 UTC are clamped to those bounds. This
 * covers PostgreSQL {@code infinity} / {@code -infinity}, which Debezium emits as the strings
 * "infinity" / "-infinity" for ZonedTimestamp and as far-out sentinel numbers for the other types
 * (e.g. 9223372036825200000 for Timestamp/MicroTimestamp, Long.MAX_VALUE for NanoTimestamp,
 * 2146033979 days for Date). Clamping keeps the sign and ordering, keeps NOT NULL columns writable,
 * and stays inside the range every query engine can read.
 *
 * <p>Keep these bounds in step with the defaults of Streamkap's SanitizeFields SMT
 * (streamkap-transforms, temporal.min / temporal.max). That SMT is the opt-in, configurable layer
 * (per-column, CLAMP or NULLIFY, custom bounds); this is the always-on safety net for columns it
 * does not cover. When it runs first, values arrive in range and this clamp is a no-op. One known
 * difference: SanitizeFields does not treat NanoTimestamp Long.MAX_VALUE / Long.MIN_VALUE as
 * infinity (they fall inside the bounds, in 2262 / 1677), whereas this class clamps them.
 */
final class DebeziumTemporal {

  static final String DATE = "io.debezium.time.Date";
  static final String TIMESTAMP = "io.debezium.time.Timestamp";
  static final String MICRO_TIMESTAMP = "io.debezium.time.MicroTimestamp";
  static final String NANO_TIMESTAMP = "io.debezium.time.NanoTimestamp";
  static final String ZONED_TIMESTAMP = "io.debezium.time.ZonedTimestamp";

  static final String POSITIVE_INFINITY = "infinity";
  static final String NEGATIVE_INFINITY = "-infinity";

  static final OffsetDateTime MIN_TIMESTAMP =
      OffsetDateTime.of(1, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC);
  static final OffsetDateTime MAX_TIMESTAMP =
      OffsetDateTime.of(9999, 12, 31, 23, 59, 59, 999_999_000, ZoneOffset.UTC);
  static final LocalDate MIN_DATE = LocalDate.of(1, 1, 1);
  static final LocalDate MAX_DATE = LocalDate.of(9999, 12, 31);

  private static final long MIN_MICROS = DateTimeUtil.microsFromTimestamptz(MIN_TIMESTAMP);
  private static final long MAX_MICROS = DateTimeUtil.microsFromTimestamptz(MAX_TIMESTAMP);
  private static final long MIN_DAYS = MIN_DATE.toEpochDay();
  private static final long MAX_DAYS = MAX_DATE.toEpochDay();

  private DebeziumTemporal() {}

  static boolean isIntegerTimestamp(String schemaName) {
    return TIMESTAMP.equals(schemaName)
        || MICRO_TIMESTAMP.equals(schemaName)
        || NANO_TIMESTAMP.equals(schemaName);
  }

  /** Converts a Debezium Timestamp / MicroTimestamp / NanoTimestamp value to epoch micros. */
  static long toEpochMicros(String schemaName, long value) {
    long micros;
    if (TIMESTAMP.equals(schemaName)) {
      try {
        micros = Math.multiplyExact(value, 1000L);
      } catch (ArithmeticException e) {
        micros = value > 0 ? Long.MAX_VALUE : Long.MIN_VALUE;
      }
    } else if (NANO_TIMESTAMP.equals(schemaName)) {
      // Long.MAX_VALUE / MIN_VALUE are Debezium's infinity sentinels for nanos; they are inside the
      // valid range (year 2262 / 1677) so must be mapped explicitly
      if (value == Long.MAX_VALUE) {
        return MAX_MICROS;
      } else if (value == Long.MIN_VALUE) {
        return MIN_MICROS;
      }
      micros = Math.floorDiv(value, 1000L);
    } else if (MICRO_TIMESTAMP.equals(schemaName)) {
      micros = value;
    } else {
      throw new IllegalArgumentException("Not a Debezium integer timestamp: " + schemaName);
    }
    return Math.max(MIN_MICROS, Math.min(MAX_MICROS, micros));
  }

  /** Converts a Debezium Date value (days since epoch) to a date, clamped to the bounds. */
  static LocalDate toDate(long days) {
    return LocalDate.ofEpochDay(Math.max(MIN_DAYS, Math.min(MAX_DAYS, days)));
  }

  /**
   * Parses a Debezium ZonedTimestamp string (ISO-8601 with offset) and normalises it to UTC.
   * "infinity" / "-infinity" map to the upper / lower bound.
   */
  static OffsetDateTime parseZonedTimestamp(String value) {
    String str = value.trim();
    OffsetDateTime infinity = infinityOrNull(str);
    if (infinity != null) {
      return infinity;
    }
    OffsetDateTime parsed =
        OffsetDateTime.parse(str, DateTimeFormatter.ISO_OFFSET_DATE_TIME)
            .withOffsetSameInstant(ZoneOffset.UTC);
    if (parsed.isBefore(MIN_TIMESTAMP)) {
      return MIN_TIMESTAMP;
    } else if (parsed.isAfter(MAX_TIMESTAMP)) {
      return MAX_TIMESTAMP;
    }
    return parsed;
  }

  /** Returns the bound for "infinity" / "-infinity" (case-insensitive), otherwise null. */
  static OffsetDateTime infinityOrNull(String value) {
    String str = value.trim().toLowerCase(Locale.ROOT);
    if (POSITIVE_INFINITY.equals(str) || "+infinity".equals(str)) {
      return MAX_TIMESTAMP;
    } else if (NEGATIVE_INFINITY.equals(str)) {
      return MIN_TIMESTAMP;
    }
    return null;
  }

  static LocalDateTime toUtcLocalDateTime(OffsetDateTime value) {
    return value.withOffsetSameInstant(ZoneOffset.UTC).toLocalDateTime();
  }
}
