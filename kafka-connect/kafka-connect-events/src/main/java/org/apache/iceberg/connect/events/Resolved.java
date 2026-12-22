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
package org.apache.iceberg.connect.events;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.avro.Schema;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.types.Types.BinaryType;
import org.apache.iceberg.types.Types.BooleanType;
import org.apache.iceberg.types.Types.IntegerType;
import org.apache.iceberg.types.Types.ListType;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.types.Types.StringType;
import org.apache.iceberg.types.Types.StructType;
import org.apache.iceberg.types.Types.UUIDType;

/**
 * Streamkap: a control event payload sent by a worker with its answer to a {@link ResolveRequest}:
 * the shards it computed and references to the delete manifests holding their position deletes
 * ({@code ManifestFiles.encode} bytes, a few hundred bytes each, never the file list itself), or an
 * error, when the coordinator computes those shards itself.
 */
public class Resolved implements Payload {

  private UUID requestId;
  private TableReference tableReference;
  private String owner;
  private List<Integer> shards;
  private List<ByteBuffer> manifests;
  private String error;
  private String stats;
  private Boolean ack;
  private final Schema avroSchema;

  static final int REQUEST_ID = 10_900;
  static final int TABLE_REFERENCE = 10_901;
  static final int OWNER = 10_902;
  static final int SHARDS = 10_903;
  static final int SHARDS_ELEMENT = 10_904;
  static final int MANIFESTS = 10_905;
  static final int MANIFESTS_ELEMENT = 10_906;
  static final int ERROR = 10_907;
  static final int STATS = 10_908;
  static final int ACK = 10_909;

  private static final StructType ICEBERG_SCHEMA =
      StructType.of(
          NestedField.required(REQUEST_ID, "request_id", UUIDType.get()),
          NestedField.required(TABLE_REFERENCE, "table_reference", TableReference.ICEBERG_SCHEMA),
          NestedField.required(OWNER, "owner", StringType.get()),
          NestedField.required(
              SHARDS, "shards", ListType.ofRequired(SHARDS_ELEMENT, IntegerType.get())),
          NestedField.optional(
              MANIFESTS, "manifests", ListType.ofRequired(MANIFESTS_ELEMENT, BinaryType.get())),
          NestedField.optional(ERROR, "error", StringType.get()),
          NestedField.optional(STATS, "stats", StringType.get()),
          NestedField.optional(ACK, "ack", BooleanType.get()));
  private static final Schema AVRO_SCHEMA = AvroUtil.convert(ICEBERG_SCHEMA, Resolved.class);

  // Used by Avro reflection to instantiate this class when reading events
  public Resolved(Schema avroSchema) {
    this.avroSchema = avroSchema;
  }

  public Resolved(
      UUID requestId,
      TableReference tableReference,
      String owner,
      List<Integer> shards,
      List<byte[]> manifests,
      String error,
      String stats) {
    this(requestId, tableReference, owner, shards, manifests, error, stats, false);
  }

  /**
   * {@code ack}: the worker received the request and is computing {@code shards}; sent at once, so
   * the coordinator learns within seconds that an owner is gone (a worker restarted after it
   * answered the commit never acks) instead of after the whole timeout.
   */
  public Resolved(
      UUID requestId,
      TableReference tableReference,
      String owner,
      List<Integer> shards,
      List<byte[]> manifests,
      String error,
      String stats,
      boolean ack) {
    Preconditions.checkNotNull(requestId, "Request ID cannot be null");
    Preconditions.checkNotNull(tableReference, "Table reference cannot be null");
    Preconditions.checkNotNull(owner, "Owner cannot be null");
    Preconditions.checkNotNull(shards, "Shards cannot be null");
    this.requestId = requestId;
    this.tableReference = tableReference;
    this.owner = owner;
    this.shards = shards;
    this.manifests =
        manifests == null
            ? null
            : manifests.stream().map(ByteBuffer::wrap).collect(Collectors.toList());
    this.error = error;
    this.stats = stats;
    this.ack = ack;
    this.avroSchema = AVRO_SCHEMA;
  }

  @Override
  public PayloadType type() {
    return PayloadType.RESOLVED;
  }

  public UUID requestId() {
    return requestId;
  }

  public TableReference tableReference() {
    return tableReference;
  }

  public String owner() {
    return owner;
  }

  public List<Integer> shards() {
    return shards;
  }

  /** {@code ManifestFiles.encode} bytes of each delete manifest; empty when nothing matched. */
  public List<byte[]> manifests() {
    if (manifests == null) {
      return ImmutableList.of();
    }
    return manifests.stream()
        .map(
            buffer -> {
              ByteBuffer copy = buffer.duplicate();
              byte[] bytes = new byte[copy.remaining()];
              copy.get(bytes);
              return bytes;
            })
        .collect(Collectors.toList());
  }

  /** Why the worker could not compute its shards; null on success. */
  public String error() {
    return error;
  }

  public String stats() {
    return stats;
  }

  /** True for the acknowledgement a worker sends when it starts on the request, not an answer. */
  public boolean ack() {
    return Boolean.TRUE.equals(ack);
  }

  @Override
  public StructType writeSchema() {
    return ICEBERG_SCHEMA;
  }

  @Override
  public Schema getSchema() {
    return avroSchema;
  }

  @Override
  @SuppressWarnings("unchecked")
  public void put(int i, Object v) {
    switch (AvroUtil.positionToId(i, avroSchema)) {
      case REQUEST_ID:
        this.requestId = (UUID) v;
        return;
      case TABLE_REFERENCE:
        this.tableReference = (TableReference) v;
        return;
      case OWNER:
        this.owner = v == null ? null : v.toString();
        return;
      case SHARDS:
        this.shards = (List<Integer>) v;
        return;
      case MANIFESTS:
        this.manifests = (List<ByteBuffer>) v;
        return;
      case ERROR:
        this.error = v == null ? null : v.toString();
        return;
      case STATS:
        this.stats = v == null ? null : v.toString();
        return;
      case ACK:
        this.ack = (Boolean) v;
        return;
      default:
        // ignore the object, it must be from a newer version of the format
    }
  }

  @Override
  public Object get(int i) {
    switch (AvroUtil.positionToId(i, avroSchema)) {
      case REQUEST_ID:
        return requestId;
      case TABLE_REFERENCE:
        return tableReference;
      case OWNER:
        return owner;
      case SHARDS:
        return shards;
      case MANIFESTS:
        return manifests;
      case ERROR:
        return error;
      case STATS:
        return stats;
      case ACK:
        return ack;
      default:
        throw new UnsupportedOperationException("Unknown field ordinal: " + i);
    }
  }
}
