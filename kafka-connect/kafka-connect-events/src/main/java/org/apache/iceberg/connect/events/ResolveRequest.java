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

import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.avro.Schema;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.types.Types.IntegerType;
import org.apache.iceberg.types.Types.ListType;
import org.apache.iceberg.types.Types.LongType;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.types.Types.StringType;
import org.apache.iceberg.types.Types.StructType;
import org.apache.iceberg.types.Types.UUIDType;

/**
 * Streamkap: a control event payload sent by the coordinator after a sink commit, asking the
 * workers that just answered the commit to resolve the equality deletes of one table snapshot into
 * position deletes, one shard each. {@code owners.get(shard)} is the record key (the worker's
 * channel producer id) of the worker that computes that shard; a worker ignores the request when
 * its key is not listed, and drops its work after {@code deadlineMs} (coordinator clock, epoch
 * millis), when the coordinator computes the missing shards itself.
 */
public class ResolveRequest implements Payload {

  private UUID requestId;
  private TableReference tableReference;
  private String branch;
  private Long snapshotId;
  private Integer shardCount;
  private List<String> owners;
  private Long deadlineMs;
  private final Schema avroSchema;

  static final int REQUEST_ID = 10_800;
  static final int TABLE_REFERENCE = 10_801;
  static final int BRANCH = 10_802;
  static final int SNAPSHOT_ID = 10_803;
  static final int SHARD_COUNT = 10_804;
  static final int OWNERS = 10_805;
  static final int OWNERS_ELEMENT = 10_806;
  static final int DEADLINE_MS = 10_807;

  private static final StructType ICEBERG_SCHEMA =
      StructType.of(
          NestedField.required(REQUEST_ID, "request_id", UUIDType.get()),
          NestedField.required(TABLE_REFERENCE, "table_reference", TableReference.ICEBERG_SCHEMA),
          NestedField.optional(BRANCH, "branch", StringType.get()),
          NestedField.required(SNAPSHOT_ID, "snapshot_id", LongType.get()),
          NestedField.required(SHARD_COUNT, "shard_count", IntegerType.get()),
          NestedField.required(
              OWNERS, "owners", ListType.ofRequired(OWNERS_ELEMENT, StringType.get())),
          NestedField.required(DEADLINE_MS, "deadline_ms", LongType.get()));
  private static final Schema AVRO_SCHEMA = AvroUtil.convert(ICEBERG_SCHEMA, ResolveRequest.class);

  // Used by Avro reflection to instantiate this class when reading events
  public ResolveRequest(Schema avroSchema) {
    this.avroSchema = avroSchema;
  }

  public ResolveRequest(
      UUID requestId,
      TableReference tableReference,
      String branch,
      long snapshotId,
      List<String> owners,
      long deadlineMs) {
    Preconditions.checkNotNull(requestId, "Request ID cannot be null");
    Preconditions.checkNotNull(tableReference, "Table reference cannot be null");
    Preconditions.checkArgument(
        owners != null && !owners.isEmpty(), "Owners cannot be null or empty");
    this.requestId = requestId;
    this.tableReference = tableReference;
    this.branch = branch;
    this.snapshotId = snapshotId;
    this.shardCount = owners.size();
    this.owners = owners;
    this.deadlineMs = deadlineMs;
    this.avroSchema = AVRO_SCHEMA;
  }

  @Override
  public PayloadType type() {
    return PayloadType.RESOLVE_REQUEST;
  }

  public UUID requestId() {
    return requestId;
  }

  public TableReference tableReference() {
    return tableReference;
  }

  /** The branch whose head {@link #snapshotId()} was when the request was sent (null: main). */
  public String branch() {
    return branch;
  }

  public long snapshotId() {
    return snapshotId;
  }

  public int shardCount() {
    return shardCount;
  }

  /** Owner key per shard: {@code owners().get(shard)}. */
  public List<String> owners() {
    return owners;
  }

  public long deadlineMs() {
    return deadlineMs;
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
      case BRANCH:
        this.branch = v == null ? null : v.toString();
        return;
      case SNAPSHOT_ID:
        this.snapshotId = (Long) v;
        return;
      case SHARD_COUNT:
        this.shardCount = (Integer) v;
        return;
      case OWNERS:
        this.owners =
            v == null
                ? null
                : ((List<Object>) v).stream().map(Object::toString).collect(Collectors.toList());
        return;
      case DEADLINE_MS:
        this.deadlineMs = (Long) v;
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
      case BRANCH:
        return branch;
      case SNAPSHOT_ID:
        return snapshotId;
      case SHARD_COUNT:
        return shardCount;
      case OWNERS:
        return owners;
      case DEADLINE_MS:
        return deadlineMs;
      default:
        throw new UnsupportedOperationException("Unknown field ordinal: " + i);
    }
  }
}
