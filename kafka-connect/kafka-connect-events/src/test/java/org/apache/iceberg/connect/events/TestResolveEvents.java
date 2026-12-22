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

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.iceberg.catalog.TableIdentifier;
import org.junit.jupiter.api.Test;

/** Streamkap: the distributed-resolve control events and the decoder's unknown-type tolerance. */
public class TestResolveEvents {

  private static final TableReference TABLE =
      TableReference.of("catalog", TableIdentifier.of("db", "tbl"), UUID.randomUUID());

  @Test
  public void testResolveRequestRoundTrip() {
    Event event =
        new Event(
            "cg-connector",
            new ResolveRequest(
                UUID.randomUUID(), TABLE, "streamkap-ingest", 42L, List.of("w-b", "w-a"), 1234L));
    Event result = AvroUtil.decode(AvroUtil.encode(event));
    assertThat(result.isKnownType()).isTrue();
    assertThat(result.type()).isEqualTo(PayloadType.RESOLVE_REQUEST);
    assertThat(result)
        .usingRecursiveComparison()
        .ignoringFieldsMatchingRegexes(".*avroSchema")
        .isEqualTo(event);
    ResolveRequest request = (ResolveRequest) result.payload();
    assertThat(request.owners()).containsExactly("w-b", "w-a");
    assertThat(request.shardCount()).isEqualTo(2);
    assertThat(request.branch()).isEqualTo("streamkap-ingest");
  }

  @Test
  public void testResolvedRoundTripWithManifestsAndWithError() {
    byte[] first = {1, 2, 3};
    byte[] second = new byte[600];
    Arrays.fill(second, (byte) 7);
    Resolved ok =
        new Resolved(
            UUID.randomUUID(), TABLE, "w-a", List.of(0, 3), List.of(first, second), null, "s");
    Resolved decoded = (Resolved) AvroUtil.decode(AvroUtil.encode(new Event("cg", ok))).payload();
    assertThat(decoded.requestId()).isEqualTo(ok.requestId());
    assertThat(decoded.owner()).isEqualTo("w-a");
    assertThat(decoded.shards()).containsExactly(0, 3);
    assertThat(decoded.manifests()).hasSize(2);
    assertThat(decoded.manifests().get(0)).isEqualTo(first);
    assertThat(decoded.manifests().get(1)).isEqualTo(second);
    assertThat(decoded.error()).isNull();
    assertThat(decoded.stats()).isEqualTo("s");

    Resolved failed = new Resolved(UUID.randomUUID(), TABLE, "w-b", List.of(1), null, "boom", null);
    Resolved decodedFailure =
        (Resolved) AvroUtil.decode(AvroUtil.encode(new Event("cg", failed))).payload();
    assertThat(decodedFailure.error()).isEqualTo("boom");
    assertThat(decodedFailure.manifests()).isEmpty();
  }

  /**
   * A payload type of a newer version (unknown id, unknown payload class) decodes into an event
   * with no type and no payload instead of throwing, so the channel can skip it.
   */
  @Test
  public void testUnknownPayloadTypeDecodesAsUnknownInsteadOfThrowing() throws IOException {
    Event template = new Event("cg-connector", new StartCommit(UUID.randomUUID()));
    String json =
        template
            .getSchema()
            .toString()
            .replace(StartCommit.class.getName(), "org.apache.iceberg.connect.events.FuturePayload")
            .replace("\"name\":\"StartCommit\"", "\"name\":\"FuturePayload\"");
    assertThat(json).contains("FuturePayload").doesNotContain("StartCommit");
    Schema schema = new Schema.Parser().parse(json);
    Schema payloadSchema = schema.getField("payload").schema();
    GenericData.Record payload = new GenericData.Record(payloadSchema);
    payload.put(0, uuid(payloadSchema.getFields().get(0).schema()));
    GenericData.Record record = new GenericData.Record(schema);
    record.put("id", uuid(schema.getField("id").schema()));
    record.put("type", 99);
    record.put("timestamp", 0L);
    record.put("group_id", "cg-connector");
    record.put("payload", payload);

    Event decoded = AvroUtil.decode(encode(schema, record));
    assertThat(decoded.isKnownType()).isFalse();
    assertThat(decoded.type()).isNull();
    assertThat(decoded.payload()).isNull();
    assertThat(decoded.groupId()).isEqualTo("cg-connector");
  }

  private static GenericData.Fixed uuid(Schema fixed) {
    return new GenericData.Fixed(fixed, new byte[16]);
  }

  /** The same framing as {@code AvroEncoderUtil.encode}: magic, schema, binary datum. */
  private static byte[] encode(Schema schema, GenericData.Record record) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    DataOutputStream dataOut = new DataOutputStream(out);
    dataOut.write(new byte[] {(byte) 0xC2, (byte) 0x01});
    dataOut.writeUTF(schema.toString());
    BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
    new GenericDatumWriter<GenericData.Record>(schema).write(record, encoder);
    encoder.flush();
    return out.toByteArray();
  }
}
