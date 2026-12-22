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
package org.apache.iceberg.connect.channel;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.File;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.connect.data.EqualityDeleteResolver;
import org.apache.iceberg.connect.data.ResolveAssertions;
import org.apache.iceberg.connect.data.ResolveTestTables;
import org.apache.iceberg.connect.events.AvroUtil;
import org.apache.iceberg.connect.events.DataComplete;
import org.apache.iceberg.connect.events.DataWritten;
import org.apache.iceberg.connect.events.Event;
import org.apache.iceberg.connect.events.PayloadType;
import org.apache.iceberg.connect.events.ResolveRequest;
import org.apache.iceberg.connect.events.StartCommit;
import org.apache.iceberg.connect.events.TableReference;
import org.apache.iceberg.connect.events.TopicPartitionOffset;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.types.Types.StructType;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.sink.SinkTaskContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Streamkap: the coordinator with the distributed resolve on: the shard owners are the record keys
 * of the commit's DATA_COMPLETE events, and a worker that never answers costs the timeout, then the
 * coordinator computes its shard and publishes main exactly as the central resolve would.
 */
public class TestCoordinatorDistributedResolve extends ChannelTestBase {

  @TempDir File tempDir;

  @Test
  public void testUnansweredShardIsComputedByTheCoordinatorAndMainPublished() {
    Table dayTable = ResolveTestTables.dayTable(tempDir, "tbl", 11, 12, 1);
    doReturn(dayTable).when(catalog).loadTable(TableIdentifier.of("db", "tbl"));
    when(config.equalityDeleteResolverEnabled()).thenReturn(true);
    when(config.equalityDeleteResolverThreads()).thenReturn(2);
    when(config.equalityDeleteResolverBranch()).thenReturn("streamkap-ingest");
    when(config.equalityDeleteResolverDistributed()).thenReturn(true);
    when(config.equalityDeleteResolverDistributedTimeoutMs()).thenReturn(60_000L);
    // no worker acknowledges: computed here after the ack timeout, not the whole timeout
    when(config.equalityDeleteResolverDistributedAckTimeoutMs()).thenReturn(1_000L);
    when(config.commitIntervalMs()).thenReturn(0);
    when(config.commitTimeoutMs()).thenReturn(Integer.MAX_VALUE);
    MockConsumer<String, byte[]> collector = new MockConsumer<>(OffsetResetStrategy.LATEST);
    TopicPartition tp = new TopicPartition(CTL_TOPIC_NAME, 0);
    collector.updatePartitions(
        CTL_TOPIC_NAME, List.of(new PartitionInfo(CTL_TOPIC_NAME, 0, null, null, null)));
    collector.updateEndOffsets(ImmutableMap.of(tp, 0L));
    when(clientFactory.createConsumer(argThat(id -> id != null && id.contains("-resolve-"))))
        .thenReturn(collector);

    Coordinator coordinator =
        new Coordinator(
            catalog, config, ImmutableList.of(), clientFactory, mock(SinkTaskContext.class));
    coordinator.start();
    initConsumer();
    coordinator.process();
    UUID commitId =
        ((StartCommit) AvroUtil.decode(producer.history().get(0).value()).payload()).commitId();

    Event written =
        new Event(
            config.connectGroupId(),
            new DataWritten(
                StructType.of(),
                commitId,
                TableReference.of("catalog", TableIdentifier.of("db", "tbl"), null),
                ResolveTestTables.dataFiles(dayTable, 5, 12, 3),
                ResolveTestTables.deleteFiles(dayTable, 5, 12, 6)));
    consumer.addRecord(
        new ConsumerRecord<>(CTL_TOPIC_NAME, 0, 1, "worker-a", AvroUtil.encode(written)));
    Event complete =
        new Event(
            config.connectGroupId(),
            new DataComplete(
                commitId,
                ImmutableList.of(new TopicPartitionOffset("topic", 1, 1L, EventTestUtil.now()))));
    consumer.addRecord(
        new ConsumerRecord<>(CTL_TOPIC_NAME, 0, 2, "worker-a", AvroUtil.encode(complete)));
    coordinator.process();

    List<Event> sent =
        producer.history().stream()
            .map(record -> AvroUtil.decode(record.value()))
            .collect(Collectors.toList());
    List<ResolveRequest> requests =
        sent.stream()
            .filter(event -> event.type() == PayloadType.RESOLVE_REQUEST)
            .map(event -> (ResolveRequest) event.payload())
            .collect(Collectors.toList());
    assertThat(requests).hasSize(1);
    assertThat(requests.get(0).owners()).containsExactly("worker-a");
    assertThat(requests.get(0).branch()).isEqualTo("streamkap-ingest");
    assertThat(sent.get(sent.size() - 1).type()).isEqualTo(PayloadType.COMMIT_COMPLETE);

    dayTable.refresh();
    Snapshot ingest = dayTable.snapshot("streamkap-ingest");
    assertThat(dayTable.currentSnapshot().snapshotId()).isEqualTo(ingest.snapshotId());
    assertThat(ingest.summary())
        .containsEntry(DistributedResolver.SHARDS_PROP, "1")
        .containsEntry(DistributedResolver.SHARDS_LOCAL_PROP, "1")
        .containsEntry(OFFSETS_SNAPSHOT_PROP, "{\"0\":3}");
    Snapshot dataCommit = dayTable.snapshot(ingest.parentId());
    assertThat(dataCommit.summary()).containsEntry(COMMIT_ID_SNAPSHOT_PROP, commitId.toString());
    assertThat(ResolveTestTables.rowsAt(dayTable, ingest.snapshotId()))
        .isEqualTo(ResolveTestTables.rowsAt(dayTable, dataCommit.snapshotId()));
    assertThat(EqualityDeleteResolver.liveEqualityDeletes(dayTable, ingest)).isEmpty();
    ResolveAssertions.assertBigQueryReadable(dayTable, ingest, true);
    coordinator.terminate();
  }
}
