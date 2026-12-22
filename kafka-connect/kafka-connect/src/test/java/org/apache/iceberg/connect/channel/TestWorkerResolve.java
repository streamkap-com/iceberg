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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.File;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.connect.data.EqualityDeleteResolver;
import org.apache.iceberg.connect.data.ResolveManifests;
import org.apache.iceberg.connect.data.ResolveShards;
import org.apache.iceberg.connect.data.ResolveTestTables;
import org.apache.iceberg.connect.data.SinkWriter;
import org.apache.iceberg.connect.events.AvroUtil;
import org.apache.iceberg.connect.events.Event;
import org.apache.iceberg.connect.events.PayloadType;
import org.apache.iceberg.connect.events.ResolveRequest;
import org.apache.iceberg.connect.events.Resolved;
import org.apache.iceberg.connect.events.TableReference;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.util.ContentFileUtil;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.connect.sink.SinkTaskContext;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Streamkap: a worker answering RESOLVE_REQUEST on its resolve thread, and when it must not. */
public class TestWorkerResolve extends ChannelTestBase {
  private static final TableReference REF =
      TableReference.of("catalog", TableIdentifier.of("db", "t"), null);

  @TempDir File tempDir;
  private Table resolveTable;
  private Catalog resolveCatalog;
  private Worker worker;
  private long offset = 1;

  @BeforeEach
  public void setUpWorker() {
    resolveTable = ResolveTestTables.dayTable(tempDir, "t", 3, 12, 2);
    resolveCatalog = mock(Catalog.class);
    when(resolveCatalog.loadTable(any())).thenReturn(resolveTable);
    when(config.equalityDeleteResolverDistributed()).thenReturn(true);
    when(config.equalityDeleteResolverDistributedThreads()).thenReturn(2);
    when(config.equalityDeleteResolverKeyCacheBytes()).thenReturn(1L << 24);
    SinkWriter sinkWriter = mock(SinkWriter.class);
    worker =
        new Worker(config, clientFactory, sinkWriter, mock(SinkTaskContext.class), resolveCatalog);
    worker.start();
    initConsumer();
  }

  private void request(List<String> owners, long deadlineMs) {
    Event event =
        new Event(
            config.connectGroupId(),
            new ResolveRequest(
                UUID.randomUUID(),
                REF,
                null,
                resolveTable.currentSnapshot().snapshotId(),
                owners,
                deadlineMs));
    consumer.addRecord(
        new ConsumerRecord<>(CTL_TOPIC_NAME, 0, offset++, "coordinator", AvroUtil.encode(event)));
    worker.process();
  }

  private List<Resolved> answers() {
    return producer.history().stream()
        .map(record -> AvroUtil.decode(record.value()))
        .filter(event -> event.type() == PayloadType.RESOLVED)
        .map(event -> (Resolved) event.payload())
        .filter(resolved -> !resolved.ack())
        .collect(Collectors.toList());
  }

  private List<Resolved> acks() {
    return producer.history().stream()
        .map(record -> AvroUtil.decode(record.value()))
        .filter(event -> event.type() == PayloadType.RESOLVED)
        .map(event -> (Resolved) event.payload())
        .filter(Resolved::ack)
        .collect(Collectors.toList());
  }

  private List<Resolved> awaitAnswers(int count) throws InterruptedException {
    long until = System.currentTimeMillis() + 60_000;
    while (answers().size() < count && System.currentTimeMillis() < until) {
      Thread.sleep(50);
    }
    return answers();
  }

  @Test
  public void testWorkerAnswersItsShardsWithADeleteManifest() throws InterruptedException {
    String me = worker.producerId();
    // shards 0 and 2 of 3
    request(List.of(me, "someone-else", me), System.currentTimeMillis() + 60_000);
    List<Resolved> answers = awaitAnswers(1);
    assertThat(answers).hasSize(1);
    Resolved answer = answers.get(0);
    assertThat(answer.owner()).isEqualTo(me);
    assertThat(answer.shards()).containsExactly(0, 2);
    assertThat(answer.error()).isNull();
    // acknowledged first, from the task thread, with the same shards
    assertThat(acks()).hasSize(1);
    assertThat(acks().get(0).shards()).containsExactly(0, 2);
    assertThat(acks().get(0).owner()).isEqualTo(me);

    List<ManifestFile> manifests =
        answer.manifests().stream().map(ResolveManifests::decode).collect(Collectors.toList());
    List<DeleteFile> sent = ResolveManifests.read(resolveTable, manifests);
    EqualityDeleteResolver.Shard expected =
        new EqualityDeleteResolver(1)
            .computeShard(
                resolveTable,
                resolveTable.currentSnapshot().snapshotId(),
                ResolveShards.owning(resolveTable, ImmutableSet.of(0, 2), 3),
                () -> false);
    assertThat(byDataFile(sent)).isNotEmpty().isEqualTo(byDataFile(expected.positionDeletes()));
    sent.forEach(
        file -> assertThat(resolveTable.io().newInputFile(file.location()).exists()).isTrue());
    worker.stop();
  }

  @Test
  public void testRequestForOtherWorkersOrPastItsDeadlineIsNotAnswered()
      throws InterruptedException {
    request(List.of("someone-else"), System.currentTimeMillis() + 60_000);
    request(List.of(worker.producerId()), System.currentTimeMillis() - 1);
    Thread.sleep(500);
    assertThat(answers()).isEmpty();
    assertThat(acks()).isEmpty();
    worker.stop();
  }

  @Test
  public void testDeadlinePassingDuringTheComputeSendsNothing() throws InterruptedException {
    when(resolveCatalog.loadTable(any()))
        .thenAnswer(
            invocation -> {
              Thread.sleep(1_000);
              return resolveTable;
            });
    request(List.of(worker.producerId()), System.currentTimeMillis() + 300);
    Thread.sleep(3_000);
    assertThat(answers()).isEmpty();
    worker.stop();
    // stopped after the deadline: no "worker stopped" answer either
    assertThat(answers()).isEmpty();
  }

  @Test
  public void testStoppedWorkerReportsItsShardsSoTheCoordinatorNeedNotWait()
      throws InterruptedException {
    when(resolveCatalog.loadTable(any()))
        .thenAnswer(
            invocation -> {
              Thread.sleep(20_000);
              return resolveTable;
            });
    request(List.of(worker.producerId()), System.currentTimeMillis() + 60_000);
    Thread.sleep(300);
    long start = System.currentTimeMillis();
    worker.stop("revoke");
    assertThat(System.currentTimeMillis() - start).isLessThan(15_000);
    List<Resolved> answers = answers();
    assertThat(answers).hasSize(1);
    assertThat(answers.get(0).error()).isNotNull();
    assertThat(answers.get(0).manifests()).isEmpty();
    assertThat(answers.get(0).shards()).containsExactly(0);
  }

  private static Map<String, Long> byDataFile(List<DeleteFile> files) {
    Map<String, Long> counts = Maps.newTreeMap();
    for (DeleteFile file : files) {
      counts.put(ContentFileUtil.referencedDataFileLocation(file), file.recordCount());
    }
    return counts;
  }
}
