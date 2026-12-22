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
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.connect.events.AvroUtil;
import org.apache.iceberg.connect.events.CommitComplete;
import org.apache.iceberg.connect.events.CommitToTable;
import org.apache.iceberg.connect.events.DataComplete;
import org.apache.iceberg.connect.events.DataWritten;
import org.apache.iceberg.connect.events.Event;
import org.apache.iceberg.connect.events.PayloadType;
import org.apache.iceberg.connect.events.StartCommit;
import org.apache.iceberg.connect.events.TableReference;
import org.apache.iceberg.connect.events.TopicPartitionOffset;
import org.apache.iceberg.connect.streamkap.ProgressTicker;
import org.apache.iceberg.connect.streamkap.TestProgressTicker;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Streams;
import org.apache.iceberg.types.Types.StructType;
import org.apache.kafka.clients.admin.MemberAssignment;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.sink.SinkTaskContext;
import org.junit.jupiter.api.Test;

public class TestCoordinator extends ChannelTestBase {

  private Coordinator lastCoordinator;

  @Test
  public void testCommitAppend() {
    assertThat(table.snapshots()).isEmpty();

    OffsetDateTime ts = EventTestUtil.now();
    UUID commitId =
        coordinatorTest(ImmutableList.of(EventTestUtil.createDataFile()), ImmutableList.of(), ts);
    table.refresh();

    assertThat(producer.history()).hasSize(3);
    assertCommitTable(1, commitId, ts);
    assertCommitComplete(2, commitId, ts);

    List<Snapshot> snapshots = ImmutableList.copyOf(table.snapshots());
    assertThat(snapshots).hasSize(1);

    Snapshot snapshot = snapshots.get(0);
    assertThat(snapshot.operation()).isEqualTo(DataOperations.APPEND);
    assertThat(snapshot.addedDataFiles(table.io())).hasSize(1);
    assertThat(snapshot.addedDeleteFiles(table.io())).isEmpty();

    assertThat(snapshot.summary())
        .containsEntry(COMMIT_ID_SNAPSHOT_PROP, commitId.toString())
        .containsEntry(OFFSETS_SNAPSHOT_PROP, "{\"0\":3}")
        .containsEntry(VALID_THROUGH_TS_SNAPSHOT_PROP, ts.toString());
  }

  @Test
  public void testCommitDelta() {
    OffsetDateTime ts = EventTestUtil.now();
    UUID commitId =
        coordinatorTest(
            ImmutableList.of(EventTestUtil.createDataFile()),
            ImmutableList.of(EventTestUtil.createDeleteFile()),
            ts);

    assertThat(producer.history()).hasSize(3);
    assertCommitTable(1, commitId, ts);
    assertCommitComplete(2, commitId, ts);

    List<Snapshot> snapshots = ImmutableList.copyOf(table.snapshots());
    assertThat(snapshots).hasSize(1);

    Snapshot snapshot = snapshots.get(0);
    assertThat(snapshot.operation()).isEqualTo(DataOperations.OVERWRITE);
    assertThat(snapshot.addedDataFiles(table.io())).hasSize(1);
    assertThat(snapshot.addedDeleteFiles(table.io())).hasSize(1);

    assertThat(snapshot.summary())
        .containsEntry(COMMIT_ID_SNAPSHOT_PROP, commitId.toString())
        .containsEntry(OFFSETS_SNAPSHOT_PROP, "{\"0\":3}")
        .containsEntry(VALID_THROUGH_TS_SNAPSHOT_PROP, ts.toString());
  }

  @Test
  public void testResolverCommitsToItsBranchThenPublishesMain() {
    when(config.equalityDeleteResolverEnabled()).thenReturn(true);
    when(config.equalityDeleteResolverThreads()).thenReturn(2);
    when(config.equalityDeleteResolverBranch()).thenReturn("streamkap-ingest");
    OffsetDateTime ts = EventTestUtil.now();
    UUID commitId =
        coordinatorTest(
            ImmutableList.of(EventTestUtil.createDataFile()),
            ImmutableList.of(EventTestUtil.createDeleteFile()),
            ts);

    table.refresh();
    Snapshot ingest = table.snapshot("streamkap-ingest");
    assertThat(ingest).isNotNull();
    // main is published by fast-forward to the resolved ingest head
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(ingest.snapshotId());
    // the equality delete of this commit applied to no older file: resolved away, not on main
    assertThat(ingest.summary()).containsEntry("streamkap.equality-deletes-resolved", "1");
    assertThat(ingest.summary()).containsEntry(OFFSETS_SNAPSHOT_PROP, "{\"0\":3}");
    Snapshot sinkCommit = table.snapshot(ingest.parentId());
    assertThat(sinkCommit.summary()).containsEntry(COMMIT_ID_SNAPSHOT_PROP, commitId.toString());
    assertCommitComplete(2, commitId, ts);

    // one phase-breakdown line for the cycle, with the resolver time in it
    CommitPhases phases = lastCoordinator.lastCommitPhases();
    assertThat(phases.commitId()).isEqualTo(commitId);
    assertThat(phases.outcome()).isEqualTo(CommitPhases.OK);
    assertThat(phases.startToAnsweredMs()).isGreaterThanOrEqualTo(0);
    assertThat(phases.toString())
        .startsWith("Commit " + commitId + " phases: outcome=ok partial=false total_ms=")
        .contains(
            "prev_end_to_start_ms=-1",
            "answered_partitions=1/0",
            "member_answer_ms={unknown=",
            "tables=1",
            "table_commit_ms=",
            "resolve_ms=",
            "fast_forward_ms=",
            "commit_complete_ms=",
            "compaction_ms=-1",
            "expiry_ms=-1");
  }

  @Test
  public void testUnresolvedEqualityDeletesAreResolvedBeforePublishing() {
    when(config.equalityDeleteResolverEnabled()).thenReturn(true);
    when(config.equalityDeleteResolverThreads()).thenReturn(2);
    when(config.equalityDeleteResolverBranch()).thenReturn("streamkap-ingest");
    // an earlier cycle committed an equality delete to the ingest branch, then its resolve was cut
    table
        .newRowDelta()
        .addRows(EventTestUtil.createDataFile("data-earlier.parquet"))
        .addDeletes(EventTestUtil.createDeleteFile("eq-earlier.parquet"))
        .toBranch("streamkap-ingest")
        .commit();
    table.refresh();
    assertThat(table.snapshot("streamkap-ingest").summary())
        .containsEntry(SnapshotSummary.TOTAL_EQ_DELETES_PROP, "1");

    // this cycle carries no delete file, so it does not ask for a resolve itself
    coordinatorTest(
        ImmutableList.of(EventTestUtil.createDataFile("data-append.parquet")),
        ImmutableList.of(),
        EventTestUtil.now());

    table.refresh();
    Snapshot ingest = table.snapshot("streamkap-ingest");
    assertThat(ingest.summary()).containsEntry(SnapshotSummary.TOTAL_EQ_DELETES_PROP, "0");
    // main reaches the ingest head only after the leftover equality delete was resolved
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(ingest.snapshotId());
  }

  @Test
  public void testAsyncExpiryDoesNotBlockCommits() throws Exception {
    when(config.compactionEnabled()).thenReturn(true);
    when(config.compactionTargetFileSizeBytes()).thenReturn(512L * 1024 * 1024);
    when(config.compactionMinSmallFiles()).thenReturn(100); // no rewrite, expiry only
    when(config.compactionMaxFilesPerRun()).thenReturn(100);
    when(config.compactionExpireSnapshots()).thenReturn(true);
    when(config.compactionExpireAsync()).thenReturn(true);
    when(config.compactionRetainLast()).thenReturn(1);
    when(config.compactionEqualityDeleteRecordThreshold()).thenReturn(50_000L);
    when(config.compactionDeleteFileThreshold()).thenReturn(1000);
    when(config.compactionMaxRewriteBytes()).thenReturn(Long.MAX_VALUE);
    when(config.compactionThreads()).thenReturn(1);
    when(config.compactionCommitThreshold()).thenReturn(1);
    when(config.commitIntervalMs()).thenReturn(0);
    when(config.commitTimeoutMs()).thenReturn(Integer.MAX_VALUE);

    // the expiry thread parks in loadTable until released
    CountDownLatch expiryStarted = new CountDownLatch(1);
    CountDownLatch releaseExpiry = new CountDownLatch(1);
    AtomicInteger expiryLoads = new AtomicInteger();
    doAnswer(
            invocation -> {
              if (Thread.currentThread().getName().startsWith("iceberg-expire-")) {
                expiryLoads.incrementAndGet();
                expiryStarted.countDown();
                assertThat(releaseExpiry.await(30, TimeUnit.SECONDS)).isTrue();
              }
              return invocation.callRealMethod();
            })
        .when(catalog)
        .loadTable(any());

    Coordinator coordinator =
        new Coordinator(
            catalog, config, ImmutableList.of(), clientFactory, mock(SinkTaskContext.class));
    coordinator.start();
    initConsumer();

    commitRound(coordinator, 1);
    assertThat(expiryStarted.await(30, TimeUnit.SECONDS)).isTrue();

    // expiry is parked: the next commit still lands, and its compaction run is skipped
    commitRound(coordinator, 3);
    table.refresh();
    assertThat(table.snapshots()).hasSize(2);
    long head = table.currentSnapshot().snapshotId();

    releaseExpiry.countDown();
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (Iterables.size(table.snapshots()) > 1 && System.nanoTime() < deadline) {
      Thread.sleep(50);
      table.refresh();
    }
    assertThat(table.snapshots()).hasSize(1);
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(head);
    assertThat(expiryLoads.get()).isEqualTo(1);
    coordinator.terminate();
  }

  @Test
  public void testHeartbeatWhileIdleAndWhileWaitingForAnswers() throws Exception {
    when(config.statsLogIntervalMs()).thenReturn(20L);
    when(config.commitIntervalMs()).thenReturn(Integer.MAX_VALUE);
    when(config.commitTimeoutMs()).thenReturn(Integer.MAX_VALUE);
    MemberDescription member =
        new MemberDescription(
            "m1",
            Optional.empty(),
            "client-a",
            "host",
            new MemberAssignment(
                ImmutableSet.of(
                    new TopicPartition(SRC_TOPIC_NAME, 0), new TopicPartition(SRC_TOPIC_NAME, 1))));
    List<String> lines = new CopyOnWriteArrayList<>();
    Consumer<String> listener = lines::add;
    ProgressTicker.addListener(listener);
    Coordinator coordinator =
        new Coordinator(
            catalog, config, ImmutableList.of(member), clientFactory, mock(SinkTaskContext.class));
    try {
      coordinator.start();
      initConsumer();

      // idle: no commit yet, the line still comes every interval
      String idle = awaitLine(lines, line -> line.startsWith("Coordinator state: phase=idle "));
      assertThat(idle)
          .contains("phase_elapsed_ms=", "commit_id=null", "answers=0/2")
          .contains("buffered_data_written=0", "ms_to_timeout=-1", "ms_to_next_commit=")
          .contains("last_commit_end_ago_ms=-1", "tables={}")
          .contains("heap_used_mb=", "heap_max_mb=", "old_gen_used_mb=", "old_gen_after_gc_mb=")
          .contains("gc_young_count=", "gc_young_ms=", "gc_old_count=", "gc_old_ms=")
          .contains(" window_ms=", "catalog_load_table_calls=0", "table_commit_calls=0")
          .contains("resolve_calls=0", "fast_forward_calls=0")
          .doesNotContain("missing=");

      // START_COMMIT sent, no member answered
      when(config.commitIntervalMs()).thenReturn(0);
      coordinator.process();
      String waiting =
          awaitLine(lines, line -> line.startsWith("Coordinator state: phase=waiting_answers "));
      assertThat(waiting)
          .doesNotContain("commit_id=null")
          .contains("answers=0/2", "missing={client-a=[src-topic-0,src-topic-1]}")
          .contains("buffered_data_written=0", "ms_to_timeout=", "last_commit_end_ago_ms=-1");
    } finally {
      coordinator.terminate();
      ProgressTicker.removeListener(listener);
    }
    TestProgressTicker.awaitNoTickerThreads();
  }

  private static String awaitLine(List<String> lines, Predicate<String> match)
      throws InterruptedException {
    long deadline = System.nanoTime() + 10_000_000_000L;
    while (System.nanoTime() < deadline) {
      for (String line : lines) {
        if (match.test(line)) {
          return line;
        }
      }
      Thread.sleep(5);
    }
    throw new AssertionError("No matching heartbeat line in " + lines);
  }

  /** One START_COMMIT, DATA_WRITTEN, DATA_COMPLETE cycle; records start at the given offset. */
  private void commitRound(Coordinator coordinator, long firstOffset) {
    int sent = producer.history().size();
    coordinator.process();
    Event commitRequest = AvroUtil.decode(producer.history().get(sent).value());
    assertThat(commitRequest.type()).isEqualTo(PayloadType.START_COMMIT);
    UUID commitId = ((StartCommit) commitRequest.payload()).commitId();

    Event written =
        new Event(
            config.connectGroupId(),
            new DataWritten(
                StructType.of(),
                commitId,
                TableReference.of("catalog", TableIdentifier.of("db", "tbl"), null),
                ImmutableList.of(EventTestUtil.createDataFile()),
                ImmutableList.of()));
    consumer.addRecord(
        new ConsumerRecord<>(CTL_TOPIC_NAME, 0, firstOffset, "key", AvroUtil.encode(written)));
    Event complete =
        new Event(
            config.connectGroupId(),
            new DataComplete(
                commitId,
                ImmutableList.of(
                    new TopicPartitionOffset("topic", 1, firstOffset, EventTestUtil.now()))));
    consumer.addRecord(
        new ConsumerRecord<>(CTL_TOPIC_NAME, 0, firstOffset + 1, "key", AvroUtil.encode(complete)));
    coordinator.process();
  }

  @Test
  public void testOlderCycleCommittedFirstOnItsOwnSequenceNumber() {
    when(config.commitPerCycleSnapshots()).thenReturn(true);
    UUID olderId = UUID.randomUUID();
    DataFile olderData = EventTestUtil.createDataFile("data-older.parquet");
    DataFile currentData = EventTestUtil.createDataFile("data-current.parquet");
    UUID commitId =
        coordinatorTestWithEvents(
            current ->
                ImmutableList.of(
                    dataWritten(olderId, olderData, "eq-older.parquet"),
                    dataWritten(current, currentData, "eq-current.parquet")));

    List<Snapshot> snapshots = ImmutableList.copyOf(table.snapshots());
    assertThat(snapshots).hasSize(2);
    Snapshot older = snapshots.get(0);
    Snapshot current = snapshots.get(1);

    // the older cycle: its own snapshot, no watermark, so a failed attempt re-reads its envelopes
    assertThat(older.summary())
        .containsEntry(COMMIT_ID_SNAPSHOT_PROP, olderId.toString())
        .doesNotContainKey(OFFSETS_SNAPSHOT_PROP);
    assertThat(locations(older)).containsExactly(olderData.location());

    assertThat(current.summary())
        .containsEntry(COMMIT_ID_SNAPSHOT_PROP, commitId.toString())
        .containsEntry(OFFSETS_SNAPSHOT_PROP, "{\"0\":4}");
    assertThat(locations(current)).containsExactly(currentData.location());
    // the current cycle's equality deletes now apply to the older cycle's rows
    assertThat(current.sequenceNumber()).isGreaterThan(older.sequenceNumber());
  }

  @Test
  public void testPerCycleSnapshotsOffCommitsAllCyclesInOneSnapshot() {
    UUID olderId = UUID.randomUUID();
    coordinatorTestWithEvents(
        current ->
            ImmutableList.of(
                dataWritten(
                    olderId, EventTestUtil.createDataFile("data-a.parquet"), "eq-a.parquet"),
                dataWritten(
                    current, EventTestUtil.createDataFile("data-b.parquet"), "eq-b.parquet")));

    List<Snapshot> snapshots = ImmutableList.copyOf(table.snapshots());
    assertThat(snapshots).hasSize(1);
    assertThat(locations(snapshots.get(0)))
        .containsExactlyInAnyOrder("data-a.parquet", "data-b.parquet");
  }

  @Test
  public void testCyclesOrderedByStartCommitNotByAnswerTime() throws InterruptedException {
    when(config.commitPerCycleSnapshots()).thenReturn(true);
    UUID oldest = UUID.randomUUID();
    UUID middle = UUID.randomUUID();
    // START_COMMIT of the oldest cycle first, then the middle one
    Event startOldest = new Event(config.connectGroupId(), new StartCommit(oldest));
    // event timestamps are in micros: keep the two START_COMMITs apart
    Thread.sleep(5);
    Event startMiddle = new Event(config.connectGroupId(), new StartCommit(middle));
    coordinatorTestWithEvents(
        current ->
            ImmutableList.of(
                startOldest,
                startMiddle,
                // the middle cycle answers before a lagging worker answers the oldest one
                dataWritten(
                    middle, EventTestUtil.createDataFile("data-middle.parquet"), "eq-m.parquet"),
                dataWritten(
                    oldest, EventTestUtil.createDataFile("data-oldest.parquet"), "eq-o.parquet"),
                dataWritten(
                    current,
                    EventTestUtil.createDataFile("data-current.parquet"),
                    "eq-c.parquet")));

    List<Snapshot> snapshots = ImmutableList.copyOf(table.snapshots());
    assertThat(snapshots).hasSize(3);
    assertThat(locations(snapshots.get(0))).containsExactly("data-oldest.parquet");
    assertThat(locations(snapshots.get(1))).containsExactly("data-middle.parquet");
    assertThat(locations(snapshots.get(2))).containsExactly("data-current.parquet");
  }

  @Test
  public void testOlderCycleFilesAnEarlierAttemptCommittedAreSkippedPerFile() {
    when(config.commitPerCycleSnapshots()).thenReturn(true);
    UUID olderId = UUID.randomUUID();
    DataFile workerA = EventTestUtil.createDataFile("data-worker-a.parquet");
    // an earlier attempt committed worker A's answer for the older cycle, then failed before the
    // watermark commit; worker C's answer for the same cycle arrived only afterwards
    table.newRowDelta().addRows(workerA).set(COMMIT_ID_SNAPSHOT_PROP, olderId.toString()).commit();

    DataFile workerC = EventTestUtil.createDataFile("data-worker-c.parquet");
    DataFile currentData = EventTestUtil.createDataFile("data-current.parquet");
    coordinatorTestWithEvents(
        current ->
            ImmutableList.of(
                dataWritten(olderId, workerA, "eq-a.parquet"),
                dataWritten(olderId, workerC, "eq-c.parquet"),
                dataWritten(current, currentData, "eq-current.parquet")));

    table.refresh();
    List<Snapshot> snapshots = ImmutableList.copyOf(table.snapshots());
    assertThat(snapshots).hasSize(3);
    // worker A's files were already there; eq-a.parquet was not, so it lands with worker C
    assertThat(locations(snapshots.get(1))).containsExactly("data-worker-c.parquet");
    assertThat(locations(snapshots.get(2))).containsExactly("data-current.parquet");
  }

  @Test
  public void testOlderCycleAlreadyCommittedByAnEarlierAttemptIsSkipped() {
    when(config.commitPerCycleSnapshots()).thenReturn(true);
    UUID olderId = UUID.randomUUID();
    DataFile olderData = EventTestUtil.createDataFile("data-older.parquet");
    DeleteFile olderDeletes = EventTestUtil.createDeleteFile("eq-older.parquet");
    table
        .newRowDelta()
        .addRows(olderData)
        .addDeletes(olderDeletes)
        .set(COMMIT_ID_SNAPSHOT_PROP, olderId.toString())
        .commit();

    DataFile currentData = EventTestUtil.createDataFile("data-current.parquet");
    coordinatorTestWithEvents(
        current ->
            ImmutableList.of(
                new Event(
                    config.connectGroupId(),
                    new DataWritten(
                        StructType.of(),
                        olderId,
                        TableReference.of("catalog", TableIdentifier.of("db", "tbl"), null),
                        ImmutableList.of(olderData),
                        ImmutableList.of(olderDeletes))),
                dataWritten(current, currentData, "eq-current.parquet")));

    table.refresh();
    List<Snapshot> snapshots = ImmutableList.copyOf(table.snapshots());
    assertThat(snapshots).hasSize(2);
    assertThat(locations(snapshots.get(1))).containsExactly(currentData.location());
  }

  @Test
  public void testCycleWithUnseenStartCommitIsOlderThanSeenOnes() {
    when(config.commitPerCycleSnapshots()).thenReturn(true);
    UUID unseen = UUID.randomUUID();
    UUID seen = UUID.randomUUID();
    Event startSeen = new Event(config.connectGroupId(), new StartCommit(seen));
    coordinatorTestWithEvents(
        current ->
            ImmutableList.of(
                startSeen,
                dataWritten(
                    seen, EventTestUtil.createDataFile("data-seen.parquet"), "eq-s.parquet"),
                // its START_COMMIT came before the replay position; it answers last
                dataWritten(
                    unseen, EventTestUtil.createDataFile("data-unseen.parquet"), "eq-u.parquet"),
                dataWritten(
                    current,
                    EventTestUtil.createDataFile("data-current.parquet"),
                    "eq-c.parquet")));

    List<Snapshot> snapshots = ImmutableList.copyOf(table.snapshots());
    assertThat(snapshots).hasSize(3);
    assertThat(locations(snapshots.get(0))).containsExactly("data-unseen.parquet");
    assertThat(locations(snapshots.get(1))).containsExactly("data-seen.parquet");
    assertThat(locations(snapshots.get(2))).containsExactly("data-current.parquet");
  }

  @Test
  public void testSingleOlderCycleACoordinatorAlreadyCommittedIsNotAddedTwice() {
    when(config.commitPerCycleSnapshots()).thenReturn(true);
    UUID olderId = UUID.randomUUID();
    DataFile olderData = EventTestUtil.createDataFile("data-older.parquet");
    DeleteFile olderDeletes = EventTestUtil.createDeleteFile("eq-older.parquet");
    // another coordinator committed the older cycle (no watermark); this one has only that cycle
    table
        .newRowDelta()
        .addRows(olderData)
        .addDeletes(olderDeletes)
        .set(COMMIT_ID_SNAPSHOT_PROP, olderId.toString())
        .commit();

    coordinatorTestWithEvents(
        current ->
            ImmutableList.of(
                new Event(
                    config.connectGroupId(),
                    new DataWritten(
                        StructType.of(),
                        olderId,
                        TableReference.of("catalog", TableIdentifier.of("db", "tbl"), null),
                        ImmutableList.of(olderData),
                        ImmutableList.of(olderDeletes)))));

    table.refresh();
    assertThat(ImmutableList.copyOf(table.snapshots())).hasSize(1);
  }

  @Test
  public void testFlagOffSkipsFilesOfAPendingOlderCycleSnapshot() {
    UUID olderId = UUID.randomUUID();
    DataFile olderData = EventTestUtil.createDataFile("data-older.parquet");
    // committed while the flag was on; the final commit failed, then the flag was turned off
    table
        .newRowDelta()
        .addRows(olderData)
        .set(COMMIT_ID_SNAPSHOT_PROP, olderId.toString())
        .commit();

    DataFile currentData = EventTestUtil.createDataFile("data-current.parquet");
    coordinatorTestWithEvents(
        current ->
            ImmutableList.of(
                dataWritten(olderId, olderData, "eq-older.parquet"),
                dataWritten(current, currentData, "eq-current.parquet")));

    table.refresh();
    List<Snapshot> snapshots = ImmutableList.copyOf(table.snapshots());
    assertThat(snapshots).hasSize(2);
    assertThat(locations(snapshots.get(1))).containsExactly(currentData.location());
  }

  private Event dataWritten(UUID commitId, DataFile dataFile, String deletePath) {
    return new Event(
        config.connectGroupId(),
        new DataWritten(
            StructType.of(),
            commitId,
            TableReference.of("catalog", TableIdentifier.of("db", "tbl"), null),
            ImmutableList.of(dataFile),
            ImmutableList.of(EventTestUtil.createDeleteFile(deletePath))));
  }

  private List<String> locations(Snapshot snapshot) {
    return Streams.stream(snapshot.addedDataFiles(table.io()))
        .map(ContentFile::location)
        .collect(Collectors.toList());
  }

  /** Starts a commit, then feeds the events built for its commit id and a DATA_COMPLETE. */
  private UUID coordinatorTestWithEvents(Function<UUID, List<Event>> events) {
    when(config.commitIntervalMs()).thenReturn(0);
    when(config.commitTimeoutMs()).thenReturn(Integer.MAX_VALUE);

    SinkTaskContext context = mock(SinkTaskContext.class);
    Coordinator coordinator =
        new Coordinator(catalog, config, ImmutableList.of(), clientFactory, context);
    lastCoordinator = coordinator;
    coordinator.start();
    initConsumer();

    coordinator.process();
    UUID commitId =
        ((StartCommit) AvroUtil.decode(producer.history().get(0).value()).payload()).commitId();

    long offset = 1;
    for (Event event : events.apply(commitId)) {
      consumer.addRecord(
          new ConsumerRecord<>(CTL_TOPIC_NAME, 0, offset++, "key", AvroUtil.encode(event)));
    }
    Event commitReady =
        new Event(
            config.connectGroupId(),
            new DataComplete(
                commitId,
                ImmutableList.of(new TopicPartitionOffset("topic", 1, 1L, EventTestUtil.now()))));
    consumer.addRecord(
        new ConsumerRecord<>(CTL_TOPIC_NAME, 0, offset, "key", AvroUtil.encode(commitReady)));

    coordinator.process();
    return commitId;
  }

  @Test
  public void testCommitNoFiles() {
    OffsetDateTime ts = EventTestUtil.now();
    UUID commitId = coordinatorTest(ImmutableList.of(), ImmutableList.of(), ts);

    assertThat(producer.history()).hasSize(2);
    assertCommitComplete(1, commitId, ts);

    assertThat(table.snapshots()).isEmpty();
  }

  @Test
  public void testCommitError() {
    // this spec isn't registered with the table
    PartitionSpec badPartitionSpec =
        PartitionSpec.builderFor(SCHEMA).withSpecId(1).identity("id").build();
    DataFile badDataFile =
        DataFiles.builder(badPartitionSpec)
            .withPath(UUID.randomUUID() + ".parquet")
            .withFormat(FileFormat.PARQUET)
            .withFileSizeInBytes(100L)
            .withRecordCount(5)
            .build();

    coordinatorTest(ImmutableList.of(badDataFile), ImmutableList.of(), null);

    // no commit messages sent
    assertThat(producer.history()).hasSize(1);

    assertThat(table.snapshots()).isEmpty();
  }

  private void assertCommitTable(int idx, UUID commitId, OffsetDateTime ts) {
    byte[] bytes = producer.history().get(idx).value();
    Event commitTable = AvroUtil.decode(bytes);
    assertThat(commitTable.type()).isEqualTo(PayloadType.COMMIT_TO_TABLE);
    CommitToTable commitToTablePayload = (CommitToTable) commitTable.payload();
    assertThat(commitToTablePayload.commitId()).isEqualTo(commitId);
    assertThat(commitToTablePayload.tableReference().identifier().toString())
        .isEqualTo(TABLE_IDENTIFIER.toString());
    assertThat(commitToTablePayload.validThroughTs()).isEqualTo(ts);
  }

  private void assertCommitComplete(int idx, UUID commitId, OffsetDateTime ts) {
    byte[] bytes = producer.history().get(idx).value();
    Event commitComplete = AvroUtil.decode(bytes);
    assertThat(commitComplete.type()).isEqualTo(PayloadType.COMMIT_COMPLETE);
    CommitComplete commitCompletePayload = (CommitComplete) commitComplete.payload();
    assertThat(commitCompletePayload.commitId()).isEqualTo(commitId);
    assertThat(commitCompletePayload.validThroughTs()).isEqualTo(ts);
  }

  private UUID coordinatorTest(
      List<DataFile> dataFiles, List<DeleteFile> deleteFiles, OffsetDateTime ts) {
    when(config.commitIntervalMs()).thenReturn(0);
    when(config.commitTimeoutMs()).thenReturn(Integer.MAX_VALUE);

    SinkTaskContext context = mock(SinkTaskContext.class);
    Coordinator coordinator =
        new Coordinator(catalog, config, ImmutableList.of(), clientFactory, context);
    lastCoordinator = coordinator;
    coordinator.start();

    // init consumer after subscribe()
    initConsumer();

    coordinator.process();

    assertThat(producer.transactionCommitted()).isTrue();
    assertThat(producer.history()).hasSize(1);

    byte[] bytes = producer.history().get(0).value();
    Event commitRequest = AvroUtil.decode(bytes);
    assertThat(commitRequest.type()).isEqualTo(PayloadType.START_COMMIT);

    UUID commitId = ((StartCommit) commitRequest.payload()).commitId();

    Event commitResponse =
        new Event(
            config.connectGroupId(),
            new DataWritten(
                StructType.of(),
                commitId,
                TableReference.of("catalog", TableIdentifier.of("db", "tbl"), null),
                dataFiles,
                deleteFiles));
    bytes = AvroUtil.encode(commitResponse);
    consumer.addRecord(new ConsumerRecord<>(CTL_TOPIC_NAME, 0, 1, "key", bytes));

    Event commitReady =
        new Event(
            config.connectGroupId(),
            new DataComplete(
                commitId, ImmutableList.of(new TopicPartitionOffset("topic", 1, 1L, ts))));
    bytes = AvroUtil.encode(commitReady);
    consumer.addRecord(new ConsumerRecord<>(CTL_TOPIC_NAME, 0, 2, "key", bytes));

    when(config.commitIntervalMs()).thenReturn(0);

    coordinator.process();

    return commitId;
  }

  @Test
  public void testCoordinatorRunning() {
    TopicPartition tp0 = new TopicPartition(SRC_TOPIC_NAME, 0);
    TopicPartition tp1 = new TopicPartition(SRC_TOPIC_NAME, 1);
    TopicPartition tp2 = new TopicPartition(SRC_TOPIC_NAME, 2);

    // Assigning three topic partitions tp0, tp1, and tp2. This will be elected as leader as it has
    // tp0.
    sourceConsumer.rebalance(Lists.newArrayList(tp0, tp1, tp2));
    assertThat(mockIcebergSinkTask.isCoordinatorRunning()).isTrue();

    // Now revoking the partition 2, this should not close the coordinator as this task still has
    // the zeroth partition
    sourceConsumer.rebalance(Lists.newArrayList(tp0, tp1));
    assertThat(mockIcebergSinkTask.isCoordinatorRunning()).isTrue();

    // Now finally revoking partition zero and this should result in the closure of the coordinator
    sourceConsumer.rebalance(ImmutableList.of(tp1));
    assertThat(mockIcebergSinkTask.isCoordinatorRunning()).isFalse();
  }

  @Test
  public void testCoordinatorCommittedOffsetMerging() {
    // Set the initial offsets based on a message from partition 1
    table
        .newAppend()
        .appendFile(EventTestUtil.createDataFile())
        .set(OFFSETS_SNAPSHOT_PROP, "{\"1\":7}")
        .commit();

    table.refresh();
    assertThat(table.snapshots()).hasSize(1);
    assertThat(table.currentSnapshot().summary()).containsEntry(OFFSETS_SNAPSHOT_PROP, "{\"1\":7}");

    // Trigger commit to the table that will include partition 0 offsets
    coordinatorTest(
        ImmutableList.of(EventTestUtil.createDataFile()), ImmutableList.of(), EventTestUtil.now());

    // Assert that the table was not updated and both offsets are represented
    table.refresh();
    assertThat(table.snapshots()).hasSize(2);
    assertThat(table.currentSnapshot().summary())
        .containsEntry(OFFSETS_SNAPSHOT_PROP, "{\"0\":3,\"1\":7}");
  }

  @Test
  public void testCoordinatorCommittedOffsetValidation() {
    // This test demonstrates that the Coordinator's validateAndCommit method
    // prevents commits when another independent commit has updated the offsets
    // during the commit process

    // Set the initial offsets
    table
        .newAppend()
        .appendFile(EventTestUtil.createDataFile())
        .set(OFFSETS_SNAPSHOT_PROP, "{\"0\":1}")
        .commit();

    Table frozenTable = catalog.loadTable(TABLE_IDENTIFIER);

    // return the original table state on the first load, so that the update will happen
    // during the commit refresh
    when(catalog.loadTable(TABLE_IDENTIFIER)).thenReturn(frozenTable).thenCallRealMethod();

    // Independently update the offsets
    table
        .newAppend()
        .appendFile(EventTestUtil.createDataFile())
        .set(OFFSETS_SNAPSHOT_PROP, "{\"0\":7}")
        .commit();

    assertThat(table.snapshots()).hasSize(2);
    Snapshot firstSnapshot = table.currentSnapshot();
    assertThat(firstSnapshot.summary()).containsEntry(OFFSETS_SNAPSHOT_PROP, "{\"0\":7}");

    // Trigger commit to the table
    coordinatorTest(
        ImmutableList.of(EventTestUtil.createDataFile()), ImmutableList.of(), EventTestUtil.now());

    // Assert that the table was not updated and offsets remain
    table.refresh();
    assertThat(table.snapshots()).hasSize(2);
    assertThat(firstSnapshot.summary()).containsEntry(OFFSETS_SNAPSHOT_PROP, "{\"0\":7}");
  }
}
