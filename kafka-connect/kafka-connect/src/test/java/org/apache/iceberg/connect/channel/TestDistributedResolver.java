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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.File;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.connect.data.EqualityDeleteResolver;
import org.apache.iceberg.connect.data.ResolveAssertions;
import org.apache.iceberg.connect.data.ResolveManifests;
import org.apache.iceberg.connect.data.ResolveShards;
import org.apache.iceberg.connect.data.ResolveTestTables;
import org.apache.iceberg.connect.events.AvroUtil;
import org.apache.iceberg.connect.events.Event;
import org.apache.iceberg.connect.events.ResolveRequest;
import org.apache.iceberg.connect.events.Resolved;
import org.apache.iceberg.connect.events.TableReference;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Streamkap: the coordinator side of the distributed resolve against scripted workers that compute
 * their shards for real (each on its own table instance, like another pod) and answer, stay silent,
 * fail, answer twice, answer late, or claim shards they do not own. Every case must end with the
 * branch exact (the rows of the unresolved snapshot), no equality delete, the central resolve's
 * position deletes, BigQuery-readable, and the task manifests deleted.
 */
public class TestDistributedResolver {
  private static final String CTL = "ctl-topic";
  private static final String GROUP = "cg-connect";
  private static final String BRANCH = "ingest";
  private static final List<String> WORKERS = List.of("w-2", "w-1", "w-3");

  enum Behavior {
    ANSWER,
    SILENT,
    ERROR,
    DUPLICATE,
    EXACT_DUPLICATE,
    LATE,
    WRONG_OWNER,
    ACK_THEN_SLOW
  }

  @TempDir File tempDir;

  private Table table;
  private Snapshot head;
  private List<String> expected;
  private Map<String, List<Long>> reference;
  private MockConsumer<String, byte[]> collector;
  private KafkaClientFactory clientFactory;
  private final AtomicLong offsets = new AtomicLong();
  private final AtomicBoolean terminated = new AtomicBoolean();
  private final List<Thread> threads = Collections.synchronizedList(Lists.newArrayList());

  @BeforeEach
  public void before() {
    table = ResolveTestTables.dayTable(tempDir, "t", 7, 20, 2);
    long snapshotId = table.currentSnapshot().snapshotId();
    table.manageSnapshots().createBranch(BRANCH, snapshotId).commit();
    table.manageSnapshots().createBranch("central", snapshotId).commit();
    table.refresh();
    head = table.snapshot(BRANCH);
    expected = ResolveTestTables.rowsAt(table, snapshotId);
    new EqualityDeleteResolver(2).resolve(table, "central");
    reference = ResolveTestTables.positionDeletes(table, "central");
    assertThat(reference).isNotEmpty();
    newCollector();
  }

  @AfterEach
  public void after() throws InterruptedException {
    for (Thread thread : Lists.newArrayList(threads)) {
      thread.join(30_000);
    }
  }

  private void newCollector() {
    collector = new MockConsumer<>(OffsetResetStrategy.LATEST);
    TopicPartition tp = new TopicPartition(CTL, 0);
    collector.updatePartitions(CTL, List.of(new PartitionInfo(CTL, 0, null, null, null)));
    collector.updateBeginningOffsets(ImmutableMap.of(tp, 0L));
    collector.updateEndOffsets(ImmutableMap.of(tp, offsets.get()));
    clientFactory = mock(KafkaClientFactory.class);
    when(clientFactory.createConsumer(anyString())).thenReturn(collector);
  }

  private DistributedResolver resolver(FakeWorkers workers, long timeoutMs) {
    return resolver(workers, timeoutMs, timeoutMs);
  }

  private DistributedResolver resolver(FakeWorkers workers, long timeoutMs, long ackTimeoutMs) {
    DistributedResolver resolver =
        new DistributedResolver(
            new EqualityDeleteResolver(2),
            clientFactory,
            CTL,
            GROUP,
            timeoutMs,
            ackTimeoutMs,
            workers,
            terminated::get);
    resolver.setGraceMs(0);
    return resolver;
  }

  private String resolve(DistributedResolver resolver) {
    return resolver.resolve(
        table, BRANCH, TableReference.of("catalog", TableIdentifier.of("db", "t"), null), WORKERS);
  }

  @Test
  public void testEveryWorkerAnswers() {
    FakeWorkers workers = new FakeWorkers(Map.of());
    String line = resolve(resolver(workers, 60_000));
    assertResolved(3, 0);
    assertThat(line).contains("shards=3 answered=3 local=0");
    assertThat(workers.requests).hasSize(1);
    ResolveRequest request = workers.requests.get(0);
    // round robin over the sorted keys
    assertThat(request.owners()).containsExactly("w-1", "w-2", "w-3");
    assertThat(request.snapshotId()).isEqualTo(head.snapshotId());
    assertThat(request.branch()).isEqualTo(BRANCH);
    assertTaskManifestsDeleted();
  }

  @Test
  public void testSilentWorkerIsComputedLocallyAfterTheTimeout() {
    FakeWorkers workers = new FakeWorkers(Map.of("w-2", Behavior.SILENT));
    long start = System.currentTimeMillis();
    resolve(resolver(workers, 1_500));
    assertThat(System.currentTimeMillis() - start).isGreaterThanOrEqualTo(1_500);
    assertResolved(3, 1);
    assertTaskManifestsDeleted();
  }

  @Test
  public void testOwnerThatNeverAcknowledgesIsComputedLocallyAfterTheAckTimeout() {
    // w-2 restarted after it answered the commit: its new worker has another key, nobody acks
    FakeWorkers workers = new FakeWorkers(Map.of("w-2", Behavior.SILENT));
    long start = System.currentTimeMillis();
    String line = resolve(resolver(workers, 600_000, 1_500));
    assertThat(System.currentTimeMillis() - start).isLessThan(60_000);
    assertThat(line).contains("local=1");
    assertResolved(3, 1);
  }

  @Test
  public void testSlowOwnerThatAcknowledgedIsWaitedFor() {
    // acknowledged, then slow: waited for past the ack timeout, not computed locally
    FakeWorkers workers = new FakeWorkers(Map.of("w-1", Behavior.ACK_THEN_SLOW));
    String line = resolve(resolver(workers, 60_000, 500));
    assertThat(line).contains("local=0");
    assertResolved(3, 0);
  }

  @Test
  public void testErrorAnswerIsComputedLocallyAtOnce() {
    FakeWorkers workers = new FakeWorkers(Map.of("w-3", Behavior.ERROR));
    long start = System.currentTimeMillis();
    resolve(resolver(workers, 120_000));
    assertThat(System.currentTimeMillis() - start).isLessThan(60_000);
    assertResolved(3, 1);
  }

  @Test
  public void testDuplicateAnswerIsDroppedAndItsFilesDeleted() {
    FakeWorkers workers = new FakeWorkers(Map.of("w-1", Behavior.DUPLICATE));
    String line = resolve(resolver(workers, 60_000));
    assertThat(line).contains("duplicates=1");
    assertResolved(3, 0);
    // every file a worker wrote is either committed or deleted: no orphan from the loser
    Set<String> committed = committedPositionDeletes();
    for (DeleteFile file : workers.written) {
      boolean exists = table.io().newInputFile(file.location()).exists();
      assertThat(exists).as(file.location()).isEqualTo(committed.contains(file.location()));
    }
    assertTaskManifestsDeleted();
  }

  @Test
  public void testExactlyRepeatedAnswerKeepsTheWinnersFiles() {
    FakeWorkers workers = new FakeWorkers(Map.of("w-2", Behavior.EXACT_DUPLICATE));
    resolve(resolver(workers, 60_000));
    // assertBigQueryReadable checks every committed position-delete file still exists
    assertResolved(3, 0);
  }

  @Test
  public void testWrongOwnerAnswerIsIgnored() {
    FakeWorkers workers = new FakeWorkers(Map.of("w-3", Behavior.WRONG_OWNER));
    resolve(resolver(workers, 2_000));
    // w-3 claimed w-1's shard: dropped; its own shard was never answered
    assertResolved(3, 1);
  }

  @Test
  public void testLateAnswerAfterTheLocalFallbackChangesNothing() {
    FakeWorkers workers = new FakeWorkers(Map.of("w-1", Behavior.LATE));
    resolve(resolver(workers, 1_500));
    assertResolved(3, 1);
    Snapshot resolved = table.snapshot(BRANCH);
    // the late answer arrives after the commit: the collector of the round is closed, nobody
    // reads it (on a real topic it stays there, read by no one but a later round's collector)
    assertThat(collector.closed()).isTrue();
    assertThat(workers.late).hasSize(1);
    table.refresh();
    assertThat(table.snapshot(BRANCH).snapshotId()).isEqualTo(resolved.snapshotId());
    Set<String> committed = committedPositionDeletes();
    for (DeleteFile file : workers.lateFiles) {
      assertThat(committed).doesNotContain(file.location());
    }

    // a later round on a fresh collector receives the stale answer first: another request id
    List<byte[]> stale = Lists.newArrayList(workers.late);
    RowDeltaCycle.next(table, BRANCH, 99);
    table.refresh();
    head = table.snapshot(BRANCH);
    expected = ResolveTestTables.rowsAt(table, head.snapshotId());
    newCollector();
    FakeWorkers next = new FakeWorkers(Map.of());
    next.before = () -> stale.forEach(bytes -> next.add("w-1", bytes));
    String line = resolve(resolver(next, 60_000));
    assertThat(line).contains("local=0").contains("duplicates=0");
    table.refresh();
    Snapshot second = table.snapshot(BRANCH);
    assertThat(ResolveTestTables.rowsAt(table, second.snapshotId())).isEqualTo(expected);
    assertThat(second.summary()).containsEntry(DistributedResolver.SHARDS_LOCAL_PROP, "0");
    ResolveAssertions.assertBigQueryReadable(table, second, false);
  }

  @Test
  public void testCoordinatorStoppedMidResolveLeavesTheBranchForTheNextLeader() {
    FakeWorkers workers = new FakeWorkers(Map.of("w-1", Behavior.SILENT));
    workers.before = () -> terminated.set(true);
    assertThatThrownBy(() -> resolve(resolver(workers, 60_000)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("terminated");
    table.refresh();
    // nothing committed: the branch still holds the equality deletes, readers see the same rows
    assertThat(table.snapshot(BRANCH).snapshotId()).isEqualTo(head.snapshotId());
    assertThat(ResolveTestTables.rowsAt(table, head.snapshotId())).isEqualTo(expected);

    // the next leader resolves the same snapshot from scratch
    terminated.set(false);
    newCollector();
    resolve(resolver(new FakeWorkers(Map.of()), 60_000));
    assertResolved(3, 0);
  }

  @Test
  public void testConcurrentRewriteOfAMatchedTargetFailsTheCommitThenTheRetryIsExact() {
    DataFile matched = matchedTarget();
    FakeWorkers workers = new FakeWorkers(Map.of());
    // a compaction-like rewrite of a matched target lands while the workers compute: same rows,
    // the original data sequence number, the equality deletes still apply to the new file
    workers.before = () -> rewrite(matched);
    assertThatThrownBy(() -> resolve(resolver(workers, 60_000)))
        .isInstanceOf(ValidationException.class);
    table.refresh();
    Snapshot rewritten = table.snapshot(BRANCH);
    assertThat(rewritten.parentId()).isEqualTo(head.snapshotId());
    assertThat(ResolveTestTables.rowsAt(table, rewritten.snapshotId())).isEqualTo(expected);
    // the failed round's files are all gone
    for (DeleteFile file : workers.written) {
      assertThat(table.io().newInputFile(file.location()).exists()).isFalse();
    }
    assertTaskManifestsDeleted();

    // next cycle: resolved on top of the rewrite
    head = rewritten;
    newCollector();
    resolve(resolver(new FakeWorkers(Map.of()), 60_000));
    table.refresh();
    Snapshot resolved = table.snapshot(BRANCH);
    assertThat(resolved.parentId()).isEqualTo(rewritten.snapshotId());
    assertThat(ResolveTestTables.rowsAt(table, resolved.snapshotId())).isEqualTo(expected);
    ResolveAssertions.assertBigQueryReadable(table, resolved, true);
    assertThat(EqualityDeleteResolver.liveEqualityDeletes(table, resolved)).isEmpty();
  }

  @Test
  public void testConcurrentRewriteOfAnUnmatchedFileAlsoFailsTheCommit() {
    Set<String> matched = reference.keySet();
    DataFile unmatched = null;
    try (CloseableIterable<FileScanTask> tasks = table.newScan().useRef(BRANCH).planFiles()) {
      for (FileScanTask task : tasks) {
        if (!matched.contains(task.file().location())) {
          unmatched = task.file();
          break;
        }
      }
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
    assertThat(unmatched).isNotNull();
    DataFile target = unmatched;
    FakeWorkers workers = new FakeWorkers(Map.of());
    workers.before = () -> rewrite(target);
    assertThatThrownBy(() -> resolve(resolver(workers, 60_000)))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("branch head moved");
    table.refresh();
    assertThat(EqualityDeleteResolver.liveEqualityDeletes(table, table.snapshot(BRANCH)))
        .isNotEmpty();
  }

  // ---- helpers ----

  private DataFile matchedTarget() {
    try (CloseableIterable<FileScanTask> tasks = table.newScan().useRef(BRANCH).planFiles()) {
      for (FileScanTask task : tasks) {
        if (reference.containsKey(task.file().location())) {
          return task.file();
        }
      }
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
    throw new AssertionError("no matched target");
  }

  private void rewrite(DataFile file) {
    Table other = new HadoopTables(new Configuration()).load(table.location());
    DataFile copy = ResolveTestTables.rewrite(other, file);
    other
        .newRewrite()
        .validateFromSnapshot(head.snapshotId())
        .dataSequenceNumber(file.dataSequenceNumber())
        .deleteFile(file)
        .addFile(copy)
        .toBranch(BRANCH)
        .commit();
  }

  private void assertResolved(int shards, int local) {
    table.refresh();
    Snapshot resolved = table.snapshot(BRANCH);
    assertThat(resolved.parentId()).isEqualTo(head.snapshotId());
    assertThat(resolved.summary())
        .containsEntry(DistributedResolver.SHARDS_PROP, String.valueOf(shards))
        .containsEntry(DistributedResolver.SHARDS_LOCAL_PROP, String.valueOf(local))
        .containsEntry(
            "streamkap.equality-deletes-resolved",
            table.snapshot("central").summary().get("streamkap.equality-deletes-resolved"));
    assertThat(ResolveTestTables.rowsAt(table, resolved.snapshotId())).isEqualTo(expected);
    assertThat(ResolveTestTables.positionDeletes(table, BRANCH)).isEqualTo(reference);
    ResolveAssertions.assertBigQueryReadable(table, resolved, true);
    assertThat(EqualityDeleteResolver.liveEqualityDeletes(table, resolved)).isEmpty();
  }

  private Set<String> committedPositionDeletes() {
    table.refresh();
    Set<String> files = new java.util.HashSet<>();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().useRef(BRANCH).planFiles()) {
      tasks.forEach(task -> task.deletes().forEach(delete -> files.add(delete.location())));
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
    return files;
  }

  private void assertTaskManifestsDeleted() {
    File metadata = new File(table.location().replace("file:", ""), "metadata");
    String[] left = metadata.list((dir, name) -> name.startsWith("resolve-"));
    assertThat(left).as("task manifests left in %s", metadata).isEmpty();
  }

  /** One more cycle of equality deletes and rows on the branch. */
  static final class RowDeltaCycle {
    private RowDeltaCycle() {}

    static void next(Table table, String branch, long seed) {
      org.apache.iceberg.RowDelta delta = table.newRowDelta().toBranch(branch);
      ResolveTestTables.deleteFiles(table, seed, 20, 10).forEach(delta::addDeletes);
      ResolveTestTables.dataFiles(table, seed, 20, 3).forEach(delta::addRows);
      delta.commit();
    }
  }

  /** Scripted workers: answer the request from a thread of their own, like other pods. */
  final class FakeWorkers implements Consumer<Event> {
    private final Map<String, Behavior> behaviors;
    private final List<ResolveRequest> requests =
        Collections.synchronizedList(Lists.newArrayList());
    private final List<DeleteFile> written = Collections.synchronizedList(Lists.newArrayList());
    private final List<DeleteFile> lateFiles = Collections.synchronizedList(Lists.newArrayList());
    private final List<byte[]> late = Collections.synchronizedList(Lists.newArrayList());
    private volatile Runnable before;

    FakeWorkers(Map<String, Behavior> behaviors) {
      this.behaviors = behaviors;
    }

    @Override
    public void accept(Event event) {
      ResolveRequest request = (ResolveRequest) AvroUtil.decode(AvroUtil.encode(event)).payload();
      requests.add(request);
      Thread thread = new Thread(() -> answer(request), "fake-workers");
      threads.add(thread);
      thread.start();
    }

    private void answer(ResolveRequest request) {
      Runnable hook = before;
      if (hook != null) {
        hook.run();
      }
      Map<String, List<Integer>> shardsByOwner = Maps.newTreeMap();
      for (int shard = 0; shard < request.owners().size(); shard++) {
        shardsByOwner
            .computeIfAbsent(request.owners().get(shard), owner -> Lists.newArrayList())
            .add(shard);
      }
      // every live worker acknowledges at once, on its own task thread, before computing
      for (Map.Entry<String, List<Integer>> entry : shardsByOwner.entrySet()) {
        if (behaviors.getOrDefault(entry.getKey(), Behavior.ANSWER) != Behavior.SILENT) {
          add(
              entry.getKey(),
              encode(
                  new Resolved(
                      request.requestId(),
                      request.tableReference(),
                      entry.getKey(),
                      entry.getValue(),
                      null,
                      null,
                      null,
                      true)));
        }
      }
      for (Map.Entry<String, List<Integer>> entry : shardsByOwner.entrySet()) {
        String owner = entry.getKey();
        List<Integer> shards = entry.getValue();
        Behavior behavior = behaviors.getOrDefault(owner, Behavior.ANSWER);
        switch (behavior) {
          case ACK_THEN_SLOW:
            sleep(2_000);
            add(owner, compute(request, owner, shards, written));
            break;
          case ANSWER:
            add(owner, compute(request, owner, shards, written));
            break;
          case SILENT:
            break;
          case ERROR:
            add(
                owner,
                encode(
                    new Resolved(
                        request.requestId(),
                        request.tableReference(),
                        owner,
                        shards,
                        null,
                        "boom",
                        null)));
            break;
          case DUPLICATE:
            add(owner, compute(request, owner, shards, written));
            add(owner, compute(request, owner, shards, written));
            break;
          case EXACT_DUPLICATE:
            byte[] bytes = compute(request, owner, shards, written);
            add(owner, bytes);
            add(owner, bytes);
            break;
          case LATE:
            late.add(compute(request, owner, shards, lateFiles));
            break;
          case WRONG_OWNER:
            List<Integer> others =
                shardsByOwner.entrySet().stream()
                    .filter(other -> !other.getKey().equals(owner))
                    .findFirst()
                    .map(Map.Entry::getValue)
                    .orElseThrow();
            add(owner, compute(request, owner, others, written));
            break;
        }
      }
    }

    private void sleep(long ms) {
      try {
        Thread.sleep(ms);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }

    void add(String owner, byte[] bytes) {
      collector.addRecord(new ConsumerRecord<>(CTL, 0, offsets.getAndIncrement(), owner, bytes));
    }

    private byte[] compute(
        ResolveRequest request, String owner, List<Integer> shards, List<DeleteFile> sink) {
      Table own = new HadoopTables(new Configuration()).load(table.location());
      EqualityDeleteResolver.Shard shard =
          new EqualityDeleteResolver(2)
              .computeShard(
                  own,
                  request.snapshotId(),
                  ResolveShards.owning(own, ImmutableSet.copyOf(shards), request.shardCount()),
                  () -> false);
      sink.addAll(shard.positionDeletes());
      List<ManifestFile> manifests =
          ResolveManifests.write(own, request.snapshotId(), shard.positionDeletes());
      return encode(
          new Resolved(
              request.requestId(),
              request.tableReference(),
              owner,
              shards,
              manifests.stream().map(ResolveManifests::encode).collect(Collectors.toList()),
              null,
              "test"));
    }

    private byte[] encode(Resolved resolved) {
      return AvroUtil.encode(new Event(GROUP, resolved));
    }
  }
}
