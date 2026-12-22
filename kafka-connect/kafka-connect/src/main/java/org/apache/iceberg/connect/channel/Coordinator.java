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

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotAncestryValidator;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.connect.data.EqualityDeleteResolver;
import org.apache.iceberg.connect.data.TableCompactor;
import org.apache.iceberg.connect.events.CommitComplete;
import org.apache.iceberg.connect.events.CommitToTable;
import org.apache.iceberg.connect.events.DataComplete;
import org.apache.iceberg.connect.events.DataWritten;
import org.apache.iceberg.connect.events.Event;
import org.apache.iceberg.connect.events.StartCommit;
import org.apache.iceberg.connect.events.TableReference;
import org.apache.iceberg.connect.events.TopicPartitionOffset;
import org.apache.iceberg.connect.streamkap.JvmStats;
import org.apache.iceberg.connect.streamkap.LogEvery;
import org.apache.iceberg.connect.streamkap.ProgressTicker;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.relocated.com.google.common.collect.Streams;
import org.apache.iceberg.relocated.com.google.common.util.concurrent.ThreadFactoryBuilder;
import org.apache.iceberg.util.SnapshotUtil;
import org.apache.iceberg.util.Tasks;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.SinkTaskContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

class Coordinator extends Channel {

  private static final Logger LOG = LoggerFactory.getLogger(Coordinator.class);
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String COMMIT_ID_SNAPSHOT_PROP = "kafka.connect.commit-id";
  private static final String TASK_ID_SNAPSHOT_PROP = "kafka.connect.task-id";
  private static final String VALID_THROUGH_TS_SNAPSHOT_PROP = "kafka.connect.valid-through-ts";
  private static final Duration POLL_DURATION = Duration.ofSeconds(1);

  private final Catalog catalog;
  private final IcebergSinkConfig config;
  private final int totalPartitionCount;
  private final Collection<MemberDescription> members;
  private final String snapshotOffsetsProp;
  private final ExecutorService exec;
  private final CommitState commitState;
  private final TableCompactor compactor;
  private final int compactionCommitThreshold;
  private final EqualityDeleteResolver resolver;
  private final String resolverBranch;
  // Streamkap: null unless the resolver is on and distributed
  private final DistributedResolver distributedResolver;
  // keys (producer ids) of the workers whose DATA_COMPLETE for the current commit arrived
  private final Set<String> answeredWorkers = ConcurrentHashMap.newKeySet();
  // null: expiry runs inline in compact(), on the coordinator thread
  private final ExecutorService expireExec;
  private volatile Future<?> expiry;
  private int commitsSinceCompaction;
  private volatile boolean terminated;
  // Streamkap: phase breakdown of the commit in progress, one INFO line when it ends
  private final Map<TopicPartition, String> partitionMembers;
  private CommitPhases phases;
  private CommitPhases lastPhases;
  private volatile long lastCommitEndNanos = -1;
  // Streamkap: the heartbeat line, logged every stats interval by its ticker thread, even idle;
  // the fields below are its live view of the coordinator, written by the coordinator thread and
  // the committer pool
  private final LogEvery.Stats heartbeatWindow;
  private final JvmStats jvm = new JvmStats();
  private volatile ProgressTicker heartbeat;
  private volatile String phase = "idle";
  private volatile long phaseStartNanos = System.nanoTime();
  private volatile int bufferedDataWritten;
  private final Set<TopicPartition> answeredPartitions = ConcurrentHashMap.newKeySet();
  // table of the current commit (or compaction run) -> its stage and since when
  private final Map<String, TableStage> tableStages = new ConcurrentHashMap<>();

  Coordinator(
      Catalog catalog,
      IcebergSinkConfig config,
      Collection<MemberDescription> members,
      KafkaClientFactory clientFactory,
      SinkTaskContext context) {
    // pass consumer group ID to which we commit low watermark offsets
    super("coordinator", config.connectGroupId() + "-coord", config, clientFactory, context);

    this.catalog = catalog;
    this.config = config;
    this.totalPartitionCount =
        members.stream().mapToInt(desc -> desc.assignment().topicPartitions().size()).sum();
    this.members = members;
    this.partitionMembers = Maps.newHashMap();
    for (MemberDescription member : members) {
      member
          .assignment()
          .topicPartitions()
          .forEach(tp -> partitionMembers.put(tp, String.valueOf(member.clientId())));
    }
    this.snapshotOffsetsProp =
        String.format(
            "kafka.connect.offsets.%s.%s", config.controlTopic(), config.connectGroupId());
    this.exec =
        new ThreadPoolExecutor(
            config.commitThreads(),
            config.commitThreads(),
            config.keepAliveTimeoutInMs(),
            TimeUnit.MILLISECONDS,
            new LinkedBlockingQueue<>(),
            new ThreadFactoryBuilder()
                .setDaemon(true)
                .setNameFormat("iceberg-committer" + "-%d")
                .build());
    this.commitState = new CommitState(config);

    if (config.compactionEnabled()) {
      this.compactor =
          new TableCompactor(
                  config.compactionTargetFileSizeBytes(),
                  config.compactionMinSmallFiles(),
                  config.compactionMaxFilesPerRun(),
                  config.compactionExpireSnapshots(),
                  config.compactionRetainLast(),
                  config.compactionEqualityDeleteRecordThreshold(),
                  config.compactionDeleteFileThreshold(),
                  config.compactionMaxRewriteBytes(),
                  config.compactionThreads())
              .withProgressInterval(config.statsLogIntervalMs());
      this.compactionCommitThreshold = config.compactionCommitThreshold();
    } else {
      this.compactor = null;
      this.compactionCommitThreshold = 0;
    }
    this.expireExec = expireExecutor(config);
    this.heartbeatWindow =
        LogEvery.window(config.statsLogIntervalMs())
            .withTimers("catalog_load_table", "table_commit", "resolve", "fast_forward");
    this.commitsSinceCompaction = 0;
    if (config.equalityDeleteResolverEnabled()) {
      this.resolver =
          new EqualityDeleteResolver(
              config.equalityDeleteResolverThreads(),
              config.equalityDeleteResolverKeyCacheBytes(),
              config.statsLogIntervalMs(),
              config.equalityDeleteResolverCompositeLongKeys());
      this.resolverBranch = config.equalityDeleteResolverBranch();
    } else {
      this.resolver = null;
      this.resolverBranch = null;
    }
    if (resolver != null && config.equalityDeleteResolverDistributed()) {
      this.distributedResolver =
          new DistributedResolver(
              resolver,
              clientFactory,
              config.controlTopic(),
              config.connectGroupId(),
              config.equalityDeleteResolverDistributedTimeoutMs(),
              Math.min(
                  config.equalityDeleteResolverDistributedAckTimeoutMs(),
                  config.equalityDeleteResolverDistributedTimeoutMs()),
              this::send,
              () -> terminated);
      LOG.info(
          "Distributed equality-delete resolve on: shards computed by the workers that answered each commit, timeout {} ms, {} thread(s) per worker",
          config.equalityDeleteResolverDistributedTimeoutMs(),
          config.equalityDeleteResolverDistributedThreads());
    } else {
      this.distributedResolver = null;
    }

    LOG.info(
        "Coordinator started for {} member(s), {} partition(s), commit interval {} ms, timeout {} ms, compaction {} (every {} commits, target {} bytes, equality-delete threshold {}, delete-file threshold {}, max files {}, max bytes {}, threads {}, expire {} retain-last {})",
        members.size(),
        totalPartitionCount,
        config.commitIntervalMs(),
        config.commitTimeoutMs(),
        compactor != null,
        compactionCommitThreshold,
        compactor == null ? null : config.compactionTargetFileSizeBytes(),
        compactor == null ? null : config.compactionEqualityDeleteRecordThreshold(),
        compactor == null ? null : config.compactionDeleteFileThreshold(),
        compactor == null ? null : config.compactionMaxFilesPerRun(),
        compactor == null ? null : config.compactionMaxRewriteBytes(),
        compactor == null ? null : config.compactionThreads(),
        compactor == null ? null : config.compactionExpireSnapshots(),
        compactor == null ? null : config.compactionRetainLast());
    if (resolver != null) {
      LOG.info(
          "Equality-delete resolver on: commits go to branch {}, resolved, then published with {} threads",
          resolverBranch,
          config.equalityDeleteResolverThreads());
    }
  }

  /** One daemon thread for async snapshot expiry, or null to expire inline in compact(). */
  private static ExecutorService expireExecutor(IcebergSinkConfig config) {
    if (!config.compactionEnabled()
        || !config.compactionExpireSnapshots()
        || !config.compactionExpireAsync()) {
      return null;
    }
    return Executors.newSingleThreadExecutor(
        new ThreadFactoryBuilder().setDaemon(true).setNameFormat("iceberg-expire-%d").build());
  }

  /** The branch the sink and the compactor commit to: the resolver's branch when it is on. */
  private String writeBranch(TableIdentifier tableIdentifier) {
    return resolver != null
        ? resolverBranch
        : config.tableConfig(tableIdentifier.toString()).commitBranch();
  }

  /** Branch readers see (null: main). */
  private String publishBranch(TableIdentifier tableIdentifier) {
    return config.tableConfig(tableIdentifier.toString()).commitBranch();
  }

  /** Creates the resolver branch from the published head when it does not exist yet. */
  private void ensureResolverBranch(Table table, TableIdentifier tableIdentifier) {
    if (resolver == null || table.snapshot(resolverBranch) != null) {
      return;
    }
    Snapshot published = latestSnapshot(table, publishBranch(tableIdentifier));
    if (published != null) {
      table.manageSnapshots().createBranch(resolverBranch, published.snapshotId()).commit();
      LOG.info(
          "Created branch {} at snapshot {} for table {}",
          resolverBranch,
          published.snapshotId(),
          tableIdentifier);
    }
  }

  /**
   * Resolves the resolver branch's equality deletes into position deletes, then fast-forwards the
   * published branch to it. A failed resolve publishes nothing this cycle (the next one resolves
   * everything left); a failed fast-forward means the published branch moved outside the sink.
   */
  /**
   * Streamkap: equality-delete rows live at the resolver branch head, from its snapshot summary.
   */
  private long unresolvedEqualityDeletes(Table table) {
    table.refresh();
    Snapshot head = table.snapshot(resolverBranch);
    if (head == null || head.summary() == null) {
      return 0;
    }
    String total = head.summary().get(SnapshotSummary.TOTAL_EQ_DELETES_PROP);
    try {
      return total == null ? 0 : Long.parseLong(total);
    } catch (NumberFormatException e) {
      return 0;
    }
  }

  private void resolveAndPublish(
      Table table, TableIdentifier tableIdentifier, boolean resolve, CommitPhases cycle) {
    resolveAndPublish(table, tableIdentifier, resolve, cycle, null, List.of());
  }

  private void resolveAndPublish(
      Table table,
      TableIdentifier tableIdentifier,
      boolean resolve,
      CommitPhases cycle,
      TableReference tableReference,
      List<String> workers) {
    if (resolver == null) {
      return;
    }
    String published = publishBranch(tableIdentifier);
    String publishedRef = published == null ? SnapshotRef.MAIN_BRANCH : published;
    long start = System.nanoTime();
    // Streamkap: never publish an ingest head that still holds equality deletes (a resolve that
    // failed or was cut by a rebalance, then a compaction or an append-only cycle): resolve first
    if (!resolve && unresolvedEqualityDeletes(table) > 0) {
      LOG.info(
          "Table {}: {} still holds {} equality delete(s) from an earlier cycle, resolving before publishing {}",
          tableIdentifier,
          resolverBranch,
          unresolvedEqualityDeletes(table),
          publishedRef);
      resolve = true;
    }
    if (resolve) {
      tableStage(tableIdentifier, "resolving");
      try {
        Object result;
        try {
          if (distributedResolver != null && tableReference != null) {
            result = distributedResolver.resolve(table, resolverBranch, tableReference, workers);
          } else {
            result = resolver.resolve(table, resolverBranch);
          }
        } finally {
          heartbeatWindow.time("resolve", System.nanoTime() - start);
          if (cycle != null) {
            cycle.addResolve(System.nanoTime() - start);
          }
        }
        LOG.info(
            "Equality deletes resolved for table {} on {}: {}",
            tableIdentifier,
            resolverBranch,
            result);
      } catch (Exception e) {
        LOG.warn(
            "Resolving equality deletes failed for table {} on {}, {} not published this cycle, retried next cycle",
            tableIdentifier,
            resolverBranch,
            publishedRef,
            e);
        return;
      }
    }
    tableStage(tableIdentifier, "fast_forward");
    long fastForwardStart = System.nanoTime();
    try {
      table.refresh();
      table.manageSnapshots().fastForwardBranch(publishedRef, resolverBranch).commit();
      long fastForwardNanos = System.nanoTime() - fastForwardStart;
      heartbeatWindow.time("fast_forward", fastForwardNanos);
      if (cycle != null) {
        cycle.addFastForward(fastForwardNanos);
      }
      LOG.info(
          "Published table {}: {} fast-forwarded to {} snapshot {} in {} ms, fast_forward_ms={}",
          tableIdentifier,
          publishedRef,
          resolverBranch,
          table.snapshot(resolverBranch).snapshotId(),
          (System.nanoTime() - start) / 1_000_000,
          fastForwardNanos / 1_000_000);
    } catch (Exception e) {
      LOG.error(
          "Could not fast-forward {} to {} for table {}: {} changed outside the sink, readers stay on its current snapshot until it is fixed",
          publishedRef,
          resolverBranch,
          tableIdentifier,
          publishedRef,
          e);
    }
  }

  void process() {
    if (commitState.isCommitIntervalReached()) {
      // send out begin commit
      commitState.startNewCommit();
      answeredPartitions.clear();
      answeredWorkers.clear();
      tableStages.clear();
      setPhase("waiting_answers");
      phases =
          new CommitPhases(commitState.currentCommitId(), totalPartitionCount, lastCommitEndNanos);
      Event event =
          new Event(config.connectGroupId(), new StartCommit(commitState.currentCommitId()));
      send(event);
      LOG.info(
          "Commit {} initiated, expecting DATA_COMPLETE for {} partition(s)",
          commitState.currentCommitId(),
          totalPartitionCount);
    }

    consumeAvailable(POLL_DURATION);

    if (commitState.isCommitTimedOut()) {
      if (phases != null) {
        phases.answersEnded(true);
      }
      logPartialCommit();
      commit(true);
    }
  }

  @Override
  protected boolean receive(Envelope envelope) {
    switch (envelope.event().payload().type()) {
      case START_COMMIT:
        // Streamkap: cycle age for per-cycle snapshots, also for cycles of an earlier coordinator
        if (config.commitPerCycleSnapshots()) {
          commitState.recordStartCommit(
              ((StartCommit) envelope.event().payload()).commitId(), envelope.event().timestamp());
        }
        return false;
      case DATA_WRITTEN:
        commitState.addResponse(envelope);
        bufferedDataWritten = commitState.responseCount();
        return true;
      case DATA_COMPLETE:
        commitState.addReady(envelope);
        recordAnswer((DataComplete) envelope.event().payload());
        recordWorker(envelope);
        if (commitState.isCommitReady(totalPartitionCount)) {
          if (phases != null) {
            phases.answersEnded(false);
          }
          commit(false);
        }
        return true;
    }
    return false;
  }

  /** A member's DATA_COMPLETE for the current commit: its answer latency for the phase line. */
  private void recordAnswer(DataComplete dataComplete) {
    if (phases == null || !phases.commitId().equals(dataComplete.commitId())) {
      return;
    }
    List<TopicPartitionOffset> assignments = dataComplete.assignments();
    assignments.forEach(
        tpo -> answeredPartitions.add(new TopicPartition(tpo.topic(), tpo.partition())));
    String member =
        assignments.isEmpty()
            ? "unassigned"
            : partitionMembers.getOrDefault(
                new TopicPartition(assignments.get(0).topic(), assignments.get(0).partition()),
                "unknown");
    phases.memberAnswered(member, assignments.size());
  }

  /** Streamkap: the worker behind a DATA_COMPLETE of the current commit, a resolve shard owner. */
  private void recordWorker(Envelope envelope) {
    UUID current = commitState.currentCommitId();
    DataComplete dataComplete = (DataComplete) envelope.event().payload();
    if (envelope.key() != null && current != null && current.equals(dataComplete.commitId())) {
      answeredWorkers.add(envelope.key());
    }
  }

  /** Which members never answered: a task with no records has no worker and never answers. */
  private void logPartialCommit() {
    Set<TopicPartition> ready = commitState.readyPartitions();
    Map<String, List<TopicPartition>> missing = Maps.newTreeMap();
    for (MemberDescription member : members) {
      List<TopicPartition> notReady =
          member.assignment().topicPartitions().stream()
              .filter(tp -> !ready.contains(tp))
              .sorted(new CommitterImpl.TopicPartitionComparator())
              .collect(Collectors.toList());
      if (!notReady.isEmpty()) {
        missing.put(String.valueOf(member.clientId()), notReady);
      }
    }
    LOG.warn(
        "Commit {} timed out after {} ms, committing partially: DATA_COMPLETE for {} of {} partition(s), {} DATA_WRITTEN event(s); not answered, by member client id: {}",
        commitState.currentCommitId(),
        commitState.elapsedMs(),
        ready.size(),
        totalPartitionCount,
        commitState.responseCount(),
        missing);
  }

  private void commit(boolean partialCommit) {
    String outcome = CommitPhases.FAILED;
    setPhase("committing");
    try {
      doCommit(partialCommit);
      outcome = CommitPhases.OK;
    } catch (Exception e) {
      LOG.warn(
          "Commit failed, will try again next cycle, commit {} partial {} after {} ms",
          commitState.currentCommitId(),
          partialCommit,
          commitState.elapsedMs(),
          e);
    } finally {
      commitState.endCurrentCommit();
      if (phases != null) {
        phases.finish(outcome, partialCommit);
        LOG.info("{}", phases);
        lastPhases = phases;
        phases = null;
      }
      lastCommitEndNanos = System.nanoTime();
      bufferedDataWritten = commitState.responseCount();
      // the per-commit phase line above has them; idle lines show no stale commit state
      answeredPartitions.clear();
      tableStages.clear();
      setPhase("idle");
    }
  }

  /** The phase breakdown of the last finished commit, for tests. */
  CommitPhases lastCommitPhases() {
    return lastPhases;
  }

  private void doCommit(boolean partialCommit) {
    Map<TableReference, List<Envelope>> commitMap = commitState.tableCommitMap();
    OffsetDateTime validThroughTs = commitState.validThroughTs(partialCommit);
    long tablesStart = System.nanoTime();
    CommitPhases cycle = phases;
    commitMap.keySet().forEach(ref -> tableStage(ref.identifier(), "queued"));
    List<String> workers = List.copyOf(answeredWorkers);

    try {
      Tasks.foreach(commitMap.entrySet())
          .executeWith(exec)
          .stopOnFailure()
          .run(
              entry -> {
                commitToTable(
                    entry.getKey(),
                    entry.getValue(),
                    controlTopicOffsets(),
                    validThroughTs,
                    cycle,
                    workers);
              });
    } finally {
      if (cycle != null) {
        cycle.tables(commitMap.size(), System.nanoTime() - tablesStart);
      }
    }
    long completeStart = System.nanoTime();

    // we should only get here if all tables committed successfully...
    commitConsumerOffsets();
    commitState.clearResponses();

    Event event =
        new Event(
            config.connectGroupId(),
            new CommitComplete(commitState.currentCommitId(), validThroughTs));
    send(event);
    if (cycle != null) {
      cycle.commitComplete(System.nanoTime() - completeStart);
    }

    LOG.info(
        "Commit {} complete, committed to {} table(s), valid-through {}, partial {}, {} ms since start, table commits {} ms",
        commitState.currentCommitId(),
        commitMap.size(),
        validThroughTs,
        partialCommit,
        commitState.elapsedMs(),
        (completeStart - tablesStart) / 1_000_000);

    maybeCompact(commitMap, cycle);
  }

  private void maybeCompact(Map<TableReference, List<Envelope>> commitMap, CommitPhases cycle) {
    if (compactor == null || terminated) {
      return;
    }

    commitsSinceCompaction++;
    if (commitsSinceCompaction < compactionCommitThreshold) {
      return;
    }

    // a rewrite never overlaps an expiry of the same table; retried after the next commit
    if (expiry != null && !expiry.isDone()) {
      LOG.info(
          "Compaction skipped after commit {}: snapshot expiry of the previous run still running",
          commitState.currentCommitId());
      return;
    }

    commitsSinceCompaction = 0;

    // runs on the coordinator thread: no commit starts until every table here is compacted
    long runStart = System.nanoTime();
    long inlineExpiryMs = 0;
    setPhase("compacting");
    for (TableReference tableRef : commitMap.keySet()) {
      TableIdentifier tableIdentifier = tableRef.identifier();
      long start = System.nanoTime();
      tableStage(tableIdentifier, "compacting");
      try {
        Table table = loadTable(tableIdentifier);
        String branch = writeBranch(tableIdentifier);

        LOG.info(
            "Running compaction check for table {}, branch {}, after commit {}",
            tableIdentifier,
            branch,
            commitState.currentCommitId());
        TableCompactor.CompactionResult result =
            expireExec == null
                ? compactor.compact(table, branch)
                : compactor.compact(table, branch, false);
        inlineExpiryMs += result.expireMs();
        if (result.hasChanges()) {
          resolveAndPublish(table, tableIdentifier, false, null);
        }
        LOG.info(
            "Compaction result for table {}: {}, {} ms",
            tableIdentifier,
            result,
            (System.nanoTime() - start) / 1_000_000);
        tableStage(tableIdentifier, "compacted");
      } catch (Exception e) {
        tableStage(tableIdentifier, "compaction_failed");
        LOG.warn(
            "Compaction failed for table {} after {} ms, will retry on next cycle",
            tableIdentifier,
            (System.nanoTime() - start) / 1_000_000,
            e);
      }
    }
    LOG.info(
        "Compaction run after commit {} done for {} table(s) in {} ms, commits were blocked meanwhile",
        commitState.currentCommitId(),
        commitMap.size(),
        (System.nanoTime() - runStart) / 1_000_000);
    // the next commit came due while compaction held the coordinator thread: delayed by the part
    // of the overdue time compaction took
    long compactionMs = (System.nanoTime() - runStart) / 1_000_000;
    long nextCommitDelayedMs = Math.min(compactionMs, -commitState.msToNextCommit());
    if (nextCommitDelayedMs > 0) {
      LOG.info(
          "Compaction blocked commits: compaction_ms={} next_commit_delayed_ms={} commit_interval_ms={}",
          compactionMs,
          nextCommitDelayedMs,
          config.commitIntervalMs());
    }
    if (cycle != null) {
      cycle.compaction(System.nanoTime() - runStart, inlineExpiryMs, expireExec != null);
    }

    if (expireExec != null) {
      expiry = expireExec.submit(expireTask(commitState.currentCommitId(), commitMap.keySet()));
    }
  }

  /** Expires each table on the expiry thread with its own Table instance; commits keep going. */
  private Runnable expireTask(UUID commitId, Collection<TableReference> tableRefs) {
    List<TableIdentifier> tables =
        tableRefs.stream().map(TableReference::identifier).collect(Collectors.toList());
    Map<TableIdentifier, String> branches = Maps.newHashMap();
    tables.forEach(tableIdentifier -> branches.put(tableIdentifier, writeBranch(tableIdentifier)));
    Map<String, String> mdc = MDC.getCopyOfContextMap();
    return () -> {
      if (mdc != null) {
        MDC.setContextMap(mdc);
      }
      long runStart = System.nanoTime();
      for (TableIdentifier tableIdentifier : tables) {
        if (terminated) {
          return;
        }
        long start = System.nanoTime();
        try {
          compactor.expire(loadTable(tableIdentifier), branches.get(tableIdentifier));
        } catch (Exception e) {
          LOG.warn(
              "Snapshot expiry failed for table {} after {} ms, will retry on next compaction cycle",
              tableIdentifier,
              (System.nanoTime() - start) / 1_000_000,
              e);
        }
      }
      LOG.info(
          "Snapshot expiry after commit {} done for {} table(s) in {} ms, commits were not blocked",
          commitId,
          tables.size(),
          (System.nanoTime() - runStart) / 1_000_000);
    };
  }

  private String offsetsToJson(Map<Integer, Long> offsets) {
    try {
      return MAPPER.writeValueAsString(offsets);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @SuppressWarnings("checkstyle:CyclomaticComplexity")
  private void commitToTable(
      TableReference tableReference,
      List<Envelope> envelopeList,
      Map<Integer, Long> controlTopicOffsets,
      OffsetDateTime validThroughTs,
      CommitPhases cycle,
      List<String> workers) {
    TableIdentifier tableIdentifier = tableReference.identifier();
    long start = System.nanoTime();
    tableStage(tableIdentifier, "load_table");
    Table table;
    try {
      table = loadTable(tableIdentifier);
    } catch (NoSuchTableException e) {
      LOG.warn("Table not found, skipping commit: {}", tableIdentifier, e);
      return;
    }

    if (tableReference.uuid() != null && !tableReference.uuid().equals(table.uuid())) {
      LOG.warn(
          "Skipping commits to table {} due to target table mismatch.  Expected: {} Received: {}",
          tableIdentifier,
          table.uuid(),
          tableReference.uuid());
      return;
    }

    String branch = writeBranch(tableIdentifier);
    ensureResolverBranch(table, tableIdentifier);

    // Control topic partition offsets may include a subset of partition ids if there were no
    // records for other partitions.  Merge the updated topic partitions with the last committed
    // offsets.
    Map<Integer, Long> committedOffsets = lastCommittedOffsetsForTable(table, branch);
    Map<Integer, Long> mergedOffsets =
        Stream.of(committedOffsets, controlTopicOffsets)
            .flatMap(map -> map.entrySet().stream())
            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue, Long::max));
    String offsetsJson = offsetsToJson(mergedOffsets);

    List<Envelope> freshEnvelopes =
        envelopeList.stream()
            .filter(
                envelope -> {
                  Long minOffset = committedOffsets.get(envelope.partition());
                  return minOffset == null || envelope.offset() >= minOffset;
                })
            .collect(Collectors.toList());
    List<DataWritten> payloads =
        freshEnvelopes.stream()
            .map(envelope -> (DataWritten) envelope.event().payload())
            .collect(Collectors.toList());

    // Streamkap (iceberg.control.commit.per-cycle-snapshots): DATA_WRITTEN of more than one commit
    // (a failed commit retried, answers after a timeout, a replay after a coordinator restart)
    // committed in one RowDelta share one sequence number, so an upsert's equality deletes miss the
    // older cycle's rows and two versions of a key stay live. Commit each older cycle first, in the
    // order the coordinator started them, each in its own snapshot.
    boolean perCycle = config.commitPerCycleSnapshots();
    boolean olderCommitted = false;
    boolean anyDeletes = hasDeleteFiles(payloads);
    // files of buffered cycles an earlier attempt or another coordinator already committed above
    // the watermark, skipped per file; also with the flag off, so turning it off while an older
    // cycle's snapshot is pending adds nothing twice (no snapshot above the watermark: no-op)
    Set<String> committedLocations = Sets.newHashSet();
    Set<String> bufferedCommitIds =
        payloads.stream().map(p -> p.commitId().toString()).collect(Collectors.toSet());
    Snapshot head = latestSnapshot(table, branch);
    if (head != null) {
      committedLocations.addAll(
          addedLocationsAboveWatermark(
              SnapshotUtil.ancestorsOf(head.snapshotId(), table::snapshot),
              table.io(),
              bufferedCommitIds));
    }
    boolean pendingAboveWatermark = !committedLocations.isEmpty();
    if (perCycle) {
      List<List<DataWritten>> cycles = cyclesOldestFirst(freshEnvelopes);
      if (cycles.size() > 1 && anyDeletes) {
        if (terminated) {
          throw new ConnectException("Coordinator is terminated, commit aborted");
        }
        for (List<DataWritten> older : cycles.subList(0, cycles.size() - 1)) {
          olderCommitted |=
              commitOlderCycle(
                  table,
                  branch,
                  tableIdentifier,
                  older,
                  committedOffsets,
                  committedLocations,
                  bufferedCommitIds);
        }
        payloads = cycles.get(cycles.size() - 1);
      }
    }
    // equality deletes of older cycles (this attempt's or an earlier one's) still need resolving
    boolean resolveOlder = olderCommitted || (perCycle && (anyDeletes || pendingAboveWatermark));

    List<DataFile> dataFiles =
        payloads.stream()
            .filter(payload -> payload.dataFiles() != null)
            .flatMap(payload -> payload.dataFiles().stream())
            .filter(dataFile -> dataFile.recordCount() > 0)
            .filter(dataFile -> !committedLocations.contains(dataFile.location()))
            .filter(distinctByKey(ContentFile::location))
            .collect(Collectors.toList());

    List<DeleteFile> deleteFiles =
        payloads.stream()
            .filter(payload -> payload.deleteFiles() != null)
            .flatMap(payload -> payload.deleteFiles().stream())
            .filter(deleteFile -> deleteFile.recordCount() > 0)
            .filter(deleteFile -> !committedLocations.contains(deleteFile.location()))
            .filter(distinctByKey(ContentFile::location))
            .collect(Collectors.toList());

    if (terminated) {
      throw new ConnectException("Coordinator is terminated, commit aborted");
    }

    // DATA_WRITTEN events at control offsets below the table's committed ones were committed before
    int staleEvents = envelopeList.size() - freshEnvelopes.size();
    long loadedNanos = System.nanoTime();
    if (dataFiles.isEmpty() && deleteFiles.isEmpty()) {
      tableStage(tableIdentifier, "nothing_to_commit");
      LOG.info(
          "Nothing to commit to table {}, skipping, {} event(s), {} already committed",
          tableIdentifier,
          envelopeList.size(),
          staleEvents);
      if (resolveOlder) {
        resolveAndPublish(table, tableIdentifier, true, cycle, tableReference, workers);
      }
    } else {
      String taskId = String.format("%s-%s", config.connectorName(), config.taskId());
      tableStage(tableIdentifier, "committing");
      // the offset validator runs once per commit attempt: attempts - 1 = retries after conflicts
      AtomicInteger attempts = new AtomicInteger();
      SnapshotAncestryValidator validator =
          perCycle
              ? perCycleValidator(
                  table,
                  tableIdentifier,
                  committedOffsets,
                  attempts,
                  dataFiles,
                  deleteFiles,
                  bufferedCommitIds)
              : offsetValidator(tableIdentifier, committedOffsets, attempts);
      long commitStart = System.nanoTime();
      if (deleteFiles.isEmpty()) {
        AppendFiles appendOp = table.newAppend().validateWith(validator);
        if (branch != null) {
          appendOp.toBranch(branch);
        }
        appendOp.set(snapshotOffsetsProp, offsetsJson);
        appendOp.set(COMMIT_ID_SNAPSHOT_PROP, commitState.currentCommitId().toString());
        appendOp.set(TASK_ID_SNAPSHOT_PROP, taskId);
        if (validThroughTs != null) {
          appendOp.set(VALID_THROUGH_TS_SNAPSHOT_PROP, validThroughTs.toString());
        }
        dataFiles.forEach(appendOp::appendFile);
        appendOp.commit();
      } else {
        RowDelta deltaOp = table.newRowDelta().validateWith(validator);
        if (branch != null) {
          deltaOp.toBranch(branch);
        }
        deltaOp.set(snapshotOffsetsProp, offsetsJson);
        deltaOp.set(COMMIT_ID_SNAPSHOT_PROP, commitState.currentCommitId().toString());
        deltaOp.set(TASK_ID_SNAPSHOT_PROP, taskId);
        if (validThroughTs != null) {
          deltaOp.set(VALID_THROUGH_TS_SNAPSHOT_PROP, validThroughTs.toString());
        }
        dataFiles.forEach(deltaOp::addRows);
        deleteFiles.forEach(deltaOp::addDeletes);
        deltaOp.commit();
      }
      long committedNanos = System.nanoTime();
      heartbeatWindow.time("table_commit", committedNanos - commitStart);
      if (cycle != null) {
        cycle.addTableCommit(committedNanos - start);
      }
      String commitTimings =
          String.format(
              Locale.ROOT,
              "load_ms=%d commit_call_ms=%d commit_attempts=%d",
              (loadedNanos - start) / 1_000_000,
              (committedNanos - commitStart) / 1_000_000,
              attempts.get());

      resolveAndPublish(
          table,
          tableIdentifier,
          !deleteFiles.isEmpty() || resolveOlder,
          cycle,
          tableReference,
          workers);

      Long snapshotId = latestSnapshot(table, branch).snapshotId();
      Event event =
          new Event(
              config.connectGroupId(),
              new CommitToTable(
                  commitState.currentCommitId(), tableReference, snapshotId, validThroughTs));
      send(event);

      logTableCommit(
          tableIdentifier,
          validThroughTs,
          latestSnapshot(table, branch),
          branch,
          dataFiles,
          deleteFiles,
          envelopeList.size(),
          staleEvents,
          offsetsJson,
          commitTimings,
          start);
      tableStage(tableIdentifier, "committed");
    }
  }

  private void logTableCommit(
      TableIdentifier tableIdentifier,
      OffsetDateTime validThroughTs,
      Snapshot snapshot,
      String branch,
      List<DataFile> dataFiles,
      List<DeleteFile> deleteFiles,
      int events,
      int staleEvents,
      String offsetsJson,
      String commitTimings,
      long start) {
    long dataRows = dataFiles.stream().mapToLong(DataFile::recordCount).sum();
    long dataBytes = dataFiles.stream().mapToLong(DataFile::fileSizeInBytes).sum();
    long eqFiles = 0;
    long eqRows = 0;
    long posFiles = 0;
    long posRows = 0;
    for (DeleteFile file : deleteFiles) {
      if (file.content() == FileContent.EQUALITY_DELETES) {
        eqFiles++;
        eqRows += file.recordCount();
      } else {
        posFiles++;
        posRows += file.recordCount();
      }
    }
    LOG.info(
        "Commit complete to table {}, snapshot {}, commit ID {}, valid-through {}, sequence {}, branch {}, {} data file(s) {} rows {} bytes, {} equality-delete file(s) {} rows, {} position-delete file(s) {} rows, {} event(s) {} already committed, offsets {}, {} ms, {}",
        tableIdentifier,
        snapshot == null ? null : snapshot.snapshotId(),
        commitState.currentCommitId(),
        validThroughTs,
        snapshot == null ? null : snapshot.sequenceNumber(),
        branch,
        dataFiles.size(),
        dataRows,
        dataBytes,
        eqFiles,
        eqRows,
        posFiles,
        posRows,
        events,
        staleEvents,
        offsetsJson,
        (System.nanoTime() - start) / 1_000_000,
        commitTimings);
  }

  private SnapshotAncestryValidator offsetValidator(
      TableIdentifier tableIdentifier, Map<Integer, Long> expectedOffsets, AtomicInteger attempts) {

    return new SnapshotAncestryValidator() {
      private Map<Integer, Long> lastCommittedOffsets;

      @Override
      public boolean validate(Iterable<Snapshot> baseSnapshots) {
        attempts.incrementAndGet();
        lastCommittedOffsets = lastCommittedOffsets(baseSnapshots);

        return expectedOffsets.equals(lastCommittedOffsets);
      }

      @Override
      public String errorMessage() {
        return String.format(
            "Cannot commit to %s, stale offsets: Expected: %s Committed: %s",
            tableIdentifier, expectedOffsets, lastCommittedOffsets);
      }
    };
  }

  private <T> Predicate<T> distinctByKey(Function<? super T, ?> keyExtractor) {
    Map<Object, Boolean> seen = Maps.newConcurrentMap();
    return t -> seen.putIfAbsent(keyExtractor.apply(t), Boolean.TRUE) == null;
  }

  private Snapshot latestSnapshot(Table table, String branch) {
    if (branch == null) {
      return table.currentSnapshot();
    }
    return table.snapshot(branch);
  }

  /**
   * Streamkap: the fresh DATA_WRITTEN payloads grouped by commit id, oldest cycle first, cycles
   * without files dropped. Cycle age is when the coordinator started it (START_COMMIT, one clock,
   * cycles minutes apart), not when an answer arrived: a lagging worker answers an old cycle late.
   * Cycles whose START_COMMIT was never seen come first, ordered by their earliest answer.
   */
  private List<List<DataWritten>> cyclesOldestFirst(List<Envelope> envelopes) {
    Map<UUID, List<DataWritten>> byCommit = Maps.newLinkedHashMap();
    Map<UUID, OffsetDateTime> age = Maps.newHashMap();
    for (Envelope envelope : envelopes) {
      DataWritten payload = (DataWritten) envelope.event().payload();
      byCommit.computeIfAbsent(payload.commitId(), id -> Lists.newArrayList()).add(payload);
      age.merge(payload.commitId(), envelope.event().timestamp(), Coordinator::earlier);
    }
    byCommit
        .keySet()
        .forEach(
            id -> {
              OffsetDateTime started = commitState.startTimeOf(id);
              if (started != null) {
                age.put(id, started);
              }
            });
    UUID current = commitState.currentCommitId();
    // a START_COMMIT not seen came before the replay position or was cleared by a later success:
    // older than every known one, so those cycles go first, ordered by their earliest answer
    Comparator<UUID> order =
        Comparator.<UUID, Boolean>comparing(id -> id.equals(current))
            .thenComparing(id -> commitState.startTimeOf(id) != null)
            .thenComparing(age::get, Comparator.nullsLast(Comparator.naturalOrder()));
    return byCommit.keySet().stream()
        .sorted(order)
        .map(byCommit::get)
        .filter(cycle -> hasDataFiles(cycle) || hasDeleteFiles(cycle))
        .collect(Collectors.toList());
  }

  private static OffsetDateTime earlier(OffsetDateTime a, OffsetDateTime b) {
    if (a == null) {
      return b;
    }
    return b == null || a.isBefore(b) ? a : b;
  }

  private static boolean hasDataFiles(List<DataWritten> payloads) {
    return payloads.stream()
        .anyMatch(
            p ->
                p.dataFiles() != null && p.dataFiles().stream().anyMatch(f -> f.recordCount() > 0));
  }

  private static boolean hasDeleteFiles(List<DataWritten> payloads) {
    return payloads.stream()
        .anyMatch(
            p ->
                p.deleteFiles() != null
                    && p.deleteFiles().stream().anyMatch(f -> f.recordCount() > 0));
  }

  /**
   * Streamkap: locations of the data and delete files added by the snapshots above the newest one
   * that carries the control-offset watermark and that belong to one of the buffered cycles: older
   * cycles an earlier attempt (or another coordinator) committed since the last full commit. Reads
   * manifests only of those snapshots, and walks at most 1000 snapshots when the watermark is
   * missing (a table written by other writers, a renamed connector).
   */
  private Set<String> addedLocationsAboveWatermark(
      Iterable<Snapshot> ancestry, FileIO io, Set<String> commitIds) {
    Set<String> locations = Sets.newHashSet();
    int walked = 0;
    for (Snapshot snapshot : ancestry) {
      if (snapshot == null
          || snapshot.summary().containsKey(snapshotOffsetsProp)
          || ++walked > 1000) {
        break;
      }
      if (!commitIds.contains(snapshot.summary().get(COMMIT_ID_SNAPSHOT_PROP))) {
        continue;
      }
      snapshot.addedDataFiles(io).forEach(file -> locations.add(file.location()));
      snapshot.addedDeleteFiles(io).forEach(file -> locations.add(file.location()));
    }
    return locations;
  }

  /**
   * Streamkap: the offset validator plus a check that no snapshot above the watermark already added
   * one of these files, so a second coordinator committing the same older cycle fails instead of
   * adding it twice.
   */
  private SnapshotAncestryValidator perCycleValidator(
      Table table,
      TableIdentifier tableIdentifier,
      Map<Integer, Long> committedOffsets,
      AtomicInteger attempts,
      List<DataFile> dataFiles,
      List<DeleteFile> deleteFiles,
      Set<String> commitIds) {
    SnapshotAncestryValidator offsets =
        offsetValidator(tableIdentifier, committedOffsets, attempts);
    Set<String> mine = Sets.newHashSet();
    dataFiles.forEach(file -> mine.add(file.location()));
    deleteFiles.forEach(file -> mine.add(file.location()));
    return new SnapshotAncestryValidator() {
      private String error;

      @Override
      public boolean validate(Iterable<Snapshot> baseSnapshots) {
        if (!offsets.validate(baseSnapshots)) {
          error = offsets.errorMessage();
          return false;
        }
        Set<String> added = addedLocationsAboveWatermark(baseSnapshots, table.io(), commitIds);
        added.retainAll(mine);
        if (!added.isEmpty()) {
          error =
              String.format(
                  Locale.ROOT,
                  "Cannot commit to %s, %d file(s) already committed above the watermark, e.g. %s",
                  tableIdentifier,
                  added.size(),
                  added.iterator().next());
          return false;
        }
        return true;
      }

      @Override
      public String errorMessage() {
        return error;
      }
    };
  }

  /**
   * Streamkap: commits one older cycle's files not yet in the table in its own snapshot, so it gets
   * a lower sequence number than the newer cycles. It carries no control-offset watermark: the
   * watermark moves only with the newest cycle's commit, so if a later step fails these envelopes
   * come back on retry and {@link #addedLocationsAboveWatermark} filters out what landed.
   *
   * @return whether a snapshot was committed
   */
  private boolean commitOlderCycle(
      Table table,
      String branch,
      TableIdentifier tableIdentifier,
      List<DataWritten> cycle,
      Map<Integer, Long> committedOffsets,
      Set<String> committedLocations,
      Set<String> commitIds) {
    UUID commitId = cycle.get(0).commitId();
    List<DataFile> dataFiles =
        cycle.stream()
            .filter(payload -> payload.dataFiles() != null)
            .flatMap(payload -> payload.dataFiles().stream())
            .filter(dataFile -> dataFile.recordCount() > 0)
            .filter(dataFile -> !committedLocations.contains(dataFile.location()))
            .filter(distinctByKey(ContentFile::location))
            .collect(Collectors.toList());
    List<DeleteFile> deleteFiles =
        cycle.stream()
            .filter(payload -> payload.deleteFiles() != null)
            .flatMap(payload -> payload.deleteFiles().stream())
            .filter(deleteFile -> deleteFile.recordCount() > 0)
            .filter(deleteFile -> !committedLocations.contains(deleteFile.location()))
            .filter(distinctByKey(ContentFile::location))
            .collect(Collectors.toList());
    if (dataFiles.isEmpty() && deleteFiles.isEmpty()) {
      LOG.info(
          "Older cycle {} already committed to table {}, nothing left to add",
          commitId,
          tableIdentifier);
      return false;
    }
    RowDelta deltaOp =
        table
            .newRowDelta()
            .validateWith(
                perCycleValidator(
                    table,
                    tableIdentifier,
                    committedOffsets,
                    new AtomicInteger(),
                    dataFiles,
                    deleteFiles,
                    commitIds));
    if (branch != null) {
      deltaOp.toBranch(branch);
    }
    deltaOp.set(COMMIT_ID_SNAPSHOT_PROP, commitId.toString());
    deltaOp.set(
        TASK_ID_SNAPSHOT_PROP, String.format("%s-%s", config.connectorName(), config.taskId()));
    dataFiles.forEach(deltaOp::addRows);
    deleteFiles.forEach(deltaOp::addDeletes);
    deltaOp.commit();
    dataFiles.forEach(file -> committedLocations.add(file.location()));
    deleteFiles.forEach(file -> committedLocations.add(file.location()));
    LOG.info(
        "Committed older cycle {} to table {} on its own sequence number before commit {}: {} data and {} delete file(s)",
        commitId,
        tableIdentifier,
        commitState.currentCommitId(),
        dataFiles.size(),
        deleteFiles.size());
    return true;
  }

  private Map<Integer, Long> lastCommittedOffsetsForTable(Table table, String branch) {
    Snapshot snapshot = latestSnapshot(table, branch);

    if (snapshot == null) {
      return Map.of();
    }

    Iterable<Snapshot> branchAncestry =
        SnapshotUtil.ancestorsOf(snapshot.snapshotId(), table::snapshot);
    return lastCommittedOffsets(branchAncestry);
  }

  private Map<Integer, Long> lastCommittedOffsets(Iterable<Snapshot> snapshots) {
    return Streams.stream(snapshots)
        .filter(Objects::nonNull)
        .filter(snapshot -> snapshot.summary().containsKey(snapshotOffsetsProp))
        .map(snapshot -> snapshot.summary().get(snapshotOffsetsProp))
        .map(this::parseOffsets)
        .findFirst()
        .orElseGet(Map::of);
  }

  private Map<Integer, Long> parseOffsets(String value) {
    if (value == null) {
      return Map.of();
    }

    TypeReference<Map<Integer, Long>> typeRef = new TypeReference<Map<Integer, Long>>() {};
    try {
      return MAPPER.readValue(value, typeRef);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Override
  void start() {
    super.start();
    this.heartbeat =
        ProgressTicker.start(
            LOG, "coordinator", config.statsLogIntervalMs(), this::heartbeatLine, heartbeatWindow);
  }

  @Override
  void stop() {
    stopHeartbeat();
    super.stop();
  }

  private void stopHeartbeat() {
    ProgressTicker ticker = heartbeat;
    if (ticker != null) {
      ticker.close();
    }
  }

  private Table loadTable(TableIdentifier tableIdentifier) {
    long start = System.nanoTime();
    try {
      return catalog.loadTable(tableIdentifier);
    } finally {
      heartbeatWindow.time("catalog_load_table", System.nanoTime() - start);
    }
  }

  private void setPhase(String newPhase) {
    phaseStartNanos = System.nanoTime();
    phase = newPhase;
  }

  private void tableStage(TableIdentifier tableIdentifier, String stage) {
    tableStages.put(tableIdentifier.toString(), new TableStage(stage, System.nanoTime()));
  }

  /** A table's stage in the current commit or compaction run, and when it entered it. */
  private static final class TableStage {
    private final String stage;
    private final long sinceNanos;

    TableStage(String stage, long sinceNanos) {
      this.stage = stage;
      this.sinceNanos = sinceNanos;
    }
  }

  /**
   * The heartbeat: what the coordinator is doing right now and for how long, the commit's answers
   * (and who is missing), the tables in flight, and JVM heap/GC; the ticker appends the catalog and
   * commit call timers of the interval. A table resolving or fast-forwarding names the phase.
   */
  String heartbeatLine() {
    long now = System.nanoTime();
    String current = phase;
    long since = phaseStartNanos;
    TableStage specific = null;
    for (TableStage stage : tableStages.values()) {
      boolean resolving = "resolving".equals(stage.stage);
      if ((resolving || "fast_forward".equals(stage.stage))
          && (specific == null
              || (resolving && !"resolving".equals(specific.stage))
              || (stage.stage.equals(specific.stage) && stage.sinceNanos < specific.sinceNanos))) {
        specific = stage;
      }
    }
    if (specific != null) {
      current = specific.stage;
      since = specific.sinceNanos;
    } else if ("compacting".equals(current)
        && compactor != null
        && "expire".equals(compactor.phase())) {
      current = "expiring";
    }
    UUID commitId = commitState.currentCommitId();
    StringBuilder sb = new StringBuilder(512);
    sb.append("Coordinator state: phase=").append(current);
    sb.append(" phase_elapsed_ms=").append((now - since) / 1_000_000);
    sb.append(" commit_id=").append(commitId);
    sb.append(" answers=")
        .append(answeredPartitions.size())
        .append('/')
        .append(totalPartitionCount);
    if ("waiting_answers".equals(current)) {
      sb.append(" missing=").append(missingPartitions());
    }
    sb.append(" buffered_data_written=").append(bufferedDataWritten);
    sb.append(" ms_to_timeout=").append(commitId == null ? -1 : commitState.msToTimeout());
    long toNext = commitState.msToNextCommit();
    if (commitId == null) {
      sb.append(" ms_to_next_commit=").append(toNext);
    } else if (!"waiting_answers".equals(current)) {
      // committing, resolving or compacting past the interval delays the next commit
      sb.append(" next_commit_overdue_ms=").append(Math.max(0, -toNext));
    }
    long lastEnd = lastCommitEndNanos;
    sb.append(" last_commit_end_ago_ms=").append(lastEnd < 0 ? -1 : (now - lastEnd) / 1_000_000);
    Future<?> expiryRun = expiry;
    if (expireExec != null) {
      sb.append(" async_expiry=")
          .append(expiryRun == null || expiryRun.isDone() ? "idle" : "running");
    }
    Map<String, String> tables = Maps.newTreeMap();
    tableStages.forEach(
        (table, stage) ->
            tables.put(table, stage.stage + ":" + (now - stage.sinceNanos) / 1_000_000 + "ms"));
    sb.append(" tables=").append(tables);
    sb.append(jvm.fields());
    return sb.toString();
  }

  /** Partitions without DATA_COMPLETE for the current commit, by member client id, capped. */
  private String missingPartitions() {
    Map<String, String> missing = Maps.newTreeMap();
    int membersShown = 0;
    int membersMissing = 0;
    for (MemberDescription member : members) {
      List<TopicPartition> notReady =
          member.assignment().topicPartitions().stream()
              .filter(tp -> !answeredPartitions.contains(tp))
              .sorted(new CommitterImpl.TopicPartitionComparator())
              .collect(Collectors.toList());
      if (notReady.isEmpty()) {
        continue;
      }
      membersMissing++;
      if (membersShown < 10) {
        membersShown++;
        String shown =
            notReady.stream()
                .limit(5)
                .map(TopicPartition::toString)
                .collect(Collectors.joining(","));
        missing.put(
            String.valueOf(member.clientId()),
            "[" + shown + (notReady.size() > 5 ? ",+" + (notReady.size() - 5) : "") + "]");
      }
    }
    return membersMissing > membersShown
        ? missing + "+" + (membersMissing - membersShown) + "_members"
        : missing.toString();
  }

  void terminate() {
    this.terminated = true;
    stopHeartbeat();

    exec.shutdownNow();
    if (expireExec != null) {
      // not awaited: expiry commits metadata before it deletes files, an interrupted delete leaves
      // only unreferenced files, and the next leader expires again
      expireExec.shutdownNow();
    }

    // wait for coordinator termination, else cause the sink task to fail
    try {
      if (!exec.awaitTermination(1, TimeUnit.MINUTES)) {
        throw new ConnectException("Timed out waiting for coordinator shutdown");
      }
    } catch (InterruptedException e) {
      throw new ConnectException("Interrupted while waiting for coordinator shutdown", e);
    }
  }
}
