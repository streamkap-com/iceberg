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

import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.connect.data.EqualityDeleteResolver;
import org.apache.iceberg.connect.data.IcebergWriterResult;
import org.apache.iceberg.connect.data.Offset;
import org.apache.iceberg.connect.data.ResolveManifests;
import org.apache.iceberg.connect.data.ResolveShards;
import org.apache.iceberg.connect.data.SinkWriter;
import org.apache.iceberg.connect.data.SinkWriterResult;
import org.apache.iceberg.connect.data.TaskStats;
import org.apache.iceberg.connect.events.DataComplete;
import org.apache.iceberg.connect.events.DataWritten;
import org.apache.iceberg.connect.events.Event;
import org.apache.iceberg.connect.events.PayloadType;
import org.apache.iceberg.connect.events.ResolveRequest;
import org.apache.iceberg.connect.events.Resolved;
import org.apache.iceberg.connect.events.StartCommit;
import org.apache.iceberg.connect.events.TopicPartitionOffset;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.util.concurrent.ThreadFactoryBuilder;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTaskContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

class Worker extends Channel {

  private static final Logger LOG = LoggerFactory.getLogger(Worker.class);

  // Streamkap: how long stop() waits for a running shard compute to notice it was stopped
  private static final long RESOLVE_STOP_WAIT_MS = 30_000;

  private final IcebergSinkConfig config;
  private final SinkTaskContext context;
  private final SinkWriter sinkWriter;
  private final TaskStats stats;
  // Streamkap: distributed equality-delete resolve; null catalog: requests are ignored
  private final Catalog catalog;
  private EqualityDeleteResolver shardResolver;
  private ExecutorService resolveExecutor;
  private volatile boolean resolveStopped;
  // requests accepted and not answered yet, request id -> the request and this worker's shards
  private final Map<UUID, PendingResolve> pendingResolves = new ConcurrentHashMap<>();

  Worker(
      IcebergSinkConfig config,
      KafkaClientFactory clientFactory,
      SinkWriter sinkWriter,
      SinkTaskContext context) {
    this(config, clientFactory, sinkWriter, context, null);
  }

  Worker(
      IcebergSinkConfig config,
      KafkaClientFactory clientFactory,
      SinkWriter sinkWriter,
      SinkTaskContext context,
      Catalog catalog) {
    // pass transient consumer group ID to which we never commit offsets
    super(
        "worker",
        config.controlGroupIdPrefix() + UUID.randomUUID(),
        config,
        clientFactory,
        context);

    this.config = config;
    this.context = context;
    this.sinkWriter = sinkWriter;
    TaskStats writerStats = sinkWriter.stats();
    this.stats = writerStats == null ? TaskStats.DISABLED : writerStats;
    this.catalog = catalog;
  }

  void process() {
    long polledBefore = pollNanos();
    consumeAvailable(Duration.ZERO);
    stats.write().time(TaskStats.CONTROL_POLL, pollNanos() - polledBefore);
  }

  @Override
  protected boolean receive(Envelope envelope) {
    Event event = envelope.event();
    if (event.payload().type() == PayloadType.RESOLVE_REQUEST) {
      return onResolveRequest((ResolveRequest) event.payload());
    }
    if (event.payload().type() != PayloadType.START_COMMIT) {
      return false;
    }

    long closeStart = System.nanoTime();
    // how long START_COMMIT waited in the control topic for this task's put loop to poll it
    // (coordinator and worker clocks: same cluster, NTP-close)
    long startCommitAgeMs =
        event.timestamp() == null
            ? -1
            : Duration.between(event.timestamp(), OffsetDateTime.now(ZoneOffset.UTC)).toMillis();
    SinkWriterResult results = sinkWriter.completeWrite();
    long closeMs = (System.nanoTime() - closeStart) / 1_000_000;

    // include all assigned topic partitions even if no messages were read
    // from a partition, as the coordinator will use that to determine
    // when all data for a commit has been received
    List<TopicPartitionOffset> assignments =
        context.assignment().stream()
            .map(
                tp -> {
                  Offset offset = results.sourceOffsets().get(tp);
                  if (offset == null) {
                    offset = Offset.NULL_OFFSET;
                  }
                  return new TopicPartitionOffset(
                      tp.topic(), tp.partition(), offset.offset(), offset.timestamp());
                })
            .collect(Collectors.toList());

    UUID commitId = ((StartCommit) event.payload()).commitId();

    List<Event> events =
        results.writerResults().stream()
            .map(
                writeResult ->
                    new Event(
                        config.connectGroupId(),
                        new DataWritten(
                            writeResult.partitionStruct(),
                            commitId,
                            writeResult.tableReference(),
                            writeResult.dataFiles(),
                            writeResult.deleteFiles())))
            .collect(Collectors.toList());

    Event readyEvent = new Event(config.connectGroupId(), new DataComplete(commitId, assignments));
    events.add(readyEvent);

    long sendStart = System.nanoTime();
    send(events, results.sourceOffsets());
    long sentNanos = System.nanoTime();
    String closeStats = stats.close().flush();
    logCommitAnswer(
        commitId,
        closeMs,
        results,
        assignments.size(),
        startCommitAgeMs,
        (sentNanos - sendStart) / 1_000_000,
        (sentNanos - closeStart) / 1_000_000,
        closeStats != null);

    return true;
  }

  private void logCommitAnswer(
      UUID commitId,
      long closeMs,
      SinkWriterResult results,
      int assignedPartitions,
      long startCommitAgeMs,
      long sendMs,
      long answerMs,
      boolean closeStatsLogged) {
    long dataFiles = 0;
    long dataRows = 0;
    long dataBytes = 0;
    long deleteFiles = 0;
    long deleteRows = 0;
    for (IcebergWriterResult result : results.writerResults()) {
      for (ContentFile<?> file : result.dataFiles()) {
        dataFiles++;
        dataRows += file.recordCount();
        dataBytes += file.fileSizeInBytes();
      }
      for (ContentFile<?> file : result.deleteFiles()) {
        deleteFiles++;
        deleteRows += file.recordCount();
      }
    }
    LOG.info(
        "Worker {}-{} answered commit {}: start_commit_age_ms={} close_ms={} send_ms={} answer_ms={} (START_COMMIT received to DATA_COMPLETE sent){}, {} DATA_WRITTEN event(s), {} data file(s) {} rows {} bytes, {} delete file(s) {} rows, {} of {} assigned partition(s) had records",
        config.connectorName(),
        config.taskId(),
        commitId,
        startCommitAgeMs,
        closeMs,
        sendMs,
        answerMs,
        closeStatsLogged ? ", per-file close times in the file close stats line above" : "",
        results.writerResults().size(),
        dataFiles,
        dataRows,
        dataBytes,
        deleteFiles,
        deleteRows,
        results.sourceOffsets().size(),
        assignedPartitions);
  }

  /**
   * Streamkap: a RESOLVE_REQUEST listing this worker as the owner of some shards: computed on the
   * resolve thread, never on the put thread (a shard takes minutes, past max.poll.interval.ms).
   */
  private boolean onResolveRequest(ResolveRequest request) {
    if (catalog == null || !config.equalityDeleteResolverDistributed() || resolveStopped) {
      return false;
    }
    List<Integer> shards = Lists.newArrayList();
    List<String> owners = request.owners();
    for (int shard = 0; shard < owners.size(); shard++) {
      if (producerId().equals(owners.get(shard))) {
        shards.add(shard);
      }
    }
    if (shards.isEmpty()) {
      return false;
    }
    if (System.currentTimeMillis() > request.deadlineMs()) {
      LOG.info(
          "Task {}-{}: resolve request {} for table {} ignored: past its deadline",
          config.connectorName(),
          config.taskId(),
          request.requestId(),
          request.tableReference().identifier());
      return true;
    }
    if (pendingResolves.putIfAbsent(request.requestId(), new PendingResolve(request, shards))
        != null) {
      // the same request twice (a redelivery): computed once
      return true;
    }
    if (resolveExecutor == null) {
      shardResolver =
          new EqualityDeleteResolver(
              config.equalityDeleteResolverDistributedThreads(),
              config.equalityDeleteResolverDistributedKeyCacheBytes(),
              config.statsLogIntervalMs(),
              config.equalityDeleteResolverCompositeLongKeys());
      resolveExecutor =
          Executors.newSingleThreadExecutor(
              new ThreadFactoryBuilder()
                  .setDaemon(true)
                  .setNameFormat("iceberg-resolve-shard-" + config.taskId() + "-%d")
                  .build());
    }
    // tell the coordinator at once that this owner is alive and on it
    try {
      send(
          new Event(
              config.connectGroupId(),
              new Resolved(
                  request.requestId(),
                  request.tableReference(),
                  producerId(),
                  shards,
                  null,
                  null,
                  null,
                  true)));
    } catch (Exception e) {
      LOG.warn(
          "Task {}-{}: could not acknowledge resolve request {}, the coordinator computes shard(s) {} after its ack timeout",
          config.connectorName(),
          config.taskId(),
          request.requestId(),
          shards,
          e);
    }
    Map<String, String> mdc = MDC.getCopyOfContextMap();
    resolveExecutor.execute(
        () -> {
          if (mdc != null) {
            MDC.setContextMap(mdc);
          }
          resolveShards(request, shards);
        });
    LOG.info(
        "Task {}-{}: resolve request {} for table {} snapshot {}: computing shard(s) {} of {}",
        config.connectorName(),
        config.taskId(),
        request.requestId(),
        request.tableReference().identifier(),
        request.snapshotId(),
        shards,
        request.shardCount());
    return true;
  }

  /**
   * Computes this worker's shards of {@code request} and sends RESOLVED with their delete
   * manifests, or with an error. Past the deadline it deletes what it wrote and sends nothing: the
   * coordinator has computed those shards itself. Once RESOLVED is sent the files belong to the
   * coordinator and are never deleted here, even when the send fails (its transaction may still
   * have committed): a lost answer leaves orphan files, never a committed snapshot without them.
   */
  private void resolveShards(ResolveRequest request, List<Integer> shards) {
    long start = System.nanoTime();
    BooleanSupplier stop =
        () -> resolveStopped || System.currentTimeMillis() > request.deadlineMs();
    Table table = null;
    List<DeleteFile> files = List.of();
    List<ManifestFile> manifests = List.of();
    String stats = null;
    try {
      if (stop.getAsBoolean()) {
        return;
      }
      table = catalog.loadTable(request.tableReference().identifier());
      EqualityDeleteResolver.Shard shard =
          shardResolver.computeShard(
              table,
              request.snapshotId(),
              ResolveShards.owning(table, ImmutableSet.copyOf(shards), request.shardCount()),
              stop);
      files = shard.positionDeletes();
      manifests = ResolveManifests.write(table, request.snapshotId(), files);
      stats = shard.result().toString();
      if (stop.getAsBoolean()) {
        ResolveManifests.deleteAll(table, manifests);
        LOG.warn(
            "Task {}-{}: resolve request {} for table {}: shard(s) {} done after the deadline or stop, {} position-delete file(s) deleted, not sent",
            config.connectorName(),
            config.taskId(),
            request.requestId(),
            request.tableReference().identifier(),
            shards,
            files.size());
        return;
      }
    } catch (CancellationException e) {
      // the compute deleted what it wrote
      LOG.info(
          "Task {}-{}: resolve request {} for table {}: shard(s) {} stopped after {} ms",
          config.connectorName(),
          config.taskId(),
          request.requestId(),
          request.tableReference().identifier(),
          shards,
          (System.nanoTime() - start) / 1_000_000,
          e);
      return;
    } catch (Exception e) {
      if (table != null) {
        Table owner = table;
        ResolveManifests.delete(owner, manifests);
        files.forEach(file -> deleteQuietly(owner, file.location()));
      }
      if (resolveStopped) {
        // interrupted by stop(): stopResolves reports these shards from the task thread (a Kafka
        // transaction on this interrupted thread can fail locally yet still commit)
        LOG.info(
            "Task {}-{}: resolve request {} for table {}: shard(s) {} aborted by stop",
            config.connectorName(),
            config.taskId(),
            request.requestId(),
            request.tableReference().identifier(),
            shards,
            e);
        return;
      }
      LOG.warn(
          "Task {}-{}: resolve request {} for table {}: shard(s) {} failed, the coordinator computes them",
          config.connectorName(),
          config.taskId(),
          request.requestId(),
          request.tableReference().identifier(),
          shards,
          e);
      sendResolved(request, shards, List.of(), String.valueOf(e), null);
      return;
    } finally {
      // not sent: past the deadline (forget it) or stopped (stopResolves reports it)
      if (!resolveStopped && pendingResolves.containsKey(request.requestId())) {
        boolean sending = !stop.getAsBoolean() && table != null;
        if (!sending) {
          pendingResolves.remove(request.requestId());
        }
      }
    }
    List<byte[]> encoded = Lists.newArrayList();
    manifests.forEach(manifest -> encoded.add(ResolveManifests.encode(manifest)));
    sendResolved(request, shards, encoded, null, stats);
    LOG.info(
        "Task {}-{}: resolve request {} for table {}: shard(s) {} sent in {} ms, {} position-delete file(s) in {} manifest(s): {}",
        config.connectorName(),
        config.taskId(),
        request.requestId(),
        request.tableReference().identifier(),
        shards,
        (System.nanoTime() - start) / 1_000_000,
        files.size(),
        manifests.size(),
        stats);
  }

  private void sendResolved(
      ResolveRequest request,
      List<Integer> shards,
      List<byte[]> manifests,
      String error,
      String resultStats) {
    try {
      send(
          new Event(
              config.connectGroupId(),
              new Resolved(
                  request.requestId(),
                  request.tableReference(),
                  producerId(),
                  shards,
                  manifests,
                  error,
                  resultStats)));
    } catch (Exception e) {
      LOG.warn(
          "Could not send RESOLVED for request {}, the coordinator computes shard(s) {} after its timeout",
          request.requestId(),
          shards,
          e);
    } finally {
      pendingResolves.remove(request.requestId());
    }
  }

  private static void deleteQuietly(Table table, String location) {
    try {
      table.io().deleteFile(location);
    } catch (RuntimeException e) {
      LOG.warn("Failed to delete {}", location, e);
    }
  }

  /**
   * Streamkap: stops the shard computes (each notices at its next file), waits for them, and tells
   * the coordinator about every request this worker will not answer, so it computes those shards at
   * once instead of after its timeout.
   */
  private void stopResolves() {
    resolveStopped = true;
    if (resolveExecutor == null) {
      return;
    }
    resolveExecutor.shutdownNow();
    try {
      if (!resolveExecutor.awaitTermination(RESOLVE_STOP_WAIT_MS, TimeUnit.MILLISECONDS)) {
        LOG.warn("Resolve shard thread still running {} ms after stop", RESOLVE_STOP_WAIT_MS);
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    for (PendingResolve pending : Lists.newArrayList(pendingResolves.values())) {
      if (System.currentTimeMillis() <= pending.request.deadlineMs()) {
        sendResolved(pending.request, pending.shards, List.of(), "worker stopped", null);
      }
    }
    pendingResolves.clear();
  }

  private static final class PendingResolve {
    private final ResolveRequest request;
    private final List<Integer> shards;

    PendingResolve(ResolveRequest request, List<Integer> shards) {
      this.request = request;
      this.shards = shards;
    }
  }

  @Override
  void stop() {
    stop("stop");
  }

  /** Stops the channel and closes the writers; {@code reason} (revoke or stop) is logged. */
  void stop(String reason) {
    stopResolves();
    super.stop();
    sinkWriter.close(reason);
  }

  void save(Collection<SinkRecord> sinkRecords) {
    sinkWriter.save(sinkRecords);
  }
}
