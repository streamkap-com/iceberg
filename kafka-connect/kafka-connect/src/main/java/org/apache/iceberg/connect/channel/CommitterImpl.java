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
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.connect.Committer;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.connect.data.SinkWriter;
import org.apache.iceberg.connect.streamkap.JvmStats;
import org.apache.iceberg.connect.streamkap.LogEvery;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTaskContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;

public class CommitterImpl implements Committer {

  private static final Logger LOG = LoggerFactory.getLogger(CommitterImpl.class);
  // put() runs every poll: an idle task logs that it can't answer START_COMMIT once per window
  private static final LogEvery NO_WORKER_LOG =
      new LogEvery(LOG, Level.DEBUG, Level.INFO, Duration.ofMinutes(5));

  private CoordinatorThread coordinatorThread;
  private Worker worker;
  private Catalog catalog;
  private IcebergSinkConfig config;
  private SinkTaskContext context;
  private KafkaClientFactory clientFactory;
  private Collection<MemberDescription> membersWhenWorkerIsCoordinator;
  private final AtomicBoolean isInitialized = new AtomicBoolean(false);
  // Streamkap: the idle line, task thread only
  private long lastRecordsMs = System.currentTimeMillis();
  private long lastIdleLineMs;

  private void initialize(
      Catalog icebergCatalog,
      IcebergSinkConfig icebergSinkConfig,
      SinkTaskContext sinkTaskContext) {
    if (isInitialized.compareAndSet(false, true)) {
      this.catalog = icebergCatalog;
      this.config = icebergSinkConfig;
      this.context = sinkTaskContext;
      this.clientFactory = new KafkaClientFactory(config.kafkaProps());
    }
  }

  static class TopicPartitionComparator implements Comparator<TopicPartition> {

    @Override
    public int compare(TopicPartition o1, TopicPartition o2) {
      int result = o1.topic().compareTo(o2.topic());
      if (result == 0) {
        result = Integer.compare(o1.partition(), o2.partition());
      }
      return result;
    }
  }

  // mid-rebalance the group can describe members without assignments; wait this long for them
  private static final int DESCRIBE_ATTEMPTS = 10;
  private static final long DESCRIBE_BACKOFF_MS = 1000;

  @VisibleForTesting
  boolean hasLeaderPartition(Collection<TopicPartition> currentAssignedPartitions) {
    Collection<MemberDescription> members;
    try (Admin admin = clientFactory.createAdmin()) {
      members = describeMembersWithAssignments(admin);
    }

    if (containsFirstPartition(members, currentAssignedPartitions)) {
      membersWhenWorkerIsCoordinator = members;
      return true;
    }

    return false;
  }

  /**
   * The group's members, re-described for up to {@code DESCRIBE_ATTEMPTS} seconds while none has an
   * assignment yet (a rebalance in progress). Still none: not the leader this time, logged; the
   * next assignment checks again.
   */
  private Collection<MemberDescription> describeMembersWithAssignments(Admin admin) {
    Collection<MemberDescription> members = List.of();
    for (int attempt = 1; attempt <= DESCRIBE_ATTEMPTS; attempt++) {
      members = KafkaUtils.consumerGroupDescription(config.connectGroupId(), admin).members();
      if (members.stream().anyMatch(m -> !m.assignment().topicPartitions().isEmpty())) {
        return members;
      }
      try {
        Thread.sleep(DESCRIBE_BACKOFF_MS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      }
    }
    LOG.warn(
        "Consumer group {} still describes no partition assignments after {} attempts (rebalance in progress), this task is not the coordinator until its next assignment",
        config.connectGroupId(),
        DESCRIBE_ATTEMPTS);
    return members;
  }

  @VisibleForTesting
  boolean containsFirstPartition(
      Collection<MemberDescription> members, Collection<TopicPartition> partitions) {
    // there should only be one task assigned partition 0 of the first topic,
    // so elect that one the leader
    // no assignments described (rebalance in progress): not the leader, instead of killing the task
    return members.stream()
        .flatMap(member -> member.assignment().topicPartitions().stream())
        .min(new TopicPartitionComparator())
        .map(partitions::contains)
        .orElse(false);
  }

  @Override
  public void start(
      Catalog icebergCatalog,
      IcebergSinkConfig icebergSinkConfig,
      SinkTaskContext sinkTaskContext) {
    throw new UnsupportedOperationException(
        "The method start(Catalog, IcebergSinkConfig, SinkTaskContext) is deprecated and will be removed in 2.0.0. "
            + "Use start(Catalog, IcebergSinkConfig, SinkTaskContext, Collection<TopicPartition>) instead.");
  }

  @Override
  public void open(
      Catalog icebergCatalog,
      IcebergSinkConfig icebergSinkConfig,
      SinkTaskContext sinkTaskContext,
      Collection<TopicPartition> addedPartitions) {
    initialize(icebergCatalog, icebergSinkConfig, sinkTaskContext);
    LOG.info(
        "Task {}-{} assigned {} partition(s) {}, worker started: {}",
        config.connectorName(),
        config.taskId(),
        addedPartitions.size(),
        addedPartitions,
        worker != null);
    if (hasLeaderPartition(addedPartitions)) {
      LOG.info("Committer received leader partition. Starting Coordinator.");
      startCoordinator();
    }
  }

  @Override
  public void stop() {
    throw new UnsupportedOperationException(
        "The method stop() is deprecated and will be removed in 2.0.0. "
            + "Use stop(Collection<TopicPartition>) instead.");
  }

  @Override
  public void close(Collection<TopicPartition> closedPartitions) {
    // Always try to stop the worker to avoid duplicates.
    boolean hadWorker = worker != null;
    long stopStart = System.nanoTime();
    stopWorker(closedPartitions.isEmpty() ? "stop" : "revoke");
    if (hadWorker) {
      // stopping closes every open file (uploads it) and drops it uncommitted; the cycle replays
      LOG.info(
          "Task {}-{} closing {} partition(s): worker stopped in {} ms, its uncommitted files are discarded",
          config == null ? null : config.connectorName(),
          config == null ? null : config.taskId(),
          closedPartitions.size(),
          (System.nanoTime() - stopStart) / 1_000_000);
    }

    // Defensive: close called without prior initialization (should not happen).
    if (!isInitialized.get()) {
      LOG.warn("Close unexpectedly called without partition assignment");
      return;
    }

    // Empty partitions → task was stopped explicitly. Stop coordinator if running.
    if (closedPartitions.isEmpty()) {
      LOG.info("Task stopped. Closing coordinator.");
      stopCoordinator();
      return;
    }

    // Normal close: if leader partition is lost, stop coordinator.
    if (hasLeaderPartition(closedPartitions)) {
      LOG.info(
          "Committer {}-{} lost leader partition. Stopping coordinator.",
          config.connectorName(),
          config.taskId());
      stopCoordinator();
    }

    // Reset offsets to last committed to avoid data loss.
    LOG.info(
        "Seeking to last committed offsets for worker {}-{}.",
        config.connectorName(),
        config.taskId());
    KafkaUtils.seekToLastCommittedOffsets(context);
  }

  @Override
  public void save(Collection<SinkRecord> sinkRecords) {
    if (sinkRecords != null && !sinkRecords.isEmpty()) {
      lastRecordsMs = System.currentTimeMillis();
      startWorker();
      worker.save(sinkRecords);
    } else {
      logIdle();
      if (worker == null && NO_WORKER_LOG.ready()) {
        NO_WORKER_LOG.log(
            "idle-task-commit-stall: task {}-{} has had no records since its partitions were assigned, so it has no worker and cannot answer START_COMMIT; each commit waits commit.timeout-ms {} and then commits partially",
            config == null ? null : config.connectorName(),
            config == null ? null : config.taskId(),
            config == null ? null : config.commitTimeoutMs());
      }
    }
    processControlEvents();
  }

  /**
   * Streamkap: a task without records writes no stats line; at most one {@code Task idle:} line per
   * stats interval says it is alive and idle.
   */
  private void logIdle() {
    long intervalMs = config == null ? 0 : config.statsLogIntervalMs();
    if (intervalMs <= 0) {
      return;
    }
    long now = System.currentTimeMillis();
    if (now - lastRecordsMs < intervalMs || now - lastIdleLineMs < intervalMs) {
      return;
    }
    lastIdleLineMs = now;
    LOG.info(
        "Task idle: task={}-{} idle_ms={} worker={} coordinator={} heap_used_mb={} heap_max_mb={}",
        config.connectorName(),
        config.taskId(),
        now - lastRecordsMs,
        worker != null,
        coordinatorThread != null,
        JvmStats.heapUsedMb(),
        JvmStats.heapMaxMb());
  }

  private void processControlEvents() {
    if (coordinatorThread != null && coordinatorThread.isTerminated()) {
      throw new NotRunningException(
          String.format(
              "Coordinator unexpectedly terminated on committer %s-%s",
              config.connectorName(), config.taskId()));
    }
    if (worker != null) {
      worker.process();
    }
  }

  private void startWorker() {
    if (null == this.worker) {
      LOG.info("Starting commit worker {}-{}", config.connectorName(), config.taskId());
      SinkWriter sinkWriter = new SinkWriter(catalog, config);
      worker = new Worker(config, clientFactory, sinkWriter, context, catalog);
      worker.start();
    }
  }

  private void startCoordinator() {
    if (null == this.coordinatorThread) {
      LOG.info(
          "Task {}-{} elected leader, starting commit coordinator",
          config.connectorName(),
          config.taskId());
      Coordinator coordinator =
          new Coordinator(catalog, config, membersWhenWorkerIsCoordinator, clientFactory, context);
      coordinatorThread = new CoordinatorThread(coordinator);
      coordinatorThread.start();
    }
  }

  private void stopWorker(String reason) {
    if (worker != null) {
      worker.stop(reason);
      worker = null;
    }
  }

  private void stopCoordinator() {
    if (coordinatorThread != null) {
      coordinatorThread.terminate();
      coordinatorThread = null;
    }
  }
}
