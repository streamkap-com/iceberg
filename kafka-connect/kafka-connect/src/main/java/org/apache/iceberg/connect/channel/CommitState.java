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

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.connect.events.DataComplete;
import org.apache.iceberg.connect.events.DataWritten;
import org.apache.iceberg.connect.events.TableReference;
import org.apache.iceberg.connect.events.TopicPartitionOffset;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class CommitState {
  private static final Logger LOG = LoggerFactory.getLogger(CommitState.class);

  private final List<Envelope> commitBuffer = Lists.newArrayList();
  private final List<DataComplete> readyBuffer = Lists.newArrayList();
  // volatile: the coordinator heartbeat reads them from its ticker thread
  private volatile long startTime;
  private volatile UUID currentCommitId;
  private final IcebergSinkConfig config;
  // Streamkap: when each commit was started (START_COMMIT), to order buffered cycles by age
  private final Map<UUID, OffsetDateTime> startTimes = Maps.newHashMap();

  CommitState(IcebergSinkConfig config) {
    this.config = config;
  }

  void addResponse(Envelope envelope) {
    commitBuffer.add(envelope);
    if (!isCommitInProgress()) {
      DataWritten dataWritten = (DataWritten) envelope.event().payload();
      LOG.warn(
          "Received commit response when no commit in progress, this can happen during recovery. Commit ID: {}",
          dataWritten.commitId());
    }
  }

  void addReady(Envelope envelope) {
    DataComplete dataComplete = (DataComplete) envelope.event().payload();
    readyBuffer.add(dataComplete);
    if (!isCommitInProgress()) {
      LOG.warn(
          "Received commit ready when no commit in progress, this can happen during recovery. Commit ID: {}",
          dataComplete.commitId());
    } else if (!currentCommitId.equals(dataComplete.commitId())) {
      // a task answering an earlier, timed-out commit: it was slow, not idle
      LOG.info(
          "Received late commit ready for commit {} during commit {}, {} partition(s), not counted",
          dataComplete.commitId(),
          currentCommitId,
          dataComplete.assignments().size());
    }
  }

  /** Partitions whose DATA_COMPLETE for the current commit has arrived. */
  Set<TopicPartition> readyPartitions() {
    return readyBuffer.stream()
        .filter(payload -> Objects.equals(currentCommitId, payload.commitId()))
        .flatMap(payload -> payload.assignments().stream())
        .map(tpo -> new TopicPartition(tpo.topic(), tpo.partition()))
        .collect(Collectors.toSet());
  }

  /** Milliseconds since the current commit started (since startup before the first). */
  long elapsedMs() {
    return System.currentTimeMillis() - startTime;
  }

  /** Milliseconds until the current commit times out; negative once overdue. */
  long msToTimeout() {
    return config.commitTimeoutMs() - elapsedMs();
  }

  /** Milliseconds until the commit interval after the last commit start elapses; negative: due. */
  long msToNextCommit() {
    return startTime == 0 ? 0 : config.commitIntervalMs() - elapsedMs();
  }

  /** DATA_WRITTEN events buffered for the next table commits. */
  int responseCount() {
    return commitBuffer.size();
  }

  UUID currentCommitId() {
    return currentCommitId;
  }

  boolean isCommitInProgress() {
    return currentCommitId != null;
  }

  boolean isCommitIntervalReached() {
    if (startTime == 0) {
      startTime = System.currentTimeMillis();
    }

    return (!isCommitInProgress()
        && System.currentTimeMillis() - startTime >= config.commitIntervalMs());
  }

  void startNewCommit() {
    currentCommitId = UUID.randomUUID();
    startTime = System.currentTimeMillis();
    if (config.commitPerCycleSnapshots()) {
      startTimes.put(currentCommitId, OffsetDateTime.now(ZoneOffset.UTC));
    }
  }

  /**
   * Streamkap: a START_COMMIT seen on the control topic, this coordinator's or an earlier one's.
   */
  void recordStartCommit(UUID commitId, OffsetDateTime timestamp) {
    if (commitId != null && timestamp != null) {
      startTimes.merge(commitId, timestamp, (a, b) -> a.isBefore(b) ? a : b);
    }
  }

  OffsetDateTime startTimeOf(UUID commitId) {
    return startTimes.get(commitId);
  }

  void endCurrentCommit() {
    readyBuffer.clear();
    currentCommitId = null;
  }

  void clearResponses() {
    commitBuffer.clear();
    startTimes.keySet().removeIf(id -> !id.equals(currentCommitId));
  }

  boolean isCommitTimedOut() {
    if (!isCommitInProgress()) {
      return false;
    }

    if (System.currentTimeMillis() - startTime > config.commitTimeoutMs()) {
      LOG.info("Commit timeout reached. Commit ID: {}", currentCommitId);
      return true;
    }
    return false;
  }

  boolean isCommitReady(int expectedPartitionCount) {
    if (!isCommitInProgress()) {
      return false;
    }

    int receivedPartitionCount =
        readyBuffer.stream()
            .filter(payload -> payload.commitId().equals(currentCommitId))
            .mapToInt(payload -> payload.assignments().size())
            .sum();

    if (receivedPartitionCount >= expectedPartitionCount) {
      LOG.info(
          "Commit {} ready, received responses for all {} partitions",
          currentCommitId,
          receivedPartitionCount);
      return true;
    }

    LOG.info(
        "Commit {} not ready, received responses for {} of {} partitions, waiting for more",
        currentCommitId,
        receivedPartitionCount,
        expectedPartitionCount);

    return false;
  }

  Map<TableReference, List<Envelope>> tableCommitMap() {
    return commitBuffer.stream()
        .collect(
            Collectors.groupingBy(
                envelope -> ((DataWritten) envelope.event().payload()).tableReference()));
  }

  OffsetDateTime validThroughTs(boolean partialCommit) {
    boolean hasValidThroughTs =
        !partialCommit
            && readyBuffer.stream()
                .flatMap(event -> event.assignments().stream())
                .allMatch(offset -> offset.timestamp() != null);

    OffsetDateTime result;
    if (hasValidThroughTs) {
      result =
          readyBuffer.stream()
              .flatMap(event -> event.assignments().stream())
              .map(TopicPartitionOffset::timestamp)
              .min(Comparator.naturalOrder())
              .orElse(null);
    } else {
      result = null;
    }
    return result;
  }
}
