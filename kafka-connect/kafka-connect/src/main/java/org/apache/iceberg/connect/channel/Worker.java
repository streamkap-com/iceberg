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
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.connect.data.IcebergWriterResult;
import org.apache.iceberg.connect.data.Offset;
import org.apache.iceberg.connect.data.SinkWriter;
import org.apache.iceberg.connect.data.SinkWriterResult;
import org.apache.iceberg.connect.data.TaskStats;
import org.apache.iceberg.connect.events.DataComplete;
import org.apache.iceberg.connect.events.DataWritten;
import org.apache.iceberg.connect.events.Event;
import org.apache.iceberg.connect.events.PayloadType;
import org.apache.iceberg.connect.events.StartCommit;
import org.apache.iceberg.connect.events.TopicPartitionOffset;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTaskContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class Worker extends Channel {

  private static final Logger LOG = LoggerFactory.getLogger(Worker.class);

  private final IcebergSinkConfig config;
  private final SinkTaskContext context;
  private final SinkWriter sinkWriter;
  private final TaskStats stats;

  Worker(
      IcebergSinkConfig config,
      KafkaClientFactory clientFactory,
      SinkWriter sinkWriter,
      SinkTaskContext context) {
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
  }

  void process() {
    long polledBefore = pollNanos();
    consumeAvailable(Duration.ZERO);
    stats.write().time(TaskStats.CONTROL_POLL, pollNanos() - polledBefore);
  }

  @Override
  protected boolean receive(Envelope envelope) {
    Event event = envelope.event();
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

  @Override
  void stop() {
    stop("stop");
  }

  /** Stops the channel and closes the writers; {@code reason} (revoke or stop) is logged. */
  void stop(String reason) {
    super.stop();
    sinkWriter.close(reason);
  }

  void save(Collection<SinkRecord> sinkRecords) {
    sinkWriter.save(sinkRecords);
  }
}
