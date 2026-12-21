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

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;

/**
 * Streamkap: where the wall time of one commit cycle went, logged as one INFO line when the cycle
 * ends. Phases in order: waiting for the previous cycle's interval ({@code prev_end_to_start_ms}),
 * START_COMMIT to the last DATA_COMPLETE or the timeout ({@code start_to_answered_ms}, with each
 * member's answer latency), the table commits ({@code tables_wall_ms}; summed over tables, which
 * may run in parallel: {@code table_commit_ms}, {@code resolve_ms}, {@code fast_forward_ms}), the
 * consumer offset commit and COMMIT_COMPLETE ({@code commit_complete_ms}), then the compaction
 * check ({@code compaction_ms}, which includes inline expiry: {@code expiry_ms}).
 *
 * <p>Answer bookkeeping runs on the coordinator thread; the table phase sums are atomic because
 * table commits run on the committer pool.
 */
class CommitPhases {
  static final String OK = "ok";
  static final String FAILED = "failed";

  private final UUID commitId;
  private final long startNanos;
  private final long prevEndToStartMs;
  private final int expectedPartitions;
  // member client id -> ms from START_COMMIT to its DATA_COMPLETE; insertion = answer order
  private final Map<String, Long> memberAnswerMs = Maps.newLinkedHashMap();
  private final AtomicLong tableCommitNanos = new AtomicLong();
  private final AtomicLong resolveNanos = new AtomicLong();
  private final AtomicLong fastForwardNanos = new AtomicLong();
  private long answeredNanos = -1;
  private int answeredPartitions;
  private boolean timedOut;
  private int tables;
  private long tablesWallNanos;
  private long commitCompleteNanos;
  private long compactionNanos = -1;
  private long expiryMs = -1;
  private boolean expiryAsync;
  private boolean partial;
  private long totalMs;
  private String outcome;

  CommitPhases(UUID commitId, int expectedPartitions, long prevEndNanos) {
    this.commitId = commitId;
    this.startNanos = System.nanoTime();
    this.expectedPartitions = expectedPartitions;
    this.prevEndToStartMs = prevEndNanos < 0 ? -1 : (startNanos - prevEndNanos) / 1_000_000;
  }

  UUID commitId() {
    return commitId;
  }

  void memberAnswered(String member, int partitions) {
    memberAnswerMs.merge(member, sinceStartMs(), Math::max);
    answeredPartitions += partitions;
  }

  /** All partitions answered, or the commit timed out: the wait for answers ends here. */
  void answersEnded(boolean timeout) {
    if (answeredNanos < 0) {
      answeredNanos = System.nanoTime();
      timedOut = timeout;
    }
  }

  void tables(int count, long wallNanos) {
    this.tables = count;
    this.tablesWallNanos = wallNanos;
  }

  void addTableCommit(long nanos) {
    tableCommitNanos.addAndGet(nanos);
  }

  void addResolve(long nanos) {
    resolveNanos.addAndGet(nanos);
  }

  void addFastForward(long nanos) {
    fastForwardNanos.addAndGet(nanos);
  }

  void commitComplete(long nanos) {
    this.commitCompleteNanos = nanos;
  }

  void compaction(long nanos, long inlineExpiryMs, boolean async) {
    this.compactionNanos = nanos;
    this.expiryMs = inlineExpiryMs;
    this.expiryAsync = async;
  }

  /** Ends the cycle; {@link #toString()} is the line. */
  void finish(String result, boolean partialCommit) {
    this.outcome = result;
    this.partial = partialCommit;
    this.totalMs = sinceStartMs();
  }

  long startToAnsweredMs() {
    return answeredNanos < 0 ? -1 : (answeredNanos - startNanos) / 1_000_000;
  }

  long resolveMs() {
    return resolveNanos.get() / 1_000_000;
  }

  Map<String, Long> memberAnswerMs() {
    return memberAnswerMs;
  }

  String outcome() {
    return outcome;
  }

  private long sinceStartMs() {
    return (System.nanoTime() - startNanos) / 1_000_000;
  }

  @Override
  public String toString() {
    return "Commit "
        + commitId
        + " phases: outcome="
        + outcome
        + " partial="
        + partial
        + " total_ms="
        + totalMs
        + " prev_end_to_start_ms="
        + prevEndToStartMs
        + " start_to_answered_ms="
        + startToAnsweredMs()
        + " timed_out="
        + timedOut
        + " answered_partitions="
        + answeredPartitions
        + "/"
        + expectedPartitions
        + " member_answer_ms="
        + memberAnswerMs
        + " tables="
        + tables
        + " tables_wall_ms="
        + tablesWallNanos / 1_000_000
        + " table_commit_ms="
        + tableCommitNanos.get() / 1_000_000
        + " resolve_ms="
        + resolveMs()
        + " fast_forward_ms="
        + fastForwardNanos.get() / 1_000_000
        + " commit_complete_ms="
        + commitCompleteNanos / 1_000_000
        + " compaction_ms="
        + (compactionNanos < 0 ? -1 : compactionNanos / 1_000_000)
        + " expiry_ms="
        + (expiryAsync ? "async" : String.valueOf(expiryMs));
  }
}
