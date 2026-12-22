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
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.connect.data.EqualityDeleteResolver;
import org.apache.iceberg.connect.data.ResolveManifests;
import org.apache.iceberg.connect.data.ResolveShards;
import org.apache.iceberg.connect.events.AvroUtil;
import org.apache.iceberg.connect.events.Event;
import org.apache.iceberg.connect.events.PayloadType;
import org.apache.iceberg.connect.events.ResolveRequest;
import org.apache.iceberg.connect.events.Resolved;
import org.apache.iceberg.connect.events.TableReference;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Streamkap: the coordinator side of a distributed equality-delete resolve (phase 1). After a sink
 * commit S lands on the resolver branch, the coordinator thread is still blocked (no data commit
 * can land), and this:
 *
 * <ol>
 *   <li>opens a collector consumer on every control partition, positioned at their ends, so no
 *       answer sent after the request is missed;
 *   <li>sends RESOLVE_REQUEST: S, and per shard the worker (record key) that computes it, round
 *       robin over the sorted keys of the workers that answered the commit;
 *   <li>collects RESOLVED until every shard is answered or failed, or the timeout (plus a short
 *       grace for clock skew) passes; the first answer per shard wins, later and duplicate answers
 *       are dropped and their files deleted; an owner that has not acknowledged the request within
 *       the ack timeout (a worker restarted after it answered the commit has a new key and never
 *       does) has its shards failed then, not after the whole timeout;
 *   <li>computes the missing and failed shards itself, with the same shard function;
 *   <li>commits every position delete in one RowDelta on top of S that removes every equality
 *       delete live at S ({@link EqualityDeleteResolver#commitShards}).
 * </ol>
 *
 * Snapshots with an equality delete of an unpartitioned spec, and commits no worker answered, are
 * resolved centrally, as with the flag off. A failure before the request is sent falls back to the
 * central resolve; a failed commit is a failed resolve (the next cycle resolves again).
 */
class DistributedResolver {
  private static final Logger LOG = LoggerFactory.getLogger(DistributedResolver.class);
  // answers within this long past the deadline still count (worker and coordinator clocks)
  private static final long GRACE_MS = 5_000;
  private static final Duration POLL = Duration.ofMillis(200);

  static final String SHARDS_PROP = "streamkap.resolve-shards";
  static final String SHARDS_LOCAL_PROP = "streamkap.resolve-shards-local";
  static final String REQUEST_PROP = "streamkap.resolve-request";

  private final EqualityDeleteResolver resolver;
  private final KafkaClientFactory clientFactory;
  private final String controlTopic;
  private final String connectGroupId;
  private final long timeoutMs;
  private final long ackTimeoutMs;
  private final Consumer<Event> sender;
  private final BooleanSupplier terminated;
  // tests: runs after the collector is positioned, before the request is sent
  private volatile Runnable beforeRequestHook;
  private volatile long graceMs = GRACE_MS;

  DistributedResolver(
      EqualityDeleteResolver resolver,
      KafkaClientFactory clientFactory,
      String controlTopic,
      String connectGroupId,
      long timeoutMs,
      long ackTimeoutMs,
      Consumer<Event> sender,
      BooleanSupplier terminated) {
    this.resolver = resolver;
    this.clientFactory = clientFactory;
    this.controlTopic = controlTopic;
    this.connectGroupId = connectGroupId;
    this.timeoutMs = timeoutMs;
    this.ackTimeoutMs = Math.min(ackTimeoutMs, timeoutMs);
    this.sender = sender;
    this.terminated = terminated;
  }

  @VisibleForTesting
  void setBeforeRequestHook(Runnable hook) {
    this.beforeRequestHook = hook;
  }

  @VisibleForTesting
  void setGraceMs(long graceMs) {
    this.graceMs = graceMs;
  }

  /** Resolves the head of {@code branch}; returns the line to log. */
  String resolve(
      Table table, String branch, TableReference tableReference, List<String> answeredWorkers) {
    table.refresh();
    Snapshot head = table.snapshot(branch);
    if (head == null) {
      return "no snapshot on " + branch;
    }
    List<DeleteFile> equalityDeletes = EqualityDeleteResolver.liveEqualityDeletes(table, head);
    if (equalityDeletes.isEmpty()) {
      return resolver.resolve(table, branch).toString();
    }
    List<String> owners = owners(answeredWorkers);
    if (owners.isEmpty()) {
      return "central (no worker answered the commit): " + resolver.resolve(table, branch);
    }
    if (EqualityDeleteResolver.hasGlobalEqualityDeletes(table, equalityDeletes)) {
      return "central (equality deletes of an unpartitioned spec): "
          + resolver.resolve(table, branch);
    }

    long start = System.nanoTime();
    UUID requestId = UUID.randomUUID();
    Round round = new Round(requestId, owners);
    org.apache.kafka.clients.consumer.Consumer<String, byte[]> collector;
    try {
      collector = openCollector();
    } catch (RuntimeException e) {
      LOG.warn(
          "Distributed resolve of table {}: could not open the collector, resolving centrally",
          table.name(),
          e);
      return "central (collector failed): " + resolver.resolve(table, branch);
    }
    try {
      Runnable hook = beforeRequestHook;
      if (hook != null) {
        hook.run();
      }
      long deadlineMs = System.currentTimeMillis() + timeoutMs;
      try {
        sender.accept(
            new Event(
                connectGroupId,
                new ResolveRequest(
                    requestId, tableReference, branch, head.snapshotId(), owners, deadlineMs)));
      } catch (RuntimeException e) {
        LOG.warn(
            "Distributed resolve of table {}: could not send the request, resolving centrally",
            table.name(),
            e);
        return "central (request failed): " + resolver.resolve(table, branch);
      }
      LOG.info(
          "Distributed resolve {} of table {} snapshot {}: {} shard(s) over {} worker(s), timeout {} ms",
          requestId,
          table.name(),
          head.snapshotId(),
          owners.size(),
          answeredWorkers.size(),
          timeoutMs);
      collect(collector, round, System.currentTimeMillis() + ackTimeoutMs, deadlineMs + graceMs);
    } finally {
      try {
        collector.close();
      } catch (RuntimeException e) {
        LOG.warn("Error closing the resolve collector", e);
      }
    }
    long collected = System.nanoTime();
    return commit(table, branch, head, equalityDeletes, round, start, collected);
  }

  /** One shard per worker, assigned round robin over the sorted, distinct worker keys. */
  static List<String> owners(List<String> answeredWorkers) {
    return answeredWorkers.stream().distinct().sorted().collect(Collectors.toList());
  }

  private org.apache.kafka.clients.consumer.Consumer<String, byte[]> openCollector() {
    org.apache.kafka.clients.consumer.Consumer<String, byte[]> collector =
        clientFactory.createConsumer(connectGroupId + "-resolve-" + UUID.randomUUID());
    try {
      List<TopicPartition> partitions =
          collector.partitionsFor(controlTopic).stream()
              .map(info -> new TopicPartition(controlTopic, info.partition()))
              .collect(Collectors.toList());
      collector.assign(partitions);
      collector.seekToEnd(partitions);
      // seekToEnd is lazy: position() fixes the start before the request goes out
      partitions.forEach(collector::position);
      return collector;
    } catch (RuntimeException e) {
      collector.close();
      throw e;
    }
  }

  private void collect(
      org.apache.kafka.clients.consumer.Consumer<String, byte[]> collector,
      Round round,
      long ackUntilMs,
      long untilMs) {
    boolean acksChecked = false;
    while (!round.complete() && System.currentTimeMillis() < untilMs) {
      if (!acksChecked && System.currentTimeMillis() >= ackUntilMs) {
        // an owner that never acknowledged is gone (restarted after it answered the commit)
        acksChecked = true;
        round.failUnacknowledged(ackTimeoutMs);
      }
      if (terminated.getAsBoolean() || Thread.currentThread().isInterrupted()) {
        throw new IllegalStateException("Coordinator terminated during a distributed resolve");
      }
      ConsumerRecords<String, byte[]> records = collector.poll(POLL);
      for (ConsumerRecord<String, byte[]> record : records) {
        Event event = AvroUtil.decode(record.value());
        if (!event.isKnownType()
            || event.type() != PayloadType.RESOLVED
            || !connectGroupId.equals(event.groupId())) {
          continue;
        }
        Resolved resolved = (Resolved) event.payload();
        if (round.requestId.equals(resolved.requestId())) {
          round.offer(resolved);
        }
      }
    }
  }

  private String commit(
      Table table,
      String branch,
      Snapshot head,
      List<DeleteFile> equalityDeletes,
      Round round,
      long start,
      long collected) {
    List<ManifestFile> manifests = Lists.newArrayList();
    List<DeleteFile> positionDeletes = Lists.newArrayList();
    Set<Integer> local = Sets.newTreeSet();
    for (int shard = 0; shard < round.owners.size(); shard++) {
      if (!round.accepted.containsKey(shard)) {
        local.add(shard);
      }
    }
    try {
      for (Answer answer : Sets.newLinkedHashSet(round.accepted.values())) {
        try {
          positionDeletes.addAll(ResolveManifests.read(table, answer.manifests));
          manifests.addAll(answer.manifests);
        } catch (RuntimeException e) {
          LOG.warn(
              "Distributed resolve {}: cannot read the manifests of shard(s) {} from {}, computing them here",
              round.requestId,
              answer.shards,
              answer.owner,
              e);
          local.addAll(answer.shards);
          ResolveManifests.delete(table, answer.manifests);
        }
      }
      EqualityDeleteResolver.Result localResult = null;
      if (!local.isEmpty()) {
        LOG.warn(
            "Distributed resolve {} of table {}: computing {} of {} shard(s) here {} (missing or failed)",
            round.requestId,
            table.name(),
            local.size(),
            round.owners.size(),
            local);
        EqualityDeleteResolver.Shard shard =
            resolver.computeShard(
                table,
                head.snapshotId(),
                ResolveShards.owning(table, local, round.owners.size()),
                terminated);
        positionDeletes.addAll(shard.positionDeletes());
        localResult = shard.result();
      }
      long computed = System.nanoTime();
      Map<String, String> summary =
          ImmutableMap.of(
              SHARDS_PROP,
              String.valueOf(round.owners.size()),
              SHARDS_LOCAL_PROP,
              String.valueOf(local.size()),
              REQUEST_PROP,
              round.requestId.toString());
      resolver.commitShards(table, branch, head, equalityDeletes, positionDeletes, summary);
      long committed = System.nanoTime();
      return String.format(
          Locale.ROOT,
          "distributed request=%s shards=%d answered=%d local=%d failed=%d duplicates=%d equality-delete files=%d position-delete files=%d collect_ms=%d local_ms=%d commit_ms=%d%s",
          round.requestId,
          round.owners.size(),
          round.accepted.size(),
          local.size(),
          round.failed.size(),
          round.duplicates,
          equalityDeletes.size(),
          positionDeletes.size(),
          (collected - start) / 1_000_000,
          (computed - collected) / 1_000_000,
          (committed - computed) / 1_000_000,
          localResult == null ? "" : ", local: " + localResult);
    } catch (CommitStateUnknownException e) {
      // the commit may have landed: keep every file it may reference
      throw e;
    } catch (RuntimeException e) {
      // not committed: no snapshot references these (commitShards deleted those it was given)
      positionDeletes.forEach(file -> ResolveManifests.deleteQuietlyLocation(table, file));
      throw e;
    } finally {
      ResolveManifests.delete(table, manifests);
      round.discardAll(table);
    }
  }

  /** One worker's accepted answer: its shards and its delete manifests. */
  private static final class Answer {
    private final String owner;
    private final List<Integer> shards;
    private final List<ManifestFile> manifests;

    Answer(String owner, List<Integer> shards, List<ManifestFile> manifests) {
      this.owner = owner;
      this.shards = shards;
      this.manifests = manifests;
    }
  }

  /** The answers of one request: the first answer per shard wins. */
  private static final class Round {
    private final UUID requestId;
    private final List<String> owners;
    private final Map<Integer, Answer> accepted = Maps.newHashMap();
    private final Set<Integer> failed = Sets.newHashSet();
    // answers not committed: duplicates, late, or from a worker not owning the shard
    private final List<Resolved> discarded = Lists.newArrayList();
    private int duplicates = 0;
    private final Set<String> acceptedManifests = Sets.newHashSet();
    private final Set<String> acknowledged = Sets.newHashSet();

    Round(UUID requestId, List<String> owners) {
      this.requestId = requestId;
      this.owners = owners;
    }

    boolean complete() {
      return accepted.size() + failed.size() >= owners.size();
    }

    /** Shards of owners that sent neither an acknowledgement nor an answer: failed. */
    void failUnacknowledged(long ackTimeoutMs) {
      Set<String> gone = Sets.newTreeSet();
      for (int shard = 0; shard < owners.size(); shard++) {
        String owner = owners.get(shard);
        if (!acknowledged.contains(owner)
            && !accepted.containsKey(shard)
            && !failed.contains(shard)) {
          failed.add(shard);
          gone.add(owner);
        }
      }
      if (!gone.isEmpty()) {
        LOG.warn(
            "Distributed resolve {}: no acknowledgement from {} within {} ms, computing their shards here",
            requestId,
            gone,
            ackTimeoutMs);
      }
    }

    void offer(Resolved resolved) {
      List<Integer> shards = resolved.shards();
      if (resolved.ack()) {
        if (shards.stream()
            .allMatch(
                shard ->
                    shard >= 0
                        && shard < owners.size()
                        && owners.get(shard).equals(resolved.owner()))) {
          acknowledged.add(resolved.owner());
        }
        return;
      }
      boolean owned =
          !shards.isEmpty()
              && shards.stream()
                  .allMatch(
                      shard ->
                          shard >= 0
                              && shard < owners.size()
                              && owners.get(shard).equals(resolved.owner()));
      boolean open =
          shards.stream().noneMatch(shard -> accepted.containsKey(shard) || failed.contains(shard));
      if (!owned || !open) {
        LOG.warn(
            "Distributed resolve {}: dropped an answer from {} for shard(s) {} ({})",
            requestId,
            resolved.owner(),
            shards,
            owned ? "already answered" : "not its shards");
        discarded.add(resolved);
        duplicates++;
        return;
      }
      if (resolved.error() != null) {
        LOG.warn(
            "Distributed resolve {}: {} failed shard(s) {}: {}",
            requestId,
            resolved.owner(),
            shards,
            resolved.error());
        failed.addAll(shards);
        discarded.add(resolved);
        return;
      }
      List<ManifestFile> manifests = Lists.newArrayList();
      for (byte[] bytes : resolved.manifests()) {
        manifests.add(ResolveManifests.decode(bytes));
      }
      Answer answer = new Answer(resolved.owner(), shards, manifests);
      shards.forEach(shard -> accepted.put(shard, answer));
      manifests.forEach(manifest -> acceptedManifests.add(manifest.path()));
      LOG.info(
          "Distributed resolve {}: {} answered shard(s) {} with {} manifest(s): {}",
          requestId,
          resolved.owner(),
          shards,
          manifests.size(),
          resolved.stats());
    }

    /** Deletes the files of answers not committed, never a manifest an accepted answer holds. */
    void discardAll(Table table) {
      for (Resolved resolved : discarded) {
        List<ManifestFile> manifests = Lists.newArrayList();
        for (byte[] bytes : resolved.manifests()) {
          ManifestFile manifest = ResolveManifests.decode(bytes);
          if (!acceptedManifests.contains(manifest.path())) {
            manifests.add(manifest);
          }
        }
        if (!manifests.isEmpty()) {
          ResolveManifests.deleteAll(table, manifests);
        }
      }
    }
  }
}
