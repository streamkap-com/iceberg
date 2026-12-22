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
package org.apache.iceberg.connect.data;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collections;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.ExpireSnapshots;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotAncestryValidator;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.actions.BinPackRewriteFilePlanner;
import org.apache.iceberg.actions.RewriteFileGroup;
import org.apache.iceberg.actions.SizeBasedFileRewritePlanner;
import org.apache.iceberg.connect.streamkap.LogEvery;
import org.apache.iceberg.connect.streamkap.ProgressTicker;
import org.apache.iceberg.data.BaseDeleteLoader;
import org.apache.iceberg.data.DeleteFilter;
import org.apache.iceberg.data.DeleteLoader;
import org.apache.iceberg.data.GenericDeleteFilter;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IdentityPartitionConverters;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.exceptions.CleanableFailure;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.formats.FormatModelRegistry;
import org.apache.iceberg.formats.ReadBuilder;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileWriterFactory;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.io.SupportsBulkOperations;
import org.apache.iceberg.io.TaskWriter;
import org.apache.iceberg.io.UnpartitionedWriter;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.util.PartitionUtil;
import org.apache.iceberg.util.SnapshotUtil;
import org.apache.iceberg.util.Tasks;
import org.apache.iceberg.util.ThreadPools;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * In-connector, delete-aware compaction. Plans with core {@link BinPackRewriteFilePlanner} on the
 * commit branch, rewrites each file group through {@link GenericDeleteFilter} (so position and
 * equality deletes are applied), and commits one {@link RewriteFiles} that also drops the delete
 * files left dangling by the rewrite. A dangling-delete sweep follows on the same branch.
 */
public class TableCompactor {

  private static final Logger LOG = LoggerFactory.getLogger(TableCompactor.class);

  /** Summary keys the coordinator walks snapshot ancestry for to recover committed offsets. */
  static final String OFFSETS_SUMMARY_PREFIX = "kafka.connect.offsets.";

  public static final long EQUALITY_DELETE_RECORD_THRESHOLD_DEFAULT = 50_000L;
  public static final int DELETE_FILE_THRESHOLD_DEFAULT = 1_000;
  public static final long MAX_REWRITE_BYTES_DEFAULT = Long.MAX_VALUE;

  private static final long MAX_FILE_GROUP_SIZE_BYTES = 2L * 1024 * 1024 * 1024;
  private static final int FILE_GROUP_TARGET_FILES = 8;
  private static final long DELETE_CACHE_MAX_BYTES = 128L * 1024 * 1024;

  private final long targetFileSizeBytes;
  private final int minSmallFiles;
  private final int maxFilesPerCompaction;
  private final boolean expireAfterCompaction;
  private final int retainLastSnapshots;
  private final long equalityDeleteRecordThreshold;
  private final int deleteFileThreshold;
  private final long maxRewriteBytes;
  private final int threads;
  // Streamkap: progress lines every this many ms while a compaction or an expiry runs; 0 = off
  private long progressIntervalMs;
  // the stage of the running compact() (plan, rewrite, commit, sweep, expire), idle between runs
  private volatile String phase = "idle";

  public TableCompactor(
      long targetFileSizeBytes,
      int minSmallFiles,
      int maxFilesPerCompaction,
      boolean expireAfterCompaction,
      int retainLastSnapshots,
      long equalityDeleteRecordThreshold,
      int deleteFileThreshold,
      long maxRewriteBytes) {
    this(
        targetFileSizeBytes,
        minSmallFiles,
        maxFilesPerCompaction,
        expireAfterCompaction,
        retainLastSnapshots,
        equalityDeleteRecordThreshold,
        deleteFileThreshold,
        maxRewriteBytes,
        1);
  }

  /**
   * @param threads file groups rewritten at once; 1 rewrites them one after another on the calling
   *     thread with no pool, above 1 a pool of that many threads lives for one run
   */
  public TableCompactor(
      long targetFileSizeBytes,
      int minSmallFiles,
      int maxFilesPerCompaction,
      boolean expireAfterCompaction,
      int retainLastSnapshots,
      long equalityDeleteRecordThreshold,
      int deleteFileThreshold,
      long maxRewriteBytes,
      int threads) {
    Preconditions.checkArgument(
        threads >= 1, "Invalid compaction threads: %s (must be >= 1)", threads);
    this.threads = threads;
    this.targetFileSizeBytes = targetFileSizeBytes;
    this.minSmallFiles = minSmallFiles;
    this.maxFilesPerCompaction = maxFilesPerCompaction;
    this.expireAfterCompaction = expireAfterCompaction;
    this.retainLastSnapshots = retainLastSnapshots;
    this.equalityDeleteRecordThreshold = equalityDeleteRecordThreshold;
    this.deleteFileThreshold = deleteFileThreshold;
    this.maxRewriteBytes = maxRewriteBytes;
  }

  public TableCompactor(
      long targetFileSizeBytes,
      int minSmallFiles,
      int maxFilesPerCompaction,
      boolean expireAfterCompaction,
      int retainLastSnapshots) {
    this(
        targetFileSizeBytes,
        minSmallFiles,
        maxFilesPerCompaction,
        expireAfterCompaction,
        retainLastSnapshots,
        EQUALITY_DELETE_RECORD_THRESHOLD_DEFAULT,
        DELETE_FILE_THRESHOLD_DEFAULT,
        MAX_REWRITE_BYTES_DEFAULT);
  }

  public TableCompactor(long targetFileSizeBytes, int minSmallFiles, int maxFilesPerCompaction) {
    this(targetFileSizeBytes, minSmallFiles, maxFilesPerCompaction, false, 1);
  }

  /**
   * While a compaction or a snapshot expiry runs, log a progress line every {@code intervalMs}
   * (groups and files done, bytes, ETA, the interval's per-file timers); 0 disables.
   */
  public TableCompactor withProgressInterval(long intervalMs) {
    this.progressIntervalMs = Math.max(0, intervalMs);
    return this;
  }

  /** The stage of the compact() running now, {@code idle} when none: for the coordinator line. */
  public String phase() {
    return phase;
  }

  /**
   * Compact the given table on the given branch: rewrite the file groups the planner selects (small
   * files, files with too many deletes), drop the delete files that become dangling, then sweep any
   * other dangling delete files and optionally expire snapshots.
   *
   * @param table the Iceberg table to compact
   * @param branch optional branch name (null for main)
   * @return the result of the compaction
   */
  public CompactionResult compact(Table table, String branch) {
    return compact(table, branch, expireAfterCompaction);
  }

  /**
   * Same as {@link #compact(Table, String)}, with snapshot expiry only when {@code expire} is true;
   * a caller that expires elsewhere passes false and calls {@link #expire(Table, String)} itself.
   */
  public CompactionResult compact(Table table, String branch, boolean expire) {
    CompactProgress progress = new CompactProgress(table.name(), branch, progressIntervalMs);
    try (ProgressTicker ticker =
        ProgressTicker.start(
            LOG, "compact", progressIntervalMs, progress::line, progress.interval)) {
      return compact(table, branch, expire, progress);
    } finally {
      phase = "idle";
    }
  }

  private void enter(CompactProgress progress, String stage) {
    progress.phase = stage;
    phase = stage;
  }

  private CompactionResult compact(
      Table table, String branch, boolean expire, CompactProgress progress) {
    long start = System.nanoTime();
    enter(progress, "plan");
    table.refresh();

    CompactionPlan plan = plan(table, branch);
    long planned = System.nanoTime();
    int filesRemoved = 0;
    int filesAdded = 0;
    int deleteFilesRemoved = 0;
    if (plan.hasWork()) {
      progress.planned(plan);
      enter(progress, "rewrite");
      filesAdded = execute(table, branch, plan, progress).size();
      filesRemoved = plan.rewrittenFileCount();
      deleteFilesRemoved = plan.danglingDeletes().size();
      progress.deleteFilesRemoved = deleteFilesRemoved;
      LOG.info(
          "Compaction complete for table {}: merged {} files into {} files, removed {} deletes",
          table.name(),
          filesRemoved,
          filesAdded,
          deleteFilesRemoved);
    }

    long rewritten = System.nanoTime();
    enter(progress, "sweep");
    try {
      deleteFilesRemoved += removeDanglingDeletes(table, branch);
      progress.deleteFilesRemoved = deleteFilesRemoved;
    } catch (Exception e) {
      LOG.warn(
          "Dangling delete sweep failed for table {}, will retry on next compaction cycle",
          table.name(),
          e);
    }

    long swept = System.nanoTime();
    // expire on every check, not only after a rewrite: sink commits alone grow metadata.json
    int expiredSnapshots = 0;
    if (expire) {
      enter(progress, "expire");
      try {
        expiredSnapshots = expireCheckingOffsets(table, branch);
      } catch (Exception e) {
        LOG.warn(
            "Snapshot expiration failed for table {} (compaction itself succeeded). "
                + "Old snapshots will be retried on next compaction cycle.",
            table.name(),
            e);
      }
    }

    long done = System.nanoTime();
    long expireMs = expire ? (done - swept) / 1_000_000 : 0;
    if (filesRemoved == 0 && deleteFilesRemoved == 0 && expiredSnapshots == 0) {
      LOG.info(
          "No files to compact for table {}, plan {} ms, sweep {} ms, expire {} ms",
          table.name(),
          (planned - start) / 1_000_000,
          (swept - rewritten) / 1_000_000,
          expireMs);
      return expireMs == 0 ? CompactionResult.EMPTY : new CompactionResult(0, 0, 0, 0, expireMs);
    }

    LOG.info(
        "Compaction for table {} branch {} took {} ms: plan {} ms, rewrite and commit {} ms, sweep {} ms, expire {} ms",
        table.name(),
        branch,
        (done - start) / 1_000_000,
        (planned - start) / 1_000_000,
        (rewritten - planned) / 1_000_000,
        (swept - rewritten) / 1_000_000,
        (done - swept) / 1_000_000);
    return new CompactionResult(
        filesRemoved, filesAdded, deleteFilesRemoved, expiredSnapshots, expireMs);
  }

  /**
   * Expires snapshots as {@link #compact(Table, String)} does, on its own: safe beside sink commits
   * and resolver publishes, which only add snapshots, while no rewrite of this table is in flight.
   *
   * @return the number of expired snapshots
   */
  public int expire(Table table, String branch) {
    long start = System.nanoTime();
    table.refresh();
    int expired = expireCheckingOffsets(table, branch);
    LOG.info(
        "Snapshot expiry for table {} branch {} took {} ms, {} snapshot(s) expired",
        table.name(),
        branch,
        (System.nanoTime() - start) / 1_000_000,
        expired);
    return expired;
  }

  private int expireCheckingOffsets(Table table, String branch) {
    Snapshot head = branchHead(table, branch);
    Map<String, String> offsetsBefore = head == null ? Map.of() : latestOffsets(table, head);
    int expired = expireSnapshots(table, branch);
    logOffsetsAfterExpiry(table, branch, offsetsBefore);
    return expired;
  }

  /**
   * offsets-carry: if expiry left the branch head without the sink offsets, a crash replays old
   * commits.
   */
  private static void logOffsetsAfterExpiry(
      Table table, String branch, Map<String, String> offsetsBefore) {
    Snapshot head = branchHead(table, branch);
    Map<String, String> offsetsAfter = head == null ? Map.of() : latestOffsets(table, head);
    if (!offsetsAfter.keySet().containsAll(offsetsBefore.keySet())) {
      LOG.warn(
          "Snapshot expiry left table {} branch {} head {} without sink offsets {} (has {}): a restart would replay already-committed commits",
          table.name(),
          branch,
          head == null ? null : head.snapshotId(),
          offsetsBefore,
          offsetsAfter);
    } else {
      LOG.info(
          "Sink offsets on table {} branch {} head {} after expiry: {}",
          table.name(),
          branch,
          head == null ? null : head.snapshotId(),
          offsetsAfter);
    }
  }

  /** Plans the rewrite on the branch head: selected groups, in budget order, and their deletes. */
  CompactionPlan plan(Table table, String branch) {
    Snapshot start = branchHead(table, branch);
    if (start == null) {
      return CompactionPlan.EMPTY;
    }

    DeleteAwarePlanner planner =
        new DeleteAwarePlanner(
            table, start.snapshotId(), targetFileSizeBytes, equalityDeleteRecordThreshold);
    planner.init(plannerOptions());

    List<RewriteFileGroup> candidates;
    try (CloseableIterable<RewriteFileGroup> groups = planner.plan().groups()) {
      candidates = Lists.newArrayList(groups);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to plan compaction", e);
    }

    List<RewriteFileGroup> selected = applyBudget(candidates);
    Set<DeleteFile> dangling =
        danglingAfterRewrite(planner.scannedTasks(), selected, start.sequenceNumber());
    CompactionPlan plan =
        new CompactionPlan(start, selected, dangling, latestOffsets(table, start));
    logPlan(table, branch, planner.scannedTasks(), candidates, plan);
    return plan;
  }

  /**
   * One line per plan: the delete load per data file (what BigQuery's limits count, as Iceberg
   * prunes it by key bounds), why files qualify, and what the budget kept.
   */
  private void logPlan(
      Table table,
      String branch,
      List<FileScanTask> scanned,
      List<RewriteFileGroup> candidates,
      CompactionPlan plan) {
    long maxEqRows = 0;
    int maxDeleteFiles = 0;
    String worstFile = null;
    int overEqThreshold = 0;
    int overDeleteFileThreshold = 0;
    int belowTarget = 0;
    int withDeletes = 0;
    for (FileScanTask task : scanned) {
      long eqRows = equalityDeleteRecords(task);
      int deleteFiles = task.deletes().size();
      if (eqRows > maxEqRows) {
        maxEqRows = eqRows;
        worstFile = task.file().location();
      }
      maxDeleteFiles = Math.max(maxDeleteFiles, deleteFiles);
      overEqThreshold += eqRows >= equalityDeleteRecordThreshold ? 1 : 0;
      overDeleteFileThreshold +=
          deleteFileThreshold > 0 && deleteFiles >= deleteFileThreshold ? 1 : 0;
      belowTarget += task.length() < targetFileSizeBytes ? 1 : 0;
      withDeletes += deleteFiles > 0 ? 1 : 0;
    }
    int candidateFiles = candidates.stream().mapToInt(RewriteFileGroup::inputFileNum).sum();
    long selectedBytes =
        plan.groups().stream()
            .flatMap(group -> group.fileScanTasks().stream())
            .mapToLong(FileScanTask::length)
            .sum();
    int leftOut = candidateFiles - plan.rewrittenFileCount();
    String budgetCut;
    if (leftOut <= 0) {
      budgetCut = "none";
    } else if (plan.rewrittenFileCount() >= maxFilesPerCompaction) {
      budgetCut = leftOut + " file(s) left for later runs by max-files-per-run";
    } else {
      budgetCut = leftOut + " file(s) left for later runs by max-rewrite-bytes";
    }
    LOG.info(
        "Compaction plan for table {} branch {}: start snapshot {} sequence {}, {} data file(s) scanned, {} with deletes, max {} equality-delete rows on one file ({}), max {} delete files on one file, {} file(s) at equality-delete threshold {}, {} at delete-file threshold {}, {} below target size {}; {} candidate group(s) {} file(s), selected {} group(s) {} file(s) {} bytes (budget {} files, {} bytes), budget cut: {}, {} delete file(s) dropped with them, offsets carried {}",
        table.name(),
        branch,
        plan.startSnapshot().snapshotId(),
        plan.startSnapshot().sequenceNumber(),
        scanned.size(),
        withDeletes,
        maxEqRows,
        worstFile,
        maxDeleteFiles,
        overEqThreshold,
        equalityDeleteRecordThreshold,
        overDeleteFileThreshold,
        deleteFileThreshold,
        belowTarget,
        targetFileSizeBytes,
        candidates.size(),
        candidateFiles,
        plan.groups().size(),
        plan.rewrittenFileCount(),
        selectedBytes,
        maxFilesPerCompaction,
        maxRewriteBytes,
        budgetCut,
        plan.danglingDeletes().size(),
        plan.offsets());
  }

  /** Rewrites the planned groups and commits them in one {@link RewriteFiles} on the branch. */
  List<DataFile> execute(Table table, String branch, CompactionPlan plan) {
    CompactProgress progress = new CompactProgress(table.name(), branch, 0);
    progress.planned(plan);
    return execute(table, branch, plan, progress);
  }

  private List<DataFile> execute(
      Table table, String branch, CompactionPlan plan, CompactProgress groupStats) {
    List<DataFile> addedFiles = Lists.newArrayList();
    CachingDeleteLoader deleteLoader =
        new CachingDeleteLoader(table.io()::newInputFile, DELETE_CACHE_MAX_BYTES);
    long rewriteStart = System.nanoTime();
    try {
      if (threads > 1 && plan.groups().size() > 1) {
        addedFiles.addAll(rewriteInParallel(table, plan.groups(), deleteLoader, groupStats));
      } else {
        for (RewriteFileGroup group : plan.groups()) {
          addedFiles.addAll(rewriteFiles(table, group, deleteLoader, groupStats));
        }
      }
    } catch (RuntimeException e) {
      deleteQuietly(table, addedFiles);
      throw e;
    }
    long rewriteMs = (System.nanoTime() - rewriteStart) / 1_000_000;

    Snapshot start = plan.startSnapshot();
    // New files keep the starting sequence number: equality deletes committed after the start
    // still apply to them, and the commit does not conflict with concurrent equality deletes.
    RewriteFiles rewrite =
        table
            .newRewrite()
            .validateFromSnapshot(start.snapshotId())
            .dataSequenceNumber(start.sequenceNumber());
    plan.groups().forEach(group -> group.rewrittenFiles().forEach(rewrite::deleteFile));
    addedFiles.forEach(rewrite::addFile);
    plan.danglingDeletes().forEach(rewrite::deleteFile);
    carryOffsets(rewrite, plan.offsets());
    if (branch != null) {
      rewrite.toBranch(branch);
    }

    long commitStart = System.nanoTime();
    if (groupStats.phase.equals("rewrite")) {
      enter(groupStats, "commit");
    }
    try {
      rewrite.commit();
    } catch (CommitStateUnknownException e) {
      LOG.error(
          "Commit state unknown for compaction of table {}, keeping written files",
          table.name(),
          e);
      throw e;
    } catch (RuntimeException e) {
      LOG.warn(
          "Compaction commit failed for table {} branch {} from start snapshot {} after {} ms, {} rewritten file(s) {}",
          table.name(),
          branch,
          start.snapshotId(),
          (System.nanoTime() - commitStart) / 1_000_000,
          addedFiles.size(),
          e instanceof CleanableFailure ? "deleted" : "kept",
          e);
      if (e instanceof CleanableFailure) {
        deleteQuietly(table, addedFiles);
      }
      throw e;
    }

    logRewrite(table, branch, plan, addedFiles, deleteLoader, rewriteMs, commitStart);
    groupStats.flush();
    return addedFiles;
  }

  /**
   * Rows in and out (the difference is deleted rows dropped), delete files dropped, and the new
   * snapshot.
   */
  private void logRewrite(
      Table table,
      String branch,
      CompactionPlan plan,
      List<DataFile> addedFiles,
      CachingDeleteLoader deleteLoader,
      long rewriteMs,
      long commitStart) {
    long commitMs = (System.nanoTime() - commitStart) / 1_000_000;
    long rowsIn = 0;
    long bytesIn = 0;
    for (RewriteFileGroup group : plan.groups()) {
      for (FileScanTask task : group.fileScanTasks()) {
        rowsIn += task.file().recordCount();
        bytesIn += task.file().fileSizeInBytes();
      }
    }
    long rowsOut = addedFiles.stream().mapToLong(DataFile::recordCount).sum();
    long bytesOut = addedFiles.stream().mapToLong(DataFile::fileSizeInBytes).sum();
    long eqDropped =
        plan.danglingDeletes().stream()
            .filter(delete -> delete.content() == FileContent.EQUALITY_DELETES)
            .count();
    Snapshot head = branchHead(table, branch);
    LOG.info(
        "Compaction commit for table {} branch {}: snapshot {} sequence {}, new files keep data sequence {} of start snapshot {}; rewrote {} group(s) on {} thread(s) in {} ms, {} file(s) {} rows {} bytes -> {} file(s) {} rows {} bytes, {} deleted rows dropped; {} delete file(s) dropped ({} equality, {} position), {} delete file(s) cached; commit {} ms",
        table.name(),
        branch,
        head == null ? null : head.snapshotId(),
        head == null ? null : head.sequenceNumber(),
        plan.startSnapshot().sequenceNumber(),
        plan.startSnapshot().snapshotId(),
        plan.groups().size(),
        threads > 1 && plan.groups().size() > 1 ? Math.min(threads, plan.groups().size()) : 1,
        rewriteMs,
        plan.rewrittenFileCount(),
        rowsIn,
        bytesIn,
        addedFiles.size(),
        rowsOut,
        bytesOut,
        rowsIn - rowsOut,
        plan.danglingDeletes().size(),
        eqDropped,
        plan.danglingDeletes().size() - eqDropped,
        deleteLoader.cachedFiles(),
        commitMs);
  }

  private Map<String, String> plannerOptions() {
    long maxGroupSize =
        Math.max(
            targetFileSizeBytes,
            Math.min(
                MAX_FILE_GROUP_SIZE_BYTES,
                targetFileSizeBytes > MAX_FILE_GROUP_SIZE_BYTES / FILE_GROUP_TARGET_FILES
                    ? MAX_FILE_GROUP_SIZE_BYTES
                    : targetFileSizeBytes * FILE_GROUP_TARGET_FILES));
    // Only sets the output roll size (target + 0.5 * (max - target), i.e. 1.4x target) and keeps
    // max > target so init accepts any target >= 1; oversized files are never selected by size,
    // see DeleteAwarePlanner#outsideDesiredFileSizeRange.
    long maxFileSize =
        Math.max(
            targetFileSizeBytes + 1,
            (long) (targetFileSizeBytes * SizeBasedFileRewritePlanner.MAX_FILE_SIZE_DEFAULT_RATIO));
    return ImmutableMap.of(
        SizeBasedFileRewritePlanner.TARGET_FILE_SIZE_BYTES,
        String.valueOf(targetFileSizeBytes),
        SizeBasedFileRewritePlanner.MAX_FILE_SIZE_BYTES,
        String.valueOf(maxFileSize),
        SizeBasedFileRewritePlanner.MIN_INPUT_FILES,
        String.valueOf(Math.max(1, minSmallFiles)),
        SizeBasedFileRewritePlanner.MAX_FILE_GROUP_SIZE_BYTES,
        String.valueOf(maxGroupSize),
        BinPackRewriteFilePlanner.DELETE_FILE_THRESHOLD,
        String.valueOf(Math.max(0, deleteFileThreshold)));
  }

  /**
   * Orders groups by applied equality-delete rows, highest first, then takes whole groups (files
   * within a group in the same order) until {@code maxFilesPerCompaction} or {@code
   * maxRewriteBytes} is reached. The first file always fits so one oversized file cannot stall.
   */
  List<RewriteFileGroup> applyBudget(List<RewriteFileGroup> groups) {
    List<RewriteFileGroup> ordered = Lists.newArrayList(groups);
    ordered.sort(Comparator.comparingLong(TableCompactor::groupEqualityDeleteRecords).reversed());

    List<RewriteFileGroup> selected = Lists.newArrayList();
    int files = 0;
    long bytes = 0;
    for (RewriteFileGroup group : ordered) {
      List<FileScanTask> tasks = Lists.newArrayList(group.fileScanTasks());
      tasks.sort(
          Comparator.comparingLong((FileScanTask task) -> equalityDeleteRecords(task)).reversed());
      List<FileScanTask> taken = Lists.newArrayList();
      for (FileScanTask task : tasks) {
        boolean fits = files == 0 || bytes + task.length() <= maxRewriteBytes;
        if (files >= maxFilesPerCompaction || !fits) {
          break;
        }
        taken.add(task);
        files++;
        bytes += task.length();
      }

      if (taken.size() == tasks.size()) {
        selected.add(group);
      } else {
        if (taken.size() > 1 || (taken.size() == 1 && !taken.get(0).deletes().isEmpty())) {
          selected.add(
              new RewriteFileGroup(
                  group.info(),
                  taken,
                  group.outputSpecId(),
                  group.maxOutputFileSize(),
                  group.inputSplitSize(),
                  group.expectedOutputFiles()));
        }
        break;
      }
    }

    return selected;
  }

  /**
   * Delete files (data sequence number at or below the start snapshot's) that only rewritten data
   * files reference. After the rewrite no live data file needs them: the new files carry the
   * starting sequence number, which no such delete applies to.
   */
  static Set<DeleteFile> danglingAfterRewrite(
      List<FileScanTask> scannedTasks, List<RewriteFileGroup> selected, long startSequenceNumber) {
    Set<String> rewritten = Sets.newHashSet();
    selected.forEach(
        group -> group.fileScanTasks().forEach(task -> rewritten.add(task.file().location())));

    Set<String> referencedByKept = Sets.newHashSet();
    Map<String, DeleteFile> candidates = Maps.newLinkedHashMap();
    for (FileScanTask task : scannedTasks) {
      boolean isRewritten = rewritten.contains(task.file().location());
      for (DeleteFile delete : task.deletes()) {
        if (isRewritten) {
          candidates.putIfAbsent(deleteFileKey(delete), delete);
        } else {
          referencedByKept.add(deleteFileKey(delete));
        }
      }
    }

    candidates.keySet().removeAll(referencedByKept);
    return candidates.values().stream()
        .filter(
            delete ->
                delete.dataSequenceNumber() != null
                    && delete.dataSequenceNumber() <= startSequenceNumber)
        .collect(Collectors.toCollection(Sets::newLinkedHashSet));
  }

  /**
   * Removes delete files no live data file on the branch head references, ported from upstream core
   * {@code RemoveDanglingDeleteFilesAction}. The commit is valid only if the branch head is still
   * the scanned snapshot; it runs on the coordinator thread, so no sink commit intervenes.
   */
  int removeDanglingDeletes(Table table, String branch) {
    table.refresh();
    Snapshot head = branchHead(table, branch);
    if (head == null) {
      return 0;
    }

    List<ManifestFile> deleteManifests = head.deleteManifests(table.io());
    if (deleteManifests.isEmpty()) {
      return 0;
    }

    Set<String> referenced = Sets.newHashSet();
    try (CloseableIterable<FileScanTask> tasks =
        table.newScan().useSnapshot(head.snapshotId()).planFiles()) {
      for (FileScanTask task : tasks) {
        task.deletes().forEach(delete -> referenced.add(deleteFileKey(delete)));
      }
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to scan table for dangling deletes", e);
    }

    List<DeleteFile> dangling = Lists.newArrayList();
    for (ManifestFile manifest : deleteManifests) {
      try (ManifestReader<DeleteFile> reader =
          ManifestFiles.readDeleteManifest(manifest, table.io(), table.specs())) {
        for (DeleteFile delete : reader) {
          if (!referenced.contains(deleteFileKey(delete))) {
            dangling.add(delete);
          }
        }
      } catch (IOException e) {
        throw new UncheckedIOException("Failed to read delete manifest " + manifest.path(), e);
      }
    }

    if (dangling.isEmpty()) {
      return 0;
    }

    long headId = head.snapshotId();
    RewriteFiles rewrite =
        table
            .newRewrite()
            .validateFromSnapshot(headId)
            .validateWith(
                new SnapshotAncestryValidator() {
                  @Override
                  public boolean validate(Iterable<Snapshot> baseSnapshots) {
                    Iterator<Snapshot> it = baseSnapshots.iterator();
                    return it.hasNext() && it.next().snapshotId() == headId;
                  }

                  @Override
                  public String errorMessage() {
                    return "Cannot remove dangling deletes: branch head moved from " + headId;
                  }
                });
    dangling.forEach(rewrite::deleteFile);
    latestOffsets(table, head).forEach(rewrite::set);
    if (branch != null) {
      rewrite.toBranch(branch);
    }
    rewrite.commit();

    Snapshot after = branchHead(table, branch);
    LOG.info(
        "Removed {} dangling delete files from table {}, branch {}, head {} -> snapshot {}",
        dangling.size(),
        table.name(),
        branch,
        headId,
        after == null ? null : after.snapshotId());
    return dangling.size();
  }

  /**
   * Copies the coordinator's offsets summary properties onto a compaction snapshot, so the newest
   * snapshot always carries them and snapshot expiry cannot drop every ancestor that has them. The
   * validator rejects the commit if any carried offsets moved since planning.
   */
  private static void carryOffsets(RewriteFiles rewrite, Map<String, String> offsets) {
    offsets.forEach(rewrite::set);
    rewrite.validateWith(
        new SnapshotAncestryValidator() {
          @Override
          public boolean validate(Iterable<Snapshot> baseSnapshots) {
            Map<String, String> current = latestOffsets(baseSnapshots);
            return offsets.equals(Maps.filterKeys(current, offsets::containsKey));
          }

          @Override
          public String errorMessage() {
            return "Cannot commit compaction, sink offsets changed since planning";
          }
        });
  }

  private static Map<String, String> latestOffsets(Table table, Snapshot snapshot) {
    return latestOffsets(SnapshotUtil.ancestorsOf(snapshot.snapshotId(), table::snapshot));
  }

  /** The newest value of every offsets summary property along the given ancestry. */
  static Map<String, String> latestOffsets(Iterable<Snapshot> ancestry) {
    Map<String, String> offsets = Maps.newHashMap();
    for (Snapshot snapshot : ancestry) {
      if (snapshot == null) {
        continue;
      }
      snapshot.summary().entrySet().stream()
          .filter(entry -> entry.getKey().startsWith(OFFSETS_SUMMARY_PREFIX))
          .forEach(entry -> offsets.putIfAbsent(entry.getKey(), entry.getValue()));
    }
    return offsets;
  }

  private static Snapshot branchHead(Table table, String branch) {
    return branch == null ? table.currentSnapshot() : table.snapshot(branch);
  }

  private static String deleteFileKey(DeleteFile delete) {
    // DVs share a Puffin file; the content offset tells them apart
    return delete.location() + "@" + delete.contentOffset();
  }

  static long equalityDeleteRecords(FileScanTask task) {
    return task.deletes().stream()
        .filter(delete -> delete.content() == FileContent.EQUALITY_DELETES)
        .mapToLong(DeleteFile::recordCount)
        .sum();
  }

  private static long groupEqualityDeleteRecords(RewriteFileGroup group) {
    return group.fileScanTasks().stream().mapToLong(TableCompactor::equalityDeleteRecords).sum();
  }

  private static void deleteQuietly(Table table, List<DataFile> files) {
    Tasks.foreach(files)
        .noRetry()
        .suppressFailureWhenFinished()
        .onFailure((file, exc) -> LOG.warn("Failed to delete: {}", file.location(), exc))
        .run(file -> table.io().deleteFile(file.location()));
  }

  /**
   * Rewrites the groups on a pool created for this run and shut down after it, so no thread
   * outlives the run. After the first failure no new group starts; the files of the groups that
   * finished are deleted and the failure is rethrown.
   */
  private List<DataFile> rewriteInParallel(
      Table table,
      List<RewriteFileGroup> groups,
      DeleteLoader deleteLoader,
      CompactProgress groupStats) {
    List<DataFile> added = Collections.synchronizedList(Lists.newArrayList());
    ExecutorService pool =
        ThreadPools.newFixedThreadPool("iceberg-compact", Math.min(threads, groups.size()));
    try {
      Tasks.foreach(groups)
          .executeWith(pool)
          .stopOnFailure()
          .throwFailureWhenFinished()
          .run(group -> added.addAll(rewriteFiles(table, group, deleteLoader, groupStats)));
    } catch (RuntimeException e) {
      deleteQuietly(table, Lists.newArrayList(added));
      throw e;
    } finally {
      pool.shutdownNow();
    }
    return Lists.newArrayList(added);
  }

  private List<DataFile> rewriteFiles(
      Table table, RewriteFileGroup group, DeleteLoader deleteLoader, CompactProgress groupStats) {
    groupStats.busyThreads.incrementAndGet();
    long groupStart = System.nanoTime();
    Map<String, String> tableProps = Maps.newHashMap(table.properties());
    String formatStr =
        tableProps.getOrDefault(
            TableProperties.DEFAULT_FILE_FORMAT, TableProperties.DEFAULT_FILE_FORMAT_DEFAULT);
    FileFormat format = FileFormat.fromString(formatStr);
    PartitionSpec spec = table.specs().get(group.outputSpecId());

    FileWriterFactory<Record> writerFactory =
        new GenericFileWriterFactory.Builder(table)
            .dataSchema(table.schema())
            .dataFileFormat(format)
            .writerProperties(tableProps)
            .build();

    OutputFileFactory fileFactory =
        OutputFileFactory.builderFor(table, 1, System.currentTimeMillis())
            .defaultSpec(spec)
            .operationId(UUID.randomUUID().toString())
            .format(format)
            .build();

    long maxOutputFileSize = group.maxOutputFileSize();
    TaskWriter<Record> writer;
    if (spec.isUnpartitioned()) {
      writer =
          new UnpartitionedWriter<>(
              spec, format, writerFactory, fileFactory, table.io(), maxOutputFileSize);
    } else {
      writer =
          new PartitionedAppendWriter(
              spec,
              format,
              writerFactory,
              fileFactory,
              table.io(),
              maxOutputFileSize,
              table.schema());
    }

    try {
      long skippedRecords = 0;
      Schema tableSchema = table.schema();
      for (FileScanTask task : group.fileScanTasks()) {
        // Apply every delete file attached to this data file, position AND equality deletes.
        // task.deletes() carries only the delete files that apply to this data file by sequence
        // number; GenericDeleteFilter is Iceberg's standard reader-side delete application.
        DeleteFilter<Record> deleteFilter =
            new CachingDeleteFilter(table.io(), task, tableSchema, deleteLoader);
        Schema readSchema = deleteFilter.requiredSchema();
        long[] readCount = {0};
        long fileStart = System.nanoTime();
        long opened = fileStart;

        try (CloseableIterable<Record> liveRecords =
            deleteFilter.filter(
                CloseableIterable.transform(
                    openFile(table, task, readSchema),
                    record -> {
                      readCount[0]++;
                      return record;
                    }))) {
          long writtenCount = 0;
          java.util.Iterator<Record> iterator = liveRecords.iterator();
          // the first hasNext opens the file, reads its footer and loads its deletes
          boolean any = iterator.hasNext();
          opened = System.nanoTime();
          groupStats.time("file_open_footer", opened - fileStart);
          for (; any; any = iterator.hasNext()) {
            Record record = iterator.next();
            // readSchema may append _pos for position deletes; write only the table columns
            writer.write(
                readSchema.columns().size() == tableSchema.columns().size()
                    ? record
                    : copyToSchema(record, tableSchema));
            writtenCount++;
          }
          skippedRecords += readCount[0] - writtenCount;
        } finally {
          groupStats.time("file_read_filter_write", System.nanoTime() - opened);
          groupStats.fileDone(task.file().fileSizeInBytes());
        }
      }

      if (skippedRecords > 0) {
        LOG.info(
            "Filtered out {} logically-deleted records during compaction for table {}",
            skippedRecords,
            table.name());
      }

      long closeStart = System.nanoTime();
      WriteResult result = writer.complete();
      groupStats.time("writer_close", System.nanoTime() - closeStart);
      groupStats.time("rewrite_group", System.nanoTime() - groupStart);
      List<DataFile> newFiles = Lists.newArrayList(result.dataFiles());
      groupStats.groupDone(newFiles);

      LOG.debug(
          "Rewrote {} files into {} files for table {}",
          group.fileScanTasks().size(),
          newFiles.size(),
          table.name());

      return newFiles;
    } catch (IOException | RuntimeException e) {
      try {
        writer.abort();
      } catch (IOException abortFailure) {
        LOG.warn("Failed to abort writer during compaction", abortFailure);
      }
      if (e instanceof IOException) {
        throw new UncheckedIOException(
            "Failed to rewrite files during compaction", (IOException) e);
      }
      throw (RuntimeException) e;
    } finally {
      try {
        writer.close();
      } catch (IOException e) {
        LOG.warn("Failed to close writer during compaction", e);
      } finally {
        groupStats.busyThreads.decrementAndGet();
      }
    }
  }

  private static Record copyToSchema(Record record, Schema schema) {
    Record copy = GenericRecord.create(schema);
    for (int i = 0; i < schema.columns().size(); i++) {
      copy.set(i, record.get(i, Object.class));
    }
    return copy;
  }

  /**
   * Expire old snapshots, retaining the most recent ones. This physically deletes data files that
   * are no longer referenced by any retained snapshot.
   */
  int expireSnapshots(Table table, String branch) {
    Snapshot currentSnapshot = table.currentSnapshot();
    if (currentSnapshot == null) {
      return 0;
    }

    long expireTimestamp = System.currentTimeMillis();
    // Streamkap: with the equality-delete resolver the sink writes a branch ahead of main, and main
    // only fast-forwards along that branch's ancestry. Expiring the snapshots between main's head
    // and the branch head (every snapshot after main's head when resolves keep failing) would cut
    // that chain and leave main stuck for good, so nothing newer than main's head expires.
    if (branch != null && !SnapshotRef.MAIN_BRANCH.equals(branch)) {
      expireTimestamp = Math.min(expireTimestamp, currentSnapshot.timestampMillis());
    }

    ExpireSnapshots expire =
        table.expireSnapshots().expireOlderThan(expireTimestamp).retainLast(retainLastSnapshots);

    // Streamkap: a progress line while expiry plans, commits and deletes files
    long start = System.nanoTime();
    AtomicLong filesDeleted = new AtomicLong();
    boolean bulk = table.io() instanceof SupportsBulkOperations;
    if (!bulk) {
      // count deletes one by one; a bulk FileIO deletes in batches we can't count, and keeps
      // its batching
      FileIO io = table.io();
      expire.deleteWith(
          path -> {
            io.deleteFile(path);
            filesDeleted.incrementAndGet();
          });
    }
    String[] stage = {"plan"};
    int[] snapshots = {-1};
    List<Snapshot> expired;
    try (ProgressTicker ticker =
        ProgressTicker.start(
            LOG,
            "expire",
            progressIntervalMs,
            () ->
                String.format(
                    Locale.ROOT,
                    "Snapshot expiry progress for table %s: phase=%s elapsed_ms=%d snapshots_expired=%d files_deleted=%s",
                    table.name(),
                    stage[0],
                    (System.nanoTime() - start) / 1_000_000,
                    snapshots[0],
                    bulk ? "bulk" : String.valueOf(filesDeleted.get())))) {
      expired = expire.apply();
      snapshots[0] = expired.size();
      if (expired.isEmpty()) {
        LOG.debug("No snapshots to expire for table {}", table.name());
        return 0;
      }
      stage[0] = "commit_and_delete_files";
      expire.commit();
    }

    LOG.info(
        "Expired {} snapshot(s) for table {}, retained last {}",
        expired.size(),
        table.name(),
        retainLastSnapshots);

    return expired.size();
  }

  private CloseableIterable<Record> openFile(Table table, FileScanTask task, Schema projection) {
    InputFile input = table.io().newInputFile(task.file());
    Map<Integer, ?> partition =
        PartitionUtil.constantsMap(task, IdentityPartitionConverters::convertConstant);

    ReadBuilder<Record, ?> builder =
        FormatModelRegistry.readBuilder(task.file().format(), Record.class, input);

    return builder
        .project(projection)
        .idToConstant(partition)
        .split(task.start(), task.length())
        .caseSensitive(true)
        .build();
  }

  /**
   * Core bin-pack planner, plus: a file qualifies when its applied equality-delete rows reach the
   * threshold, and a group holding such a file survives the group filter even when it is a single
   * full-size file. By size, only files below the target qualify, as before: files at or above it
   * are never split. Keeps every scanned task so the caller can find deletes left dangling.
   */
  static class DeleteAwarePlanner extends BinPackRewriteFilePlanner {
    private final long targetFileSizeBytes;
    private final long equalityDeleteRecordThreshold;
    private final List<FileScanTask> scannedTasks = Lists.newArrayList();

    DeleteAwarePlanner(
        Table table,
        long snapshotId,
        long targetFileSizeBytes,
        long equalityDeleteRecordThreshold) {
      super(table, Expressions.alwaysTrue(), snapshotId, false);
      this.targetFileSizeBytes = targetFileSizeBytes;
      this.equalityDeleteRecordThreshold = equalityDeleteRecordThreshold;
    }

    @Override
    protected boolean outsideDesiredFileSizeRange(FileScanTask task) {
      return task.length() < targetFileSizeBytes;
    }

    List<FileScanTask> scannedTasks() {
      return scannedTasks;
    }

    private boolean tooManyEqualityDeleteRecords(FileScanTask task) {
      return equalityDeleteRecords(task) >= equalityDeleteRecordThreshold;
    }

    @Override
    protected Iterable<FileScanTask> filterFiles(Iterable<FileScanTask> tasks) {
      List<FileScanTask> all = Lists.newArrayList(tasks);
      scannedTasks.addAll(all);
      Set<FileScanTask> selected = Collections.newSetFromMap(new IdentityHashMap<>());
      Iterables.addAll(selected, super.filterFiles(all));
      return Iterables.filter(
          all, task -> selected.contains(task) || tooManyEqualityDeleteRecords(task));
    }

    @Override
    protected Iterable<List<FileScanTask>> filterFileGroups(List<List<FileScanTask>> groups) {
      Set<List<FileScanTask>> selected = Collections.newSetFromMap(new IdentityHashMap<>());
      Iterables.addAll(selected, super.filterFileGroups(groups));
      return Iterables.filter(
          groups,
          group ->
              selected.contains(group)
                  || group.stream().anyMatch(this::tooManyEqualityDeleteRecords));
    }
  }

  /** {@link GenericDeleteFilter} that loads deletes through a loader shared across data files. */
  private static class CachingDeleteFilter extends GenericDeleteFilter {
    private final DeleteLoader deleteLoader;

    CachingDeleteFilter(FileIO io, FileScanTask task, Schema schema, DeleteLoader deleteLoader) {
      super(io, task, schema, schema);
      this.deleteLoader = deleteLoader;
    }

    @Override
    protected DeleteLoader newDeleteLoader() {
      return deleteLoader;
    }
  }

  /**
   * Caches each delete file's parsed content for one compaction run, so a delete file that applies
   * to many data files is read once. LRU, bounded by the loader's estimated size in bytes; files
   * estimated above a quarter of the budget are read uncached.
   */
  static class CachingDeleteLoader extends BaseDeleteLoader {
    private final long maxBytes;
    private final LinkedHashMap<String, Object> values = new LinkedHashMap<>(16, 0.75f, true);
    private final Map<String, Long> sizes = Maps.newHashMap();
    private long usedBytes = 0;

    CachingDeleteLoader(Function<DeleteFile, InputFile> loadInputFile, long maxBytes) {
      super(loadInputFile);
      this.maxBytes = maxBytes;
    }

    @Override
    protected boolean canCache(long size) {
      return size <= maxBytes / 4;
    }

    @Override
    @SuppressWarnings("unchecked")
    protected <V> V getOrLoad(String key, Supplier<V> valueSupplier, long valueSize) {
      synchronized (this) {
        Object cached = values.get(key);
        if (cached != null) {
          return (V) cached;
        }
      }

      V value = valueSupplier.get();
      synchronized (this) {
        if (values.putIfAbsent(key, value) == null) {
          sizes.put(key, valueSize);
          usedBytes += valueSize;
          Iterator<Map.Entry<String, Object>> eldest = values.entrySet().iterator();
          while (usedBytes > maxBytes && eldest.hasNext()) {
            String evicted = eldest.next().getKey();
            if (!evicted.equals(key)) {
              eldest.remove();
              usedBytes -= sizes.remove(evicted);
            }
          }
        }
      }
      return value;
    }

    synchronized int cachedFiles() {
      return values.size();
    }
  }

  /** What one compaction run rewrites, from the branch head it planned on. */
  /**
   * Streamkap: one compaction run's live progress, read by its ticker, and its per-group timers:
   * into the per-run line flushed after the commit and into the progress interval.
   */
  private static final class CompactProgress {
    private final String table;
    private final String branch;
    private final long startNanos = System.nanoTime();
    // one line per run, flushed after the commit: where the rewrite time went, per group and file
    private final LogEvery.Stats run;
    private final LogEvery.Stats interval;
    private volatile String phase = "plan";
    private volatile int groupsTotal;
    private volatile int filesTotal;
    private final AtomicInteger groupsDone = new AtomicInteger();
    private final AtomicLong filesDone = new AtomicLong();
    private final AtomicLong bytesIn = new AtomicLong();
    private final AtomicLong bytesOut = new AtomicLong();
    private final AtomicLong filesOut = new AtomicLong();
    private final AtomicInteger busyThreads = new AtomicInteger();
    private volatile int deleteFilesRemoved;
    // ticker thread only
    private long lastTickFiles;
    private long lastTickNanos = startNanos;

    CompactProgress(String table, String branch, long progressIntervalMs) {
      this.table = table;
      this.branch = branch;
      String[] timers = {
        "rewrite_group", "file_open_footer", "file_read_filter_write", "writer_close"
      };
      this.run =
          LogEvery.stats(LOG, "Compaction per-group stats for table " + table + ":", Long.MAX_VALUE)
              .withTimers(timers);
      this.interval = LogEvery.window(progressIntervalMs).withTimers(timers);
    }

    void planned(CompactionPlan plan) {
      groupsTotal = plan.groups().size();
      filesTotal = plan.rewrittenFileCount();
    }

    void time(String name, long nanos) {
      run.time(name, nanos);
      interval.time(name, nanos);
    }

    void fileDone(long bytes) {
      filesDone.incrementAndGet();
      bytesIn.addAndGet(bytes);
    }

    void groupDone(List<DataFile> newFiles) {
      groupsDone.incrementAndGet();
      filesOut.addAndGet(newFiles.size());
      bytesOut.addAndGet(newFiles.stream().mapToLong(DataFile::fileSizeInBytes).sum());
    }

    String flush() {
      return run.flush();
    }

    /** Null during expiry: the expiry's own progress line covers it. */
    String line() {
      String current = phase;
      if ("expire".equals(current)) {
        return null;
      }
      long now = System.nanoTime();
      long files = filesDone.get();
      double perSecond = (files - lastTickFiles) * 1e9 / Math.max(1, now - lastTickNanos);
      // nothing finished this interval (large files): estimate from the run's average instead
      double etaRate = perSecond > 0 ? perSecond : files * 1e9 / Math.max(1, now - startNanos);
      long etaMs =
          "rewrite".equals(current) && etaRate > 0
              ? (long) ((filesTotal - files) / etaRate * 1000)
              : -1;
      lastTickFiles = files;
      lastTickNanos = now;
      return String.format(
          Locale.ROOT,
          "Compaction progress for table %s branch %s: phase=%s elapsed_ms=%d groups_done=%d/%d files_rewritten=%d/%d bytes_in=%d files_out=%d bytes_out=%d delete_files_removed=%d files_per_s=%.1f eta_ms=%d busy_threads=%d",
          table,
          branch,
          current,
          (now - startNanos) / 1_000_000,
          groupsDone.get(),
          groupsTotal,
          files,
          filesTotal,
          bytesIn.get(),
          filesOut.get(),
          bytesOut.get(),
          deleteFilesRemoved,
          perSecond,
          etaMs,
          busyThreads.get());
    }
  }

  static class CompactionPlan {
    static final CompactionPlan EMPTY = new CompactionPlan(null, List.of(), Set.of(), Map.of());

    private final Snapshot startSnapshot;
    private final List<RewriteFileGroup> groups;
    private final Set<DeleteFile> danglingDeletes;
    private final Map<String, String> offsets;

    CompactionPlan(
        Snapshot startSnapshot,
        List<RewriteFileGroup> groups,
        Set<DeleteFile> danglingDeletes,
        Map<String, String> offsets) {
      this.startSnapshot = startSnapshot;
      this.groups = groups;
      this.danglingDeletes = danglingDeletes;
      this.offsets = offsets;
    }

    Snapshot startSnapshot() {
      return startSnapshot;
    }

    List<RewriteFileGroup> groups() {
      return groups;
    }

    Set<DeleteFile> danglingDeletes() {
      return danglingDeletes;
    }

    Map<String, String> offsets() {
      return offsets;
    }

    boolean hasWork() {
      return !groups.isEmpty();
    }

    int rewrittenFileCount() {
      return groups.stream().mapToInt(RewriteFileGroup::inputFileNum).sum();
    }
  }

  public static class CompactionResult {
    static final CompactionResult EMPTY = new CompactionResult(0, 0, 0, 0);

    private final int filesRemoved;
    private final int filesAdded;
    private final int deleteFilesRemoved;
    private final int snapshotsExpired;
    private final long expireMs;

    CompactionResult(
        int filesRemoved, int filesAdded, int deleteFilesRemoved, int snapshotsExpired) {
      this(filesRemoved, filesAdded, deleteFilesRemoved, snapshotsExpired, 0);
    }

    CompactionResult(
        int filesRemoved,
        int filesAdded,
        int deleteFilesRemoved,
        int snapshotsExpired,
        long expireMs) {
      this.filesRemoved = filesRemoved;
      this.filesAdded = filesAdded;
      this.deleteFilesRemoved = deleteFilesRemoved;
      this.snapshotsExpired = snapshotsExpired;
      this.expireMs = expireMs;
    }

    /** Time the inline snapshot expiry of this run took, 0 when it did not expire. */
    public long expireMs() {
      return expireMs;
    }

    public int filesRemoved() {
      return filesRemoved;
    }

    public int filesAdded() {
      return filesAdded;
    }

    public int deleteFilesRemoved() {
      return deleteFilesRemoved;
    }

    public int snapshotsExpired() {
      return snapshotsExpired;
    }

    public boolean hasChanges() {
      return filesRemoved > 0 || deleteFilesRemoved > 0 || snapshotsExpired > 0;
    }

    @Override
    public String toString() {
      return String.format(
          java.util.Locale.ROOT,
          "CompactionResult{removed=%d, added=%d, deleteFilesRemoved=%d, snapshotsExpired=%d}",
          filesRemoved,
          filesAdded,
          deleteFilesRemoved,
          snapshotsExpired);
    }
  }
}
