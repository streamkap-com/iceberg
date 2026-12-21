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
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.connect.streamkap.LogEvery;
import org.apache.iceberg.connect.streamkap.ProgressTicker;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.formats.FormatModelRegistry;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.SnapshotUtil;
import org.apache.iceberg.util.StructLikeSet;
import org.apache.iceberg.util.Tasks;
import org.apache.iceberg.util.ThreadPools;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Turns the equality deletes on a branch head into position deletes: for every data file an
 * equality-delete file applies to (Iceberg scan planning: same partition, lower sequence number,
 * overlapping key bounds), scan the file's key columns and write a position-delete file with the
 * matching row positions; then commit those and remove the equality-delete files in one RowDelta.
 * Readers then see only position deletes, which BigQuery does not count against its 100k
 * equality-delete limit. Cost follows the key columns of the targeted files, not the whole rows.
 * Data files are scanned in parallel on a per-run pool when {@code threads > 1}.
 */
public class EqualityDeleteResolver {
  private static final Logger LOG = LoggerFactory.getLogger(EqualityDeleteResolver.class);

  static final long DEFAULT_KEY_CACHE_BYTES = 1L << 30;

  private final int threads;
  private final KeyColumnCache keyCache;
  private final long progressIntervalMs;
  // tests: runs before each target file, to slow a resolve down on purpose
  private volatile Runnable targetFileHook;

  public EqualityDeleteResolver(int threads) {
    this(threads, DEFAULT_KEY_CACHE_BYTES);
  }

  /**
   * @param keyCacheBytes heap for the key columns of data files already read (data files never
   *     change, so a later resolve reads only new files); 0 disables
   */
  public EqualityDeleteResolver(int threads, long keyCacheBytes) {
    this(threads, keyCacheBytes, 0);
  }

  /**
   * @param progressIntervalMs while a resolve runs, log a progress line (phase, files done, rows,
   *     rate, ETA) and the per-file timings of the last interval every this many ms; 0 disables
   */
  public EqualityDeleteResolver(int threads, long keyCacheBytes, long progressIntervalMs) {
    Preconditions.checkArgument(
        threads >= 1, "Invalid resolver threads: %s (must be >= 1)", threads);
    Preconditions.checkArgument(
        keyCacheBytes >= 0, "Invalid resolver key cache bytes: %s (must be >= 0)", keyCacheBytes);
    this.threads = threads;
    this.keyCache = new KeyColumnCache(keyCacheBytes);
    this.progressIntervalMs = Math.max(0, progressIntervalMs);
  }

  public Result resolve(Table table, String branch) {
    table.refresh();
    String ref = branch == null ? SnapshotRef.MAIN_BRANCH : branch;
    Snapshot head = table.snapshot(ref);
    if (head == null) {
      return Result.EMPTY;
    }
    RunStats run = new RunStats(table.name(), ref, progressIntervalMs, threads);
    try (ProgressTicker ticker =
        ProgressTicker.start(LOG, "resolve", progressIntervalMs, run::progressLine, run.interval)) {
      return resolve(table, branch, ref, head, run);
    }
  }

  @VisibleForTesting
  void setTargetFileHook(Runnable hook) {
    this.targetFileHook = hook;
  }

  private Result resolve(Table table, String branch, String ref, Snapshot head, RunStats run) {
    long start = System.nanoTime();
    List<DeleteFile> equalityDeletes = liveEqualityDeletes(table, head, run);
    if (equalityDeletes.isEmpty()) {
      return Result.EMPTY;
    }
    long manifestsRead = System.nanoTime();

    // data file -> the equality-delete files that apply to it
    List<FileScanTask> targets = Lists.newArrayList();
    // key-column bounds of every data file, to skip files that hold none of the deleted keys
    List<String> keyColumns =
        equalityDeletes.get(0).equalityFieldIds().stream()
            .map(id -> table.schema().findColumnName(id))
            .collect(Collectors.toList());
    try (CloseableIterable<FileScanTask> tasks =
        table.newScan().useSnapshot(head.snapshotId()).includeColumnStats(keyColumns).planFiles()) {
      for (FileScanTask task : tasks) {
        if (task.deletes().stream().anyMatch(d -> d.content() == FileContent.EQUALITY_DELETES)) {
          targets.add(task);
          run.targetsPlanned.incrementAndGet();
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    long planned = System.nanoTime();

    Map<String, KeySet> keysByDeleteFile = new ConcurrentHashMap<>();
    Set<String> applied = Sets.newHashSet();
    for (FileScanTask task : targets) {
      task.deletes().stream()
          .filter(d -> d.content() == FileContent.EQUALITY_DELETES)
          .forEach(d -> applied.add(d.location()));
    }
    List<DeleteFile> toLoad =
        equalityDeletes.stream()
            .filter(d -> applied.contains(d.location()))
            .collect(Collectors.toList());
    AtomicLong deleteKeys = new AtomicLong();
    run.deleteFilesTotal = toLoad.size();
    run.phase("load");
    runParallel(
        toLoad,
        delete -> {
          run.busyThreads.incrementAndGet();
          long loadStart = System.nanoTime();
          try {
            KeySet keys = loadKeys(table, delete);
            long nanos = System.nanoTime() - loadStart;
            run.loadBusyNanos.addAndGet(nanos);
            run.time("delete_file_load", nanos);
            deleteKeys.addAndGet(keys.size());
            keysByDeleteFile.put(delete.location(), keys);
          } finally {
            run.deleteFilesLoaded.incrementAndGet();
            run.busyThreads.decrementAndGet();
          }
        });
    long loaded = System.nanoTime();
    run.loadThreads = threadsFor(toLoad.size());
    run.keyPath = keyPath(keysByDeleteFile.values());

    FileFormat deleteFormat =
        FileFormat.fromString(
            table
                .properties()
                .getOrDefault(
                    TableProperties.DELETE_DEFAULT_FILE_FORMAT,
                    table
                        .properties()
                        .getOrDefault(
                            TableProperties.DEFAULT_FILE_FORMAT,
                            TableProperties.DEFAULT_FILE_FORMAT_DEFAULT)));
    GenericFileWriterFactory writerFactory =
        new GenericFileWriterFactory.Builder(table)
            .dataSchema(table.schema())
            .deleteFileFormat(deleteFormat)
            .build();
    OutputFileFactory fileFactory =
        OutputFileFactory.builderFor(table, 1, System.currentTimeMillis())
            .operationId(UUID.randomUUID().toString())
            .format(deleteFormat)
            .build();

    List<DeleteFile> positionDeletes = Collections.synchronizedList(Lists.newArrayList());
    run.positionDeletes = positionDeletes;
    run.targetsTotal = targets.size();
    run.phase("scan");
    AtomicLong scannedRows = run.scannedRows;
    AtomicLong deletedRows = run.deletedRows;
    AtomicLong skippedFiles = run.skippedFiles;
    AtomicLong cachedFiles = run.cachedFiles;
    try {
      runParallel(
          targets,
          task -> {
            run.busyThreads.incrementAndGet();
            long taskStart = System.nanoTime();
            try {
              Runnable hook = targetFileHook;
              if (hook != null) {
                hook.run();
              }
              List<KeySet> keySets =
                  task.deletes().stream()
                      .filter(d -> d.content() == FileContent.EQUALITY_DELETES)
                      .map(d -> keysByDeleteFile.get(d.location()))
                      .collect(Collectors.toList());
              if (noDeletedKeyInBounds(task.file(), keySets, run)) {
                skippedFiles.incrementAndGet();
                return;
              }
              DeleteFile positions =
                  isLongKeyed(keySets)
                      ? resolveLongKeyedFile(
                          table, task.file(), keySets, writerFactory, fileFactory, run)
                      : resolveFile(table, task.file(), keySets, writerFactory, fileFactory, run);
              if (positions != null) {
                positionDeletes.add(positions);
              }
              if (LOG.isDebugEnabled()) {
                LOG.debug(
                    "Resolved target file {} of table {}: {} position delete(s) in {} ms",
                    task.file().location(),
                    table.name(),
                    positions == null ? 0 : positions.recordCount(),
                    (System.nanoTime() - taskStart) / 1_000_000);
              }
            } finally {
              run.scanBusyNanos.addAndGet(System.nanoTime() - taskStart);
              run.targetsDone.incrementAndGet();
              run.busyThreads.decrementAndGet();
            }
          });
    } catch (RuntimeException e) {
      positionDeletes.forEach(file -> deleteQuietly(table, file));
      throw e;
    }
    long scanned = System.nanoTime();
    run.scanThreads = threadsFor(targets.size());
    run.phase("commit");

    RowDelta rowDelta = table.newRowDelta().validateFromSnapshot(head.snapshotId());
    rowDelta.validateDataFilesExist(
        targets.stream().map(task -> task.file().location()).collect(Collectors.toList()));
    positionDeletes.forEach(rowDelta::addDeletes);
    equalityDeletes.forEach(rowDelta::removeDeletes);
    rowDelta.set("streamkap.equality-deletes-resolved", String.valueOf(equalityDeletes.size()));
    // carry the sink offsets, like compaction commits: expiry must never leave the head without
    // them
    sinkOffsets(table, head).forEach(rowDelta::set);
    if (branch != null) {
      rowDelta.toBranch(branch);
    }
    try {
      rowDelta.commit();
    } catch (RuntimeException e) {
      positionDeletes.forEach(file -> deleteQuietly(table, file));
      throw e;
    }
    long committed = System.nanoTime();

    Result result =
        new Result(
            equalityDeletes.size(),
            deleteKeys.get(),
            targets.size(),
            skippedFiles.get(),
            cachedFiles.get(),
            scannedRows.get(),
            deletedRows.get(),
            positionDeletes.size(),
            (planned - start) / 1_000_000,
            (loaded - planned) / 1_000_000,
            (scanned - loaded) / 1_000_000,
            (committed - scanned) / 1_000_000,
            run.details((manifestsRead - start) / 1_000_000, loaded - planned, scanned - loaded));
    LOG.info("Resolved equality deletes for table {} branch {}: {}", table.name(), ref, result);
    result.fileStats = run.files.flush();
    return result;
  }

  private int threadsFor(int items) {
    return threads > 1 && items > 1 ? Math.min(threads, items) : 1;
  }

  /** Which membership path the run took: long for one integral key column, else generic. */
  private static String keyPath(Collection<KeySet> keySets) {
    if (keySets.isEmpty()) {
      return "none";
    }
    KeySet first = keySets.iterator().next();
    String types =
        first.schema().columns().stream()
            .map(column -> column.type().toString())
            .collect(Collectors.joining(","));
    boolean allLong = keySets.stream().allMatch(set -> set instanceof LongKeySet);
    return (allLong ? "long" : "generic") + "(" + types + ")";
  }

  private <T> void runParallel(List<T> items, java.util.function.Consumer<T> work) {
    if (threads > 1 && items.size() > 1) {
      ExecutorService pool =
          ThreadPools.newFixedThreadPool("iceberg-eq-resolve", Math.min(threads, items.size()));
      try {
        Tasks.foreach(items)
            .executeWith(pool)
            .stopOnFailure()
            .throwFailureWhenFinished()
            .run(work::accept);
      } finally {
        pool.shutdownNow();
      }
    } else {
      items.forEach(work);
    }
  }

  /** {@code kafka.connect.offsets.*} of the nearest ancestor of {@code head} that has them. */
  static Map<String, String> sinkOffsets(Table table, Snapshot head) {
    for (Snapshot snapshot : SnapshotUtil.ancestorsOf(head.snapshotId(), table::snapshot)) {
      Map<String, String> offsets = Maps.newHashMap();
      snapshot
          .summary()
          .forEach(
              (key, value) -> {
                if (key.startsWith("kafka.connect.offsets.")) {
                  offsets.put(key, value);
                }
              });
      if (!offsets.isEmpty()) {
        return offsets;
      }
    }
    return Map.of();
  }

  private static List<DeleteFile> liveEqualityDeletes(Table table, Snapshot head, RunStats run) {
    List<DeleteFile> deletes = Lists.newArrayList();
    for (ManifestFile manifest : head.deleteManifests(table.io())) {
      run.deleteManifests.incrementAndGet();
      try (ManifestReader<DeleteFile> reader =
          ManifestFiles.readDeleteManifest(manifest, table.io(), table.specs())) {
        for (DeleteFile delete : reader) {
          if (delete.content() == FileContent.EQUALITY_DELETES) {
            deletes.add(delete.copyWithoutStats());
          }
        }
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
    return deletes;
  }

  private static Schema keySchema(Table table, List<Integer> fieldIds) {
    return TypeUtil.select(table.schema(), Sets.newHashSet(fieldIds));
  }

  private static CloseableIterable<Record> read(
      Table table, ContentFile<?> file, Schema projection) {
    return FormatModelRegistry.readBuilder(
            file.format(), Record.class, table.io().newInputFile(file.location()))
        .project(projection)
        .caseSensitive(true)
        .build();
  }

  private static KeySet loadKeys(Table table, DeleteFile delete) {
    Schema keys = keySchema(table, delete.equalityFieldIds());
    KeySet set = KeySet.forSchema(keys, delete.recordCount());
    try (CloseableIterable<Record> rows = read(table, delete, keys)) {
      for (Record row : rows) {
        set.add(row);
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    set.seal();
    return set;
  }

  private static boolean isLongKeyed(List<KeySet> keySets) {
    return keySets.stream().allMatch(set -> set instanceof LongKeySet);
  }

  /** A single integral key whose [lower, upper] bounds contain none of the deleted keys. */
  private static boolean noDeletedKeyInBounds(
      DataFile dataFile, List<KeySet> keySets, RunStats run) {
    if (!isLongKeyed(keySets)) {
      run.boundsIneligibleGenericKey.incrementAndGet();
      return false;
    }
    Types.NestedField key = keySets.get(0).schema().columns().get(0);
    java.nio.ByteBuffer lowerBytes =
        dataFile.lowerBounds() == null ? null : dataFile.lowerBounds().get(key.fieldId());
    java.nio.ByteBuffer upperBytes =
        dataFile.upperBounds() == null ? null : dataFile.upperBounds().get(key.fieldId());
    if (lowerBytes == null || upperBytes == null) {
      run.boundsIneligibleNoBounds.incrementAndGet();
      return false;
    }
    run.boundsChecked.incrementAndGet();
    long lower = ((Number) Conversions.fromByteBuffer(key.type(), lowerBytes)).longValue();
    long upper = ((Number) Conversions.fromByteBuffer(key.type(), upperBytes)).longValue();
    return keySets.stream().noneMatch(set -> ((LongKeySet) set).anyInRange(lower, upper));
  }

  /** Key column of a data file by row position, from the cache or read once and cached. */
  private long[] keyColumn(Table table, DataFile dataFile, Schema keys, RunStats run) {
    long[] cached = keyCache.get(dataFile.location());
    if (cached != null) {
      run.cachedFiles.incrementAndGet();
      return cached;
    }
    run.cacheMiss(keyCache.missReason(dataFile.location(), dataFile.recordCount()));
    Schema projection = TypeUtil.join(keys, new Schema(MetadataColumns.ROW_POSITION));
    long[] values = new long[(int) dataFile.recordCount()];
    long openStart = System.nanoTime();
    try (CloseableIterable<Record> rows = read(table, dataFile, projection)) {
      java.util.Iterator<Record> iterator = rows.iterator();
      // the first hasNext opens the file and reads the footer
      boolean any = iterator.hasNext();
      long opened = System.nanoTime();
      run.time("open_footer", opened - openStart);
      while (any) {
        Record row = iterator.next();
        int pos = (int) (long) (Long) row.get(1, Long.class);
        if (pos >= values.length) {
          values = Arrays.copyOf(values, Math.max(pos + 1, values.length * 2));
        }
        values[pos] = ((Number) row.get(0)).longValue();
        any = iterator.hasNext();
      }
      run.time("key_column_read", System.nanoTime() - opened);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    keyCache.put(dataFile.location(), values);
    return values;
  }

  private DeleteFile resolveLongKeyedFile(
      Table table,
      DataFile dataFile,
      List<KeySet> keySets,
      GenericFileWriterFactory writerFactory,
      OutputFileFactory fileFactory,
      RunStats run) {
    long[] keys = keyColumn(table, dataFile, keySets.get(0).schema(), run);
    PositionDeleteWriter<Record> writer = null;
    PositionDelete<Record> positionDelete = PositionDelete.create();
    long matched = 0;
    long scanStart = System.nanoTime();
    try {
      for (int pos = 0; pos < keys.length; pos++) {
        for (KeySet set : keySets) {
          if (((LongKeySet) set).contains(keys[pos])) {
            if (writer == null) {
              writer = newPositionDeleteWriter(table, dataFile, writerFactory, fileFactory);
            }
            writer.write(positionDelete.set(dataFile.location(), pos));
            matched++;
            break;
          }
        }
      }
    } finally {
      run.time("membership_scan", System.nanoTime() - scanStart);
      run.value("file_rows", keys.length);
      run.scannedRows.addAndGet(keys.length);
      run.deletedRows.addAndGet(matched);
      closeTimed(writer, run);
    }
    return writer == null ? null : writer.toDeleteFile();
  }

  /** Closes a position-delete writer: the object store upload of its file. */
  private static void closeTimed(PositionDeleteWriter<Record> writer, RunStats run) {
    if (writer == null) {
      return;
    }
    long start = System.nanoTime();
    try {
      writer.close();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    } finally {
      run.time("position_delete_close", System.nanoTime() - start);
    }
  }

  private static DeleteFile resolveFile(
      Table table,
      DataFile dataFile,
      List<KeySet> keySets,
      GenericFileWriterFactory writerFactory,
      OutputFileFactory fileFactory,
      RunStats run) {
    run.genericKeyFiles.incrementAndGet();
    Schema keys = keySets.get(0).schema();
    Schema projection = TypeUtil.join(keys, new Schema(MetadataColumns.ROW_POSITION));
    int posIndex = keys.columns().size();
    PositionDeleteWriter<Record> writer = null;
    PositionDelete<Record> positionDelete = PositionDelete.create();
    long scanned = 0;
    long matched = 0;
    long openStart = System.nanoTime();
    long opened = openStart;
    try (CloseableIterable<Record> rows = read(table, dataFile, projection)) {
      java.util.Iterator<Record> iterator = rows.iterator();
      boolean any = iterator.hasNext();
      opened = System.nanoTime();
      run.time("open_footer", opened - openStart);
      for (; any; any = iterator.hasNext()) {
        Record row = iterator.next();
        scanned++;
        for (KeySet set : keySets) {
          if (set.contains(row)) {
            if (writer == null) {
              writer = newPositionDeleteWriter(table, dataFile, writerFactory, fileFactory);
            }
            writer.write(
                positionDelete.set(dataFile.location(), (Long) row.get(posIndex, Long.class)));
            matched++;
            break;
          }
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    } finally {
      // generic keys: the read and the membership test interleave
      run.time("generic_read_scan", System.nanoTime() - opened);
      run.value("file_rows", scanned);
      run.scannedRows.addAndGet(scanned);
      run.deletedRows.addAndGet(matched);
      closeTimed(writer, run);
    }
    return writer == null ? null : writer.toDeleteFile();
  }

  /**
   * Like Iceberg's task writers: no partition path for an unpartitioned spec, else the file lands
   * at {@code data//name}, which S3-compatible stores reject.
   */
  private static PositionDeleteWriter<Record> newPositionDeleteWriter(
      Table table,
      DataFile dataFile,
      GenericFileWriterFactory writerFactory,
      OutputFileFactory fileFactory) {
    PartitionSpec spec = table.specs().get(dataFile.specId());
    if (spec.isUnpartitioned()) {
      return writerFactory.newPositionDeleteWriter(fileFactory.newOutputFile(), spec, null);
    }
    return writerFactory.newPositionDeleteWriter(
        fileFactory.newOutputFile(spec, dataFile.partition()), spec, dataFile.partition());
  }

  private static void deleteQuietly(Table table, DeleteFile file) {
    try {
      table.io().deleteFile(file.location());
    } catch (RuntimeException e) {
      LOG.warn("Failed to delete {}", file.location(), e);
    }
  }

  /** Delete keys of one equality-delete file: a sorted long[] for a single integral key. */
  abstract static class KeySet {
    private final Schema schema;

    KeySet(Schema schema) {
      this.schema = schema;
    }

    Schema schema() {
      return schema;
    }

    abstract void add(Record key);

    abstract void seal();

    /** {@code row} starts with the key columns, in key-schema order. */
    abstract boolean contains(Record row);

    abstract long size();

    static KeySet forSchema(Schema keys, long expected) {
      if (keys.columns().size() == 1) {
        Type.TypeID type = keys.columns().get(0).type().typeId();
        if (type == Type.TypeID.LONG || type == Type.TypeID.INTEGER) {
          return new LongKeySet(keys, expected);
        }
      }
      return new GenericKeySet(keys);
    }
  }

  static class LongKeySet extends KeySet {
    private long[] values;
    private int size = 0;

    LongKeySet(Schema schema, long expected) {
      super(schema);
      this.values = new long[(int) Math.max(16, Math.min(expected, Integer.MAX_VALUE - 8))];
    }

    @Override
    void add(Record key) {
      if (size == values.length) {
        values = Arrays.copyOf(values, values.length * 2);
      }
      values[size++] = ((Number) key.get(0)).longValue();
    }

    @Override
    void seal() {
      values = Arrays.copyOf(values, size);
      Arrays.sort(values);
    }

    @Override
    boolean contains(Record row) {
      Object key = row.get(0);
      return key != null && contains(((Number) key).longValue());
    }

    boolean contains(long key) {
      return Arrays.binarySearch(values, key) >= 0;
    }

    /** Any deleted key in [lower, upper]: the first key at or above lower is at most upper. */
    boolean anyInRange(long lower, long upper) {
      int at = Arrays.binarySearch(values, lower);
      int first = at >= 0 ? at : -at - 1;
      return first < values.length && values[first] <= upper;
    }

    @Override
    long size() {
      return size;
    }
  }

  static class GenericKeySet extends KeySet {
    private final StructLikeSet set;
    private final int width;

    GenericKeySet(Schema schema) {
      super(schema);
      this.set = StructLikeSet.create(schema.asStruct());
      this.width = schema.columns().size();
    }

    @Override
    void add(Record key) {
      set.add(key.copy());
    }

    @Override
    void seal() {}

    @Override
    boolean contains(Record row) {
      Record key = org.apache.iceberg.data.GenericRecord.create(schema());
      for (int i = 0; i < width; i++) {
        key.set(i, row.get(i));
      }
      return set.contains(key);
    }

    @Override
    long size() {
      return set.size();
    }
  }

  /** LRU of data files' key columns by location, bounded by bytes; files never change. */
  static class KeyColumnCache {
    // evicted locations remembered for the miss reason, bounded
    private static final int EVICTED_MEMORY = 100_000;

    private final long maxBytes;
    private final java.util.LinkedHashMap<String, long[]> values =
        new java.util.LinkedHashMap<>(16, 0.75f, true);
    private final Set<String> evicted =
        Collections.newSetFromMap(
            new java.util.LinkedHashMap<String, Boolean>() {
              @Override
              protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
                return size() > EVICTED_MEMORY;
              }
            });
    private long usedBytes = 0;

    /** Why a file's key column was not cached: disabled, over_budget, evicted or new. */
    synchronized String missReason(String location, long recordCount) {
      if (maxBytes == 0) {
        return "disabled";
      }
      if (16L + 8L * recordCount > maxBytes / 4) {
        return "over_budget";
      }
      return evicted.contains(location) ? "evicted" : "new";
    }

    KeyColumnCache(long maxBytes) {
      this.maxBytes = maxBytes;
    }

    synchronized long[] get(String location) {
      return values.get(location);
    }

    synchronized void put(String location, long[] keys) {
      long bytes = 16L + 8L * keys.length;
      if (maxBytes == 0 || bytes > maxBytes / 4) {
        return;
      }
      evicted.remove(location);
      long[] previous = values.put(location, keys);
      if (previous != null) {
        usedBytes -= 16L + 8L * previous.length;
      }
      usedBytes += bytes;
      java.util.Iterator<Map.Entry<String, long[]>> eldest = values.entrySet().iterator();
      while (usedBytes > maxBytes && eldest.hasNext()) {
        Map.Entry<String, long[]> entry = eldest.next();
        usedBytes -= 16L + 8L * entry.getValue().length;
        evicted.add(entry.getKey());
        eldest.remove();
      }
    }
  }

  /** One resolve's counters and per-target-file timings (Streamkap). */
  private static final class RunStats {
    private final String table;
    private final String ref;
    private final int threads;
    private final long startNanos = System.nanoTime();
    private final LogEvery.Stats files;
    // the per-file timers of the last progress interval, drained by the progress ticker
    private final LogEvery.Stats interval;
    // live progress, written by the resolve and its pool, read by the progress ticker
    private volatile String phase = "plan";
    private volatile long phaseStartNanos = startNanos;
    private final AtomicInteger targetsPlanned = new AtomicInteger();
    private volatile int deleteFilesTotal;
    private final AtomicLong deleteFilesLoaded = new AtomicLong();
    private volatile int targetsTotal;
    private final AtomicLong targetsDone = new AtomicLong();
    private final AtomicInteger busyThreads = new AtomicInteger();
    private volatile List<DeleteFile> positionDeletes = List.of();
    // ticker thread only: the previous tick, for the interval rate
    private String lastTickPhase;
    private long lastTickDone;
    private long lastTickNanos = startNanos;
    private final AtomicLong scannedRows = new AtomicLong();
    private final AtomicLong deletedRows = new AtomicLong();
    private final AtomicLong skippedFiles = new AtomicLong();
    private final AtomicLong cachedFiles = new AtomicLong();
    private final AtomicLong genericKeyFiles = new AtomicLong();
    private final AtomicLong boundsChecked = new AtomicLong();
    private final AtomicLong boundsIneligibleGenericKey = new AtomicLong();
    private final AtomicLong boundsIneligibleNoBounds = new AtomicLong();
    private final AtomicLong loadBusyNanos = new AtomicLong();
    private final AtomicLong scanBusyNanos = new AtomicLong();
    private final Map<String, AtomicLong> cacheMisses = new ConcurrentHashMap<>();
    private final AtomicInteger deleteManifests = new AtomicInteger();
    private int loadThreads = 1;
    private int scanThreads = 1;
    private String keyPath = "none";

    RunStats(String table, String ref, long progressIntervalMs, int threads) {
      this.table = table;
      this.ref = ref;
      this.threads = threads;
      this.interval =
          LogEvery.window(progressIntervalMs)
              .withTimers(
                  "open_footer",
                  "key_column_read",
                  "membership_scan",
                  "generic_read_scan",
                  "position_delete_close",
                  "delete_file_load");
      // one line per resolve, flushed at its end
      this.files =
          LogEvery.stats(
                  LOG,
                  "Resolver per-file stats for table " + table + " branch " + ref + ":",
                  Long.MAX_VALUE)
              .withTimers(
                  "delete_file_load",
                  "open_footer",
                  "key_column_read",
                  "membership_scan",
                  "generic_read_scan",
                  "position_delete_close");
    }

    void cacheMiss(String reason) {
      cacheMisses.computeIfAbsent(reason, r -> new AtomicLong()).incrementAndGet();
    }

    void phase(String next) {
      phaseStartNanos = System.nanoTime();
      phase = next;
    }

    /** One per-file duration, into the whole-run line and the progress interval. */
    void time(String name, long nanos) {
      files.time(name, nanos);
      interval.time(name, nanos);
    }

    void value(String name, long value) {
      files.value(name, value);
      interval.value(name, value);
    }

    /**
     * The progress line: phase, files done of total, rows, the current phase's file rate over the
     * interval (delete files while loading, target files while scanning) and the ETA at that rate.
     */
    String progressLine() {
      long now = System.nanoTime();
      String currentPhase = phase;
      long loaded = deleteFilesLoaded.get();
      long done = targetsDone.get();
      long phaseDone;
      long phaseTotal;
      if ("load".equals(currentPhase)) {
        phaseDone = loaded;
        phaseTotal = deleteFilesTotal;
      } else if ("scan".equals(currentPhase)) {
        phaseDone = done;
        phaseTotal = targetsTotal;
      } else {
        phaseDone = 0;
        phaseTotal = 0;
      }
      long sinceDone = currentPhase.equals(lastTickPhase) ? phaseDone - lastTickDone : phaseDone;
      double seconds = Math.max(1, now - lastTickNanos) / 1_000_000_000d;
      double perSecond = phaseTotal == 0 ? 0 : sinceDone / seconds;
      // nothing finished this interval (slow files): estimate from the phase's average instead
      double etaRate =
          perSecond > 0 ? perSecond : phaseDone * 1e9 / Math.max(1, now - phaseStartNanos);
      long etaMs = etaRate > 0 ? (long) ((phaseTotal - phaseDone) / etaRate * 1000) : -1;
      lastTickPhase = currentPhase;
      lastTickDone = phaseDone;
      lastTickNanos = now;
      int total = targetsTotal;
      return String.format(
          Locale.ROOT,
          "Resolve progress for table %s branch %s: phase=%s elapsed_ms=%d delete_manifests=%d targets_planned=%d delete_files_loaded=%d/%d target_files_done=%d/%d pct=%.1f skipped=%d cached=%d rows_scanned=%d rows_deleted=%d position_delete_files=%d files_per_s=%.1f eta_ms=%d busy_threads=%d/%d",
          table,
          ref,
          currentPhase,
          (now - startNanos) / 1_000_000,
          deleteManifests.get(),
          targetsPlanned.get(),
          loaded,
          deleteFilesTotal,
          done,
          total,
          total == 0 ? 0d : done * 100d / total,
          skippedFiles.get(),
          cachedFiles.get(),
          scannedRows.get(),
          deletedRows.get(),
          positionDeletes.size(),
          perSecond,
          etaMs,
          busyThreads.get(),
          threads);
    }

    Details details(long manifestMs, long loadWallNanos, long scanWallNanos) {
      Map<String, Long> misses = Maps.newTreeMap();
      cacheMisses.forEach((reason, count) -> misses.put(reason, count.get()));
      return new Details(
          keyPath,
          misses,
          genericKeyFiles.get(),
          boundsChecked.get(),
          boundsIneligibleGenericKey.get(),
          boundsIneligibleNoBounds.get(),
          deleteManifests.get(),
          manifestMs,
          loadThreads,
          parallelism(loadBusyNanos.get(), loadWallNanos),
          scanThreads,
          parallelism(scanBusyNanos.get(), scanWallNanos));
    }

    private static double parallelism(long busyNanos, long wallNanos) {
      return wallNanos <= 0 ? 0 : busyNanos / (double) wallNanos;
    }
  }

  /**
   * Why a resolve cost what it did: the membership path, why key columns missed the cache, which
   * targets the bounds check could skip, and the parallelism achieved (summed task time over wall
   * time, at most the threads used).
   */
  public static class Details {
    static final Details NONE = new Details("none", Map.of(), 0, 0, 0, 0, 0, 0, 1, 0, 1, 0);

    private final String keyPath;
    private final Map<String, Long> cacheMisses;
    private final long genericKeyFiles;
    private final long boundsChecked;
    private final long boundsIneligibleGenericKey;
    private final long boundsIneligibleNoBounds;
    private final int deleteManifests;
    private final long manifestMs;
    private final int loadThreads;
    private final double loadParallelism;
    private final int scanThreads;
    private final double scanParallelism;

    @SuppressWarnings("checkstyle:ParameterNumber")
    Details(
        String keyPath,
        Map<String, Long> cacheMisses,
        long genericKeyFiles,
        long boundsChecked,
        long boundsIneligibleGenericKey,
        long boundsIneligibleNoBounds,
        int deleteManifests,
        long manifestMs,
        int loadThreads,
        double loadParallelism,
        int scanThreads,
        double scanParallelism) {
      this.keyPath = keyPath;
      this.cacheMisses = cacheMisses;
      this.genericKeyFiles = genericKeyFiles;
      this.boundsChecked = boundsChecked;
      this.boundsIneligibleGenericKey = boundsIneligibleGenericKey;
      this.boundsIneligibleNoBounds = boundsIneligibleNoBounds;
      this.deleteManifests = deleteManifests;
      this.manifestMs = manifestMs;
      this.loadThreads = loadThreads;
      this.loadParallelism = loadParallelism;
      this.scanThreads = scanThreads;
      this.scanParallelism = scanParallelism;
    }

    /** {@code long(<type>)} or {@code generic(<types>)}: the membership path the run took. */
    public String keyPath() {
      return keyPath;
    }

    /** Key-column cache misses by reason: disabled, over_budget, evicted, new. */
    public Map<String, Long> cacheMisses() {
      return cacheMisses;
    }

    /** Targets the bounds check could test (single integral key with column bounds). */
    public long boundsChecked() {
      return boundsChecked;
    }

    public long boundsIneligibleGenericKey() {
      return boundsIneligibleGenericKey;
    }

    public long boundsIneligibleNoBounds() {
      return boundsIneligibleNoBounds;
    }

    public int deleteManifests() {
      return deleteManifests;
    }

    public int scanThreads() {
      return scanThreads;
    }

    public double scanParallelism() {
      return scanParallelism;
    }

    @Override
    public String toString() {
      return String.format(
          Locale.ROOT,
          "key_path=%s generic_key_files=%d cache_misses=%s bounds_checked=%d bounds_ineligible_generic_key=%d bounds_ineligible_no_bounds=%d delete_manifests=%d manifest_ms=%d load_threads=%d load_parallelism=%.2f scan_threads=%d scan_parallelism=%.2f",
          keyPath,
          genericKeyFiles,
          cacheMisses,
          boundsChecked,
          boundsIneligibleGenericKey,
          boundsIneligibleNoBounds,
          deleteManifests,
          manifestMs,
          loadThreads,
          loadParallelism,
          scanThreads,
          scanParallelism);
    }
  }

  public static class Result {
    static final Result EMPTY = new Result(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, Details.NONE);

    private final int equalityDeleteFiles;
    private final long deleteKeys;
    private final int targetDataFiles;
    private final long skippedFiles;
    private final long cachedFiles;
    private final long scannedRows;
    private final long deletedRows;
    private final int positionDeleteFiles;
    private final long planMs;
    private final long loadMs;
    private final long scanMs;
    private final long commitMs;
    private final Details details;
    // the per-file stats line logged with this result, null when no file was read
    private String fileStats;

    Result(
        int equalityDeleteFiles,
        long deleteKeys,
        int targetDataFiles,
        long skippedFiles,
        long cachedFiles,
        long scannedRows,
        long deletedRows,
        int positionDeleteFiles,
        long planMs,
        long loadMs,
        long scanMs,
        long commitMs,
        Details details) {
      this.equalityDeleteFiles = equalityDeleteFiles;
      this.deleteKeys = deleteKeys;
      this.targetDataFiles = targetDataFiles;
      this.skippedFiles = skippedFiles;
      this.cachedFiles = cachedFiles;
      this.scannedRows = scannedRows;
      this.deletedRows = deletedRows;
      this.positionDeleteFiles = positionDeleteFiles;
      this.planMs = planMs;
      this.loadMs = loadMs;
      this.scanMs = scanMs;
      this.commitMs = commitMs;
      this.details = details;
    }

    public Details details() {
      return details;
    }

    /** The per-target-file stats line of this run, null when no file was read. */
    public String fileStats() {
      return fileStats;
    }

    public int equalityDeleteFiles() {
      return equalityDeleteFiles;
    }

    public long deletedRows() {
      return deletedRows;
    }

    /** Targets skipped because their key bounds hold no deleted key. */
    public long skippedFiles() {
      return skippedFiles;
    }

    /** Targets whose key column came from the cache, not storage. */
    public long cachedFiles() {
      return cachedFiles;
    }

    public long scannedRows() {
      return scannedRows;
    }

    public int positionDeleteFiles() {
      return positionDeleteFiles;
    }

    public long totalMs() {
      return planMs + loadMs + scanMs + commitMs;
    }

    @Override
    public String toString() {
      return String.format(
          Locale.ROOT,
          "equality-delete files=%d keys=%d, target data files=%d (skipped by bounds %d, key column cached %d) scanned rows=%d deleted rows=%d, position-delete files=%d, plan %d ms load %d ms scan %d ms commit %d ms, %s",
          equalityDeleteFiles,
          deleteKeys,
          targetDataFiles,
          skippedFiles,
          cachedFiles,
          scannedRows,
          deletedRows,
          positionDeleteFiles,
          planMs,
          loadMs,
          scanMs,
          commitMs,
          details);
    }
  }
}
