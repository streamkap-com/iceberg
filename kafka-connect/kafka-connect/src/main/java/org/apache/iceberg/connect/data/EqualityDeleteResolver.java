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
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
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
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.formats.FormatModelRegistry;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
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

  private final int threads;

  public EqualityDeleteResolver(int threads) {
    Preconditions.checkArgument(
        threads >= 1, "Invalid resolver threads: %s (must be >= 1)", threads);
    this.threads = threads;
  }

  public Result resolve(Table table, String branch) {
    table.refresh();
    String ref = branch == null ? SnapshotRef.MAIN_BRANCH : branch;
    Snapshot head = table.snapshot(ref);
    if (head == null) {
      return Result.EMPTY;
    }
    long start = System.nanoTime();

    List<DeleteFile> equalityDeletes = liveEqualityDeletes(table, head);
    if (equalityDeletes.isEmpty()) {
      return Result.EMPTY;
    }

    // data file -> the equality-delete files that apply to it
    List<FileScanTask> targets = Lists.newArrayList();
    try (CloseableIterable<FileScanTask> tasks =
        table.newScan().useSnapshot(head.snapshotId()).planFiles()) {
      for (FileScanTask task : tasks) {
        if (task.deletes().stream().anyMatch(d -> d.content() == FileContent.EQUALITY_DELETES)) {
          targets.add(task);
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
    runParallel(
        toLoad,
        delete -> {
          KeySet keys = loadKeys(table, delete);
          deleteKeys.addAndGet(keys.size());
          keysByDeleteFile.put(delete.location(), keys);
        });
    long loaded = System.nanoTime();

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
    AtomicLong scannedRows = new AtomicLong();
    AtomicLong deletedRows = new AtomicLong();
    try {
      runParallel(
          targets,
          task -> {
            List<KeySet> keySets =
                task.deletes().stream()
                    .filter(d -> d.content() == FileContent.EQUALITY_DELETES)
                    .map(d -> keysByDeleteFile.get(d.location()))
                    .collect(Collectors.toList());
            DeleteFile positions =
                resolveFile(
                    table,
                    task.file(),
                    keySets,
                    writerFactory,
                    fileFactory,
                    scannedRows,
                    deletedRows);
            if (positions != null) {
              positionDeletes.add(positions);
            }
          });
    } catch (RuntimeException e) {
      positionDeletes.forEach(file -> deleteQuietly(table, file));
      throw e;
    }
    long scanned = System.nanoTime();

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
            scannedRows.get(),
            deletedRows.get(),
            positionDeletes.size(),
            (planned - start) / 1_000_000,
            (loaded - planned) / 1_000_000,
            (scanned - loaded) / 1_000_000,
            (committed - scanned) / 1_000_000);
    LOG.info("Resolved equality deletes for table {} branch {}: {}", table.name(), ref, result);
    return result;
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

  private static List<DeleteFile> liveEqualityDeletes(Table table, Snapshot head) {
    List<DeleteFile> deletes = Lists.newArrayList();
    for (ManifestFile manifest : head.deleteManifests(table.io())) {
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

  private static DeleteFile resolveFile(
      Table table,
      DataFile dataFile,
      List<KeySet> keySets,
      GenericFileWriterFactory writerFactory,
      OutputFileFactory fileFactory,
      AtomicLong scannedRows,
      AtomicLong deletedRows) {
    Schema keys = keySets.get(0).schema();
    Schema projection = TypeUtil.join(keys, new Schema(MetadataColumns.ROW_POSITION));
    int posIndex = keys.columns().size();
    PositionDeleteWriter<Record> writer = null;
    PositionDelete<Record> positionDelete = PositionDelete.create();
    long scanned = 0;
    long matched = 0;
    try (CloseableIterable<Record> rows = read(table, dataFile, projection)) {
      for (Record row : rows) {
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
      scannedRows.addAndGet(scanned);
      deletedRows.addAndGet(matched);
      if (writer != null) {
        try {
          writer.close();
        } catch (IOException e) {
          throw new UncheckedIOException(e);
        }
      }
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
      return key != null && Arrays.binarySearch(values, ((Number) key).longValue()) >= 0;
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

  public static class Result {
    static final Result EMPTY = new Result(0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    private final int equalityDeleteFiles;
    private final long deleteKeys;
    private final int targetDataFiles;
    private final long scannedRows;
    private final long deletedRows;
    private final int positionDeleteFiles;
    private final long planMs;
    private final long loadMs;
    private final long scanMs;
    private final long commitMs;

    Result(
        int equalityDeleteFiles,
        long deleteKeys,
        int targetDataFiles,
        long scannedRows,
        long deletedRows,
        int positionDeleteFiles,
        long planMs,
        long loadMs,
        long scanMs,
        long commitMs) {
      this.equalityDeleteFiles = equalityDeleteFiles;
      this.deleteKeys = deleteKeys;
      this.targetDataFiles = targetDataFiles;
      this.scannedRows = scannedRows;
      this.deletedRows = deletedRows;
      this.positionDeleteFiles = positionDeleteFiles;
      this.planMs = planMs;
      this.loadMs = loadMs;
      this.scanMs = scanMs;
      this.commitMs = commitMs;
    }

    public int equalityDeleteFiles() {
      return equalityDeleteFiles;
    }

    public long deletedRows() {
      return deletedRows;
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
          "equality-delete files=%d keys=%d, target data files=%d scanned rows=%d deleted rows=%d, position-delete files=%d, plan %d ms load %d ms scan %d ms commit %d ms",
          equalityDeleteFiles,
          deleteKeys,
          targetDataFiles,
          scannedRows,
          deletedRows,
          positionDeleteFiles,
          planMs,
          loadMs,
          scanMs,
          commitMs);
    }
  }
}
