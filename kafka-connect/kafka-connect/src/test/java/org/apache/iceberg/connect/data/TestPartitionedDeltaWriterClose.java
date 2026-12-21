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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.connect.TableSinkConfig;
import org.apache.iceberg.connect.events.TableReference;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.io.TaskWriter;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Closing a partitioned upsert writer uploads every open data and delete file, one partition at a
 * time unless {@code iceberg.tables.writer-close-threads} is above 1.
 */
public class TestPartitionedDeltaWriterClose extends WriterTestBase {

  private static final String CLOSE_THREAD_PREFIX = "iceberg-writer-close-";

  @Test
  public void parallelCloseReturnsTheSameFilesAsSerialClose() throws IOException {
    WriteResult serial = writeAndComplete(new HookedFileIO(location -> {}), 1, upsertRows(6));
    WriteResult parallel = writeAndComplete(new HookedFileIO(location -> {}), 4, upsertRows(6));

    // per partition: 1 data file (5 inserts + 2 updates), 1 equality delete file (5 first-seen
    // keys + 1 unseen delete), 1 position delete file (2 updates + 1 delete of a written key)
    assertThat(serial.dataFiles()).hasSize(6);
    assertThat(serial.deleteFiles()).hasSize(12);
    assertThat(serial.referencedDataFiles()).hasSize(6);

    assertThat(describe(parallel.dataFiles())).isEqualTo(describe(serial.dataFiles()));
    assertThat(describe(parallel.deleteFiles())).isEqualTo(describe(serial.deleteFiles()));
    assertThat(describeReferenced(parallel)).isEqualTo(describeReferenced(serial));
  }

  @Test
  public void parallelCloseRunsUpToPoolSizeClosesAtOnceAndLeavesNoThreads() throws Exception {
    int poolSize = 4;
    CountDownLatch allThreadsClosing = new CountDownLatch(poolSize);
    AtomicInteger inFlight = new AtomicInteger();
    AtomicInteger maxInFlight = new AtomicInteger();
    Set<String> closeThreads = Sets.newConcurrentHashSet();

    HookedFileIO io =
        new HookedFileIO(
            location -> {
              maxInFlight.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
              closeThreads.add(Thread.currentThread().getName());
              allThreadsClosing.countDown();
              try {
                // a serial close never gets poolSize closes in flight, so it would time out here
                allThreadsClosing.await(5, TimeUnit.SECONDS);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              } finally {
                inFlight.decrementAndGet();
              }
            });

    writeAndComplete(io, poolSize, upsertRows(8));

    assertThat(maxInFlight.get()).isEqualTo(poolSize);
    assertThat(closeThreads)
        .hasSize(poolSize)
        .allMatch(name -> name.startsWith(CLOSE_THREAD_PREFIX));
    assertThat(awaitNoCloseThreads()).as("close threads still alive after close").isTrue();
  }

  @Test
  public void serialCloseStaysOnTheTaskThread() throws IOException {
    Set<String> closeThreads = Sets.newConcurrentHashSet();
    HookedFileIO io =
        new HookedFileIO(location -> closeThreads.add(Thread.currentThread().getName()));

    writeAndComplete(io, 1, upsertRows(4));

    assertThat(closeThreads).containsExactly(Thread.currentThread().getName());
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 4})
  public void failedPartitionClosePropagatesWithoutHanging(int poolSize) throws IOException {
    AtomicBoolean failed = new AtomicBoolean();
    Set<String> closedPartitions = Sets.newConcurrentHashSet();
    HookedFileIO io =
        new HookedFileIO(
            location -> {
              closedPartitions.add(partitionOf(location));
              if (location.contains("/data=p3/") && failed.compareAndSet(false, true)) {
                throw new IOException("simulated close failure");
              }
            });

    TaskWriter<Record> writer = newWriter(io, poolSize);
    for (Record row : upsertRows(6)) {
      writer.write(row);
    }

    CompletableFuture<WriteResult> completion =
        CompletableFuture.supplyAsync(
            () -> {
              try {
                return writer.complete();
              } catch (IOException e) {
                throw new UncheckedIOException(e);
              }
            });
    assertThat(completion)
        .failsWithin(Duration.ofSeconds(30))
        .withThrowableOfType(ExecutionException.class)
        .havingRootCause()
        .isInstanceOf(IOException.class)
        .withMessage("simulated close failure");
    assertThat(failed).isTrue();
    if (poolSize > 1) {
      // the other partitions still finished their close
      assertThat(closedPartitions).hasSize(6);
    }
    assertThat(awaitNoCloseThreads()).as("close threads still alive after close").isTrue();
  }

  /**
   * Reproduces the serial close: every file close sleeps like a final object store upload. Set
   * WRITER_CLOSE_BENCH=true to run it.
   */
  @Test
  @EnabledIfEnvironmentVariable(named = "WRITER_CLOSE_BENCH", matches = "true")
  public void closeTimeDropsByPoolSize() throws IOException {
    int partitions = 16;
    long delayMs = 50;
    Map<Integer, Long> closeMs = Maps.newTreeMap();
    int filesClosed = 0;

    for (int poolSize : new int[] {1, 4, 16}) {
      AtomicInteger closes = new AtomicInteger();
      HookedFileIO io =
          new HookedFileIO(
              location -> {
                closes.incrementAndGet();
                try {
                  Thread.sleep(delayMs);
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                }
              });

      TaskWriter<Record> writer = newWriter(io, poolSize);
      for (Record row : upsertRows(partitions)) {
        writer.write(row);
      }

      long start = System.nanoTime();
      writer.complete();
      closeMs.put(poolSize, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
      filesClosed = closes.get();
    }

    System.out.printf(
        "writer close: %d partitions, %d files, %d ms per file close, close ms by pool size %s%n",
        partitions, filesClosed, delayMs, closeMs);

    long serialMs = closeMs.get(1);
    assertThat(serialMs).isGreaterThanOrEqualTo(filesClosed * delayMs);
    assertThat(closeMs.get(4)).isLessThan(serialMs / 4 * 2);
    assertThat(closeMs.get(16)).isLessThan(serialMs / 16 * 3);
  }

  private WriteResult writeAndComplete(HookedFileIO io, int closeThreads, List<Record> rows)
      throws IOException {
    try (TaskWriter<Record> writer = newWriter(io, closeThreads)) {
      for (Record row : rows) {
        writer.write(row);
      }
      return writer.complete();
    }
  }

  private TaskWriter<Record> newWriter(HookedFileIO io, int closeThreads) {
    when(table.io()).thenReturn(io);
    when(table.spec()).thenReturn(SPEC);

    IcebergSinkConfig config = mock(IcebergSinkConfig.class);
    when(config.tableConfig(any())).thenReturn(mock(TableSinkConfig.class));
    when(config.writeProps()).thenReturn(ImmutableMap.of("write.format.default", "parquet"));
    when(config.upsertModeEnabled()).thenReturn(true);
    when(config.writerCloseThreads()).thenReturn(closeThreads);

    TableReference tableReference =
        TableReference.of("test_catalog", TableIdentifier.of("name"), UUID.randomUUID());
    TaskWriter<Record> writer = RecordUtils.createTableWriter(table, tableReference, config);
    assertThat(writer).isInstanceOf(PartitionedDeltaWriter.class);
    return writer;
  }

  /** Inserts, updates and deletes in each of the partitions p0..p(n-1). */
  private static List<Record> upsertRows(int partitions) {
    List<Record> rows = Lists.newArrayList();
    for (int part = 0; part < partitions; part++) {
      String data = "p" + part;
      for (long key = 0; key < 5; key++) {
        rows.add(row(key, data));
      }
      rows.add(row(1L, data));
      rows.add(row(2L, data));
      rows.add(new RecordWrapper(row(3L, data), Operation.DELETE));
      rows.add(new RecordWrapper(row(99L, data), Operation.DELETE));
    }
    return rows;
  }

  private static Record row(long key, String data) {
    Record row = GenericRecord.create(SCHEMA);
    row.setField("id", key);
    row.setField("data", data);
    row.setField("id2", key);
    return row;
  }

  /** File names differ between runs, so files are compared by content, partition and rows. */
  private static Map<String, Long> describe(ContentFile<?>[] files) {
    Map<String, Long> counts = Maps.newTreeMap();
    for (ContentFile<?> file : files) {
      counts.merge(describe(file), 1L, Long::sum);
    }
    return counts;
  }

  private static String describe(ContentFile<?> file) {
    return file.content() + "|" + file.partition().get(0, String.class) + "|" + file.recordCount();
  }

  private static Set<String> describeReferenced(WriteResult result) {
    Map<String, DataFile> dataFilesByPath = Maps.newHashMap();
    for (DataFile file : result.dataFiles()) {
      dataFilesByPath.put(file.location(), file);
    }
    return Sets.newHashSet(result.referencedDataFiles()).stream()
        .map(path -> describe(dataFilesByPath.get(path.toString())))
        .collect(Collectors.toSet());
  }

  private static String partitionOf(String location) {
    int start = location.indexOf("/data=") + 1;
    return location.substring(start, location.indexOf('/', start));
  }

  private static boolean awaitNoCloseThreads() {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (System.nanoTime() < deadline) {
      boolean alive =
          Thread.getAllStackTraces().keySet().stream()
              .anyMatch(thread -> thread.getName().startsWith(CLOSE_THREAD_PREFIX));
      if (!alive) {
        return true;
      }
      try {
        Thread.sleep(20);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return false;
      }
    }
    return false;
  }

  interface CloseHook {
    void onClose(String location) throws IOException;
  }

  /** In-memory FileIO that runs a hook before each output stream's first close. */
  private static class HookedFileIO extends InMemoryFileIO {
    private final CloseHook hook;

    HookedFileIO(CloseHook hook) {
      this.hook = hook;
    }

    @Override
    public OutputFile newOutputFile(String location) {
      OutputFile delegate = super.newOutputFile(location);
      return new OutputFile() {
        @Override
        public PositionOutputStream create() {
          return new HookedStream(delegate.create(), location, hook);
        }

        @Override
        public PositionOutputStream createOrOverwrite() {
          return new HookedStream(delegate.createOrOverwrite(), location, hook);
        }

        @Override
        public String location() {
          return delegate.location();
        }

        @Override
        public InputFile toInputFile() {
          return delegate.toInputFile();
        }
      };
    }
  }

  private static class HookedStream extends PositionOutputStream {
    private final PositionOutputStream delegate;
    private final String location;
    private final CloseHook hook;
    private boolean closed = false;

    HookedStream(PositionOutputStream delegate, String location, CloseHook hook) {
      this.delegate = delegate;
      this.location = location;
      this.hook = hook;
    }

    @Override
    public long getPos() throws IOException {
      return delegate.getPos();
    }

    @Override
    public void write(int b) throws IOException {
      delegate.write(b);
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
      delegate.write(b, off, len);
    }

    @Override
    public void flush() throws IOException {
      delegate.flush();
    }

    @Override
    public void close() throws IOException {
      if (closed) {
        return;
      }
      closed = true;
      hook.onClose(location);
      delegate.close();
    }
  }
}
