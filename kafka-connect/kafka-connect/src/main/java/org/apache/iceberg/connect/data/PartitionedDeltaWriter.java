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
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileWriterFactory;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.util.Tasks;
import org.apache.iceberg.util.ThreadPools;

class PartitionedDeltaWriter extends BaseDeltaTaskWriter {

  private final Map<PartitionKey, RowDataDeltaWriter> writers;
  private final PartitionKey partitionKey;
  private final InternalRecordWrapper wrapper;
  private final int closeThreads;
  private int closedPartitions;
  private int closeThreadsUsed = 1;

  PartitionedDeltaWriter(
      PartitionSpec spec,
      FileFormat format,
      FileWriterFactory<Record> writerFactory,
      OutputFileFactory fileFactory,
      FileIO io,
      long targetFileSize,
      Schema schema,
      Set<Integer> identifierFieldIds,
      boolean upsertMode,
      boolean hardDeleteEnabled,
      String hardDeleteField,
      boolean keyOnlyDeletes,
      int closeThreads) {
    super(
        spec,
        format,
        writerFactory,
        fileFactory,
        io,
        targetFileSize,
        schema,
        identifierFieldIds,
        upsertMode,
        hardDeleteEnabled,
        hardDeleteField,
        keyOnlyDeletes);
    this.writers = Maps.newHashMap();
    this.partitionKey = new PartitionKey(spec, schema);
    this.wrapper = new InternalRecordWrapper(schema.asStruct());
    this.closeThreads = closeThreads;
  }

  @Override
  protected RowDataDeltaWriter route(Record row) {
    partitionKey.partition(wrapper.wrap(row));

    RowDataDeltaWriter writer = writers.get(partitionKey);
    if (writer == null) {
      PartitionKey copiedKey = partitionKey.copy();
      writer = new RowDataDeltaWriter(copiedKey);
      writers.put(copiedKey, writer);
    }
    return writer;
  }

  @Override
  public void close() throws IOException {
    closedPartitions = writers.size();
    closeThreadsUsed =
        closeThreads > 1 && closedPartitions > 1 ? Math.min(closeThreads, closedPartitions) : 1;
    if (closeThreads > 1 && writers.size() > 1) {
      closeInParallel();
    } else {
      for (RowDataDeltaWriter writer : writers.values()) {
        writer.close();
      }
    }
    writers.clear();
    super.close();
  }

  @Override
  int openPartitions() {
    return writers.size();
  }

  @Override
  int closedPartitions() {
    return closedPartitions;
  }

  @Override
  int closeThreadsUsed() {
    return closeThreadsUsed;
  }

  /**
   * Closes the partition writers on a pool created for this close and shut down after it, so no
   * thread outlives the writer. Every writer is closed even if another one fails, then the first
   * failure is rethrown.
   */
  private void closeInParallel() throws IOException {
    ExecutorService pool =
        ThreadPools.newFixedThreadPool(
            "iceberg-writer-close", Math.min(closeThreads, writers.size()));
    try {
      Tasks.foreach(writers.values())
          .executeWith(pool)
          .throwFailureWhenFinished()
          .run(RowDataDeltaWriter::close, IOException.class);
    } finally {
      pool.shutdownNow();
    }
  }
}
