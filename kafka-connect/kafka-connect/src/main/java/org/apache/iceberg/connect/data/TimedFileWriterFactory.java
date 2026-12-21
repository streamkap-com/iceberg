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
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.encryption.EncryptionKeyMetadata;
import org.apache.iceberg.encryption.NativeEncryptionOutputFile;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.FileWriterFactory;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Streamkap: times the close of every file's output stream, the object store upload finalize
 * (GCS/S3 complete the upload in close), by file type, and counts files and bytes. Natively
 * encrypted files pass through untimed: the Parquet writer handles them by their type.
 */
class TimedFileWriterFactory implements FileWriterFactory<Record> {
  private static final Logger LOG = LoggerFactory.getLogger(TimedFileWriterFactory.class);

  private final FileWriterFactory<Record> delegate;
  private final TaskStats stats;

  TimedFileWriterFactory(FileWriterFactory<Record> delegate, TaskStats stats) {
    this.delegate = delegate;
    this.stats = stats;
  }

  @Override
  public DataWriter<Record> newDataWriter(
      EncryptedOutputFile file, PartitionSpec spec, StructLike partition) {
    return delegate.newDataWriter(timed(file, TaskStats.DATA_FILE_CLOSE, "data"), spec, partition);
  }

  @Override
  public EqualityDeleteWriter<Record> newEqualityDeleteWriter(
      EncryptedOutputFile file, PartitionSpec spec, StructLike partition) {
    return delegate.newEqualityDeleteWriter(
        timed(file, TaskStats.EQ_DELETE_FILE_CLOSE, "equality_delete"), spec, partition);
  }

  @Override
  public PositionDeleteWriter<Record> newPositionDeleteWriter(
      EncryptedOutputFile file, PartitionSpec spec, StructLike partition) {
    return delegate.newPositionDeleteWriter(
        timed(file, TaskStats.POS_DELETE_FILE_CLOSE, "position_delete"), spec, partition);
  }

  private EncryptedOutputFile timed(EncryptedOutputFile file, String timer, String type) {
    if (file instanceof NativeEncryptionOutputFile) {
      return file;
    }
    OutputFile timedFile = new TimedOutputFile(file.encryptingOutputFile(), timer, type);
    return new EncryptedOutputFile() {
      @Override
      public OutputFile encryptingOutputFile() {
        return timedFile;
      }

      @Override
      public EncryptionKeyMetadata keyMetadata() {
        return file.keyMetadata();
      }
    };
  }

  private class TimedOutputFile implements OutputFile {
    private final OutputFile file;
    private final String timer;
    private final String type;

    TimedOutputFile(OutputFile file, String timer, String type) {
      this.file = file;
      this.timer = timer;
      this.type = type;
    }

    @Override
    public PositionOutputStream create() {
      long start = System.nanoTime();
      PositionOutputStream stream = file.create();
      stats.fileCreated(System.nanoTime() - start);
      return new TimedStream(stream, this);
    }

    @Override
    public PositionOutputStream createOrOverwrite() {
      long start = System.nanoTime();
      PositionOutputStream stream = file.createOrOverwrite();
      stats.fileCreated(System.nanoTime() - start);
      return new TimedStream(stream, this);
    }

    @Override
    public String location() {
      return file.location();
    }

    @Override
    public InputFile toInputFile() {
      return file.toInputFile();
    }
  }

  private class TimedStream extends PositionOutputStream {
    private final PositionOutputStream stream;
    private final TimedOutputFile file;
    private boolean closed;

    TimedStream(PositionOutputStream stream, TimedOutputFile file) {
      this.stream = stream;
      this.file = file;
    }

    @Override
    public long getPos() throws IOException {
      return stream.getPos();
    }

    @Override
    public long storedLength() throws IOException {
      return stream.storedLength();
    }

    @Override
    public void write(int b) throws IOException {
      stream.write(b);
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
      stream.write(b, off, len);
    }

    @Override
    public void flush() throws IOException {
      stream.flush();
    }

    @Override
    public void close() throws IOException {
      if (closed) {
        stream.close();
        return;
      }
      closed = true;
      long bytes = stream.getPos();
      long start = System.nanoTime();
      stream.close();
      long nanos = System.nanoTime() - start;
      stats.fileClosed(file.timer, file.type, bytes, nanos);
      LOG.debug(
          "Closed {} file {} ({} bytes) in {} ms",
          file.type,
          file.location(),
          bytes,
          nanos / 1_000_000);
    }
  }
}
