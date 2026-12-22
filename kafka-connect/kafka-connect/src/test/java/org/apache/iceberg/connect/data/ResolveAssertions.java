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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.formats.FormatModelRegistry;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.util.ContentFileUtil;

/**
 * Streamkap: what BigQuery needs to read a snapshot of a resolved table: no equality delete, and
 * every position delete pointing at a data file live in the snapshot, at a position inside it.
 */
public final class ResolveAssertions {

  private ResolveAssertions() {}

  /**
   * Asserts {@code snapshot} is BigQuery-readable; with {@code distinctPositions}, also that no
   * (file, position) pair is deleted twice.
   */
  public static void assertBigQueryReadable(
      Table table, Snapshot snapshot, boolean distinctPositions) {
    Map<String, Long> dataFiles = Maps.newHashMap();
    try {
      for (ManifestFile manifest : snapshot.dataManifests(table.io())) {
        try (ManifestReader<DataFile> reader = ManifestFiles.read(manifest, table.io())) {
          for (DataFile file : reader) {
            dataFiles.put(file.location(), file.recordCount());
          }
        }
      }
      Set<String> seen = Sets.newHashSet();
      Schema projection =
          new Schema(MetadataColumns.DELETE_FILE_PATH, MetadataColumns.DELETE_FILE_POS);
      for (ManifestFile manifest : snapshot.deleteManifests(table.io())) {
        try (ManifestReader<DeleteFile> reader =
            ManifestFiles.readDeleteManifest(manifest, table.io(), table.specs())) {
          for (DeleteFile delete : reader) {
            assertThat(delete.content())
                .as("live delete file %s", delete.location())
                .isEqualTo(FileContent.POSITION_DELETES);
            String referenced = ContentFileUtil.referencedDataFileLocation(delete);
            assertThat(referenced).as("data file of %s", delete.location()).isNotNull();
            assertThat(dataFiles)
                .as("position delete %s points at a live data file", delete.location())
                .containsKey(referenced);
            assertThat(table.io().newInputFile(delete.location()).exists())
                .as("position-delete file %s exists", delete.location())
                .isTrue();
            try (CloseableIterable<Record> rows =
                FormatModelRegistry.readBuilder(
                        delete.format(), Record.class, table.io().newInputFile(delete.location()))
                    .project(projection)
                    .build()) {
              for (Record row : rows) {
                String file = row.get(0).toString();
                long pos = (Long) row.get(1);
                assertThat(file).isEqualTo(referenced);
                assertThat(pos).isBetween(0L, dataFiles.get(file) - 1);
                if (distinctPositions) {
                  assertThat(seen.add(file + "#" + pos))
                      .as("position %s of %s deleted once", pos, file)
                      .isTrue();
                }
              }
            }
          }
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
