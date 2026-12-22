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
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.ManifestWriter;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Streamkap: the delete manifests a task writes for its shard of a distributed resolve, so the
 * RESOLVED event carries a few hundred bytes per spec ({@link ManifestFiles#encode}) instead of the
 * file list. Written under the table's metadata location, never referenced by a snapshot: the
 * coordinator reads them, adds their files to its own commit and deletes them.
 */
public final class ResolveManifests {
  private static final Logger LOG = LoggerFactory.getLogger(ResolveManifests.class);

  private ResolveManifests() {}

  /**
   * One delete manifest per spec of {@code positionDeletes}; none when the list is empty. Entries
   * carry {@code snapshotId} (the resolved snapshot) only so the manifest is readable before any
   * commit; the coordinator re-adds every file with no sequence number, so its commit assigns them.
   */
  public static List<ManifestFile> write(
      Table table, long snapshotId, List<DeleteFile> positionDeletes) {
    TableOperations ops = ((HasTableOperations) table).operations();
    int formatVersion = ops.current().formatVersion();
    Map<Integer, List<DeleteFile>> bySpec = Maps.newTreeMap();
    positionDeletes.forEach(
        file -> bySpec.computeIfAbsent(file.specId(), id -> Lists.newArrayList()).add(file));
    String prefix = "resolve-" + UUID.randomUUID();
    List<ManifestFile> manifests = Lists.newArrayList();
    try {
      for (Map.Entry<Integer, List<DeleteFile>> entry : bySpec.entrySet()) {
        String location =
            ops.metadataFileLocation(FileFormat.AVRO.addExtension(prefix + "-m" + entry.getKey()));
        ManifestWriter<DeleteFile> writer =
            ManifestFiles.writeDeleteManifest(
                formatVersion,
                table.specs().get(entry.getKey()),
                table.io().newOutputFile(location),
                snapshotId);
        try (ManifestWriter<DeleteFile> closing = writer) {
          entry.getValue().forEach(closing::add);
        }
        manifests.add(writer.toManifestFile());
      }
    } catch (IOException | RuntimeException e) {
      delete(table, manifests);
      if (e instanceof IOException) {
        throw new UncheckedIOException((IOException) e);
      }
      throw (RuntimeException) e;
    }
    return manifests;
  }

  /** The delete files of {@code manifests}, with their column stats. */
  public static List<DeleteFile> read(Table table, List<ManifestFile> manifests) {
    List<DeleteFile> files = Lists.newArrayList();
    for (ManifestFile manifest : manifests) {
      try (ManifestReader<DeleteFile> reader =
          ManifestFiles.readDeleteManifest(manifest, table.io(), table.specs())) {
        reader.forEach(files::add);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
    return files;
  }

  public static byte[] encode(ManifestFile manifest) {
    try {
      return ManifestFiles.encode(manifest);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  public static ManifestFile decode(byte[] bytes) {
    try {
      return ManifestFiles.decode(bytes);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Deletes the manifest files themselves, not the files they list. */
  public static void delete(Table table, List<ManifestFile> manifests) {
    manifests.forEach(manifest -> deleteQuietly(table, manifest.path()));
  }

  /** Deletes {@code files} and the manifests listing them: a shard result that is not committed. */
  public static void deleteAll(Table table, List<ManifestFile> manifests) {
    List<DeleteFile> files;
    try {
      files = read(table, manifests);
    } catch (RuntimeException e) {
      LOG.warn("Could not read resolve manifests {} to delete their files", manifests, e);
      files = List.of();
    }
    files.forEach(file -> deleteQuietly(table, file.location()));
    delete(table, manifests);
  }

  public static void deleteQuietlyLocation(Table table, DeleteFile file) {
    deleteQuietly(table, file.location());
  }

  static void deleteQuietly(Table table, String location) {
    try {
      table.io().deleteFile(location);
    } catch (RuntimeException e) {
      LOG.warn("Failed to delete {}", location, e);
    }
  }
}
