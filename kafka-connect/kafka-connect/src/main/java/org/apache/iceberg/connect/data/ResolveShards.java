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

import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.function.Predicate;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.hash.Hashing;

/**
 * Streamkap: the shard of a file in a distributed equality-delete resolve, shared by the
 * coordinator (to compute a missing shard itself) and the workers: {@code floorMod(murmur3(specId
 * "/" partition path), shardCount)}. An equality delete of a partitioned spec applies only to data
 * files of the same spec and partition, so sharding targets by their partition puts every target
 * and every equality-delete file that applies to it in one shard, and the shards' outputs are
 * disjoint and add up to the central resolve. Unpartitioned specs (global equality deletes) are
 * never sharded: the caller resolves those centrally.
 */
public final class ResolveShards {

  private ResolveShards() {}

  public static int shardOf(Table table, ContentFile<?> file, int shardCount) {
    Preconditions.checkArgument(shardCount >= 1, "Invalid shard count: %s", shardCount);
    PartitionSpec spec = table.specs().get(file.specId());
    String key = file.specId() + "/" + spec.partitionToPath(file.partition());
    int hash = Hashing.murmur3_32_fixed().hashString(key, StandardCharsets.UTF_8).asInt();
    return Math.floorMod(hash, shardCount);
  }

  /** Accepts the data files of {@code table} whose shard is one of {@code shards}. */
  public static Predicate<DataFile> owning(Table table, Set<Integer> shards, int shardCount) {
    Set<Integer> owned = ImmutableSet.copyOf(shards);
    return file -> owned.contains(shardOf(table, file, shardCount));
  }
}
