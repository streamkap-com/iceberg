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
package org.apache.iceberg.connect.streamkap;

import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryPoolMXBean;
import java.lang.management.MemoryType;
import java.lang.management.MemoryUsage;
import java.util.List;
import java.util.Locale;

/**
 * Streamkap: JVM gauges for a progress line, from the MXBeans: heap used/max, the old generation's
 * used size and its size after the last collection (what survived: the live set), and the GC
 * collections and pause time since the previous call, young and old separately. Concurrent cycle
 * collectors (G1 Concurrent GC) count as old. One instance per line, called from one thread.
 */
public final class JvmStats {
  private static final long MB = 1024L * 1024L;

  private final List<GarbageCollectorMXBean> collectors =
      ManagementFactory.getGarbageCollectorMXBeans();
  private final MemoryPoolMXBean oldGen = oldGenPool();
  private long youngCount;
  private long youngMs;
  private long oldCount;
  private long oldMs;

  public JvmStats() {
    // the first line reports the interval since construction, not since JVM start
    fields();
  }

  /** {@code " heap_used_mb=… heap_max_mb=… old_gen_used_mb=… … gc_old_ms=…"}. */
  public String fields() {
    long youngCountNow = 0;
    long youngMsNow = 0;
    long oldCountNow = 0;
    long oldMsNow = 0;
    for (GarbageCollectorMXBean gc : collectors) {
      long count = Math.max(0, gc.getCollectionCount());
      long ms = Math.max(0, gc.getCollectionTime());
      if (isYoung(gc.getName())) {
        youngCountNow += count;
        youngMsNow += ms;
      } else {
        oldCountNow += count;
        oldMsNow += ms;
      }
    }
    MemoryUsage heap = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage();
    StringBuilder sb = new StringBuilder(160);
    sb.append(" heap_used_mb=").append(heap.getUsed() / MB);
    sb.append(" heap_max_mb=").append(heap.getMax() < 0 ? -1 : heap.getMax() / MB);
    if (oldGen != null) {
      MemoryUsage used = oldGen.getUsage();
      MemoryUsage afterGc = oldGen.getCollectionUsage();
      sb.append(" old_gen_used_mb=").append(used == null ? -1 : used.getUsed() / MB);
      sb.append(" old_gen_after_gc_mb=").append(afterGc == null ? -1 : afterGc.getUsed() / MB);
    }
    sb.append(" gc_young_count=").append(youngCountNow - youngCount);
    sb.append(" gc_young_ms=").append(youngMsNow - youngMs);
    sb.append(" gc_old_count=").append(oldCountNow - oldCount);
    sb.append(" gc_old_ms=").append(oldMsNow - oldMs);
    youngCount = youngCountNow;
    youngMs = youngMsNow;
    oldCount = oldCountNow;
    oldMs = oldMsNow;
    return sb.toString();
  }

  /** Heap used and max in MB from Runtime: no allocation, cheap enough for a per-batch gauge. */
  public static long heapUsedMb() {
    Runtime runtime = Runtime.getRuntime();
    return (runtime.totalMemory() - runtime.freeMemory()) / MB;
  }

  public static long heapMaxMb() {
    long max = Runtime.getRuntime().maxMemory();
    return max == Long.MAX_VALUE ? -1 : max / MB;
  }

  private static boolean isYoung(String name) {
    String lower = name.toLowerCase(Locale.ROOT);
    return lower.contains("young")
        || lower.contains("scavenge")
        || lower.contains("parnew")
        || lower.equals("copy")
        || lower.contains("minor");
  }

  private static MemoryPoolMXBean oldGenPool() {
    for (MemoryPoolMXBean pool : ManagementFactory.getMemoryPoolMXBeans()) {
      String name = pool.getName().toLowerCase(Locale.ROOT);
      if (pool.getType() == MemoryType.HEAP && (name.contains("old") || name.contains("tenured"))) {
        return pool;
      }
    }
    return null;
  }
}
