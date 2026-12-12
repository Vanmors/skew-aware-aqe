package com.vanmors.spark.extensions.extension.skew;

/**
 * Memory of the hash table that {@code ShuffledHashJoinExec} builds in one task, for a single long key
 * ({@code LongHashedRelation} over {@code LongToUnsafeRowMap}, Spark 4.1.3 {@code HashedRelation.scala}).
 * <ul>
 *   <li>index: a {@code long[]} that starts at 128 slots and doubles while {@code keys * 4 > length}
 *   ({@code updateIndex}, {@code growArray}, lines 806-815, 842-859);</li>
 *   <li>page: a {@code long[]} that starts at 1 MiB and doubles while it cannot hold all rows, each row plus an
 *   8-byte pointer ({@code init}, {@code grow}, lines 595-605, 824-840);</li>
 *   <li>{@link #size} equals {@code estimatedSize}, i.e. the {@code buildDataSize} metric of one task
 *   ({@code getTotalMemoryConsumption}, line 619).</li>
 * </ul>
 * The index depends on distinct keys, the page on rows; both are estimated from rows, which is an upper bound
 * when the build side has duplicate keys. Other key types use {@code BytesToBytesMap} with a page of up to
 * 64 MiB, which this estimate does not cover. Pure functions without Spark.
 */
final class HashBuildEstimate {

    private static final long MIN_INDEX_SLOTS = 128;
    private static final long FIRST_PAGE_WORDS = 1L << 17;
    private static final long POINTER_BYTES = 8;

    private HashBuildEstimate() {
    }

    /**
     * @param rows     rows of the build partition
     * @param rowBytes average {@code UnsafeRow} size of the build side
     * @return bytes of the index plus the page after the build
     */
    static long size(final long rows, final long rowBytes) {
        return indexBytes(rows) + pageBytes(rows, rowBytes);
    }

    /**
     * The table holds the old and the new array during its last growth: the index grows before it frees the
     * old one, and so does the page once it outgrew 1 MiB.
     * <p>
     * Not covered: the dense mode of {@code LongToUnsafeRowMap.optimize()} (lines 864-890) allocates
     * {@code (maxKey - minKey + 1) * 8} bytes while the index is alive, i.e. up to {@code size + index}. It runs
     * only when {@code maxKey - minKey < index length in longs} (or {@code < 1024}); under hash partitioning the keys
     * of one reducer span almost the whole key domain while the index holds about {@code 4 * rows} slots, so it
     * needs fewer than about 4-8 shuffle partitions (the project uses 50 in tests and 200 in the benchmark).
     */
    static long peak(final long rows, final long rowBytes) {
        final long page = pageBytes(rows, rowBytes);
        final long pageGrowth = page > FIRST_PAGE_WORDS * 8 ? page / 2 : 0;
        return size(rows, rowBytes) + Math.max(indexBytes(rows) / 2, pageGrowth);
    }

    /** Rows of one partition by its share of the stage bytes. */
    static long rowsOf(final long partitionBytes, final long stageBytes, final long stageRows) {
        if (stageBytes <= 0) {
            return stageRows;
        }
        return (long) Math.ceil(stageRows * (double) partitionBytes / stageBytes);
    }

    /** Average row size, rounded up. */
    static long rowBytesOf(final long dataSize, final long rowCount) {
        return rowCount <= 0 ? 0 : (dataSize + rowCount - 1) / rowCount;
    }

    static long indexBytes(final long rows) {
        long slots = MIN_INDEX_SLOTS;
        while (slots < 4 * rows) {
            slots *= 2;
        }
        return slots * 8;
    }

    static long pageBytes(final long rows, final long rowBytes) {
        final long neededWords = (rows * (rowBytes + POINTER_BYTES) + 7) / 8;
        long words = FIRST_PAGE_WORDS;
        while (words < neededWords) {
            words *= 2;
        }
        return words * 8;
    }
}
