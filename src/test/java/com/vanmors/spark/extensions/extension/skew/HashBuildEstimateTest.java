package com.vanmors.spark.extensions.extension.skew;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Hash table estimate without Spark. Expected numbers are the measured {@code buildDataSize} and
 * {@code peakOnHeapExecutionMemory} of the strategy 2 spike (research.md §2.6): one long column, 16 B per row.
 */
class HashBuildEstimateTest {

    private static final long ROW_BYTES = 16;

    @Test
    void size_whenFewRows_isOneMiBPagePlusIndex() {
        // Execution: 100 000 users / 50 partitions
        long size = HashBuildEstimate.size(2000, ROW_BYTES);

        // Verification: index 8192 slots (64 KiB) + page 1 MiB
        assertEquals(1_114_112L, size);
    }

    @Test
    void size_whenSeries2Partition_isOneAndHalfMiB() {
        // Execution: 2 000 000 users / 200 partitions with the hot partition share of bytes
        long size = HashBuildEstimate.size(10_301, ROW_BYTES);

        // Verification: index 65 536 slots (512 KiB) + page 1 MiB
        assertEquals(1_572_864L, size);
    }

    @Test
    void size_whenRowsExceedFirstPage_pageDoubles() {
        // Execution: 50 000 rows x 24 B = 1 200 000 B > 1 MiB
        long size = HashBuildEstimate.size(50_000, ROW_BYTES);

        // Verification
        assertEquals(2L << 20, HashBuildEstimate.pageBytes(50_000, ROW_BYTES));
        assertEquals((2L << 20) + (2L << 20), size);
    }

    @Test
    void indexBytes_whenFourKeysPerSlotFitExactly_doesNotGrow() {
        // Execution: 2048 keys x 4 = 8192 slots, LongToUnsafeRowMap grows only when keys * 4 > slots
        long index = HashBuildEstimate.indexBytes(2048);

        // Verification
        assertEquals(8192L * 8, index);
    }

    @Test
    void peak_whenIndexGrew_addsHalfOfIndex() {
        // Execution
        long peak = HashBuildEstimate.peak(2000, ROW_BYTES);

        // Verification: the old 32 KiB index is alive while the new one is filled
        assertEquals(1_146_880L, peak);
    }

    @Test
    void rowsOf_whenPartitionIsShareOfStage_isProportional() {
        // Execution
        long rows = HashBuildEstimate.rowsOf(56_564, 10_982_377, 2_000_000);

        // Verification
        assertEquals(10_301L, rows);
        assertEquals(16L, HashBuildEstimate.rowBytesOf(1_600_000, 100_000));
    }
}
