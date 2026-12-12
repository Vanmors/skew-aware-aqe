package com.vanmors.spark.extensions.extension.skew.model;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Оценка хеш-таблицы без Spark. Ожидаемые числа - измеренные {@code buildDataSize} и
 * {@code peakOnHeapExecutionMemory} пробного прогона стратегии 2 (research.md §2.6): одна колонка long, 16 B на строку.
 */
class HashBuildEstimateTest {

    private static final long ROW_BYTES = 16;

    @Test
    void size_whenFewRows_isOneMiBPagePlusIndex() {
        // Execution: 100 000 пользователей / 50 партиций
        long size = HashBuildEstimate.size(2000, ROW_BYTES);

        // Verification: индекс 8192 слота (64 KiB) + страница 1 MiB
        assertEquals(1_114_112L, size);
    }

    @Test
    void size_whenSeries2Partition_isOneAndHalfMiB() {
        // Execution: 2 000 000 пользователей / 200 партиций с долей байт горячей партиции
        long size = HashBuildEstimate.size(10_301, ROW_BYTES);

        // Verification: индекс 65 536 слотов (512 KiB) + страница 1 MiB
        assertEquals(1_572_864L, size);
    }

    @Test
    void size_whenRowsExceedFirstPage_pageDoubles() {
        // Execution: 50 000 строк x 24 B = 1 200 000 B > 1 MiB
        long size = HashBuildEstimate.size(50_000, ROW_BYTES);

        // Verification
        assertEquals(2L << 20, HashBuildEstimate.pageBytes(50_000, ROW_BYTES));
        assertEquals((2L << 20) + (2L << 20), size);
    }

    @Test
    void indexBytes_whenFourKeysPerSlotFitExactly_doesNotGrow() {
        // Execution: 2048 ключей x 4 = 8192 слота, LongToUnsafeRowMap растёт, только когда keys * 4 > slots
        long index = HashBuildEstimate.indexBytes(2048);

        // Verification
        assertEquals(8192L * 8, index);
    }

    @Test
    void peak_whenIndexGrew_addsHalfOfIndex() {
        // Execution
        long peak = HashBuildEstimate.peak(2000, ROW_BYTES);

        // Verification: старый индекс 32 KiB жив, пока заполняется новый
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
