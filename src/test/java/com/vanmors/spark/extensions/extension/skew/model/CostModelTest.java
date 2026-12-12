package com.vanmors.spark.extensions.extension.skew.model;

import com.vanmors.spark.extensions.extension.skew.Sizes;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Модель стратегии 1 без Spark. Размеры из замеров (skew-join-measurements.md): ключ 42 - 80% строк.
 */
class CostModelTest {

    // Статистика AQE из замеров: transactions и users, 200 партиций
    private static final long SKEWED = 8_247_264L;
    private static final long OPPOSITE = 56_564L;
    private static final long WORK = 12_976_718L + 10_982_377L;

    @Test
    void bestSplits_whenPartitionExceedsCoreShare_splitsUntilCoreShare() {
        // Execution: 6 ядер, доля ядра ≈ 4 МБ, партиция 8,2 МБ
        int k = CostModel.bestSplits(SKEWED, OPPOSITE, WORK, 6, 16);

        // Verification: 3 куска по ~2,7 МБ - уже меньше доли ядра; Spark с advisory 1MB режет на 8
        assertEquals(3, k);
    }

    @Test
    void bestSplits_whenPartitionBelowCoreShare_doesNotSplit() {
        // Execution: 2 ядра, доля ядра ≈ 12 МБ больше партиции 8,2 МБ
        int k = CostModel.bestSplits(SKEWED, OPPOSITE, WORK, 2, 16);

        // Verification: серия 1 замеров - на 2 ядрах разрезание не ускоряло стадию
        assertEquals(1, k);
    }

    @Test
    void bestSplits_whenOppositePartitionIsLarge_accountsForReplication() {
        // Execution: C = 32, W = 100 ГБ, S = 10 ГБ; R = 1 ГБ («многие-ко-многим») и R = 1 МБ
        int heavyOpposite = CostModel.bestSplits(10_000_000_000L, 1_000_000_000L, 100_000_000_000L, 32, 1000);
        int lightOpposite = CostModel.bestSplits(10_000_000_000L, 1_000_000L, 100_000_000_000L, 32, 1000);

        // Verification: Spark (кусок ≈ 450 МБ) дал бы ≈ 22 куска и +21 ГБ чтения; модель - 5 и 4
        assertEquals(5, heavyOpposite);
        assertEquals(4, lightOpposite);
    }

    @Test
    void bestSplits_whenFewMappers_isLimitedByMappers() {
        // Execution: map-задач всего 2
        int k = CostModel.bestSplits(SKEWED, OPPOSITE, WORK, 6, 2);

        // Verification: мельче диапазона map-выходов не разрезать
        assertEquals(2, k);
    }

    @Test
    void median_whenEvenLength_matchesSparkUtilsMedian() {
        // Execution
        long median = Sizes.median(new long[]{0, 10, 30, 20});

        // Verification: (10 + 20) / 2, как Utils.median
        assertEquals(15, median);
    }
}
