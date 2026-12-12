package com.vanmors.spark.extensions.extension.skew.model;

/**
 * Модель стратегии 1: оценка времени стадии join при разрезании перекошенной партиции на k кусков
 * (в байтах на ядро - время пропорционально объёму данных):
 * <pre>
 *   T(k) = max( (W + (k − 1)·R) / C ,  S / k + R )
 * </pre>
 * <ul>
 *   <li>первое слагаемое - вся работа стадии вместе с k − 1 лишними копиями противоположной партиции,
 *   поделённая на ядра;</li>
 *   <li>второе - самая большая задача: кусок перекошенной партиции плюс копия противоположной.</li>
 * </ul>
 * Пока {@code S + R ≤ W / C}, лучшее k = 1: партиция не тормозит стадию, резать незачем.
 * Это нижняя граница: после склейки задач может стать больше C, и вторая волна задач продлит стадию; режим
 * {@code costModel = waves} считает это симуляцией ({@code WaveSplitPolicy}, {@link WaveSchedule}).
 * Чистые функции без Spark, проверяются отдельно ({@code CostModelTest}).
 */
public final class CostModel {

    /** Из k с почти одинаковым T(k) берётся меньшее: меньше кусков - меньше копий второй стороны. */
    public static final double TOLERANCE = 1.01;

    private CostModel() {
    }

    /**
     * @param size  S - размер перекошенной партиции
     * @param other R - размер противоположной партиции
     * @param work  W - сколько байт читает вся стадия join
     * @param cores C - число ядер
     * @param k     число кусков
     * @return T(k)
     */
    public static double stageTime(final long size, final long other, final long work, final int cores, final int k) {
        return Math.max((work + (k - 1) * (double) other) / cores, size / (double) k + other);
    }

    /**
     * @param maxK верхняя граница k (число map-задач)
     * @return k ∈ [1, maxK] с минимальным T(k), из почти равных - наименьшее; 1 - не резать
     */
    public static int bestSplits(final long size, final long other, final long work, final int cores, final int maxK) {
        double best = Double.MAX_VALUE;
        for (int k = 1; k <= maxK; k++) {
            best = Math.min(best, stageTime(size, other, work, cores, k));
        }
        for (int k = 1; k <= maxK; k++) {
            if (stageTime(size, other, work, cores, k) <= best * TOLERANCE) {
                return k;
            }
        }
        return 1;
    }
}
