package com.vanmors.spark.extensions.extension.skew.model;

/**
 * Модель стратегии 1, время стадии join в байтах на ядро:
 * <pre>
 *   T(k) = max( (W + (k − 1)·R) / C ,  S / k + R )
 * </pre>
 * Вывод и допущения - {@code docs/strategy1-cost-model.md}.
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
