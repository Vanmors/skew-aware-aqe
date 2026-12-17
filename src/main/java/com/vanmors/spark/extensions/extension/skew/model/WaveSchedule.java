package com.vanmors.spark.extensions.extension.skew.model;

import java.util.Arrays;
import java.util.PriorityQueue;

/**
 * Время стадии как списочное планирование задач на C ядрах, время задачи пропорционально прочитанным байтам.
 * Допущения - {@code docs/strategy1-cost-model.md}, шаг 5.
 */
public final class WaveSchedule {

    private WaveSchedule() {
    }

    /** @return момент, когда освобождается последнее ядро */
    public static double makespan(final long[] taskCosts, final int cores) {
        final PriorityQueue<Double> freeAt = new PriorityQueue<>();
        for (int c = 0; c < Math.max(cores, 1); c++) {
            freeAt.add(0.0);
        }
        double end = 0;
        for (final long cost : taskCosts) {
            final double finish = freeAt.poll() + cost;
            freeAt.add(finish);
            end = Math.max(end, finish);
        }
        return end;
    }

    /** Нижняя граница {@code max(sum / C, t_1, t_C + t_{C+1})}; правилами не используется, только для текста работы. */
    static double lowerBound(final long[] taskCosts, final int cores) {
        final long[] sorted = taskCosts.clone();
        Arrays.sort(sorted);
        final int n = sorted.length;
        if (n == 0) {
            return 0;
        }
        final double total = Arrays.stream(sorted).sum();
        double bound = Math.max(total / cores, sorted[n - 1]);
        if (n > cores) {
            bound = Math.max(bound, sorted[n - cores] + sorted[n - cores - 1]);
        }
        return bound;
    }
}
