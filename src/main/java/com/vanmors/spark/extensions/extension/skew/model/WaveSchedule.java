package com.vanmors.spark.extensions.extension.skew.model;

import java.util.Arrays;
import java.util.PriorityQueue;

/**
 * Время стадии как списочное планирование её задач на C ядрах, в единицах стоимости задач (прочитанные байты).
 * <p>
 * Допущения: время задачи пропорционально прочитанным ею байтам (вывод join, сортировка и запуск задачи
 * не учитываются); задачи стартуют в порядке индекса ({@code TaskSetManager.scala:224-231}), каждая на ядре,
 * которое освободится первым; локальность чтения не учитывается. Чистые функции без Spark ({@code WaveScheduleTest}).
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

    /**
     * Нижняя граница без симуляции: {@code max(sum / C, t_1, t_C + t_{C+1})} для стоимостей, отсортированных по
     * убыванию; последнее слагаемое (только когда задач больше, чем ядер) означает, что две из C + 1 самых больших
     * задач делят одно ядро.
     * <p>
     * Правилами не используется ({@code WaveSplitPolicy} симулирует через {@link #makespan}); оставлена как
     * граница в замкнутой форме для текста диссертации и проверяется только {@code WaveScheduleTest}.
     */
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
