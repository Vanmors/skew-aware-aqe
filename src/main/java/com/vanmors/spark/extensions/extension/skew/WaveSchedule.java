package com.vanmors.spark.extensions.extension.skew;

import java.util.Arrays;
import java.util.PriorityQueue;

/**
 * Stage time as list scheduling of its tasks on C cores, in the units of the task costs (bytes read).
 * <p>
 * Assumptions: the time of a task is proportional to the bytes it reads (join output, sorting and task start are
 * not counted); tasks start in the order of their index ({@code TaskSetManager.scala:224-231}), each one on the core
 * that frees up first; read locality is ignored. Pure functions without Spark ({@code WaveScheduleTest}).
 */
final class WaveSchedule {

    private WaveSchedule() {
    }

    /** @return the time when the last core finishes */
    static double makespan(final long[] taskCosts, final int cores) {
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
     * Lower bound without the simulation: {@code max(sum / C, t_1, t_C + t_{C+1})} for costs sorted in descending
     * order; the last term (only when there are more tasks than cores) says that two of the C + 1 largest tasks
     * share a core.
     * <p>
     * Not used by the rules ({@link WaveSplitPolicy} simulates with {@link #makespan}); kept as the closed-form
     * bound for the thesis text and checked only by {@code WaveScheduleTest}.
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
