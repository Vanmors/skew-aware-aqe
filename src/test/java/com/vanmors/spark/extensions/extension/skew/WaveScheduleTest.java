package com.vanmors.spark.extensions.extension.skew;

import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * {@link WaveSchedule} on the numbers of the 10.12 hot key run, task costs in KiB: four coalesced groups
 * g1 = g2 = 4.41, g3 = 3.07, g4 = 3.78 MiB and the pieces of the hot partition (10.5 MiB / k + 53.9 KiB) between g3
 * and g4, on C = 6 cores.
 */
class WaveScheduleTest {

    private static final int CORES = 6;
    private static final double MIB = 1024;

    @Test
    void makespan_whenSevenTasksOnSixCores_secondWaveExtendsStage() {
        // Execution: k = 3, g4 waits for the core of g3
        double makespan = WaveSchedule.makespan(tasks(3), CORES);

        // Verification
        assertEquals(6.85, makespan / MIB, 0.01);
    }

    @Test
    void makespan_whenTasksFitCores_equalsLargestTask() {
        // Execution: k = 2, six tasks on six cores
        double makespan = WaveSchedule.makespan(tasks(2), CORES);

        // Verification
        assertEquals(5.30, makespan / MIB, 0.01);
    }

    @Test
    void lowerBound_whenMoreTasksThanCores_usesTwoTasksOfTopCPlusOne() {
        // Execution
        double bound = WaveSchedule.lowerBound(tasks(3), CORES);

        // Verification: t_6 + t_7 = 3.55 + 3.07
        assertEquals(6.62, bound / MIB, 0.01);
    }

    @Test
    void makespan_whenOneCore_equalsSum() {
        // Execution
        long[] costs = tasks(3);
        double makespan = WaveSchedule.makespan(costs, 1);

        // Verification
        assertEquals(Arrays.stream(costs).sum(), makespan, 0);
    }

    /** Tasks in launch order: g1 g2 g3, k pieces, g4. */
    private static long[] tasks(int k) {
        long piece = Math.round((10.5 / k) * MIB + 53.9);
        long[] costs = new long[4 + k];
        costs[0] = kib(4.41);
        costs[1] = kib(4.41);
        costs[2] = kib(3.07);
        for (int i = 0; i < k; i++) {
            costs[3 + i] = piece;
        }
        costs[3 + k] = kib(3.78);
        return costs;
    }

    private static long kib(double mib) {
        return Math.round(mib * MIB);
    }
}
