package com.vanmors.spark.extensions.extension.skew.hybrid;

import com.vanmors.spark.extensions.extension.skew.JoinReadSpecs;
import org.apache.spark.sql.execution.CoalescedPartitionSpec;
import org.apache.spark.sql.execution.PartialReducerPartitionSpec;
import org.apache.spark.sql.execution.ShufflePartitionSpec;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Задачи skew sort-merge join, распределённые по веткам {@link HybridSkewJoin}.
 * <p>
 * Задача {@code p} join читает {@code left[p]} и {@code right[p]}. Она - кусок разрезанной партиции {@code j},
 * когда одна сторона читает {@code PartialReducerPartitionSpec(j, ...)}, а другая - всю партицию
 * {@code CoalescedPartitionSpec(j, j + 1)}. Куски принятой партиции уходят в hash join, который строит таблицу
 * по целой стороне; всё остальное, включая партиции, разрезанные с обеих сторон, остаётся в sort-merge join.
 * Порядок задач внутри каждой ветки сохраняется.
 *
 * @param sortMerge  задачи sort-merge join
 * @param buildRight куски партиций, разрезанных слева, таблица строится по правой стороне
 * @param buildLeft  куски партиций, разрезанных справа, таблица строится по левой стороне
 */
record HybridBranches(JoinReadSpecs sortMerge, JoinReadSpecs buildRight, JoinReadSpecs buildLeft) {

    boolean hasHashJoin() {
        return !buildRight.isEmpty() || !buildLeft.isEmpty();
    }

    /**
     * @param useHash решает один раз на разрезанную партицию, уходят ли её куски в hash join; партиция,
     *                разрезанная с обеих сторон, остаётся в sort-merge join при любом ответе
     */
    static HybridBranches of(final List<ShufflePartitionSpec> left, final List<ShufflePartitionSpec> right,
                             final Predicate<SplitPartition> useHash) {
        final SplitPartition[] tasks = new SplitPartition[left.size()];
        final Map<Integer, SplitPartition> partitions = new LinkedHashMap<>();
        for (int p = 0; p < tasks.length; p++) {
            tasks[p] = pieceOf(left.get(p), right.get(p));
            if (tasks[p] != null) {
                partitions.merge(tasks[p].reducer(), tasks[p], HybridBranches::merge);
            }
        }
        final Set<Integer> hashed = new HashSet<>();
        partitions.forEach((reducer, partition) -> {
            if (useHash.test(partition) && !partition.bothSides()) {
                hashed.add(reducer);
            }
        });

        final Collector sortMerge = new Collector();
        final Collector buildRight = new Collector();
        final Collector buildLeft = new Collector();
        for (int p = 0; p < tasks.length; p++) {
            final Collector target = tasks[p] == null || !hashed.contains(tasks[p].reducer()) ? sortMerge
                    : tasks[p].splitsLeft() ? buildRight : buildLeft;
            target.add(left.get(p), right.get(p));
        }
        return new HybridBranches(sortMerge.specs(), buildRight.specs(), buildLeft.specs());
    }

    /**
     * @return задача как {@link SplitPartition} из одного куска (размер куска берётся с левой стороны, когда
     *         обе стороны - куски) или {@code null}, когда обе стороны читают партицию целиком
     */
    private static SplitPartition pieceOf(final ShufflePartitionSpec l, final ShufflePartitionSpec r) {
        if (l instanceof PartialReducerPartitionSpec pl) {
            return new SplitPartition(pl.reducerIndex(), true, !isWhole(r, pl.reducerIndex()), 1, pl.dataSize());
        }
        if (r instanceof PartialReducerPartitionSpec pr) {
            return new SplitPartition(pr.reducerIndex(), !isWhole(l, pr.reducerIndex()), true, 1, pr.dataSize());
        }
        return null;
    }

    /** Спецификации задач одной ветки, пока они распределяются. */
    private static final class Collector {
        private final List<ShufflePartitionSpec> left = new ArrayList<>();
        private final List<ShufflePartitionSpec> right = new ArrayList<>();

        void add(final ShufflePartitionSpec l, final ShufflePartitionSpec r) {
            left.add(l);
            right.add(r);
        }

        JoinReadSpecs specs() {
            return new JoinReadSpecs(left, right);
        }
    }

    private static boolean isWhole(final ShufflePartitionSpec spec, final int reducer) {
        return spec instanceof CoalescedPartitionSpec c
                && c.startReducerIndex() == reducer && c.endReducerIndex() == reducer + 1;
    }

    private static SplitPartition merge(final SplitPartition a, final SplitPartition b) {
        return new SplitPartition(a.reducer(), a.splitsLeft() || b.splitsLeft(), a.splitsRight() || b.splitsRight(),
                a.pieces() + b.pieces(), Math.min(a.minPieceSize(), b.minPieceSize()));
    }
}
