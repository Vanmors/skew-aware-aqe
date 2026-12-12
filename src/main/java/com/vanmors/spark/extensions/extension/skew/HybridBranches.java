package com.vanmors.spark.extensions.extension.skew;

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
 * Tasks of a skew sort-merge join distributed between the branches of {@link HybridSkewJoin}.
 * <p>
 * Task {@code p} of the join reads {@code left[p]} and {@code right[p]}. It is a piece of the split partition
 * {@code j} when one side reads {@code PartialReducerPartitionSpec(j, ...)} and the other the whole partition
 * {@code CoalescedPartitionSpec(j, j + 1)}. Pieces of an accepted partition go to a hash join that builds the
 * whole side; everything else, including partitions split on both sides, stays in the sort-merge join.
 * The order of tasks inside each branch is kept.
 *
 * @param sortMerge  tasks of the sort-merge join
 * @param buildRight pieces of partitions split on the left, the right side is built
 * @param buildLeft  pieces of partitions split on the right, the left side is built
 */
record HybridBranches(JoinReadSpecs sortMerge, JoinReadSpecs buildRight, JoinReadSpecs buildLeft) {

    boolean hasHashJoin() {
        return !buildRight.isEmpty() || !buildLeft.isEmpty();
    }

    /**
     * @param useHash decides once per split partition whether its pieces go to the hash join; a partition split
     *                on both sides stays in the sort-merge join whatever it answers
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
     * @return the task as a one-piece {@link SplitPartition} (the piece size taken from the left side when both
     *         are pieces), or {@code null} when both sides read the whole partition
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

    /** Task specs of one branch while they are distributed. */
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
