package com.vanmors.spark.extensions.extension.skew;

import com.vanmors.spark.extensions.extension.skew.CostSplitPolicy.Outlier;
import org.apache.spark.sql.execution.ShufflePartitionSpec;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Strategy 1 with the wave model ({@code costModel = waves}): the number of pieces minimizes the stage time of the
 * tasks Spark will actually run after coalescing, not the lower bound of {@link CostModel}.
 * <p>
 * For every outlier (the same filter and side as {@link CostSplitPolicy}), greedily in partition order with the
 * decisions taken so far, and for every k from 1 to {@link #maxPieces}:
 * <ol>
 *   <li>pieces of target {@code ⌈S / k⌉} ({@code createSkewPartitionSpecs}); the same set of pieces as for a smaller
 *   k is skipped;</li>
 *   <li>the tasks after coalescing ({@link CoalescePrediction}) and their bytes;</li>
 *   <li>the stage time {@link WaveSchedule#makespan} on {@code cores} (C of the model).</li>
 * </ol>
 * The smallest k within {@code CostModel.TOLERANCE} of the best time is taken. Used only when the join is alone in
 * its coalesce group.
 * <p>
 * Cost on the driver, no Spark jobs: for each candidate k one {@code createSkewPartitionSpecs} pass over the map
 * tasks and one coalescing pass over the partitions and pieces, i.e. O(K x (partitions + map tasks)) per outlier,
 * where K is the number of candidates. Without a limit K would be the number of map tasks, which is quadratic in
 * them (about 10^8 steps per outlier for 10 000 map tasks and 10 000 partitions, repeated on every re-optimization),
 * so K is capped by {@link #maxPieces}.
 */
final class WaveSplitPolicy implements SplitPolicy {

    /** Candidate pieces per core, see {@link #maxPieces}. */
    private static final int PIECES_PER_CORE = 2;

    private final SkewJoinCandidate join;
    private final SkewJoinConf conf;
    private final CostSplitPolicy bound;
    private final Map<Integer, SplitDecision> decisions = new HashMap<>();
    private final Map<Integer, List<ShufflePartitionSpec>> leftPieces = new HashMap<>();
    private final Map<Integer, List<ShufflePartitionSpec>> rightPieces = new HashMap<>();
    private final List<String> notes = new ArrayList<>();
    private final int predictedTasks;

    WaveSplitPolicy(final SkewJoinCandidate join, final SkewJoinConf conf) {
        this.join = join;
        this.conf = conf;
        this.bound = new CostSplitPolicy(join, conf);
        for (int i = 0; i < join.numPartitions(); i++) {
            final Outlier outlier = bound.outlier(i);
            if (outlier != null) {
                choose(outlier);
            }
        }
        this.predictedTasks = tasks().size();
    }

    @Override
    public SplitDecision decide(final int partition) {
        return decisions.getOrDefault(partition, SplitDecision.NONE);
    }

    @Override
    public String describe() {
        return String.format(Locale.ROOT, "W = %s, C = %d, W/C = %s, модель waves: задач после склейки %d%s",
                Sizes.format(bound.work()), bound.cores(), Sizes.format(bound.work() / bound.cores()),
                predictedTasks, notes.isEmpty() ? "" : "; " + String.join("; ", notes));
    }

    /** Tasks of the join stage after coalescing with the decisions taken. */
    int predictedTasks() {
        return predictedTasks;
    }

    /**
     * The largest k evaluated: {@code min(map tasks, max(PIECES_PER_CORE x C, k of the bound model))}.
     * <p>
     * Why {@code 2C} is enough: the stage time is at least {@code W / C} for any k and list scheduling finishes no
     * later than {@code W / C + t_max} (Graham). With k = 2C the pieces of the outlier are at most {@code S / 2C}, so
     * a larger k can win at most the largest task at k = 2C (a piece or an untouched task), while every extra piece
     * reads the other side R once more and grows W. The k of the bound model is always evaluated, so the log line
     * compares both models on a candidate that was actually simulated. This is a heuristic limit, not an exact
     * optimum.
     */
    private int maxPieces(final Outlier outlier) {
        return Math.min(outlier.mappers(), Math.max(PIECES_PER_CORE * bound.cores(), bound.boundSplits(outlier)));
    }

    private void choose(final Outlier outlier) {
        final int i = outlier.partition();
        final Map<Integer, List<ShufflePartitionSpec>> side = outlier.left() ? leftPieces : rightPieces;
        final List<Candidate> options = new ArrayList<>();
        List<ShufflePartitionSpec> previous = null;
        final int maxK = maxPieces(outlier);
        for (int k = 1; k <= maxK; k++) {
            final List<ShufflePartitionSpec> pieces = k == 1 ? null : SkewedPartitionSpecs.split(
                    outlier.left() ? join.left() : join.right(), i, (outlier.size() + k - 1) / k);
            if (k > 1 && (pieces == null || pieces.equals(previous))) {
                continue;
            }
            previous = pieces;
            put(side, i, pieces);
            final JoinReadSpecs tasks = tasks();
            options.add(new Candidate(k, pieces, tasks.size(),
                    WaveSchedule.makespan(CoalescePrediction.costs(tasks, join.leftSizes(), join.rightSizes()),
                            bound.cores())));
        }
        final double best = options.stream().mapToDouble(Candidate::time).min().orElse(0);
        final Candidate chosen = options.stream().filter(o -> o.time() <= best * CostModel.TOLERANCE)
                .findFirst().orElse(options.get(0));
        put(side, i, chosen.pieces());
        if (chosen.k() > 1) {
            decisions.put(i, CostSplitPolicy.decision(outlier, chosen.k()));
        }
        notes.add(String.format(Locale.ROOT, "партиция %d: k = %d, задач %d, T_w = %s (T_w(1) = %s), bound выбрал бы k = %d",
                i, chosen.k(), chosen.tasks(), Sizes.format((long) chosen.time()),
                Sizes.format((long) options.get(0).time()), bound.boundSplits(outlier)));
    }

    private JoinReadSpecs tasks() {
        final JoinReadSpecs specs = SkewedPartitionSpecs.expand(join, leftPieces::get, rightPieces::get);
        return CoalescePrediction.tasks(join.left(), join.right(), specs, conf);
    }

    private static void put(final Map<Integer, List<ShufflePartitionSpec>> side, final int partition,
                            final List<ShufflePartitionSpec> pieces) {
        if (pieces == null) {
            side.remove(partition);
        } else {
            side.put(partition, pieces);
        }
    }

    /** A candidate k: its pieces ({@code null} - whole partition), tasks after coalescing and the stage time. */
    private record Candidate(int k, List<ShufflePartitionSpec> pieces, int tasks, double time) {
    }
}
