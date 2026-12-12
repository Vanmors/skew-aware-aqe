package com.vanmors.spark.extensions.extension.skew;

import org.apache.spark.sql.catalyst.plans.ExistenceJoin;
import org.apache.spark.sql.catalyst.plans.FullOuter$;
import org.apache.spark.sql.catalyst.plans.InnerLike;
import org.apache.spark.sql.catalyst.plans.JoinType;
import org.apache.spark.sql.catalyst.plans.LeftAnti$;
import org.apache.spark.sql.catalyst.plans.LeftOuter$;
import org.apache.spark.sql.catalyst.plans.LeftSemi$;
import org.apache.spark.sql.catalyst.plans.LeftSingle$;
import org.apache.spark.sql.catalyst.plans.RightOuter$;
import org.apache.spark.sql.catalyst.plans.logical.Statistics;
import org.apache.spark.sql.execution.adaptive.ShuffleQueryStageExec;
import org.apache.spark.sql.execution.joins.SortMergeJoinExec;

import java.util.Arrays;
import java.util.Locale;
import java.util.Optional;

/**
 * Strategy 2, the counterpart of {@link CostSplitPolicy}: for one skew SMJ and the statistics of its stages, decides
 * per split partition whether its pieces are joined by a shuffled hash join that builds the whole side, or stay in
 * the sort-merge join. A partition goes to the hash join when:
 * <ul>
 *   <li>only one side is split (a cartesian product of pieces has no small side to build);</li>
 *   <li>the join type allows splitting the streamed side and building the whole side ({@link #canHashPieces});</li>
 *   <li>{@code shuffledHashJoinFactor * R <= smallest piece}, as {@code muchSmaller} in Spark planning;</li>
 *   <li>the estimated peak of the hash table ({@link HashBuildEstimate}) fits {@code hashBuildMaxSize}:
 *   the table cannot spill.</li>
 * </ul>
 * Every decision is logged with its reason.
 */
final class HashJoinPolicy {

    private final SortMergeJoinExec smj;
    private final ShuffleQueryStageExec left;
    private final ShuffleQueryStageExec right;
    private final SkewJoinConf settings;
    private final long[] leftSizes;
    private final long[] rightSizes;
    private final long leftTotal;
    private final long rightTotal;

    HashJoinPolicy(final SortMergeJoinExec smj, final ShuffleQueryStageExec left, final ShuffleQueryStageExec right,
                   final SkewJoinConf settings) {
        this.smj = smj;
        this.left = left;
        this.right = right;
        this.settings = settings;
        this.leftSizes = left.mapStats().get().bytesByPartitionId();
        this.rightSizes = right.mapStats().get().bytesByPartitionId();
        this.leftTotal = Arrays.stream(leftSizes).sum();
        this.rightTotal = Arrays.stream(rightSizes).sum();
    }

    /** The side that is not split is built. */
    boolean useHash(final SplitPartition partition) {
        final int j = partition.reducer();
        if (partition.bothSides()) {
            return reject(String.format(Locale.ROOT, "  partition %d split on both sides", j),
                    "no whole side to build");
        }
        final boolean buildRight = partition.splitsLeft();
        final long[] buildSizes = buildRight ? rightSizes : leftSizes;
        final long buildBytes = j < buildSizes.length ? buildSizes[j] : -1;
        final String logPrefix = String.format(Locale.ROOT,
                "  partition %d split on the %s into %d pieces (min %s), other side %s",
                j, buildRight ? "left" : "right", partition.pieces(), Sizes.format(partition.minPieceSize()),
                Sizes.format(buildBytes));

        if (buildBytes < 0) {
            return reject(logPrefix, "no map statistics for the partition");
        }
        if (!canHashPieces(smj.joinType(), buildRight)) {
            return reject(logPrefix, "join type " + smj.joinType() + " cannot split the "
                    + (buildRight ? "left side and build the right" : "right side and build the left") + " side");
        }
        final long factor = settings.hashJoinFactor();
        if (factor * buildBytes > partition.minPieceSize()) {
            return reject(logPrefix, factor + " x other side > smallest piece");
        }
        final Optional<BuildTable> table = buildTable(buildRight ? right : left, buildBytes,
                buildRight ? rightTotal : leftTotal);
        if (table.isEmpty()) {
            return reject(logPrefix, "no row count of the build stage");
        }
        final long limit = settings.hashBuildMaxSize();
        final String logLine = String.format(Locale.ROOT, "%s; build rows %d x %d B, table %s, peak %s (limit %s)",
                logPrefix, table.get().rows(), table.get().rowBytes(), Sizes.format(table.get().size()),
                Sizes.format(table.get().peak()), Sizes.format(limit));
        if (table.get().peak() > limit) {
            return reject(logLine, "peak exceeds the limit");
        }
        settings.log("%s -> hash join", logLine);
        return true;
    }

    /** The hash table of one build partition, rows estimated by its share of the stage bytes. */
    private static Optional<BuildTable> buildTable(final ShuffleQueryStageExec stage, final long partitionBytes,
                                                   final long stageBytes) {
        final Statistics stats = stage.getRuntimeStatistics();
        if (stats.rowCount().isEmpty() || stats.rowCount().get().longValue() <= 0) {
            return Optional.empty();
        }
        final long stageRows = stats.rowCount().get().longValue();
        return Optional.of(new BuildTable(HashBuildEstimate.rowsOf(partitionBytes, stageBytes, stageRows),
                HashBuildEstimate.rowBytesOf(stats.sizeInBytes().longValue(), stageRows)));
    }

    private record BuildTable(long rows, long rowBytes) {

        long size() {
            return HashBuildEstimate.size(rows, rowBytes);
        }

        long peak() {
            return HashBuildEstimate.peak(rows, rowBytes);
        }
    }

    private boolean reject(final String logPrefix, final String reason) {
        settings.log("%s -> sort-merge join: %s", logPrefix, reason);
        return false;
    }

    /**
     * The streamed side may be split for the join type ({@link SkewJoinCandidate#canSplitLeft},
     * {@link SkewJoinCandidate#canSplitRight}) and the other side may be built. A whole outer side built against
     * every piece of the other side would emit its unmatched rows once per piece.
     */
    static boolean canHashPieces(final JoinType t, final boolean buildRight) {
        return buildRight
                ? SkewJoinCandidate.canSplitLeft(t) && canBuildRight(t)
                : SkewJoinCandidate.canSplitRight(t) && canBuildLeft(t);
    }

    /** {@code JoinSelectionHelper.canBuildShuffledHashJoinLeft} ({@code joins.scala:391-396}). */
    private static boolean canBuildLeft(final JoinType t) {
        return t instanceof InnerLike || t == LeftOuter$.MODULE$ || t == FullOuter$.MODULE$
                || t == RightOuter$.MODULE$;
    }

    /** {@code JoinSelectionHelper.canBuildShuffledHashJoinRight} ({@code joins.scala:398-404}). */
    private static boolean canBuildRight(final JoinType t) {
        return t instanceof InnerLike || t == LeftOuter$.MODULE$ || t == LeftSingle$.MODULE$
                || t == FullOuter$.MODULE$ || t == RightOuter$.MODULE$ || t == LeftSemi$.MODULE$
                || t == LeftAnti$.MODULE$ || t instanceof ExistenceJoin;
    }
}
