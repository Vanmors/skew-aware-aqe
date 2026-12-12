package com.vanmors.spark.extensions.extension.skew.hybrid;

import com.vanmors.spark.extensions.extension.skew.Sizes;
import com.vanmors.spark.extensions.extension.skew.SkewJoinCandidate;
import com.vanmors.spark.extensions.extension.skew.SkewJoinConf;
import com.vanmors.spark.extensions.extension.skew.model.HashBuildEstimate;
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
 * Стратегия 2, аналог {@code CostSplitPolicy}: для одного skew SMJ и статистики его стадий решает по каждой
 * разрезанной партиции, соединяются ли её куски shuffled hash join, который строит таблицу по целой стороне, или
 * остаются в sort-merge join. Партиция уходит в hash join, когда:
 * <ul>
 *   <li>разрезана только одна сторона (у декартова произведения кусков нет маленькой стороны для таблицы);</li>
 *   <li>тип join позволяет резать потоковую сторону и строить таблицу по целой стороне ({@link #canHashPieces});</li>
 *   <li>{@code shuffledHashJoinFactor * R <= наименьший кусок}, как {@code muchSmaller} в планировании Spark;</li>
 *   <li>оценка пика хеш-таблицы ({@link HashBuildEstimate}) укладывается в {@code hashBuildMaxSize}:
 *   таблица не умеет сбрасываться на диск (spill).</li>
 * </ul>
 * Каждое решение печатается в журнал с причиной.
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

    /** Принимает решение и печатает его; таблица строится по неразрезанной стороне. */
    boolean useHash(final SplitPartition partition) {
        final Decision decision = decide(partition);
        settings.log("%s", decision.logLine());
        return decision.hash();
    }

    private Decision decide(final SplitPartition partition) {
        final int j = partition.reducer();
        final boolean buildRight = partition.splitsLeft();
        final long[] buildSizes = buildRight ? rightSizes : leftSizes;
        final long buildBytes = j < buildSizes.length ? buildSizes[j] : -1;
        final Optional<Decision> rejected = rejectWithoutStatistics(smj.joinType(), partition, buildBytes);
        if (rejected.isPresent()) {
            return rejected.get();
        }
        final String details = details(partition, buildBytes);
        final long factor = settings.hashJoinFactor();
        if (factor * buildBytes > partition.minPieceSize()) {
            return Decision.sortMerge(details, factor + " x other side > smallest piece");
        }
        final Optional<BuildTable> table = buildTable(buildRight ? right : left, buildBytes,
                buildRight ? rightTotal : leftTotal);
        if (table.isEmpty()) {
            return Decision.sortMerge(details, "no row count of the build stage");
        }
        final long limit = settings.hashBuildMaxSize();
        final String tableDetails = String.format(Locale.ROOT,
                "%s; build rows %d x %d B, table %s, peak %s (limit %s)", details, table.get().rows(),
                table.get().rowBytes(), Sizes.format(table.get().size()), Sizes.format(table.get().peak()),
                Sizes.format(limit));
        if (table.get().peak() > limit) {
            return Decision.sortMerge(tableDetails, "peak exceeds the limit");
        }
        return Decision.hashJoin(tableDetails);
    }

    /**
     * Проверки, которым не нужны ни статистика join, ни настройки.
     *
     * @param buildBytes размер партиции на стороне, по которой строится таблица, отрицательный без map-статистики
     */
    static Optional<Decision> rejectWithoutStatistics(final JoinType joinType, final SplitPartition partition,
                                                      final long buildBytes) {
        if (partition.bothSides()) {
            return Optional.of(Decision.sortMerge(
                    String.format(Locale.ROOT, "  partition %d split on both sides", partition.reducer()),
                    "no whole side to build"));
        }
        final boolean buildRight = partition.splitsLeft();
        if (buildBytes < 0) {
            return Optional.of(Decision.sortMerge(details(partition, buildBytes),
                    "no map statistics for the partition"));
        }
        if (!canHashPieces(joinType, buildRight)) {
            return Optional.of(Decision.sortMerge(details(partition, buildBytes), "join type " + joinType
                    + " cannot split the "
                    + (buildRight ? "left side and build the right" : "right side and build the left") + " side"));
        }
        return Optional.empty();
    }

    private static String details(final SplitPartition partition, final long buildBytes) {
        return String.format(Locale.ROOT, "  partition %d split on the %s into %d pieces (min %s), other side %s",
                partition.reducer(), partition.splitsLeft() ? "left" : "right", partition.pieces(),
                Sizes.format(partition.minPieceSize()), Sizes.format(buildBytes));
    }

    /**
     * @param hash    куски уходят в hash join
     * @param details партиция и числа, на которых основано решение, для журнала
     * @param reason  почему партиция остаётся в sort-merge join, {@code null} для hash join
     */
    record Decision(boolean hash, String details, String reason) {

        static Decision hashJoin(final String details) {
            return new Decision(true, details, null);
        }

        static Decision sortMerge(final String details, final String reason) {
            return new Decision(false, details, reason);
        }

        String logLine() {
            return hash ? details + " -> hash join" : details + " -> sort-merge join: " + reason;
        }
    }

    /** Хеш-таблица одной build-партиции, строки оцениваются по её доле в байтах стадии. */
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

    /**
     * Потоковую сторону можно резать для этого типа join ({@link SkewJoinCandidate#canSplitLeft},
     * {@link SkewJoinCandidate#canSplitRight}), а по другой стороне можно строить таблицу. Целая внешняя сторона,
     * построенная против каждого куска другой стороны, выдала бы свои строки без пары по разу на каждый кусок.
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
