package com.vanmors.spark.extensions.extension.skew;

import org.apache.spark.sql.catalyst.plans.Cross$;
import org.apache.spark.sql.catalyst.plans.Inner$;
import org.apache.spark.sql.catalyst.plans.JoinType;
import org.apache.spark.sql.catalyst.plans.LeftAnti$;
import org.apache.spark.sql.catalyst.plans.LeftOuter$;
import org.apache.spark.sql.catalyst.plans.LeftSemi$;
import org.apache.spark.sql.catalyst.plans.RightOuter$;
import org.apache.spark.sql.execution.SortExec;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.adaptive.ShuffleQueryStageExec;
import org.apache.spark.sql.execution.exchange.ENSURE_REQUIREMENTS$;
import org.apache.spark.sql.execution.joins.SortMergeJoinExec;

/**
 * Join, который можно резать: {@code SortMergeJoin(Sort(ShuffleQueryStage), Sort(ShuffleQueryStage))},
 * обе стадии материализованы, join ещё не помечен {@code isSkewJoin}. Тот же шаблон, что в
 * {@code OptimizeSkewedJoin.optimizeSkewJoin}.
 *
 * @param leftSizes  размеры партиций shuffle левой стороны, байт
 * @param rightSizes размеры партиций shuffle правой стороны, байт
 */
public record SkewJoinCandidate(SortMergeJoinExec join,
                                SortExec leftSort, ShuffleQueryStageExec left, long[] leftSizes,
                                SortExec rightSort, ShuffleQueryStageExec right, long[] rightSizes,
                                boolean canSplitLeft, boolean canSplitRight) {

    /**
     * @return кандидат или {@code null}, если узел не подходит
     */
    public static SkewJoinCandidate of(final SparkPlan node) {
        final SortMergeJoinExec smj = overReadyStages(node);
        return smj == null ? null : forStages(smj, stage(smj.left()), stage(smj.right()));
    }

    /** Join над готовыми стадиями, у которого тип join не позволяет резать ни одну сторону. */
    public static boolean unsplittableType(final SparkPlan node) {
        final SortMergeJoinExec smj = overReadyStages(node);
        return smj != null && !canSplitLeft(smj.joinType()) && !canSplitRight(smj.joinType());
    }

    /**
     * Кандидат по join и его стадиям без проверки шаблона и {@code isSkewJoin} (для тестов: в итоговом плане
     * между join и стадией уже стоит {@code AQEShuffleReadExec}).
     *
     * @return кандидат или {@code null}, если тип join не позволяет резать или число партиций сторон разное
     */
    public static SkewJoinCandidate forStages(final SortMergeJoinExec smj,
                                              final ShuffleQueryStageExec left, final ShuffleQueryStageExec right) {
        final boolean splitLeft = canSplitLeft(smj.joinType());
        final boolean splitRight = canSplitRight(smj.joinType());
        final long[] leftSizes = left.mapStats().get().bytesByPartitionId();
        final long[] rightSizes = right.mapStats().get().bytesByPartitionId();
        if ((!splitLeft && !splitRight) || leftSizes.length != rightSizes.length) {
            return null;
        }
        return new SkewJoinCandidate(smj, sort(smj.left()), left, leftSizes, sort(smj.right()), right, rightSizes,
                splitLeft, splitRight);
    }

    /** {@code SortMergeJoin(Sort(ShuffleQueryStage), Sort(ShuffleQueryStage))} без {@code isSkewJoin}, стадии готовы. */
    private static SortMergeJoinExec overReadyStages(final SparkPlan node) {
        if (node instanceof SortMergeJoinExec smj
                && !smj.isSkewJoin()
                && smj.left() instanceof SortExec ls && ls.child() instanceof ShuffleQueryStageExec left
                && smj.right() instanceof SortExec rs && rs.child() instanceof ShuffleQueryStageExec right
                && ready(left) && ready(right)) {
            return smj;
        }
        return null;
    }

    private static ShuffleQueryStageExec stage(final SparkPlan sort) {
        return (ShuffleQueryStageExec) ((SortExec) sort).child();
    }

    private static SortExec sort(final SparkPlan child) {
        return child instanceof SortExec sort ? sort : null;
    }

    public int numPartitions() {
        return leftSizes.length;
    }

    /** Как {@code ShuffleStage} в OptimizeSkewedJoin: статистика есть, shuffle вставлен самим Spark. */
    private static boolean ready(final ShuffleQueryStageExec stage) {
        return stage.isMaterialized()
                && stage.mapStats().isDefined()
                && stage.shuffle().shuffleOrigin() == ENSURE_REQUIREMENTS$.MODULE$;
    }

    /** Левую сторону можно резать, если каждая её строка ищет пару независимо от остальных. */
    public static boolean canSplitLeft(final JoinType t) {
        return t == Inner$.MODULE$ || t == Cross$.MODULE$ || t == LeftSemi$.MODULE$
                || t == LeftAnti$.MODULE$ || t == LeftOuter$.MODULE$;
    }

    public static boolean canSplitRight(final JoinType t) {
        return t == Inner$.MODULE$ || t == Cross$.MODULE$ || t == RightOuter$.MODULE$;
    }
}
