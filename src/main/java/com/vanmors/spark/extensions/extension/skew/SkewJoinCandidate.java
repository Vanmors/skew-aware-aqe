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
record SkewJoinCandidate(SortMergeJoinExec join,
                         SortExec leftSort, ShuffleQueryStageExec left, long[] leftSizes,
                         SortExec rightSort, ShuffleQueryStageExec right, long[] rightSizes,
                         boolean canSplitLeft, boolean canSplitRight) {

    /**
     * @return кандидат или {@code null}, если узел не подходит
     */
    static SkewJoinCandidate of(final SparkPlan node) {
        if (!(node instanceof SortMergeJoinExec smj
                && !smj.isSkewJoin()
                && smj.left() instanceof SortExec ls && ls.child() instanceof ShuffleQueryStageExec left
                && smj.right() instanceof SortExec rs && rs.child() instanceof ShuffleQueryStageExec right
                && ready(left) && ready(right))) {
            return null;
        }
        final boolean splitLeft = canSplitLeft(smj.joinType());
        final boolean splitRight = canSplitRight(smj.joinType());
        final long[] leftSizes = left.mapStats().get().bytesByPartitionId();
        final long[] rightSizes = right.mapStats().get().bytesByPartitionId();
        if ((!splitLeft && !splitRight) || leftSizes.length != rightSizes.length) {
            return null;
        }
        return new SkewJoinCandidate(smj, ls, left, leftSizes, rs, right, rightSizes, splitLeft, splitRight);
    }

    int numPartitions() {
        return leftSizes.length;
    }

    /** Как {@code ShuffleStage} в OptimizeSkewedJoin: статистика есть, shuffle вставлен самим Spark. */
    private static boolean ready(final ShuffleQueryStageExec stage) {
        return stage.isMaterialized()
                && stage.mapStats().isDefined()
                && stage.shuffle().shuffleOrigin() == ENSURE_REQUIREMENTS$.MODULE$;
    }

    /** Левую сторону можно резать, если каждая её строка ищет пару независимо от остальных. */
    static boolean canSplitLeft(final JoinType t) {
        return t == Inner$.MODULE$ || t == Cross$.MODULE$ || t == LeftSemi$.MODULE$
                || t == LeftAnti$.MODULE$ || t == LeftOuter$.MODULE$;
    }

    static boolean canSplitRight(final JoinType t) {
        return t == Inner$.MODULE$ || t == Cross$.MODULE$ || t == RightOuter$.MODULE$;
    }
}
