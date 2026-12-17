package com.vanmors.spark.extensions.extension.skew.split;

import com.vanmors.spark.extensions.api.PhysicalRule;
import com.vanmors.spark.extensions.api.ScalaInterop;
import com.vanmors.spark.extensions.extension.skew.SkewJoinCandidate;
import com.vanmors.spark.extensions.extension.skew.SkewJoinConf;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.execution.SortExec;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.adaptive.AQEShuffleReadExec;
import org.apache.spark.sql.execution.adaptive.AQEShuffleReadExec$;
import org.apache.spark.sql.execution.exchange.ValidateRequirements;
import org.apache.spark.sql.execution.joins.SortMergeJoinExec;

/**
 * Prep-правило AQE, стратегия 1: режет перекошенные партиции sort-merge join, когда обе стороны материализованы.
 * Кандидат - {@link SkewJoinCandidate}, решение - {@link SplitPolicy}, спецификации - {@link SkewedPartitionSpecs};
 * при нарушении требований к распределению остаётся исходный план. Join с {@code isSkewJoin} не трогается.
 * Шаги решения - {@code docs/strategy-selection.md} §4.
 */
public class RuntimeSkewJoin extends PhysicalRule {

    private static final String LOG_TAG = "RuntimeSkewJoin";

    private final SparkSession session;

    public RuntimeSkewJoin(final SparkSession session) {
        this.session = session;
    }

    @Override
    public SparkPlan apply(final SparkPlan plan) {
        final SkewJoinConf settings = new SkewJoinConf(conf(), session, LOG_TAG);
        if (!settings.enabled()) {
            return plan;
        }
        final SparkPlan optimized = transformUp(plan, node -> optimizeJoin(node, plan, settings));
        if (optimized.fastEquals(plan)) {
            return plan;
        }
        if (!ValidateRequirements.validate(optimized)) {
            settings.log("новый план нарушает требования к распределению - откат к исходному");
            return plan;
        }
        return optimized;
    }

    /**
     * @return новый join или {@code null}, если узел не трогаем
     */
    private static SparkPlan optimizeJoin(final SparkPlan node, final SparkPlan plan, final SkewJoinConf settings) {
        final SkewJoinCandidate join = SkewJoinCandidate.of(node);
        if (join == null) {
            if (SkewJoinCandidate.unsplittableType(node)) {
                settings.log("SMJ %s: тип join не позволяет резать ни одну сторону", ((SortMergeJoinExec) node).joinType());
            }
            return null;
        }
        final SplitPolicy policy = SplitPolicy.of(join, settings, plan);
        final SkewedPartitionSpecs specs = SkewedPartitionSpecs.build(join, policy, settings);
        settings.log("SMJ %s, режим %s: %s; разрезано партиций: %d",
                join.join().joinType(), settings.mode(), policy.describe(), specs.splitPartitions());
        if (specs.splitPartitions() == 0) {
            return null;
        }
        return rewrite(join, specs);
    }

    /** Новые чтения shuffle под обеими сторонами; дети и флаг {@code isSkewJoin} меняются вместе. */
    private static SparkPlan rewrite(final SkewJoinCandidate c, final SkewedPartitionSpecs specs) {
        final AQEShuffleReadExec newLeft =
                AQEShuffleReadExec$.MODULE$.apply(c.left(), ScalaInterop.toScala(specs.left()));
        final AQEShuffleReadExec newRight =
                AQEShuffleReadExec$.MODULE$.apply(c.right(), ScalaInterop.toScala(specs.right()));
        final SortMergeJoinExec smj = c.join();
        return new SortMergeJoinExec(smj.leftKeys(), smj.rightKeys(), smj.joinType(), smj.condition(),
                withChild(c.leftSort(), newLeft),
                withChild(c.rightSort(), newRight),
                true);
    }

    private static SortExec withChild(final SortExec sort, final SparkPlan child) {
        return new SortExec(sort.sortOrder(), sort.global(), child, sort.testSpillFrequency());
    }
}
