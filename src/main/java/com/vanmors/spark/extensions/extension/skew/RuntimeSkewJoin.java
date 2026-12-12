package com.vanmors.spark.extensions.extension.skew;

import com.vanmors.spark.extensions.api.PhysicalRule;
import com.vanmors.spark.extensions.api.ScalaInterop;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.execution.SortExec;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.adaptive.AQEShuffleReadExec;
import org.apache.spark.sql.execution.adaptive.AQEShuffleReadExec$;
import org.apache.spark.sql.execution.exchange.ValidateRequirements;
import org.apache.spark.sql.execution.joins.SortMergeJoinExec;

/**
 * Prep-правило AQE: режет перекошенные партиции sort-merge join, когда обе стороны материализованы.
 * <p>
 * Шаги:
 * <ol>
 *   <li>найти join с готовой статистикой - {@link SkewJoinCandidate};</li>
 *   <li>решить для каждой партиции, резать ли и на какие куски - {@link SplitPolicy}
 *   ({@link CostSplitPolicy} - стратегия 1, {@link SparkSplitPolicy} - повтор штатного правила);</li>
 *   <li>собрать спецификации партиций обеих сторон - {@link SkewedPartitionSpecs};</li>
 *   <li>пересобрать join с {@code isSkewJoin = true} - здесь;</li>
 *   <li>проверить требования к распределению и при нарушении вернуть исходный план - здесь.</li>
 * </ol>
 * Настройки - {@link SkewJoinConf}. Join, уже помеченный {@code isSkewJoin} (например, штатным
 * {@code OptimizeSkewedJoin}), не трогается.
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
        final SparkPlan optimized = transformUp(plan, node -> optimizeJoin(node, settings));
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
    private static SparkPlan optimizeJoin(final SparkPlan node, final SkewJoinConf settings) {
        final SkewJoinCandidate join = SkewJoinCandidate.of(node);
        if (join == null) {
            return null;
        }
        final SplitPolicy policy = SplitPolicy.of(join, settings);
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
