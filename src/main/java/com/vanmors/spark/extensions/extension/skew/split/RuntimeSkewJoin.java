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
 * Prep-правило AQE: режет перекошенные партиции sort-merge join, когда обе стороны материализованы.
 * <p>
 * Шаги:
 * <ol>
 *   <li>найти join с готовой статистикой - {@link SkewJoinCandidate};</li>
 *   <li>решить для каждой партиции, резать ли и на какие куски - {@link SplitPolicy}
 *   ({@link CostSplitPolicy} - стратегия 1, {@link WaveSplitPolicy} - стратегия 1 с моделью волн,
 *   {@link SparkSplitPolicy} - повтор штатного правила);</li>
 *   <li>собрать спецификации партиций обеих сторон - {@link SkewedPartitionSpecs};</li>
 *   <li>пересобрать join с {@code isSkewJoin = true} - здесь;</li>
 *   <li>проверить требования к распределению и при нарушении вернуть исходный план - здесь.</li>
 * </ol>
 * Настройки - {@link SkewJoinConf}. Join, уже помеченный {@code isSkewJoin} (например, штатным
 * {@code OptimizeSkewedJoin}), не трогается.
 * <p>
 * Prep-фаза правила выбора стратегии (фаза стадии - в {@code HybridSkewJoin}), каждое решение печатается:
 * <ol>
 *   <li>тип join не позволяет резать ни одну сторону - ничего;</li>
 *   <li>S &lt; {@code minPartitionSize} или S ≤ медиана × factor - ничего (не выброс, не печатается);</li>
 *   <li>k* = 1 по модели времени ({@code bound} или {@code waves}) - ничего, «не узкое место»;</li>
 *   <li>k* ≥ 2 - стратегия 1, k* кусков;</li>
 *   <li>новый план не проходит {@code ValidateRequirements} - исходный план.</li>
 * </ol>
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
