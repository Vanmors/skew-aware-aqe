package com.vanmors.spark.extensions.extension;

import com.vanmors.spark.extensions.api.ExtensionRegistry;
import com.vanmors.spark.extensions.api.JavaExtensions;
import com.vanmors.spark.extensions.api.PhysicalRule;
import com.vanmors.spark.extensions.extension.skew.hybrid.HybridSkewJoin;
import com.vanmors.spark.extensions.extension.skew.split.RuntimeSkewJoin;
import org.apache.spark.sql.catalyst.rules.Rule;
import org.apache.spark.sql.execution.SparkPlan;

/**
 * Точка входа для {@code spark.sql.extensions}: регистрирует собственные правила Catalyst.
 * <p>
 * {@code spark.vanmors.printStatistics=false} выключает {@link PrintStatisticsAQE}, например в бенчмарках.
 * Флаг читается при выполнении правила, а не в builder: builder вызываются во время создания состояния
 * сессии, и обращение к {@code session.conf()} там рекурсивно запускает это создание снова.
 */
public class SkewExtensions extends JavaExtensions {

    public static final String PRINT_STATISTICS = "spark.vanmors.printStatistics";

    @Override
    protected void register(ExtensionRegistry registry) {
        registry
                // AQE: выполняется перед созданием каждой стадии запроса, после штатного OptimizeSkewedJoin
                .queryStagePrepRule(RuntimeSkewJoin::new)
                .queryStagePrepRule(session -> new Switchable(new PrintStatisticsAQE(), PRINT_STATISTICS))
                // AQE: выполняется при создании стадии запроса, после того как CoalesceShufflePartitions склеил
                // остальные партиции вокруг кусков; выключено, если не задано spark.vanmors.skewJoin.hashJoin.enabled=true
                .queryStageOptimizerRule(HybridSkewJoin::new);
    }

    /** Выполняет {@code delegate}, только пока флаг SQL conf {@code key} равен true (по умолчанию true). */
    private static final class Switchable extends PhysicalRule {
        private final Rule<SparkPlan> delegate;
        private final String key;

        Switchable(Rule<SparkPlan> delegate, String key) {
            this.delegate = delegate;
            this.key = key;
        }

        @Override
        public SparkPlan apply(SparkPlan plan) {
            return Boolean.parseBoolean(conf().getConfString(key, "true")) ? delegate.apply(plan) : plan;
        }
    }
}
