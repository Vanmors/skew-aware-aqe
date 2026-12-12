package com.vanmors.spark.extensions.extension;

import com.vanmors.spark.extensions.api.ExtensionRegistry;
import com.vanmors.spark.extensions.api.JavaExtensions;
import com.vanmors.spark.extensions.api.PhysicalRule;
import com.vanmors.spark.extensions.extension.skew.HybridSkewJoin;
import com.vanmors.spark.extensions.extension.skew.RuntimeSkewJoin;
import org.apache.spark.sql.catalyst.rules.Rule;
import org.apache.spark.sql.execution.SparkPlan;

/**
 * Entry point for {@code spark.sql.extensions}: registers custom Catalyst rules.
 * <p>
 * {@code spark.vanmors.printStatistics=false} turns off {@link PrintStatisticsAQE}, e.g. in benchmarks.
 * The flag is read when the rule runs, not in the builder: builders are called while the session state is
 * being created, and touching {@code session.conf()} there recurses into that creation.
 */
public class SkewExtensions extends JavaExtensions {

    public static final String PRINT_STATISTICS = "spark.vanmors.printStatistics";

    @Override
    protected void register(ExtensionRegistry registry) {
        registry
                // AQE: runs before each query stage is created, after the built-in OptimizeSkewedJoin
                .queryStagePrepRule(RuntimeSkewJoin::new)
                .queryStagePrepRule(session -> new Switchable(new PrintStatisticsAQE(), PRINT_STATISTICS))
                // AQE: runs when a query stage is created, after CoalesceShufflePartitions glued the other partitions
                // around the pieces; off unless spark.vanmors.skewJoin.hashJoin.enabled=true
                .queryStageOptimizerRule(HybridSkewJoin::new);
    }

    /** Runs {@code delegate} only while the SQL conf flag {@code key} is true (default true). */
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
