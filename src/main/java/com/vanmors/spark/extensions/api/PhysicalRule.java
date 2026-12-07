package com.vanmors.spark.extensions.api;

import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.catalyst.rules.Rule;
import org.apache.spark.sql.execution.SparkPlan;

import java.util.function.Function;

/**
 * Base class for physical plan rules ({@code Rule<SparkPlan>}).
 * <p>
 * Subclasses override {@link #apply(SparkPlan)} and use the helpers below. The rewrite function
 * returns the replacement node, or {@code null} to keep the node unchanged.
 * <p>
 * Physical rules run once, after exchanges and sorts were inserted, so a rewrite must keep the
 * node's {@code output}, and must not weaken its {@code outputPartitioning}/{@code outputOrdering}.
 */
public abstract class PhysicalRule extends Rule<SparkPlan> {

    protected static SparkPlan transformUp(SparkPlan plan, Function<SparkPlan, SparkPlan> rewrite) {
        return plan.transformUp(ScalaInterop.partial(rewrite));
    }

    protected static SparkPlan transformDown(SparkPlan plan, Function<SparkPlan, SparkPlan> rewrite) {
        return plan.transformDown(ScalaInterop.partial(rewrite));
    }

    protected static SparkPlan transformAllExpressions(SparkPlan plan, Function<Expression, Expression> rewrite) {
        return plan.transformAllExpressions(ScalaInterop.partial(rewrite));
    }
}
