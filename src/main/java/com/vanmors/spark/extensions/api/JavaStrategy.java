package com.vanmors.spark.extensions.api;

import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.SparkStrategy;
import scala.collection.immutable.Seq;

import java.util.List;

/**
 * Base class for planner strategies: turns one logical node into physical alternatives.
 * <p>
 * Extension strategies are consulted before the built-in ones. The planner takes the first
 * strategy that returns a non-empty list, so return an empty list for nodes you don't handle.
 * Children you don't plan yourself are delegated back to the planner with {@link #planLater}.
 */
public abstract class JavaStrategy extends SparkStrategy {

    /**
     * @return physical plans for {@code plan}, or an empty list if this strategy doesn't handle it
     */
    protected abstract List<SparkPlan> planNode(LogicalPlan plan);

    @Override
    public final Seq<SparkPlan> apply(LogicalPlan plan) {
        List<SparkPlan> planned = planNode(plan);
        return ScalaInterop.toScala(planned != null ? planned : List.of());
    }
}
