package com.vanmors.spark.extensions.api;

import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.catalyst.rules.Rule;

import java.util.function.Function;

/**
 * Base class for logical plan rules (analyzer, optimizer, pre-CBO).
 * <p>
 * Subclasses override {@link #apply(LogicalPlan)} and use the helpers below. In every helper the
 * rewrite function returns the replacement node, or {@code null} to keep the node unchanged.
 * <p>
 * Optimizer rules run in a fixed-point batch, so a rule must be idempotent: applied to its own
 * output it must return an equal plan, otherwise the batch spins until its iteration limit.
 */
public abstract class LogicalRule extends Rule<LogicalPlan> {

    /**
     * Rewrites plan nodes bottom-up: children first, then the parent.
     */
    protected static LogicalPlan transformUp(LogicalPlan plan, Function<LogicalPlan, LogicalPlan> rewrite) {
        return plan.transformUp(ScalaInterop.partial(rewrite));
    }

    /**
     * Rewrites plan nodes top-down: the parent first, then the children of the result.
     */
    protected static LogicalPlan transformDown(LogicalPlan plan, Function<LogicalPlan, LogicalPlan> rewrite) {
        return plan.transformDown(ScalaInterop.partial(rewrite));
    }

    /**
     * Rewrites expressions of every node in the plan (top-down inside each expression tree).
     */
    protected static LogicalPlan transformAllExpressions(LogicalPlan plan, Function<Expression, Expression> rewrite) {
        return plan.transformAllExpressions(ScalaInterop.partial(rewrite));
    }

    /**
     * Analyzer-safe variant of {@link #transformUp}: skips subtrees that are already analyzed.
     * Use it in resolution rules.
     */
    protected static LogicalPlan resolveOperatorsUp(LogicalPlan plan, Function<LogicalPlan, LogicalPlan> rewrite) {
        return plan.resolveOperatorsUp(ScalaInterop.partial(rewrite));
    }
}
