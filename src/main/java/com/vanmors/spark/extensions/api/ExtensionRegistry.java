package com.vanmors.spark.extensions.api;

import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.SparkSessionExtensions;
import org.apache.spark.sql.catalyst.FunctionIdentifier;
import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.catalyst.expressions.ExpressionInfo;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.catalyst.rules.Rule;
import org.apache.spark.sql.execution.ColumnarRule;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.SparkStrategy;
import scala.Function1;
import scala.Tuple3;
import scala.runtime.BoxedUnit;

import java.util.List;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Java-friendly facade over {@link SparkSessionExtensions}.
 * <p>
 * Each builder receives the {@link SparkSession} the rule is built for and is called once per
 * session state, so rules may keep a reference to the session (e.g. to read its conf).
 * Methods are listed in the order the stages run in a query.
 */
public final class ExtensionRegistry {
    private final SparkSessionExtensions extensions;

    ExtensionRegistry(SparkSessionExtensions extensions) {
        this.extensions = extensions;
    }

    /**
     * Registers a SQL function. The builder receives the (possibly unresolved) argument expressions.
     */
    public ExtensionRegistry function(String name, String usage, Function<List<Expression>, Expression> builder) {
        ExpressionInfo info = new ExpressionInfo(builder.getClass().getName(), null, name, usage, "");
        Function1<scala.collection.immutable.Seq<Expression>, Expression> scalaBuilder =
                args -> builder.apply(ScalaInterop.toJava(args));
        extensions.injectFunction(new Tuple3<>(FunctionIdentifier.apply(name), info, scalaBuilder));
        return this;
    }

    /**
     * Analyzer rule, runs in the fixed-point resolution batch together with the built-in ones.
     */
    public ExtensionRegistry resolutionRule(Function<SparkSession, Rule<LogicalPlan>> builder) {
        extensions.injectResolutionRule(builder::apply);
        return this;
    }

    /**
     * Analyzer rule, runs once after resolution finished.
     */
    public ExtensionRegistry postHocResolutionRule(Function<SparkSession, Rule<LogicalPlan>> builder) {
        extensions.injectPostHocResolutionRule(builder::apply);
        return this;
    }

    /**
     * Validation of the analyzed plan: throw to reject the query, return normally to accept it.
     */
    public ExtensionRegistry checkRule(Function<SparkSession, Consumer<LogicalPlan>> builder) {
        extensions.injectCheckRule(session -> {
            Consumer<LogicalPlan> check = builder.apply(session);
            return (Function1<LogicalPlan, BoxedUnit>) plan -> {
                check.accept(plan);
                return BoxedUnit.UNIT;
            };
        });
        return this;
    }

    /**
     * Optimizer rule, runs in the "User Provided Optimizers" fixed-point batch at the end of the optimizer.
     */
    public ExtensionRegistry optimizerRule(Function<SparkSession, Rule<LogicalPlan>> builder) {
        extensions.injectOptimizerRule(builder::apply);
        return this;
    }

    /**
     * Optimizer rule that runs right before cost-based join reordering.
     */
    public ExtensionRegistry preCboRule(Function<SparkSession, Rule<LogicalPlan>> builder) {
        extensions.injectPreCBORule(builder::apply);
        return this;
    }

    /**
     * Planner strategy, consulted before the built-in strategies.
     */
    public ExtensionRegistry plannerStrategy(Function<SparkSession, SparkStrategy> builder) {
        extensions.injectPlannerStrategy(builder::apply);
        return this;
    }

    /**
     * Physical rule applied to every query, after {@code EnsureRequirements} and before whole-stage codegen.
     * Registered as the pre-transition part of a {@link ColumnarRule}, which is the one physical
     * injection point that also runs without adaptive query execution.
     */
    public ExtensionRegistry physicalRule(Function<SparkSession, Rule<SparkPlan>> builder) {
        extensions.injectColumnar(session -> {
            Rule<SparkPlan> rule = builder.apply(session);
            return new ColumnarRule() {
                @Override
                public Rule<SparkPlan> preColumnarTransitions() {
                    return rule;
                }
            };
        });
        return this;
    }

    /**
     * Physical rule applied by adaptive query execution before each query stage is created.
     * Runs only when AQE kicks in, i.e. the plan has an exchange or a subquery.
     */
    public ExtensionRegistry queryStagePrepRule(Function<SparkSession, Rule<SparkPlan>> builder) {
        extensions.injectQueryStagePrepRule(builder::apply);
        return this;
    }

    /**
     * Physical rule applied by adaptive query execution to the subtree of one query stage when the stage is
     * created, after the built-in AQE stage rules ({@code CoalesceShufflePartitions},
     * {@code OptimizeShuffleWithLocalRead}). Spark does not validate its result: the rule must keep the
     * distribution requirements itself.
     */
    public ExtensionRegistry queryStageOptimizerRule(Function<SparkSession, Rule<SparkPlan>> builder) {
        extensions.injectQueryStageOptimizerRule(builder::apply);
        return this;
    }

    /**
     * Escape hatch for injection points not covered above (parser, table functions, ...).
     */
    public SparkSessionExtensions raw() {
        return extensions;
    }
}
