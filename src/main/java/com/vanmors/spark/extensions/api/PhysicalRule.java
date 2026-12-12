package com.vanmors.spark.extensions.api;

import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.catalyst.rules.Rule;
import org.apache.spark.sql.execution.SparkPlan;

import java.util.function.Function;

/**
 * Базовый класс правил физического плана ({@code Rule<SparkPlan>}).
 * <p>
 * Наследники переопределяют {@link #apply(SparkPlan)} и пользуются методами ниже. Функция замены
 * возвращает новый узел или {@code null}, чтобы оставить узел без изменений.
 * <p>
 * Физические правила выполняются один раз, после вставки exchange и sort, поэтому замена должна сохранить
 * {@code output} узла и не ослаблять его {@code outputPartitioning}/{@code outputOrdering}.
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
