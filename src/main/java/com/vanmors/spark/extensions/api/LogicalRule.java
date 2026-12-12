package com.vanmors.spark.extensions.api;

import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.catalyst.rules.Rule;

import java.util.function.Function;

/**
 * Базовый класс правил логического плана (анализатор, оптимизатор, pre-CBO).
 * <p>
 * Наследники переопределяют {@link #apply(LogicalPlan)} и пользуются методами ниже. Во всех методах
 * функция замены возвращает новый узел или {@code null}, чтобы оставить узел без изменений.
 * <p>
 * Правила оптимизатора выполняются в пакете до неподвижной точки, поэтому правило должно быть идемпотентным:
 * на собственном результате оно должно вернуть равный план, иначе пакет крутится до предела итераций.
 */
public abstract class LogicalRule extends Rule<LogicalPlan> {

    /**
     * Переписывает узлы плана снизу вверх: сначала дети, потом родитель.
     */
    protected static LogicalPlan transformUp(LogicalPlan plan, Function<LogicalPlan, LogicalPlan> rewrite) {
        return plan.transformUp(ScalaInterop.partial(rewrite));
    }

    /**
     * Переписывает узлы плана сверху вниз: сначала родитель, потом дети результата.
     */
    protected static LogicalPlan transformDown(LogicalPlan plan, Function<LogicalPlan, LogicalPlan> rewrite) {
        return plan.transformDown(ScalaInterop.partial(rewrite));
    }

    /**
     * Переписывает выражения каждого узла плана (сверху вниз внутри каждого дерева выражений).
     */
    protected static LogicalPlan transformAllExpressions(LogicalPlan plan, Function<Expression, Expression> rewrite) {
        return plan.transformAllExpressions(ScalaInterop.partial(rewrite));
    }

    /**
     * Безопасный для анализатора вариант {@link #transformUp}: пропускает уже проанализированные поддеревья.
     * Для правил разрешения (resolution).
     */
    protected static LogicalPlan resolveOperatorsUp(LogicalPlan plan, Function<LogicalPlan, LogicalPlan> rewrite) {
        return plan.resolveOperatorsUp(ScalaInterop.partial(rewrite));
    }
}
