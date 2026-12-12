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
 * Удобный для Java фасад над {@link SparkSessionExtensions}.
 * <p>
 * Каждый builder получает {@link SparkSession}, для которой строится правило, и вызывается один раз на
 * состояние сессии, поэтому правила могут хранить ссылку на сессию (например, чтобы читать её conf).
 * Методы перечислены в том порядке, в котором этапы выполняются в запросе.
 */
public final class ExtensionRegistry {
    private final SparkSessionExtensions extensions;

    ExtensionRegistry(SparkSessionExtensions extensions) {
        this.extensions = extensions;
    }

    /**
     * Регистрирует SQL-функцию. Builder получает выражения аргументов (возможно, ещё не разрешённые).
     */
    public ExtensionRegistry function(String name, String usage, Function<List<Expression>, Expression> builder) {
        ExpressionInfo info = new ExpressionInfo(builder.getClass().getName(), null, name, usage, "");
        Function1<scala.collection.immutable.Seq<Expression>, Expression> scalaBuilder =
                args -> builder.apply(ScalaInterop.toJava(args));
        extensions.injectFunction(new Tuple3<>(FunctionIdentifier.apply(name), info, scalaBuilder));
        return this;
    }

    /**
     * Правило анализатора, выполняется в пакете разрешения до неподвижной точки вместе со встроенными.
     */
    public ExtensionRegistry resolutionRule(Function<SparkSession, Rule<LogicalPlan>> builder) {
        extensions.injectResolutionRule(builder::apply);
        return this;
    }

    /**
     * Правило анализатора, выполняется один раз после завершения разрешения.
     */
    public ExtensionRegistry postHocResolutionRule(Function<SparkSession, Rule<LogicalPlan>> builder) {
        extensions.injectPostHocResolutionRule(builder::apply);
        return this;
    }

    /**
     * Проверка проанализированного плана: исключение отклоняет запрос, обычный возврат принимает его.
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
     * Правило оптимизатора, выполняется в пакете "User Provided Optimizers" до неподвижной точки в конце оптимизатора.
     */
    public ExtensionRegistry optimizerRule(Function<SparkSession, Rule<LogicalPlan>> builder) {
        extensions.injectOptimizerRule(builder::apply);
        return this;
    }

    /**
     * Правило оптимизатора, которое выполняется непосредственно перед перестановкой join по стоимости (CBO).
     */
    public ExtensionRegistry preCboRule(Function<SparkSession, Rule<LogicalPlan>> builder) {
        extensions.injectPreCBORule(builder::apply);
        return this;
    }

    /**
     * Стратегия планировщика, опрашивается раньше встроенных стратегий.
     */
    public ExtensionRegistry plannerStrategy(Function<SparkSession, SparkStrategy> builder) {
        extensions.injectPlannerStrategy(builder::apply);
        return this;
    }

    /**
     * Физическое правило для каждого запроса, после {@code EnsureRequirements} и до whole-stage codegen.
     * Регистрируется как часть {@link ColumnarRule} до колоночных переходов (pre-transition): это единственная
     * физическая точка внедрения, которая выполняется и без адаптивного выполнения запросов (AQE).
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
     * Физическое правило, которое AQE применяет перед созданием каждой стадии запроса.
     * Выполняется, только когда включается AQE, то есть в плане есть exchange или подзапрос.
     */
    public ExtensionRegistry queryStagePrepRule(Function<SparkSession, Rule<SparkPlan>> builder) {
        extensions.injectQueryStagePrepRule(builder::apply);
        return this;
    }

    /**
     * Физическое правило, которое AQE применяет к поддереву одной стадии запроса при её создании, после
     * встроенных правил стадии AQE ({@code CoalesceShufflePartitions},
     * {@code OptimizeShuffleWithLocalRead}). Spark не проверяет его результат: правило само должно соблюдать
     * требования к распределению.
     */
    public ExtensionRegistry queryStageOptimizerRule(Function<SparkSession, Rule<SparkPlan>> builder) {
        extensions.injectQueryStageOptimizerRule(builder::apply);
        return this;
    }

    /**
     * Запасной выход для точек внедрения, не покрытых выше (парсер, табличные функции, ...).
     */
    public SparkSessionExtensions raw() {
        return extensions;
    }
}
