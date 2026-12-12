package com.vanmors.spark.extensions.extension.skew.hybrid;

import com.vanmors.spark.extensions.api.PhysicalRule;
import com.vanmors.spark.extensions.api.ScalaInterop;
import com.vanmors.spark.extensions.extension.skew.JoinReadSpecs;
import com.vanmors.spark.extensions.extension.skew.SkewJoinConf;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.expressions.SortOrder$;
import org.apache.spark.sql.catalyst.optimizer.BuildLeft$;
import org.apache.spark.sql.catalyst.optimizer.BuildRight$;
import org.apache.spark.sql.catalyst.optimizer.BuildSide;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.catalyst.plans.logical.Sort;
import org.apache.spark.sql.execution.ShufflePartitionSpec;
import org.apache.spark.sql.execution.SortExec;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.TakeOrderedAndProjectExec;
import org.apache.spark.sql.execution.adaptive.AQEShuffleReadExec;
import org.apache.spark.sql.execution.adaptive.AQEShuffleReadExec$;
import org.apache.spark.sql.execution.adaptive.ShuffleQueryStageExec;
import org.apache.spark.sql.execution.command.DataWritingCommandExec;
import org.apache.spark.sql.execution.datasources.WriteFilesExecBase;
import org.apache.spark.sql.execution.exchange.ValidateRequirements;
import org.apache.spark.sql.execution.joins.ShuffledHashJoinExec;
import org.apache.spark.sql.execution.joins.ShuffledHashJoinExec$;
import org.apache.spark.sql.execution.joins.SortMergeJoinExec;
import org.apache.spark.sql.types.IntegralType;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.function.Predicate;

/**
 * Стратегия 2: куски разрезанных партиций skew sort-merge join соединяются shuffled hash join, который строит
 * таблицу по маленькой целой стороне, все остальные задачи остаются в sort-merge join:
 * <pre>
 *   SortMergeJoin(skew) по всем задачам
 *     =&gt; Union(SortMergeJoin(skew) по остальным задачам, ShuffledHashJoin(skew) по кускам)
 * </pre>
 * Обе ветки читают одни и те же shuffle-стадии, каждая задача исходного join выполняется ровно один раз в одной
 * из них. Правило работает поверх любого skew SMJ: построенного {@code RuntimeSkewJoin} (режимы {@code cost}
 * и {@code spark}) или штатным {@code OptimizeSkewedJoin}.
 * <p>
 * Это правило оптимизации стадии запроса, то есть оно выполняется после {@code CoalesceShufflePartitions}. В
 * prep-правиле union ломает склейку: {@code CoalesceShufflePartitions} считает каждую ветку union группой,
 * проверяет, что индексы reducer идут подряд ({@code ShufflePartitionsUtil.scala:178}), и хранит новые
 * спецификации по ключу {@code stage.id} ({@code CoalesceShufflePartitions.scala:116}), общему для обеих веток.
 * Spark не проверяет результат этой фазы, поэтому правило само проверяет план стадии и оставляет исходный,
 * если проверка не прошла.
 * <p>
 * {@link HashJoinPolicy} решает, какие разрезанные партиции уходят в hash join, {@link HybridBranches} распределяет
 * задачи по веткам.
 * <p>
 * Место union ({@link SkewJoinConf#UNION_POSITION}):
 * <ul>
 *   <li>{@code lifted} (по умолчанию): цепочка {@code Project}, {@code Filter} и частичного {@code HashAggregate}
 *   над join повторяется в каждой ветке, и union заменяет её верх ({@link UnionLift}). Join переписывается, только
 *   если это место безопасно: корень стадии или под узлом без codegen. Иначе union сделал бы join корнем его блока
 *   codegen и каждая выходная строка копировалась бы, поэтому join остаётся в стратегии 1. Вместе с проверкой
 *   порядка корня (ниже) на практике это переписывает join под частичной агрегацией или под top-N;</li>
 *   <li>{@code join}: union прямо над join, как раньше (контроль в экспериментах).</li>
 * </ul>
 * <p>
 * Фаза стадии правила выбора стратегии (prep-фаза - в {@code RuntimeSkewJoin}); каждый отказ, кроме шага 1,
 * печатается (выключенное правило молча возвращает план, чтобы не печатать строку на каждую стадию):
 * <ol>
 *   <li>{@code hashJoin.enabled = false}: стратегия 1;</li>
 *   <li>не один целочисленный ключ, стадия пишет файлы, потребитель полагается на порядок join: стратегия 1;</li>
 *   <li>нет безопасного места для union (режим {@code lifted}): стратегия 1;</li>
 *   <li>по каждой разрезанной партиции ({@link HashJoinPolicy}): разрезана с обеих сторон, тип join не позволяет
 *   строить таблицу по целой стороне, {@code f x R > наименьший кусок}, оценка хеш-таблицы больше
 *   {@code hashBuildMaxSize}: стратегия 1 для партиции;</li>
 *   <li>иначе стратегия 2 для кусков партиции;</li>
 *   <li>стадия не проходит {@code ValidateRequirements} или теряет порядок корня: исходный план.</li>
 * </ol>
 * <p>
 * Ограничения:
 * <ul>
 *   <li>один целочисленный ключ join ({@code LongHashedRelation});</li>
 *   <li>только партиции, уже разрезанные prep-фазой (неразрезанная партиция склеена с соседями, и её нельзя
 *   отличить);</li>
 *   <li>union теряет порядок SMJ по ключу, а {@code ValidateRequirements} видит его только для потребителей,
 *   объявивших {@code requiredChildOrdering}, поэтому правило отказывается от стадии, которая может на него
 *   полагаться. Три проверки, каждая только запрещает переписывание:
 *   <ul>
 *     <li>корень стадии сохраняет свой {@code outputOrdering}. Это исключает join, чей порядок доходит до корня
 *     через сохраняющие порядок узлы, например {@code Project} или {@code Filter}: join как корень финальной стадии
 *     или перед shuffle по другому ключу (первый join запроса с двумя join по разным ключам) или repartition.
 *     Порядок может понадобиться только финальной стадии, но правилу оптимизации стадии не сообщают, финальная ли
 *     его стадия; ослабить эту проверку для случая двух join - отдельная задача;</li>
 *     <li>между join и физическим предком SMJ в стадии нет логического {@code Sort}
 *     ({@link #reliesOnJoinOrdering}). {@code RemoveRedundantSorts} убирает {@code SortExec}, чей ребёнок уже
 *     упорядочен ({@code sortWithinPartitions} или сортировка запланированной записи {@code V1Writes} над join);
 *     потребитель над ним, например {@code WriteFilesExec} или {@code MapPartitionsExec}, не сообщает порядок,
 *     поэтому проверка корня проходит, но он всё равно ждёт отсортированные строки. Top-N
 *     ({@code TakeOrderedAndProjectExec}) сам сортирует свой вход и переписывается;</li>
 *     <li>стадия не пишет файлы ({@link #writesFiles}) - вторая защита для запланированной записи v1: она ждёт
 *     вход, отсортированный по колонкам динамических партиций, и падает с {@code FileAlreadyExistsException}
 *     на неотсортированном входе. Это отклоняет и записи, которые были бы безопасны;</li>
 *   </ul>
 *   частичная агрегация между join и корнем теряет порядок, поэтому обычная стадия «join, затем агрегация»
 *   переписывается;</li>
 *   <li>белый список подъёма узкий: узел с codegen вне его над join ({@code GenerateExec},
 *   {@code SortExec}, {@code BroadcastHashJoinExec} на потоковой стороне) оставляет join в стратегии 1 в режиме
 *   {@code lifted};</li>
 *   <li>требуемое распределение корня финальной стадии не проверяется: {@code ValidateRequirements.validate}
 *   выполняется без него, как в {@code RuntimeSkewJoin}; union сообщает {@code UnknownPartitioning}, как и
 *   исходный skew SMJ.</li>
 * </ul>
 */
public final class HybridSkewJoin extends PhysicalRule {

    private static final String LOG_TAG = "HybridSkewJoin";

    private final SparkSession session;

    public HybridSkewJoin(final SparkSession session) {
        this.session = session;
    }

    @Override
    public SparkPlan apply(final SparkPlan plan) {
        final SkewJoinConf settings = new SkewJoinConf(conf(), session, LOG_TAG);
        if (!settings.hashJoinEnabled()) {
            return plan;
        }
        return rewritePlan(plan, settings, ValidateRequirements::validate);
    }

    /**
     * @param validator проверка распределения всего плана стадии; если она не прошла, остаётся исходный план
     */
    static SparkPlan rewritePlan(final SparkPlan plan, final SkewJoinConf settings,
                                 final Predicate<SparkPlan> validator) {
        if (writesFiles(plan)) {
            if (hasSplitSkewJoin(plan)) {
                settings.log("the stage writes files, skew join not rewritten");
            }
            return plan;
        }
        final SparkPlan rewritten = settings.liftUnion() ? liftedRewrite(plan, settings)
                : transformUp(plan, node -> unionOverJoin(node, plan, settings));
        if (rewritten.fastEquals(plan)) {
            return plan;
        }
        if (!validator.test(rewritten)) {
            settings.log("the new plan breaks distribution requirements, keeping the original plan");
            return plan;
        }
        // Порядок важен только в финальной стадии (exchange не требует и не сохраняет порядок своего ребёнка),
        // но optimizeQueryStage передаёт isFinalStage только в свою обработку AQEShuffleReadRule
        // (AdaptiveSparkPlanExec.scala:160-183), поэтому каждая стадия считается возможно финальной.
        if (!SortOrder$.MODULE$.orderingSatisfies(rewritten.outputOrdering(), plan.outputOrdering())) {
            settings.log("the stage output loses its ordering, keeping the original plan");
            return plan;
        }
        return rewritten;
    }

    /**
     * Запланированная запись v1 ({@code V1WriteCommand} при {@code plannedWrite.enabled}) выполняется внутри
     * адаптивного плана как {@code DataWritingCommandExec} над {@code WriteFilesExec}
     * ({@code InsertAdaptiveSparkPlan.scala:56-58}, {@code commands.scala:110}, {@code WriteFiles.scala:61}).
     * Записи v2 и незапланированные записи v1, наоборот, оборачивают адаптивный план
     * ({@code InsertAdaptiveSparkPlan.scala:55-58}) и никогда не появляются в стадии.
     */
    static boolean writesFiles(final SparkPlan plan) {
        return plan.exists(node -> node instanceof WriteFilesExecBase || node instanceof DataWritingCommandExec);
    }

    private static boolean hasSplitSkewJoin(final SparkPlan plan) {
        return plan.exists(node -> node instanceof SortMergeJoinExec smj && smj.isSkewJoin()
                && smj.exists(read -> read instanceof AQEShuffleReadExec r && r.hasSkewedPartition()));
    }

    /**
     * Может ли потребитель в стадии ждать порядок SMJ, хотя сам его не сообщает: какой-то физический предок SMJ
     * ниже ближайшего {@code SortExec} связан ({@code logicalLink}) с логическим планом, в котором на пути вниз к
     * логическому join этого SMJ есть {@code Sort}.
     * <p>
     * Планировщик связывает каждый спланированный узел с его логическим узлом ({@code SparkStrategies.scala:84}),
     * дети, спланированные той же стратегией, наследуют связь ({@code SparkPlan.scala:112-136}), и копии её
     * сохраняют ({@code TreeNode.scala:175}). {@code RemoveRedundantSorts} заменяет {@code SortExec} его ребёнком
     * ({@code RemoveRedundantSorts.scala:40-45}), поэтому родитель удалённой сортировки сохраняет связь с логическим
     * деревом, где над join стоит {@code Sort}, например {@code WriteFiles(Sort(Join))} или
     * {@code DeserializeToObject(Sort(Join))}. Обе связи получены за один проход планирования, поэтому join ищется
     * по ссылке. Оставшийся {@code SortExec} или top-N {@code TakeOrderedAndProjectExec} сам сортирует свой вход,
     * узлы над ним от join не зависят. Top-N не объявляет {@code requiredChildOrdering} и читает
     * {@code child.outputOrdering} во время выполнения ({@code limit.scala:310,322,348}): над union он берёт
     * упорядоченные верхние строки каждой партиции, а не их префикс.
     * Отказывает, когда связи нет или join под ней не найден. Удалённая сортировка прямо над SMJ в корне стадии
     * не оставляет здесь родителя; этот случай покрывает проверка порядка корня.
     */
    static boolean reliesOnJoinOrdering(final SparkPlan stage, final SortMergeJoinExec smj) {
        final Deque<SparkPlan> ancestors = new ArrayDeque<>();
        if (smj.logicalLink().isEmpty() || !UnionLift.findPath(stage, smj, ancestors)) {
            return true;
        }
        final LogicalPlan join = smj.logicalLink().get();
        for (final SparkPlan ancestor : ancestors) {
            if (ancestor instanceof SortExec || ancestor instanceof TakeOrderedAndProjectExec) {
                return false;
            }
            if (ancestor.logicalLink().isEmpty()) {
                return true;
            }
            final Boolean sorted = sortOnPath(ancestor.logicalLink().get(), join);
            if (sorted == null || sorted) {
                return true;
            }
        }
        return false;
    }

    /** @return {@code null}, если {@code join} не под {@code node}, иначе - есть ли над ним {@code Sort} */
    private static Boolean sortOnPath(final LogicalPlan node, final LogicalPlan join) {
        if (node == join) {
            return false;
        }
        for (final LogicalPlan child : ScalaInterop.toJava(node.children())) {
            final Boolean below = sortOnPath(child, join);
            if (below != null) {
                return below || node instanceof Sort;
            }
        }
        return null;
    }

    /** Режим {@code join}: union прямо над join. */
    private static SparkPlan unionOverJoin(final SparkPlan node, final SparkPlan stage, final SkewJoinConf settings) {
        final SkewJoin join = SkewJoin.of(node);
        if (join == null || !eligible(join, stage, settings)) {
            return null;
        }
        final List<SparkPlan> branches = branches(join, settings);
        return branches == null ? null : UnionLift.build(new UnionLift.Lift(List.of(), node, null), branches);
    }

    /**
     * Режим {@code lifted}: по очереди каждый skew SMJ исходной стадии, union над его цепочкой {@link UnionLift}.
     * {@link UnionLift#replace} сохраняет ссылки на другие join, проверки join смотрят на исходную стадию.
     */
    private static SparkPlan liftedRewrite(final SparkPlan stage, final SkewJoinConf settings) {
        SparkPlan current = stage;
        for (final SkewJoin join : skewJoins(stage)) {
            if (!eligible(join, stage, settings)) {
                continue;
            }
            final Optional<UnionLift.Lift> lift = UnionLift.find(current, join.smj());
            if (lift.isEmpty()) {
                continue;
            }
            if (!lift.get().safe()) {
                settings.log("SMJ %s: union at %s would cut the codegen pipeline of %s, skipped",
                        join.smj().joinType(), lift.get().top().nodeName(), lift.get().describeBlocker());
                continue;
            }
            final List<SparkPlan> branches = branches(join, settings);
            if (branches != null) {
                current = UnionLift.replace(current, lift.get().top(), UnionLift.build(lift.get(), branches));
            }
        }
        return current;
    }

    private static List<SkewJoin> skewJoins(final SparkPlan stage) {
        final List<SkewJoin> joins = new ArrayList<>();
        final Deque<SparkPlan> stack = new ArrayDeque<>(List.of(stage));
        while (!stack.isEmpty()) {
            final SparkPlan node = stack.pop();
            final SkewJoin join = SkewJoin.of(node);
            if (join != null) {
                joins.add(join);
            }
            ScalaInterop.toJava(node.children()).forEach(stack::push);
        }
        return joins;
    }

    /**
     * Skew SMJ, среди задач которого есть куски:
     * {@code SortMergeJoin(skew, Sort(AQEShuffleRead(stage)), Sort(AQEShuffleRead(stage)))}.
     */
    private record SkewJoin(SortMergeJoinExec smj,
                            SortExec leftSort, ShuffleQueryStageExec left, List<ShufflePartitionSpec> leftSpecs,
                            SortExec rightSort, ShuffleQueryStageExec right, List<ShufflePartitionSpec> rightSpecs) {

        /** @return join или {@code null}, если узел не подходит */
        static SkewJoin of(final SparkPlan node) {
            if (!(node instanceof SortMergeJoinExec smj
                    && smj.isSkewJoin()
                    && smj.left() instanceof SortExec ls
                    && ls.child() instanceof AQEShuffleReadExec lr && lr.child() instanceof ShuffleQueryStageExec left
                    && smj.right() instanceof SortExec rs
                    && rs.child() instanceof AQEShuffleReadExec rr && rr.child() instanceof ShuffleQueryStageExec right
                    && left.mapStats().isDefined() && right.mapStats().isDefined()
                    && (lr.hasSkewedPartition() || rr.hasSkewedPartition()))) {
                return null;
            }
            final List<ShufflePartitionSpec> leftSpecs = ScalaInterop.toJava(lr.partitionSpecs());
            final List<ShufflePartitionSpec> rightSpecs = ScalaInterop.toJava(rr.partitionSpecs());
            if (leftSpecs.size() != rightSpecs.size()) {
                return null;
            }
            return new SkewJoin(smj, ls, left, leftSpecs, rs, right, rightSpecs);
        }
    }

    /** Проверки самого join: тип ключа и потребители его порядка. */
    private static boolean eligible(final SkewJoin join, final SparkPlan stage, final SkewJoinConf settings) {
        final SortMergeJoinExec smj = join.smj();
        if (!hasSingleIntegralKey(smj)) {
            settings.log("SMJ %s on %s: hash join needs a single integral key, skipped",
                    smj.joinType(), smj.leftKeys().mkString(", "));
            return false;
        }
        if (reliesOnJoinOrdering(stage, smj)) {
            settings.log("SMJ %s: a consumer in the stage relies on the join ordering, skipped", smj.joinType());
            return false;
        }
        return true;
    }

    /**
     * @return join веток (sort-merge, hash с таблицей справа, hash с таблицей слева; пустые пропускаются) или
     *         {@code null}, когда ни один кусок не уходит в hash join
     */
    private static List<SparkPlan> branches(final SkewJoin join, final SkewJoinConf settings) {
        final SortMergeJoinExec smj = join.smj();
        final HashJoinPolicy policy = new HashJoinPolicy(smj, join.left(), join.right(), settings);
        final HybridBranches branches = HybridBranches.of(join.leftSpecs(), join.rightSpecs(), policy::useHash);
        settings.log("SMJ %s, %d tasks: sort-merge %d, hash build right %d, hash build left %d",
                smj.joinType(), join.leftSpecs().size(), branches.sortMerge().size(),
                branches.buildRight().size(), branches.buildLeft().size());
        if (!branches.hasHashJoin()) {
            return null;
        }

        final List<SparkPlan> children = new ArrayList<>();
        if (!branches.sortMerge().isEmpty()) {
            children.add(sortMergeJoin(smj, join.leftSort(), join.left(), join.rightSort(), join.right(),
                    branches.sortMerge()));
        }
        if (!branches.buildRight().isEmpty()) {
            children.add(hashJoin(smj, BuildRight$.MODULE$, join.left(), join.right(), branches.buildRight()));
        }
        if (!branches.buildLeft().isEmpty()) {
            children.add(hashJoin(smj, BuildLeft$.MODULE$, join.left(), join.right(), branches.buildLeft()));
        }
        return children;
    }

    private static boolean hasSingleIntegralKey(final SortMergeJoinExec smj) {
        return smj.leftKeys().size() == 1
                && smj.leftKeys().head().dataType() instanceof IntegralType
                && smj.rightKeys().head().dataType() instanceof IntegralType;
    }

    private static SparkPlan sortMergeJoin(final SortMergeJoinExec smj,
                                           final SortExec leftSort, final ShuffleQueryStageExec left,
                                           final SortExec rightSort, final ShuffleQueryStageExec right,
                                           final JoinReadSpecs specs) {
        final SortMergeJoinExec join = new SortMergeJoinExec(smj.leftKeys(), smj.rightKeys(), smj.joinType(),
                smj.condition(),
                withChild(leftSort, read(left, specs.left())),
                withChild(rightSort, read(right, specs.right())),
                true);
        join.copyTagsFrom(smj);
        return join;
    }

    private static SparkPlan hashJoin(final SortMergeJoinExec smj, final BuildSide buildSide,
                                      final ShuffleQueryStageExec left, final ShuffleQueryStageExec right,
                                      final JoinReadSpecs specs) {
        final ShuffledHashJoinExec join = ShuffledHashJoinExec$.MODULE$.apply(smj.leftKeys(), smj.rightKeys(),
                smj.joinType(), buildSide, smj.condition(),
                read(left, specs.left()), read(right, specs.right()), true);
        join.copyTagsFrom(smj);
        return join;
    }

    private static AQEShuffleReadExec read(final ShuffleQueryStageExec stage, final List<ShufflePartitionSpec> specs) {
        return AQEShuffleReadExec$.MODULE$.apply(stage, ScalaInterop.toScala(specs));
    }

    private static SortExec withChild(final SortExec sort, final SparkPlan child) {
        return new SortExec(sort.sortOrder(), sort.global(), child, sort.testSpillFrequency());
    }
}
