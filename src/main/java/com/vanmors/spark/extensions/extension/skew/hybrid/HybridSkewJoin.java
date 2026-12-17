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
 * Стратегия 2: куски разрезанных партиций skew SMJ соединяются shuffled hash join, остальные задачи остаются в SMJ:
 * {@code Union(SortMergeJoin(skew), ShuffledHashJoin(skew))} над теми же shuffle-стадиями.
 * <p>
 * Правило оптимизации стадии (после {@code CoalesceShufflePartitions}): в prep-фазе union ломает склейку. Spark
 * результат этой фазы не проверяет, поэтому правило само проверяет план и при отказе оставляет исходный.
 * Шаги решения, проверки порядка и ограничения - {@code docs/strategy2-hash-join.md} §6, §10,
 * {@code docs/strategy-selection.md} §3-4.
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
        // Правило не знает, финальная ли стадия (AdaptiveSparkPlanExec.scala:160-183), поэтому порядок корня храним всегда
        if (!SortOrder$.MODULE$.orderingSatisfies(rewritten.outputOrdering(), plan.outputOrdering())) {
            settings.log("the stage output loses its ordering, keeping the original plan");
            return plan;
        }
        return rewritten;
    }

    /**
     * Запланированная запись v1 выполняется внутри адаптивного плана ({@code InsertAdaptiveSparkPlan.scala:55-58}),
     * ждёт вход, отсортированный по колонкам партиций, и падает на выходе union.
     */
    static boolean writesFiles(final SparkPlan plan) {
        return plan.exists(node -> node instanceof WriteFilesExecBase || node instanceof DataWritingCommandExec);
    }

    private static boolean hasSplitSkewJoin(final SparkPlan plan) {
        return plan.exists(node -> node instanceof SortMergeJoinExec smj && smj.isSkewJoin()
                && smj.exists(read -> read instanceof AQEShuffleReadExec r && r.hasSkewedPartition()));
    }

    /**
     * Может ли потребитель в стадии ждать порядок SMJ, хотя сам его не объявляет: у физического предка SMJ (ниже
     * ближайшего {@code SortExec} или top-N) в логическом плане над join есть {@code Sort}, который
     * {@code RemoveRedundantSorts} убрал из физического. Без {@code logicalLink} - отказ.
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

    /** Режим {@code lifted}: union над цепочкой {@link UnionLift} каждого skew SMJ стадии. */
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
