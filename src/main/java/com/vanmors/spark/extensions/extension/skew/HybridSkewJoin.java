package com.vanmors.spark.extensions.extension.skew;

import com.vanmors.spark.extensions.api.PhysicalRule;
import com.vanmors.spark.extensions.api.ScalaInterop;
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
 * Strategy 2: pieces of split partitions of a skew sort-merge join are joined by a shuffled hash join that
 * builds the small whole side, all other tasks stay in the sort-merge join:
 * <pre>
 *   SortMergeJoin(skew) over all tasks
 *     =&gt; Union(SortMergeJoin(skew) over the other tasks, ShuffledHashJoin(skew) over the pieces)
 * </pre>
 * Both branches read the same shuffle query stages, every task of the original join runs exactly once in one
 * of them. The rule works on top of any skew SMJ: the one built by {@link RuntimeSkewJoin} (modes {@code cost}
 * and {@code spark}) or by the built-in {@code OptimizeSkewedJoin}.
 * <p>
 * It is a query stage optimizer rule, i.e. it runs after {@code CoalesceShufflePartitions}. In a prep rule the
 * union breaks coalescing: {@code CoalesceShufflePartitions} treats each union branch as a group, asserts
 * consecutive reducer indices ({@code ShufflePartitionsUtil.scala:178}) and keys the new specs by
 * {@code stage.id} ({@code CoalesceShufflePartitions.scala:116}), which both branches share. Spark does not
 * validate the result of this phase, so the rule validates the stage plan itself and keeps the original one
 * when the check fails.
 * <p>
 * {@link HashJoinPolicy} decides which split partitions go to the hash join, {@link HybridBranches} distributes
 * the tasks between the branches.
 * <p>
 * Position of the union ({@link SkewJoinConf#UNION_POSITION}):
 * <ul>
 *   <li>{@code lifted} (default): the chain of {@code Project}, {@code Filter} and partial {@code HashAggregate}
 *   over the join is repeated in every branch and the union replaces its top ({@link UnionLift}). The join is
 *   rewritten only when that place is safe: the stage root or under a node without codegen. Otherwise the union
 *   would make the join the root of its codegen block and every output row would be copied, so the join stays in
 *   strategy 1. Together with the root ordering check below, in practice this rewrites a join under a partial
 *   aggregate or under a top-N;</li>
 *   <li>{@code join}: the union right over the join, as before (a control in the experiments).</li>
 * </ul>
 * <p>
 * Stage phase of the strategy selection (the prep phase is in {@link RuntimeSkewJoin}); every refusal except step 1
 * is logged (a disabled rule returns the plan silently, to avoid a log line per stage):
 * <ol>
 *   <li>{@code hashJoin.enabled = false}: strategy 1;</li>
 *   <li>not a single integral key, the stage writes files, a consumer relies on the join ordering: strategy 1;</li>
 *   <li>no safe place for the union (mode {@code lifted}): strategy 1;</li>
 *   <li>per split partition ({@link HashJoinPolicy}): split on both sides, the join type does not allow building the
 *   whole side, {@code f x R > smallest piece}, the estimated hash table above {@code hashBuildMaxSize}: strategy 1
 *   for the partition;</li>
 *   <li>otherwise strategy 2 for the pieces of the partition;</li>
 *   <li>the stage fails {@code ValidateRequirements} or loses its root ordering: the original plan.</li>
 * </ol>
 * <p>
 * Limits:
 * <ul>
 *   <li>a single integral join key ({@code LongHashedRelation});</li>
 *   <li>only partitions already split by the prep phase (an unsplit partition is coalesced with its neighbours and
 *   cannot be told apart);</li>
 *   <li>the union drops the SMJ key ordering, which {@code ValidateRequirements} sees only for consumers declaring
 *   {@code requiredChildOrdering}, so the rule refuses a stage that may rely on it. Three checks, each one only
 *   forbids a rewrite:
 *   <ul>
 *     <li>the stage root keeps its {@code outputOrdering}. This excludes a join whose ordering reaches the root
 *     through order-preserving nodes such as {@code Project} or {@code Filter}: a join as the root of the final stage,
 *     or before a shuffle on another key (the first join of a query with two joins on different keys) or a
 *     repartition. Only the final stage can need the ordering, but a stage optimizer rule is not told whether its
 *     stage is final; relaxing this check for the two-join case is a separate task;</li>
 *     <li>no logical {@code Sort} lies between the join and a physical ancestor of the SMJ in the stage
 *     ({@link #reliesOnJoinOrdering}). {@code RemoveRedundantSorts} drops a {@code SortExec} whose child is already
 *     ordered (a {@code sortWithinPartitions} or the planned-write sort of {@code V1Writes} above the join); the
 *     consumer above it, e.g. {@code WriteFilesExec} or {@code MapPartitionsExec}, reports no ordering, so the root
 *     check passes, but it still expects sorted rows. A top-N ({@code TakeOrderedAndProjectExec}) sorts its input
 *     itself and is rewritten;</li>
 *     <li>the stage does not write files ({@link #writesFiles}), a second guard for the planned v1 write: it
 *     expects its input sorted by the dynamic partition columns and fails with {@code FileAlreadyExistsException}
 *     on unsorted input. This also refuses writes that would be safe;</li>
 *   </ul>
 *   a partial aggregate between the join and the root drops the ordering, so the usual join-then-aggregate stage is
 *   rewritten;</li>
 *   <li>the lift whitelist is narrow: a codegen node outside it over the join ({@code GenerateExec},
 *   {@code SortExec}, a {@code BroadcastHashJoinExec} on the streamed side) leaves the join in strategy 1 in mode
 *   {@code lifted};</li>
 *   <li>the required distribution of the final stage root is not checked: {@code ValidateRequirements.validate}
 *   runs without it, as in {@link RuntimeSkewJoin}; the union reports {@code UnknownPartitioning} like the original
 *   skew SMJ.</li>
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
     * @param validator distribution check of the whole stage plan; the original plan is kept when it fails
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
        // The ordering matters only in the final stage (an exchange neither requires nor keeps its child ordering),
        // but optimizeQueryStage passes isFinalStage only to its own AQEShuffleReadRule handling
        // (AdaptiveSparkPlanExec.scala:160-183), so every stage is treated as possibly final.
        if (!SortOrder$.MODULE$.orderingSatisfies(rewritten.outputOrdering(), plan.outputOrdering())) {
            settings.log("the stage output loses its ordering, keeping the original plan");
            return plan;
        }
        return rewritten;
    }

    /**
     * A planned v1 write ({@code V1WriteCommand} with {@code plannedWrite.enabled}) runs inside the adaptive plan as
     * {@code DataWritingCommandExec} over {@code WriteFilesExec} ({@code InsertAdaptiveSparkPlan.scala:56-58},
     * {@code commands.scala:110}, {@code WriteFiles.scala:61}). V2 writes and unplanned v1 writes wrap the adaptive
     * plan instead ({@code InsertAdaptiveSparkPlan.scala:55-58}) and never appear in a stage.
     */
    static boolean writesFiles(final SparkPlan plan) {
        return plan.exists(node -> node instanceof WriteFilesExecBase || node instanceof DataWritingCommandExec);
    }

    private static boolean hasSplitSkewJoin(final SparkPlan plan) {
        return plan.exists(node -> node instanceof SortMergeJoinExec smj && smj.isSkewJoin()
                && smj.exists(read -> read instanceof AQEShuffleReadExec r && r.hasSkewedPartition()));
    }

    /**
     * Whether a consumer in the stage may expect the SMJ ordering although it reports none: some physical ancestor
     * of the SMJ below the nearest {@code SortExec} links ({@code logicalLink}) to a logical plan with a {@code Sort}
     * on the path down to the logical join of the SMJ.
     * <p>
     * The planner links every planned node to its logical node ({@code SparkStrategies.scala:84}), children planned
     * by the same strategy inherit the link ({@code SparkPlan.scala:112-136}), and copies keep it
     * ({@code TreeNode.scala:175}). {@code RemoveRedundantSorts} replaces a {@code SortExec} by its child
     * ({@code RemoveRedundantSorts.scala:40-45}), so the parent of the removed sort keeps a link to a logical tree
     * with the {@code Sort} over the join, e.g. {@code WriteFiles(Sort(Join))} or
     * {@code DeserializeToObject(Sort(Join))}. Both links come from one planning pass, so the join is found by
     * reference. A remaining {@code SortExec} or a top-N {@code TakeOrderedAndProjectExec} sorts its input itself,
     * nodes above it do not depend on the join. The top-N declares no {@code requiredChildOrdering} and reads
     * {@code child.outputOrdering} at execution time ({@code limit.scala:310,322,348}): over the union it takes the
     * ordered top rows of every partition instead of their prefix.
     * Refuses when a link is missing or the join is not found under it. A removed sort directly over the SMJ at the
     * stage root leaves no parent here; the root ordering check covers it.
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

    /** @return {@code null} if {@code join} is not under {@code node}, else whether a {@code Sort} is above it */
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

    /** Mode {@code join}: the union right over the join. */
    private static SparkPlan unionOverJoin(final SparkPlan node, final SparkPlan stage, final SkewJoinConf settings) {
        final SkewJoin join = SkewJoin.of(node);
        if (join == null || !eligible(join, stage, settings)) {
            return null;
        }
        final List<SparkPlan> branches = branches(join, settings);
        return branches == null ? null : UnionLift.build(new UnionLift.Lift(List.of(), node, null), branches);
    }

    /**
     * Mode {@code lifted}: every skew SMJ of the original stage in turn, the union above its {@link UnionLift} chain.
     * {@link UnionLift#replace} keeps the references to the other joins, the checks of a join look at the original
     * stage.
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
     * A skew SMJ with pieces among its tasks:
     * {@code SortMergeJoin(skew, Sort(AQEShuffleRead(stage)), Sort(AQEShuffleRead(stage)))}.
     */
    private record SkewJoin(SortMergeJoinExec smj,
                            SortExec leftSort, ShuffleQueryStageExec left, List<ShufflePartitionSpec> leftSpecs,
                            SortExec rightSort, ShuffleQueryStageExec right, List<ShufflePartitionSpec> rightSpecs) {

        /** @return the join or {@code null} if the node does not match */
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

    /** The checks of the join itself: key type and the consumers of its ordering. */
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
     * @return the joins of the branches (sort-merge, hash build right, hash build left; empty ones left out) or
     *         {@code null} when no piece goes to the hash join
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
