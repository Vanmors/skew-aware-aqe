package com.vanmors.spark.extensions.extension.skew;

import com.vanmors.spark.extensions.api.ScalaInterop;
import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.catalyst.expressions.PlanExpression;
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression;
import org.apache.spark.sql.catalyst.expressions.aggregate.Partial$;
import org.apache.spark.sql.execution.CodegenSupport;
import org.apache.spark.sql.execution.FilterExec;
import org.apache.spark.sql.execution.ProjectExec;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.UnionExec;
import org.apache.spark.sql.execution.aggregate.HashAggregateExec;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Optional;

/**
 * Where strategy 2 puts its {@code Union} in a stage: above the chain of nodes over the join that can be repeated in
 * every branch, so that the union does not cut the whole-stage codegen pipeline of the join.
 * <p>
 * Under a fused consumer the join becomes the root of its codegen block, and every output row is copied into the
 * row buffer of the block ({@code needCopyResult}, {@code WholeStageCodegenExec.scala:802-811}). The union costs
 * nothing where rows leave the pipeline anyway: at the stage root (the exchange reads the root iterator) or under
 * a node without codegen such as {@code TakeOrderedAndProjectExec}.
 * <p>
 * A node is repeated in the branches when {@code X(Union(a, b)) = Union(X(a), X(b))}: it handles every partition on
 * its own, does not look at the partition index and requires no distribution or ordering of its input. Whitelist:
 * {@code ProjectExec}, {@code FilterExec}, a partial {@code HashAggregateExec} (the final aggregate merges any number
 * of partial buffers of a group). All expressions must be deterministic (a branch numbers its partitions from 0, so
 * {@code monotonically_increasing_id} would repeat) and free of subqueries. This is what
 * {@code PushProjectionThroughUnion} and {@code PushDownPredicates} do on the logical plan.
 */
final class UnionLift {

    private UnionLift() {
    }

    /**
     * @param chain  repeated nodes from the join upwards, may be empty
     * @param top    the node the union replaces: the top of the chain or the join itself
     * @param parent the parent of {@code top}, {@code null} when {@code top} is the stage root
     */
    record Lift(List<SparkPlan> chain, SparkPlan top, SparkPlan parent) {

        Lift {
            chain = List.copyOf(chain);
        }

        /** The union is at the stage root or under a node that is not fused with it. */
        boolean safe() {
            return parent == null || !(parent instanceof CodegenSupport cs && cs.supportCodegen());
        }

        String describeBlocker() {
            return parent == null ? "-" : parent.nodeName();
        }
    }

    /**
     * @return the lift of {@code join}, empty when the join is not in {@code stage}
     */
    static Optional<Lift> find(final SparkPlan stage, final SparkPlan join) {
        final Deque<SparkPlan> ancestors = new ArrayDeque<>();
        if (!findPath(stage, join, ancestors)) {
            return Optional.empty();
        }
        final List<SparkPlan> chain = new ArrayList<>();
        SparkPlan top = join;
        while (!ancestors.isEmpty() && liftable(ancestors.peek())) {
            top = ancestors.pop();
            chain.add(top);
        }
        return Optional.of(new Lift(chain, top, ancestors.peek()));
    }

    /**
     * Repeats the chain over every branch.
     *
     * @return the union of the branches, or the only branch
     */
    static SparkPlan build(final Lift lift, final List<SparkPlan> branchJoins) {
        final List<SparkPlan> branches = new ArrayList<>();
        for (final SparkPlan join : branchJoins) {
            SparkPlan branch = join;
            for (final SparkPlan node : lift.chain()) {
                final SparkPlan copy = node.withNewChildren(ScalaInterop.toScala(List.of(branch)));
                copy.copyTagsFrom(node);
                branch = copy;
            }
            branches.add(branch);
        }
        return branches.size() == 1 ? branches.get(0) : new UnionExec(ScalaInterop.toScala(branches));
    }

    /**
     * Replaces {@code target} (found by reference) and rebuilds only its ancestors. {@code transformUp} would copy
     * nodes on the way and lose the references to other joins of the stage.
     */
    static SparkPlan replace(final SparkPlan root, final SparkPlan target, final SparkPlan replacement) {
        if (root == target) {
            return replacement;
        }
        final List<SparkPlan> children = ScalaInterop.toJava(root.children());
        final List<SparkPlan> newChildren = new ArrayList<>(children.size());
        boolean changed = false;
        for (final SparkPlan child : children) {
            final SparkPlan newChild = replace(child, target, replacement);
            changed |= newChild != child;
            newChildren.add(newChild);
        }
        return changed ? root.withNewChildren(ScalaInterop.toScala(newChildren)) : root;
    }

    /** Pushes the ancestors of {@code target} onto {@code path}, the nearest one first. */
    static boolean findPath(final SparkPlan node, final SparkPlan target, final Deque<SparkPlan> path) {
        if (node == target) {
            return true;
        }
        path.push(node);
        for (final SparkPlan child : ScalaInterop.toJava(node.children())) {
            if (findPath(child, target, path)) {
                return true;
            }
        }
        path.pop();
        return false;
    }

    static boolean liftable(final SparkPlan node) {
        final boolean whitelisted = node instanceof ProjectExec || node instanceof FilterExec
                || node instanceof HashAggregateExec agg && isPartial(agg);
        return whitelisted
                && ScalaInterop.toJava(node.requiredChildOrdering()).stream().allMatch(scala.collection.Seq::isEmpty)
                && ScalaInterop.toJava(node.expressions()).stream().allMatch(UnionLift::repeatable);
    }

    private static boolean isPartial(final HashAggregateExec agg) {
        return agg.requiredChildDistributionExpressions().isEmpty()
                && ScalaInterop.toJava(agg.aggregateExpressions()).stream()
                .map(AggregateExpression::mode)
                .allMatch(mode -> mode == Partial$.MODULE$);
    }

    private static boolean repeatable(final Expression e) {
        return e.deterministic() && !e.exists(x -> x instanceof PlanExpression);
    }
}
