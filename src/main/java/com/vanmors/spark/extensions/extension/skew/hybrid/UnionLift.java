package com.vanmors.spark.extensions.extension.skew.hybrid;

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
 * Куда стратегия 2 ставит {@code Union}: над цепочкой узлов над join, повторённой в каждой ветке, чтобы union не
 * разрывал whole-stage codegen join. Безопасное место - корень стадии или под узлом без codegen. Белый список:
 * {@code Project}, {@code Filter}, частичный {@code HashAggregate} с детерминированными выражениями без
 * подзапросов. Подробно - {@code docs/strategy-selection.md} §2-3.
 */
public final class UnionLift {

    private UnionLift() {
    }

    /**
     * @param chain  повторяемые узлы от join вверх, может быть пустой
     * @param top    узел, который заменяет union: верх цепочки или сам join
     * @param parent родитель {@code top}, {@code null}, когда {@code top} - корень стадии
     */
    record Lift(List<SparkPlan> chain, SparkPlan top, SparkPlan parent) {

        Lift {
            chain = List.copyOf(chain);
        }

        /** Union стоит в корне стадии или под узлом, который с ним не слит. */
        boolean safe() {
            return parent == null || !(parent instanceof CodegenSupport cs && cs.supportCodegen());
        }

        String describeBlocker() {
            return parent == null ? "-" : parent.nodeName();
        }
    }

    /**
     * @return подъём для {@code join}, пусто, когда join нет в {@code stage}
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
     * Повторяет цепочку над каждой веткой.
     *
     * @return union веток или единственная ветка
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

    /** Заменяет {@code target} по ссылке; {@code transformUp} скопировал бы узлы и потерял ссылки на другие join. */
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

    /** Кладёт предков {@code target} в {@code path}, ближайшего первым. */
    public static boolean findPath(final SparkPlan node, final SparkPlan target, final Deque<SparkPlan> path) {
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
