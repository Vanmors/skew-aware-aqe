package com.vanmors.spark.extensions.extension.skew.split;

import com.vanmors.spark.extensions.api.ScalaInterop;
import com.vanmors.spark.extensions.extension.skew.JoinReadSpecs;
import com.vanmors.spark.extensions.extension.skew.SkewJoinCandidate;
import com.vanmors.spark.extensions.extension.skew.SkewJoinConf;
import com.vanmors.spark.extensions.extension.skew.hybrid.UnionLift;
import org.apache.spark.MapOutputStatistics;
import org.apache.spark.sql.execution.CoalescedPartitionSpec;
import org.apache.spark.sql.execution.PartialReducerPartitionSpec;
import org.apache.spark.sql.execution.ShufflePartitionSpec;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.adaptive.QueryStageExec;
import org.apache.spark.sql.execution.adaptive.ShufflePartitionsUtil$;
import org.apache.spark.sql.execution.adaptive.ShuffleQueryStageExec;
import org.apache.spark.sql.execution.exchange.Exchange;
import scala.Option;
import scala.collection.immutable.Seq;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

/**
 * Задачи, которые получит стадия skew join после {@code CoalesceShufflePartitions}, предсказанные в prep-фазе
 * вызовом того же {@code ShufflePartitionsUtil.coalescePartitions} с теми же параметрами
 * ({@code CoalesceShufflePartitions.scala:59-112}). Предсказывается только стадия с одной группой склейки
 * ({@link #singleGroup}); при нескольких группах Spark делит {@code minNumPartitions} между ними.
 * <p>
 * Допущение: стадия join склеивается; при {@code applyFinalStageShuffleOptimizations = false} финальная стадия
 * не склеивается, а prep-правило не может отличить финальную стадию.
 */
final class CoalescePrediction {

    private CoalescePrediction() {
    }

    /**
     * @param specs спецификации чтения skew join, по паре на задачу; {@code null}, когда ничего не разрезано
     * @return спецификации после склейки; входные спецификации (или целые партиции), когда Spark не стал бы склеивать
     */
    static JoinReadSpecs tasks(final ShuffleQueryStageExec left, final ShuffleQueryStageExec right,
                               final JoinReadSpecs specs, final SkewJoinConf conf) {
        final JoinReadSpecs input = specs != null ? specs : wholePartitions(left.mapStats().get());
        if (!conf.coalesceEnabled()) {
            return input;
        }
        // В группе join две стадии, поэтому Spark берёт advisory-размер по умолчанию, а не собственный размер стадии
        // (CoalesceShufflePartitions.scala:136-141)
        final long advisory = conf.advisoryPartitionSize();
        final boolean split = specs != null && hasPieces(specs);
        final Seq<Option<MapOutputStatistics>> stats = ScalaInterop.toScala(List.of(left.mapStats(), right.mapStats()));
        final Seq<Option<Seq<ShufflePartitionSpec>>> inputSpecs = ScalaInterop.toScala(split
                ? List.of(ScalaInterop.some(ScalaInterop.toScala(specs.left())),
                ScalaInterop.some(ScalaInterop.toScala(specs.right())))
                : List.of(ScalaInterop.<Seq<ShufflePartitionSpec>>none(), ScalaInterop.none()));
        final List<Seq<ShufflePartitionSpec>> coalesced = ScalaInterop.toJava(
                ShufflePartitionsUtil$.MODULE$.coalescePartitions(stats, inputSpecs, advisory,
                        conf.coalesceMinNumPartitions(), conf.coalesceMinPartitionSize(advisory)));
        if (coalesced.isEmpty()) {
            return input;
        }
        return new JoinReadSpecs(ScalaInterop.toJava(coalesced.get(0)), ScalaInterop.toJava(coalesced.get(1)));
    }

    /** @return байты, которые каждая задача читает с обеих сторон */
    static long[] costs(final JoinReadSpecs tasks, final long[] leftSizes, final long[] rightSizes) {
        final long[] leftPrefix = prefixSums(leftSizes);
        final long[] rightPrefix = prefixSums(rightSizes);
        final long[] costs = new long[tasks.size()];
        for (int t = 0; t < costs.length; t++) {
            costs[t] = bytes(tasks.left().get(t), leftPrefix) + bytes(tasks.right().get(t), rightPrefix);
        }
        return costs;
    }

    /**
     * Один ли join в своей группе склейки: листья его стадии (поддерево под ближайшим exchange над join или
     * весь план) - это ровно две стадии join.
     */
    static boolean singleGroup(final SparkPlan root, final SkewJoinCandidate join) {
        final Deque<SparkPlan> ancestors = new ArrayDeque<>();
        if (!UnionLift.findPath(root, join.join(), ancestors)) {
            return false;
        }
        SparkPlan stageRoot = join.join();
        for (final SparkPlan ancestor : ancestors) {
            if (ancestor instanceof Exchange) {
                break;
            }
            stageRoot = ancestor;
        }
        final List<SparkPlan> leaves = new ArrayList<>();
        collectLeaves(stageRoot, leaves);
        return leaves.size() == 2 && leaves.contains(join.left()) && leaves.contains(join.right());
    }

    private static void collectLeaves(final SparkPlan node, final List<SparkPlan> leaves) {
        if (node instanceof QueryStageExec || node instanceof Exchange || node.children().isEmpty()) {
            leaves.add(node);
            return;
        }
        ScalaInterop.toJava(node.children()).forEach(child -> collectLeaves(child, leaves));
    }

    private static JoinReadSpecs wholePartitions(final MapOutputStatistics stats) {
        final List<ShufflePartitionSpec> specs = new ArrayList<>();
        for (int p = 0; p < stats.bytesByPartitionId().length; p++) {
            specs.add(SkewedPartitionSpecs.whole(p, 0));
        }
        return new JoinReadSpecs(specs, specs);
    }

    private static boolean hasPieces(final JoinReadSpecs specs) {
        return specs.left().stream().anyMatch(PartialReducerPartitionSpec.class::isInstance)
                || specs.right().stream().anyMatch(PartialReducerPartitionSpec.class::isInstance);
    }

    private static long bytes(final ShufflePartitionSpec spec, final long[] prefix) {
        if (spec instanceof CoalescedPartitionSpec c) {
            return prefix[c.endReducerIndex()] - prefix[c.startReducerIndex()];
        }
        if (spec instanceof PartialReducerPartitionSpec p) {
            return p.dataSize();
        }
        throw new IllegalArgumentException("Unexpected partition spec " + spec);
    }

    private static long[] prefixSums(final long[] sizes) {
        final long[] prefix = new long[sizes.length + 1];
        for (int i = 0; i < sizes.length; i++) {
            prefix[i + 1] = prefix[i] + sizes[i];
        }
        return prefix;
    }
}
