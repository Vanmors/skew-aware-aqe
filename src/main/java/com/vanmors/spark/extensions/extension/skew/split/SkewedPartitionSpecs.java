package com.vanmors.spark.extensions.extension.skew.split;

import com.vanmors.spark.extensions.api.ScalaInterop;
import com.vanmors.spark.extensions.extension.skew.JoinReadSpecs;
import com.vanmors.spark.extensions.extension.skew.Sizes;
import com.vanmors.spark.extensions.extension.skew.SkewJoinCandidate;
import com.vanmors.spark.extensions.extension.skew.SkewJoinConf;
import com.vanmors.spark.extensions.extension.skew.split.SplitPolicy.SplitDecision;
import org.apache.spark.sql.execution.CoalescedPartitionSpec$;
import org.apache.spark.sql.execution.PartialReducerPartitionSpec;
import org.apache.spark.sql.execution.ShufflePartitionSpec;
import org.apache.spark.sql.execution.adaptive.ShufflePartitionsUtil$;
import org.apache.spark.sql.execution.adaptive.ShuffleQueryStageExec;
import scala.Option;
import scala.collection.immutable.Seq;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntFunction;

/**
 * Спецификации партиций для чтения обеих сторон join ({@code AQEShuffleReadExec}).
 * <p>
 * Задача i стадии join читает {@code left.get(i)} и {@code right.get(i)}. Неразрезанная партиция -
 * {@code CoalescedPartitionSpec(p, p + 1)}; разрезанная - несколько {@code PartialReducerPartitionSpec}
 * (диапазоны map-выходов). Куски сторон соединяются декартовым произведением, как в
 * {@code OptimizeSkewedJoin}: если режется одна сторона на k кусков, вторая повторяется k раз.
 *
 * @param splitPartitions сколько партиций разрезано (0 - план менять не нужно)
 */
record SkewedPartitionSpecs(List<ShufflePartitionSpec> left, List<ShufflePartitionSpec> right, int splitPartitions) {

    static SkewedPartitionSpecs build(final SkewJoinCandidate join, final SplitPolicy policy, final SkewJoinConf conf) {
        final long[] l = join.leftSizes();
        final long[] r = join.rightSizes();
        final Map<Integer, List<ShufflePartitionSpec>> leftPieces = new HashMap<>();
        final Map<Integer, List<ShufflePartitionSpec>> rightPieces = new HashMap<>();

        for (int i = 0; i < join.numPartitions(); i++) {
            final SplitDecision decision = policy.decide(i);
            if (decision.leftTarget() > 0) {
                final List<ShufflePartitionSpec> pieces = split(join.left(), i, decision.leftTarget());
                if (pieces != null) {
                    leftPieces.put(i, pieces);
                    conf.log("  партиция %d слева: %s → %d кусков (цель %s), справа %s",
                            i, Sizes.format(l[i]), pieces.size(), Sizes.format(decision.leftTarget()), Sizes.format(r[i]));
                }
            }
            if (decision.rightTarget() > 0) {
                final List<ShufflePartitionSpec> pieces = split(join.right(), i, decision.rightTarget());
                if (pieces != null) {
                    rightPieces.put(i, pieces);
                    conf.log("  партиция %d справа: %s → %d кусков (цель %s), слева %s",
                            i, Sizes.format(r[i]), pieces.size(), Sizes.format(decision.rightTarget()), Sizes.format(l[i]));
                }
            }
        }
        final JoinReadSpecs specs = expand(join, leftPieces::get, rightPieces::get);
        return new SkewedPartitionSpecs(specs.left(), specs.right(), leftPieces.size() + rightPieces.size());
    }

    /**
     * Спецификации по готовым кускам, без журнала.
     *
     * @param leftPieces  куски партиции слева или {@code null} - партиция целиком
     * @param rightPieces то же справа
     */
    static JoinReadSpecs expand(final SkewJoinCandidate join,
                                final IntFunction<List<ShufflePartitionSpec>> leftPieces,
                                final IntFunction<List<ShufflePartitionSpec>> rightPieces) {
        final List<ShufflePartitionSpec> leftSpecs = new ArrayList<>();
        final List<ShufflePartitionSpec> rightSpecs = new ArrayList<>();
        for (int i = 0; i < join.numPartitions(); i++) {
            final List<ShufflePartitionSpec> leftParts = orWhole(leftPieces.apply(i), i, join.leftSizes()[i]);
            final List<ShufflePartitionSpec> rightParts = orWhole(rightPieces.apply(i), i, join.rightSizes()[i]);
            for (final ShufflePartitionSpec leftPart : leftParts) {
                for (final ShufflePartitionSpec rightPart : rightParts) {
                    leftSpecs.add(leftPart);
                    rightSpecs.add(rightPart);
                }
            }
        }
        return new JoinReadSpecs(leftSpecs, rightSpecs);
    }

    private static List<ShufflePartitionSpec> orWhole(final List<ShufflePartitionSpec> pieces, final int partition,
                                                      final long size) {
        return pieces != null ? pieces : List.of(whole(partition, size));
    }

    /** Партиция целиком: {@code CoalescedPartitionSpec(i, i + 1, size)}. */
    static ShufflePartitionSpec whole(final int partition, final long size) {
        return CoalescedPartitionSpec$.MODULE$.apply(partition, partition + 1, size);
    }

    /**
     * Куски по диапазонам map-выходов размером около {@code targetSize}
     * ({@code ShufflePartitionsUtil.createSkewPartitionSpecs}); {@code null}, если разрезать не вышло
     * (например, все данные партиции пришли из одной map-задачи).
     */
    static List<ShufflePartitionSpec> split(final ShuffleQueryStageExec stage, final int partition,
                                                    final long targetSize) {
        final Option<Seq<PartialReducerPartitionSpec>> specs = ShufflePartitionsUtil$.MODULE$.createSkewPartitionSpecs(
                stage.mapStats().get().shuffleId(), partition, targetSize,
                ShufflePartitionsUtil$.MODULE$.createSkewPartitionSpecs$default$4());
        if (specs.isEmpty()) {
            return null;
        }
        return new ArrayList<>(ScalaInterop.toJava(specs.get()));
    }
}
