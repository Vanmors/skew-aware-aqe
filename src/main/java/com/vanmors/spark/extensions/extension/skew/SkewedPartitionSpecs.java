package com.vanmors.spark.extensions.extension.skew;

import com.vanmors.spark.extensions.api.ScalaInterop;
import com.vanmors.spark.extensions.extension.skew.SplitPolicy.SplitDecision;
import org.apache.spark.sql.execution.CoalescedPartitionSpec$;
import org.apache.spark.sql.execution.PartialReducerPartitionSpec;
import org.apache.spark.sql.execution.ShufflePartitionSpec;
import org.apache.spark.sql.execution.adaptive.ShufflePartitionsUtil$;
import org.apache.spark.sql.execution.adaptive.ShuffleQueryStageExec;
import scala.Option;
import scala.collection.immutable.Seq;

import java.util.ArrayList;
import java.util.List;

/**
 * Спецификации партиций для чтения обеих сторон join ({@code AQEShuffleReadExec}).
 * <p>
 * Задача i стадии join читает {@code left.get(i)} и {@code right.get(i)}. Неразрезанная партиция —
 * {@code CoalescedPartitionSpec(p, p + 1)}; разрезанная — несколько {@code PartialReducerPartitionSpec}
 * (диапазоны map-выходов). Куски сторон соединяются декартовым произведением, как в
 * {@code OptimizeSkewedJoin}: если режется одна сторона на k кусков, вторая повторяется k раз.
 *
 * @param splitPartitions сколько партиций разрезано (0 — план менять не нужно)
 */
record SkewedPartitionSpecs(List<ShufflePartitionSpec> left, List<ShufflePartitionSpec> right, int splitPartitions) {

    static SkewedPartitionSpecs build(final SkewJoinCandidate join, final SplitPolicy policy, final SkewJoinConf conf) {
        final long[] l = join.leftSizes();
        final long[] r = join.rightSizes();
        final List<ShufflePartitionSpec> leftSpecs = new ArrayList<>();
        final List<ShufflePartitionSpec> rightSpecs = new ArrayList<>();
        int splitPartitions = 0;

        for (int i = 0; i < join.numPartitions(); i++) {
            final SplitDecision decision = policy.decide(i);
            List<ShufflePartitionSpec> leftParts = List.of(whole(i, l[i]));
            List<ShufflePartitionSpec> rightParts = List.of(whole(i, r[i]));

            if (decision.leftTarget() > 0) {
                final List<ShufflePartitionSpec> pieces = split(join.left(), i, decision.leftTarget());
                if (pieces != null) {
                    leftParts = pieces;
                    splitPartitions++;
                    conf.log("  партиция %d слева: %s → %d кусков (цель %s), справа %s",
                            i, Sizes.format(l[i]), pieces.size(), Sizes.format(decision.leftTarget()), Sizes.format(r[i]));
                }
            }
            if (decision.rightTarget() > 0) {
                final List<ShufflePartitionSpec> pieces = split(join.right(), i, decision.rightTarget());
                if (pieces != null) {
                    rightParts = pieces;
                    splitPartitions++;
                    conf.log("  партиция %d справа: %s → %d кусков (цель %s), слева %s",
                            i, Sizes.format(r[i]), pieces.size(), Sizes.format(decision.rightTarget()), Sizes.format(l[i]));
                }
            }
            for (final ShufflePartitionSpec leftPart : leftParts) {
                for (final ShufflePartitionSpec rightPart : rightParts) {
                    leftSpecs.add(leftPart);
                    rightSpecs.add(rightPart);
                }
            }
        }
        return new SkewedPartitionSpecs(leftSpecs, rightSpecs, splitPartitions);
    }

    /** Партиция целиком: {@code CoalescedPartitionSpec(i, i + 1, size)}. */
    private static ShufflePartitionSpec whole(final int partition, final long size) {
        return CoalescedPartitionSpec$.MODULE$.apply(partition, partition + 1, size);
    }

    /**
     * Куски по диапазонам map-выходов размером около {@code targetSize}
     * ({@code ShufflePartitionsUtil.createSkewPartitionSpecs}); {@code null}, если разрезать не вышло
     * (например, все данные партиции пришли из одной map-задачи).
     */
    private static List<ShufflePartitionSpec> split(final ShuffleQueryStageExec stage, final int partition,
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
