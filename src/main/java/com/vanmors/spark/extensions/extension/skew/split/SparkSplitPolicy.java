package com.vanmors.spark.extensions.extension.skew.split;

import com.vanmors.spark.extensions.extension.skew.Sizes;
import com.vanmors.spark.extensions.extension.skew.SkewJoinCandidate;
import com.vanmors.spark.extensions.extension.skew.SkewJoinConf;

import java.util.Arrays;
import java.util.Locale;

/**
 * Режим {@code spark}: формулы {@code OptimizeSkewedJoin}, отдельно для каждой стороны.
 * <ul>
 *   <li>порог перекоса: {@code max(skewedPartitionThresholdInBytes, медиана × skewedPartitionFactor)};</li>
 *   <li>размер куска: {@code max(advisoryPartitionSizeInBytes, среднее неперекошенных партиций)};</li>
 *   <li>перекошенные партиции режутся с обеих сторон, если тип join это позволяет.</li>
 * </ul>
 * Нужен для проверки механики: при тех же настройках план и результат должны совпасть со штатным
 * skew join (вариант D бенчмарка против варианта B).
 */
final class SparkSplitPolicy implements SplitPolicy {

    private final SkewJoinCandidate join;
    private final long leftThreshold;
    private final long rightThreshold;
    private final long leftTarget;
    private final long rightTarget;

    SparkSplitPolicy(final SkewJoinCandidate join, final SkewJoinConf conf) {
        this.join = join;
        final double factor = conf.skewFactor();
        final long minThreshold = conf.skewThreshold();
        final long advisory = conf.advisoryPartitionSize();
        this.leftThreshold = Math.max(minThreshold, (long) (Sizes.median(join.leftSizes()) * factor));
        this.rightThreshold = Math.max(minThreshold, (long) (Sizes.median(join.rightSizes()) * factor));
        this.leftTarget = targetSize(join.leftSizes(), leftThreshold, advisory);
        this.rightTarget = targetSize(join.rightSizes(), rightThreshold, advisory);
    }

    @Override
    public SplitDecision decide(final int i) {
        return new SplitDecision(
                join.canSplitLeft() && join.leftSizes()[i] > leftThreshold ? leftTarget : 0,
                join.canSplitRight() && join.rightSizes()[i] > rightThreshold ? rightTarget : 0);
    }

    @Override
    public String describe() {
        return String.format(Locale.ROOT, "порог слева %s, справа %s; кусок слева %s, справа %s",
                Sizes.format(leftThreshold), Sizes.format(rightThreshold),
                Sizes.format(leftTarget), Sizes.format(rightTarget));
    }

    /** {@code OptimizeSkewedJoin.targetSize}: среднее неперекошенных, но не меньше advisory. */
    private static long targetSize(final long[] sizes, final long threshold, final long advisory) {
        final long[] nonSkew = Arrays.stream(sizes).filter(x -> x <= threshold).toArray();
        if (nonSkew.length == 0) {
            return advisory;
        }
        return Math.max(advisory, Arrays.stream(nonSkew).sum() / nonSkew.length);
    }
}
