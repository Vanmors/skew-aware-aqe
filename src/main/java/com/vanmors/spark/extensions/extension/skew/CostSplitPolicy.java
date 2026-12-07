package com.vanmors.spark.extensions.extension.skew;

import java.util.Arrays;
import java.util.Locale;

/**
 * Режим {@code cost}: <b>стратегия 1</b>. Число кусков выбирает {@link CostModel} по размеру партиции,
 * объёму стадии, числу ядер и цене копий противоположной стороны.
 * <p>
 * Для партиции i:
 * <ol>
 *   <li>режется большая из сторон, которые разрешено резать для этого типа join; вторая повторяется
 *   для каждого куска;</li>
 *   <li>кандидаты — только явные выбросы: размер больше медианы × {@code skewedPartitionFactor} и не меньше
 *   {@link SkewJoinConf#MIN_PARTITION_SIZE};</li>
 *   <li>{@code k = CostModel.bestSplits(...)}; k = 1 — партиция не больше доли ядра, не режем;</li>
 *   <li>размер куска {@code ⌈S / k⌉}.</li>
 * </ol>
 */
final class CostSplitPolicy implements SplitPolicy {

    private final SkewJoinCandidate join;
    private final double factor;
    private final long minSize;
    private final int cores;
    /** W — сколько байт прочитает вся стадия join. */
    private final long work;
    private final long leftMedian;
    private final long rightMedian;
    private final int leftMappers;
    private final int rightMappers;

    CostSplitPolicy(final SkewJoinCandidate join, final SkewJoinConf conf) {
        this.join = join;
        this.factor = conf.skewFactor();
        this.minSize = conf.minPartitionSize();
        this.cores = conf.cores();
        this.work = Arrays.stream(join.leftSizes()).sum() + Arrays.stream(join.rightSizes()).sum();
        this.leftMedian = Sizes.median(join.leftSizes());
        this.rightMedian = Sizes.median(join.rightSizes());
        this.leftMappers = join.left().shuffle().numMappers();
        this.rightMappers = join.right().shuffle().numMappers();
    }

    @Override
    public SplitDecision decide(final int i) {
        final long l = join.leftSizes()[i];
        final long r = join.rightSizes()[i];
        final boolean useLeft = join.canSplitLeft() && (!join.canSplitRight() || l >= r);
        final long size = useLeft ? l : r;
        final long other = useLeft ? r : l;
        final long median = useLeft ? leftMedian : rightMedian;
        final int mappers = useLeft ? leftMappers : rightMappers;

        // Отсечь равномерные данные и мелкие партиции: резать имеет смысл только явный выброс
        if (size < minSize || size <= median * factor || mappers < 2) {
            return SplitDecision.NONE;
        }
        // Мельче диапазона map-выходов не разрезать, поэтому k ≤ числа map-задач
        final int k = CostModel.bestSplits(size, other, work, cores, mappers);
        if (k < 2) {
            return SplitDecision.NONE;
        }
        final long target = (size + k - 1) / k;
        return useLeft ? SplitDecision.left(target) : SplitDecision.right(target);
    }

    @Override
    public String describe() {
        final double coreShare = work / (double) cores;
        long biggestTask = 0;
        for (int i = 0; i < join.numPartitions(); i++) {
            biggestTask = Math.max(biggestTask, join.leftSizes()[i] + join.rightSizes()[i]);
        }
        return String.format(Locale.ROOT, "W = %s, C = %d, W/C = %s, самая большая задача %s (%.2f доли ядра)",
                Sizes.format(work), cores, Sizes.format((long) coreShare), Sizes.format(biggestTask),
                biggestTask / coreShare);
    }
}
