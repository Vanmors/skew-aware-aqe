package com.vanmors.spark.extensions.extension.skew.split;

import com.vanmors.spark.extensions.extension.skew.Sizes;
import com.vanmors.spark.extensions.extension.skew.SkewJoinCandidate;
import com.vanmors.spark.extensions.extension.skew.SkewJoinConf;
import com.vanmors.spark.extensions.extension.skew.model.CostModel;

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
 *   <li>кандидаты - только явные выбросы: размер больше медианы × {@code skewedPartitionFactor} и не меньше
 *   {@link SkewJoinConf#MIN_PARTITION_SIZE};</li>
 *   <li>{@code k = CostModel.bestSplits(...)}; k = 1 - партиция не больше доли ядра, не режем;</li>
 *   <li>размер куска {@code ⌈S / k⌉}.</li>
 * </ol>
 * Модель времени здесь - нижняя граница {@link CostModel} (режим {@code costModel = bound}); режим {@code waves}
 * учитывает задачи после склейки - {@link WaveSplitPolicy}.
 */
final class CostSplitPolicy implements SplitPolicy {

    private final SkewJoinCandidate join;
    private final SkewJoinConf conf;
    private final double factor;
    private final long minSize;
    private final int cores;
    /** W - сколько байт прочитает вся стадия join. */
    private final long work;
    private final long leftMedian;
    private final long rightMedian;
    private final int leftMappers;
    private final int rightMappers;

    /**
     * Явный выброс: партиция, которую имеет смысл резать.
     *
     * @param left    режется левая сторона
     * @param size    S - размер разрезаемой стороны
     * @param other   R - размер противоположной стороны
     * @param mappers число map-задач разрезаемой стороны, верхняя граница k
     */
    record Outlier(int partition, boolean left, long size, long other, int mappers) {
    }

    CostSplitPolicy(final SkewJoinCandidate join, final SkewJoinConf conf) {
        this.join = join;
        this.conf = conf;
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
        final Outlier outlier = outlier(i);
        if (outlier == null) {
            return SplitDecision.NONE;
        }
        final int k = boundSplits(outlier);
        if (k < 2) {
            conf.log("  партиция %d: не узкое место, k = 1 (S + R = %s, W/C = %s)", i,
                    Sizes.format(outlier.size() + outlier.other()), Sizes.format(work / cores));
            return SplitDecision.NONE;
        }
        return decision(outlier, k);
    }

    /**
     * Большая из сторон, которые разрешено резать, если она явный выброс.
     *
     * @return выброс или {@code null}
     */
    Outlier outlier(final int i) {
        final long l = join.leftSizes()[i];
        final long r = join.rightSizes()[i];
        final boolean useLeft = join.canSplitLeft() && (!join.canSplitRight() || l >= r);
        final long size = useLeft ? l : r;
        final long median = useLeft ? leftMedian : rightMedian;
        final int mappers = useLeft ? leftMappers : rightMappers;

        // Отсечь равномерные данные и мелкие партиции: резать имеет смысл только явный выброс
        if (size < minSize || size <= median * factor || mappers < 2) {
            return null;
        }
        return new Outlier(i, useLeft, size, useLeft ? r : l, mappers);
    }

    /** k по нижней границе {@link CostModel}; мельче диапазона map-выходов не разрезать, поэтому k ≤ числа map-задач. */
    int boundSplits(final Outlier outlier) {
        return CostModel.bestSplits(outlier.size(), outlier.other(), work, cores, outlier.mappers());
    }

    /** Цель куска {@code ⌈S / k⌉} на разрезаемой стороне. */
    static SplitDecision decision(final Outlier outlier, final int k) {
        final long target = (outlier.size() + k - 1) / k;
        return outlier.left() ? SplitDecision.left(target) : SplitDecision.right(target);
    }

    long work() {
        return work;
    }

    int cores() {
        return cores;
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
