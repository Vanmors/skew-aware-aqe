package com.vanmors.spark.extensions.extension.skew;

/**
 * Решение «резать ли партицию и на какие куски» для одного join.
 */
interface SplitPolicy {

    /** Решение для партиции с номером {@code partition}. */
    SplitDecision decide(int partition);

    /** Параметры политики для журнала (пороги, W / C и т. п.). */
    String describe();

    static SplitPolicy of(final SkewJoinCandidate join, final SkewJoinConf conf) {
        return conf.isSparkMode() ? new SparkSplitPolicy(join, conf) : new CostSplitPolicy(join, conf);
    }

    /**
     * Целевой размер куска слева и справа; 0 — сторону не резать.
     * Реальное число кусков определит {@code createSkewPartitionSpecs} по размерам map-выходов.
     */
    record SplitDecision(long leftTarget, long rightTarget) {

        static final SplitDecision NONE = new SplitDecision(0, 0);

        static SplitDecision left(final long target) {
            return new SplitDecision(target, 0);
        }

        static SplitDecision right(final long target) {
            return new SplitDecision(0, target);
        }
    }
}
