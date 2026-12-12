package com.vanmors.spark.extensions.extension.skew.split;

import com.vanmors.spark.extensions.extension.skew.SkewJoinCandidate;
import com.vanmors.spark.extensions.extension.skew.SkewJoinConf;
import org.apache.spark.sql.execution.SparkPlan;

/**
 * Решение «резать ли партицию и на какие куски» для одного join.
 */
interface SplitPolicy {

    /** Решение для партиции с номером {@code partition}. */
    SplitDecision decide(int partition);

    /** Параметры политики для журнала (пороги, W / C и т. п.). */
    String describe();

    /**
     * {@code spark} - {@link SparkSplitPolicy}; {@code cost} - {@link WaveSplitPolicy} при {@code costModel = waves},
     * если join один в своей группе склейки, иначе {@link CostSplitPolicy}.
     *
     * @param plan весь план prep-правила: по нему видно, одна ли группа склейки у стадии join
     */
    static SplitPolicy of(final SkewJoinCandidate join, final SkewJoinConf conf, final SparkPlan plan) {
        if (conf.isSparkMode()) {
            return new SparkSplitPolicy(join, conf);
        }
        if (conf.wavesModel()) {
            if (CoalescePrediction.singleGroup(plan, join)) {
                return new WaveSplitPolicy(join, conf);
            }
            conf.log("SMJ %s: в стадии несколько групп склейки, модель waves не применяется, используется bound",
                    join.join().joinType());
        }
        return new CostSplitPolicy(join, conf);
    }

    /**
     * Целевой размер куска слева и справа; 0 - сторону не резать.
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
