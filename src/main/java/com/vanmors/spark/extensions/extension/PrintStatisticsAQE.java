package com.vanmors.spark.extensions.extension;

import com.vanmors.spark.extensions.api.PhysicalRule;
import com.vanmors.spark.extensions.api.ScalaInterop;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.adaptive.QueryStageExec;
import org.apache.spark.sql.execution.adaptive.ShuffleQueryStageExec;

import java.util.Arrays;

public class PrintStatisticsAQE extends PhysicalRule {

    @Override
    public SparkPlan apply(final SparkPlan plan) {
        var leaves = ScalaInterop.toJava(plan.collectLeaves());
        System.out.printf("[PrintStatisticsAQE] вызов: root=%s, листьев=%d%n",
                plan.nodeName(), leaves.size());

        for (SparkPlan leaf : leaves) {
            if (leaf instanceof ShuffleQueryStageExec stage
                    && stage.isMaterialized()
                    && stage.mapStats().isDefined()) {

                long[] sizes = stage.mapStats().get().bytesByPartitionId();
                long[] sorted = sizes.clone();
                Arrays.sort(sorted);
                long nonEmpty = Arrays.stream(sizes).filter(s -> s > 0).count();

                System.out.printf("  stage %d: partitions=%d, nonEmpty=%d, total=%d B, max=%d B, median=%d B%n",
                        stage.id(), sizes.length, nonEmpty,
                        Arrays.stream(sizes).sum(), sorted[sorted.length - 1],
                        sorted[sorted.length / 2]);
            }
        }
        return plan;
    }
}
