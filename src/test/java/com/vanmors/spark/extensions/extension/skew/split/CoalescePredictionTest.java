package com.vanmors.spark.extensions.extension.skew.split;

import com.vanmors.spark.extensions.api.ScalaInterop;
import com.vanmors.spark.extensions.datagen.DataGenConfig;
import com.vanmors.spark.extensions.datagen.KeyDistribution;
import com.vanmors.spark.extensions.datagen.SyntheticDataGenerator;
import com.vanmors.spark.extensions.extension.SkewExtensions;
import com.vanmors.spark.extensions.extension.skew.JoinReadSpecs;
import com.vanmors.spark.extensions.extension.skew.SkewJoinCandidate;
import com.vanmors.spark.extensions.extension.skew.SkewJoinConf;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.UnionExec;
import org.apache.spark.sql.execution.adaptive.AQEShuffleReadExec;
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec;
import org.apache.spark.sql.execution.adaptive.QueryStageExec;
import org.apache.spark.sql.execution.adaptive.ShuffleQueryStageExec;
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec;
import org.apache.spark.sql.execution.joins.SortMergeJoinExec;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;

import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.sum;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link CoalescePrediction} против склеенных чтений sort-merge join в итоговом плане: правило и штатный
 * skew join выключены, поэтому join склеивается без кусков.
 */
class CoalescePredictionTest {

    private static final int PARTITIONS = 50;

    private static SparkSession spark;
    private static ShuffleExchangeExec joinExchange;
    private static SortMergeJoinExec join;

    @BeforeAll
    static void startSpark() {
        spark = SparkSession.builder()
                .master("local[4]")
                .appName("CoalescePredictionTest")
                .config("spark.ui.enabled", "false")
                .config("spark.driver.host", "localhost")
                .config("spark.sql.extensions", SkewExtensions.class.getName())
                .config(SkewExtensions.PRINT_STATISTICS, "false")
                .config("spark.sql.adaptive.enabled", "true")
                .config("spark.sql.adaptive.skewJoin.enabled", "false")
                .config("spark.sql.autoBroadcastJoinThreshold", "-1")
                .config("spark.sql.shuffle.partitions", String.valueOf(PARTITIONS))
                .config(SkewJoinConf.ENABLED, "false")
                .config(SkewJoinConf.LOG, "false")
                .getOrCreate();
        spark.sparkContext().setLogLevel("WARN");

        SyntheticDataGenerator gen = new SyntheticDataGenerator(spark,
                new DataGenConfig(400_000, 100_000, KeyDistribution.hotKeys(1, 0.8)));
        Dataset<Row> transactions = gen.generateTransactions(8);
        Dataset<Row> users = gen.generateUsers(4);
        Dataset<Row> q = transactions.join(users, transactions.col("user_id").equalTo(users.col("user_id")))
                .agg(count(lit(1)).as("rows"), sum("amount").as("checksum"));
        q.collectAsList();
        List<SparkPlan> nodes = nodes(((org.apache.spark.sql.classic.Dataset<?>) q).queryExecution().executedPlan());
        joinExchange = nodes.stream()
                .filter(node -> node instanceof ShuffleExchangeExec exchange && localNodes(exchange.child()).stream()
                        .anyMatch(SortMergeJoinExec.class::isInstance))
                .map(ShuffleExchangeExec.class::cast)
                .findFirst().orElseThrow();
        join = (SortMergeJoinExec) localNodes(joinExchange).stream().filter(SortMergeJoinExec.class::isInstance)
                .findFirst().orElseThrow();
    }

    @AfterAll
    static void stopSpark() {
        spark.stop();
    }

    @Test
    void tasks_whenNoSplit_matchesCoalescedReadOfExecutedPlan() {
        // Execution
        AQEShuffleReadExec read = reads(join.left()).get(0);
        JoinReadSpecs tasks = CoalescePrediction.tasks(stage(join.left()), stage(join.right()), null, settings());

        // Verification
        assertTrue(read.partitionSpecs().size() < PARTITIONS, read.toString());
        assertEquals(ScalaInterop.toJava(read.partitionSpecs()), tasks.left());
        assertEquals(ScalaInterop.toJava(reads(join.right()).get(0).partitionSpecs()), tasks.right());
    }

    @Test
    void costs_whenCoalesced_sumsBothSides() {
        // Execution
        ShuffleQueryStageExec left = stage(join.left());
        ShuffleQueryStageExec right = stage(join.right());
        long[] leftSizes = left.mapStats().get().bytesByPartitionId();
        long[] rightSizes = right.mapStats().get().bytesByPartitionId();
        long[] costs = CoalescePrediction.costs(CoalescePrediction.tasks(left, right, null, settings()),
                leftSizes, rightSizes);

        // Verification
        long total = 0;
        for (int i = 0; i < leftSizes.length; i++) {
            total += leftSizes[i] + rightSizes[i];
        }
        assertEquals(total, Arrays.stream(costs).sum());
    }

    @Test
    void singleGroup_whenJoinStageHasTwoShuffleStages_returnsTrue() {
        // Execution
        boolean single = CoalescePrediction.singleGroup(joinExchange, candidate());

        // Verification
        assertTrue(single);
    }

    @Test
    void singleGroup_whenUnionOfTwoJoins_returnsFalse() {
        // Execution: стадия join под union со вторым join, как при union двух join
        SparkPlan stage = joinExchange.child();
        SparkPlan union = new UnionExec(ScalaInterop.toScala(List.of(stage, stage)));
        boolean single = CoalescePrediction.singleGroup(union, candidate());

        // Verification
        assertFalse(single);
    }

    // ------------------------------------------------------------------ вспомогательные методы

    private static SkewJoinCandidate candidate() {
        return SkewJoinCandidate.forStages(join, stage(join.left()), stage(join.right()));
    }

    private static SkewJoinConf settings() {
        return new SkewJoinConf(((org.apache.spark.sql.classic.SparkSession) spark).sessionState().conf(), spark,
                "CoalescePredictionTest");
    }

    private static ShuffleQueryStageExec stage(SparkPlan side) {
        return (ShuffleQueryStageExec) reads(side).get(0).child();
    }

    private static List<AQEShuffleReadExec> reads(SparkPlan node) {
        return localNodes(node).stream().filter(AQEShuffleReadExec.class::isInstance)
                .map(AQEShuffleReadExec.class::cast).toList();
    }

    private static List<SparkPlan> nodes(SparkPlan root) {
        List<SparkPlan> nodes = new ArrayList<>();
        Deque<SparkPlan> stack = new ArrayDeque<>(List.of(root));
        while (!stack.isEmpty()) {
            SparkPlan node = stack.pop();
            nodes.add(node);
            if (node instanceof AdaptiveSparkPlanExec adaptive) {
                stack.push(adaptive.executedPlan());
            } else if (node instanceof QueryStageExec queryStage) {
                stack.push(queryStage.plan());
            } else {
                ScalaInterop.toJava(node.children()).forEach(stack::push);
            }
        }
        return nodes;
    }

    private static List<SparkPlan> localNodes(SparkPlan root) {
        List<SparkPlan> nodes = new ArrayList<>();
        Deque<SparkPlan> stack = new ArrayDeque<>(List.of(root));
        while (!stack.isEmpty()) {
            SparkPlan node = stack.pop();
            nodes.add(node);
            ScalaInterop.toJava(node.children()).forEach(stack::push);
        }
        return nodes;
    }
}
