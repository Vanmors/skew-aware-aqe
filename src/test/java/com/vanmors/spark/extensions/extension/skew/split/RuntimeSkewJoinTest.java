package com.vanmors.spark.extensions.extension.skew.split;

import com.vanmors.spark.extensions.api.ScalaInterop;
import com.vanmors.spark.extensions.datagen.DataGenConfig;
import com.vanmors.spark.extensions.datagen.KeyDistribution;
import com.vanmors.spark.extensions.datagen.SyntheticDataGenerator;
import com.vanmors.spark.extensions.extension.SkewExtensions;
import com.vanmors.spark.extensions.extension.skew.SkewJoinCandidate;
import com.vanmors.spark.extensions.extension.skew.SkewJoinConf;
import com.vanmors.spark.extensions.extension.skew.model.CostModel;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.execution.PartialReducerPartitionSpec;
import org.apache.spark.sql.execution.ShufflePartitionSpec;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.adaptive.AQEShuffleReadExec;
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec;
import org.apache.spark.sql.execution.adaptive.QueryStageExec;
import org.apache.spark.sql.execution.adaptive.ShuffleQueryStageExec;
import org.apache.spark.sql.execution.joins.SortMergeJoinExec;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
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
 * {@link RuntimeSkewJoin} на локальной сессии: штатный skew join выключен, правило режет перекос само.
 */
class RuntimeSkewJoinTest {

    private static final int CORES = 4;
    private static final long TRANSACTIONS = 400_000;
    private static final long USERS = 100_000;

    private static SparkSession spark;

    @BeforeAll
    static void startSpark() {
        spark = SparkSession.builder()
                .master("local[" + CORES + "]")
                .appName("RuntimeSkewJoinTest")
                .config("spark.ui.enabled", "false")
                .config("spark.driver.host", "localhost")
                .config("spark.sql.extensions", SkewExtensions.class.getName())
                .config(SkewExtensions.PRINT_STATISTICS, "false")
                .config("spark.sql.adaptive.enabled", "true")
                .config("spark.sql.autoBroadcastJoinThreshold", "-1")
                .config("spark.sql.shuffle.partitions", "50")
                .getOrCreate();
        spark.sparkContext().setLogLevel("WARN");
    }

    @AfterAll
    static void stopSpark() {
        spark.stop();
    }

    @BeforeEach
    void resetConf() {
        spark.conf().set("spark.sql.adaptive.skewJoin.enabled", "false");
        spark.conf().unset("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes");
        spark.conf().unset("spark.sql.adaptive.advisoryPartitionSizeInBytes");
        spark.conf().set(SkewJoinConf.ENABLED, "true");
        spark.conf().set(SkewJoinConf.MODE, SkewJoinConf.MODE_COST);
        spark.conf().set(SkewJoinConf.MIN_PARTITION_SIZE, "0");
        spark.conf().set(SkewJoinConf.HASH_JOIN_ENABLED, "false");
        spark.conf().set(SkewJoinConf.LOG, "false");
        spark.conf().unset(SkewJoinConf.COST_MODEL);
    }

    @Test
    void apply_whenHotKeyExceedsCoreShare_splitsAndKeepsResult() {
        // Execution
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> q = joinAggregate(gen, "inner");
        Row row = q.collectAsList().get(0);

        // Verification
        long[] expected = gen.expectedJoinAggregate(gen.generateTransactions(8));
        assertEquals(expected[0], row.getLong(0));
        assertEquals(expected[1], row.getLong(1));
        assertTrue(finalPlan(q).contains("skew=true"), finalPlan(q));
        assertFalse(finalPlan(q).contains("ShuffledHashJoin"), finalPlan(q));
    }

    @Test
    void apply_whenSparkMode_reproducesBuiltInSkewJoin() {
        // Execution: настройки как у варианта B, но вместо OptimizeSkewedJoin - правило
        spark.conf().set(SkewJoinConf.MODE, SkewJoinConf.MODE_SPARK);
        spark.conf().set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "100KB");
        spark.conf().set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "100KB");
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> q = joinAggregate(gen, "inner");
        Row row = q.collectAsList().get(0);

        // Verification
        long[] expected = gen.expectedJoinAggregate(gen.generateTransactions(8));
        assertEquals(expected[0], row.getLong(0));
        assertEquals(expected[1], row.getLong(1));
        assertTrue(finalPlan(q).contains("skew=true"), finalPlan(q));
    }

    @Test
    void apply_whenKeysUniform_doesNotSplit() {
        // Execution
        SyntheticDataGenerator gen = generator(KeyDistribution.uniform());
        Dataset<Row> q = joinAggregate(gen, "inner");
        Row row = q.collectAsList().get(0);

        // Verification
        assertEquals(TRANSACTIONS, row.getLong(0));
        assertFalse(finalPlan(q).contains("skew=true"), finalPlan(q));
    }

    @Test
    void apply_whenDisabled_doesNotSplit() {
        // Execution
        spark.conf().set(SkewJoinConf.ENABLED, "false");
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> q = joinAggregate(gen, "inner");
        q.collectAsList();

        // Verification
        assertFalse(finalPlan(q).contains("skew=true"), finalPlan(q));
    }

    @Test
    void apply_whenLeftOuterWithMissingKeys_keepsUnmatchedRows() {
        // Execution: в users нет каждого третьего ключа; левая сторона режется, строки без пары остаются
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> transactions = gen.generateTransactions(8);
        Dataset<Row> users = gen.generateUsers(4).filter("user_id % 3 != 0");
        Dataset<Row> q = transactions.join(users, transactions.col("user_id").equalTo(users.col("user_id")), "left_outer")
                .agg(count(lit(1)).as("rows"), sum("amount").as("checksum"));
        Row row = q.collectAsList().get(0);

        // Verification: ключ в users уникален, поэтому каждая транзакция даёт ровно одну строку
        Row reference = gen.generateTransactions(8).agg(count(lit(1)), sum("amount")).first();
        assertEquals(reference.getLong(0), row.getLong(0));
        assertEquals(reference.getLong(1), row.getLong(1));
        assertTrue(finalPlan(q).contains("skew=true"), finalPlan(q));
    }

    @Test
    void apply_whenWavesModel_predictedTasksMatchExecutedPlan() {
        // Execution
        spark.conf().set(SkewJoinConf.COST_MODEL, SkewJoinConf.COST_MODEL_WAVES);
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> q = joinAggregate(gen, "inner");
        Row row = q.collectAsList().get(0);

        // Verification: политика, собранная по стадиям итогового плана, предсказывает задачи, которые запустил Spark
        long[] expected = gen.expectedJoinAggregate(gen.generateTransactions(8));
        assertEquals(expected[0], row.getLong(0));
        assertEquals(expected[1], row.getLong(1));
        SortMergeJoinExec smj = skewJoin(q);
        AQEShuffleReadExec read = reads(smj.left()).get(0);
        WaveSplitPolicy policy = new WaveSplitPolicy(candidate(smj), settings());
        assertEquals(read.partitionSpecs().size(), policy.predictedTasks(), policy.describe());
    }

    @Test
    void apply_whenWavesModel_doesNotExceedOneWaveWhenPossible() {
        // Execution
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> bound = joinAggregate(gen, "inner");
        bound.collectAsList();
        spark.conf().set(SkewJoinConf.COST_MODEL, SkewJoinConf.COST_MODEL_WAVES);
        Dataset<Row> waves = joinAggregate(gen, "inner");
        Row row = waves.collectAsList().get(0);

        // Verification: на этих данных модель bound даёт задач больше, чем ядер (вторая волна), модель waves
        // тоже режет, но укладывается в одну волну
        long[] expected = gen.expectedJoinAggregate(gen.generateTransactions(8));
        assertEquals(expected[0], row.getLong(0));
        assertEquals(expected[1], row.getLong(1));
        int boundTasks = reads(skewJoin(bound).left()).get(0).partitionSpecs().size();
        int wavesTasks = reads(skewJoin(waves).left()).get(0).partitionSpecs().size();
        assertTrue(boundTasks > CORES, "bound " + boundTasks);
        assertTrue(wavesTasks <= CORES, "waves " + wavesTasks);
    }

    @Test
    void apply_whenBoundModel_keepsPreviousSplit() {
        // Execution
        spark.conf().set(SkewJoinConf.COST_MODEL, SkewJoinConf.COST_MODEL_BOUND);
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> q = joinAggregate(gen, "inner");
        q.collectAsList();

        // Verification: горячая партиция режется на куски k = CostModel.bestSplits, как до модели волн
        SortMergeJoinExec smj = skewJoin(q);
        SkewJoinCandidate join = candidate(smj);
        long[] l = join.leftSizes();
        long[] r = join.rightSizes();
        int hot = 0;
        for (int i = 1; i < l.length; i++) {
            hot = l[i] > l[hot] ? i : hot;
        }
        long work = Arrays.stream(l).sum() + Arrays.stream(r).sum();
        int k = CostModel.bestSplits(l[hot], r[hot], work, CORES, join.left().shuffle().numMappers());
        List<ShufflePartitionSpec> expectedPieces = SkewedPartitionSpecs.split(join.left(), hot, (l[hot] + k - 1) / k);
        List<ShufflePartitionSpec> pieces = ScalaInterop.toJava(reads(smj.left()).get(0).partitionSpecs()).stream()
                .filter(PartialReducerPartitionSpec.class::isInstance).toList();
        assertTrue(k >= 2, "k = " + k);
        assertEquals(expectedPieces, pieces);
    }

    @Test
    void apply_whenFullOuterJoin_doesNotSplit() {
        // Execution: у full outer join нельзя резать ни одну сторону
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> q = joinAggregate(gen, "full_outer");
        Row row = q.collectAsList().get(0);

        // Verification: пользователи без пары добавляют строки без amount
        long[] expected = gen.expectedJoinAggregate(gen.generateTransactions(8));
        assertTrue(row.getLong(0) >= TRANSACTIONS);
        assertEquals(expected[1], row.getLong(1));
        assertFalse(finalPlan(q).contains("skew=true"), finalPlan(q));
    }

    private static SyntheticDataGenerator generator(KeyDistribution distribution) {
        return new SyntheticDataGenerator(spark, new DataGenConfig(TRANSACTIONS, USERS, distribution));
    }

    private static Dataset<Row> joinAggregate(SyntheticDataGenerator gen, String joinType) {
        Dataset<Row> transactions = gen.generateTransactions(8);
        Dataset<Row> users = gen.generateUsers(4);
        return transactions.join(users, transactions.col("user_id").equalTo(users.col("user_id")), joinType)
                .agg(count(lit(1)).as("rows"), sum("amount").as("checksum"));
    }

    private static SkewJoinConf settings() {
        return new SkewJoinConf(((org.apache.spark.sql.classic.SparkSession) spark).sessionState().conf(), spark,
                "RuntimeSkewJoin");
    }

    /** Кандидат по стадиям join итогового плана. */
    private static SkewJoinCandidate candidate(SortMergeJoinExec smj) {
        return SkewJoinCandidate.forStages(smj, (ShuffleQueryStageExec) reads(smj.left()).get(0).child(),
                (ShuffleQueryStageExec) reads(smj.right()).get(0).child());
    }

    private static SortMergeJoinExec skewJoin(Dataset<?> q) {
        return nodes(((org.apache.spark.sql.classic.Dataset<?>) q).queryExecution().executedPlan()).stream()
                .filter(node -> node instanceof SortMergeJoinExec smj && smj.isSkewJoin())
                .map(SortMergeJoinExec.class::cast)
                .findFirst().orElseThrow(() -> new AssertionError(finalPlan(q)));
    }

    /** Чтения shuffle под {@code node}, без захода в стадии. */
    private static List<AQEShuffleReadExec> reads(SparkPlan node) {
        List<AQEShuffleReadExec> reads = new ArrayList<>();
        Deque<SparkPlan> stack = new ArrayDeque<>(List.of(node));
        while (!stack.isEmpty()) {
            SparkPlan current = stack.pop();
            if (current instanceof AQEShuffleReadExec read) {
                reads.add(read);
            } else {
                ScalaInterop.toJava(current.children()).forEach(stack::push);
            }
        }
        return reads;
    }

    /** Все узлы итогового плана, с заходом в стадии. */
    private static List<SparkPlan> nodes(SparkPlan root) {
        List<SparkPlan> nodes = new ArrayList<>();
        Deque<SparkPlan> stack = new ArrayDeque<>(List.of(root));
        while (!stack.isEmpty()) {
            SparkPlan node = stack.pop();
            nodes.add(node);
            if (node instanceof AdaptiveSparkPlanExec adaptive) {
                stack.push(adaptive.executedPlan());
            } else if (node instanceof QueryStageExec stage) {
                stack.push(stage.plan());
            } else {
                ScalaInterop.toJava(node.children()).forEach(stack::push);
            }
        }
        return nodes;
    }

    private static String finalPlan(Dataset<?> q) {
        return ((org.apache.spark.sql.classic.Dataset<?>) q).queryExecution().executedPlan().toString();
    }
}
