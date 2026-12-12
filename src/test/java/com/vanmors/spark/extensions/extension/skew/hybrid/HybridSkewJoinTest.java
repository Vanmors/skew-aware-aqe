package com.vanmors.spark.extensions.extension.skew.hybrid;

import com.vanmors.spark.extensions.api.ScalaInterop;
import com.vanmors.spark.extensions.datagen.DataGenConfig;
import com.vanmors.spark.extensions.datagen.KeyDistribution;
import com.vanmors.spark.extensions.datagen.SyntheticDataGenerator;
import com.vanmors.spark.extensions.extension.SkewExtensions;
import com.vanmors.spark.extensions.extension.skew.SkewJoinConf;
import com.vanmors.spark.extensions.extension.skew.model.HashBuildEstimate;
import com.vanmors.spark.extensions.extension.skew.split.RuntimeSkewJoin;
import org.apache.spark.api.java.function.MapPartitionsFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.expressions.SortOrder$;
import org.apache.spark.sql.catalyst.optimizer.BuildLeft$;
import org.apache.spark.sql.catalyst.optimizer.BuildRight$;
import org.apache.spark.sql.catalyst.plans.logical.Statistics;
import org.apache.spark.sql.execution.CoalescedPartitionSpec;
import org.apache.spark.sql.execution.FilterExec;
import org.apache.spark.sql.execution.GenerateExec;
import org.apache.spark.sql.execution.InputAdapter;
import org.apache.spark.sql.execution.PartialReducerPartitionSpec;
import org.apache.spark.sql.execution.QueryExecution;
import org.apache.spark.sql.execution.ShufflePartitionSpec;
import org.apache.spark.sql.execution.SortExec;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.TakeOrderedAndProjectExec;
import org.apache.spark.sql.execution.UnionExec;
import org.apache.spark.sql.execution.WholeStageCodegenExec;
import org.apache.spark.sql.execution.adaptive.AQEShuffleReadExec;
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec;
import org.apache.spark.sql.execution.adaptive.QueryStageExec;
import org.apache.spark.sql.execution.adaptive.ShuffleQueryStageExec;
import org.apache.spark.sql.execution.aggregate.HashAggregateExec;
import org.apache.spark.sql.execution.datasources.WriteFilesExec;
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec;
import org.apache.spark.sql.execution.exchange.ValidateRequirements;
import org.apache.spark.sql.execution.joins.ShuffledHashJoinExec;
import org.apache.spark.sql.execution.joins.SortMergeJoinExec;
import org.apache.spark.sql.util.QueryExecutionListener;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.apache.spark.sql.functions.array;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.countDistinct;
import static org.apache.spark.sql.functions.desc;
import static org.apache.spark.sql.functions.explode;
import static org.apache.spark.sql.functions.hash;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.monotonically_increasing_id;
import static org.apache.spark.sql.functions.pmod;
import static org.apache.spark.sql.functions.sum;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link HybridSkewJoin} на локальной сессии: prep-фаза режет горячую партицию ({@link RuntimeSkewJoin}
 * или штатный skew join), правило переносит её куски в shuffled hash join.
 */
class HybridSkewJoinTest {

    private static final int CORES = 4;
    private static final int PARTITIONS = 50;
    private static final long TRANSACTIONS = 400_000;
    private static final long USERS = 100_000;
    private static final long HOT_KEY = 1_250;

    private static SparkSession spark;

    @BeforeAll
    static void startSpark() {
        spark = SparkSession.builder()
                .master("local[" + CORES + "]")
                .appName("HybridSkewJoinTest")
                .config("spark.ui.enabled", "false")
                .config("spark.driver.host", "localhost")
                .config("spark.sql.extensions", SkewExtensions.class.getName())
                .config(SkewExtensions.PRINT_STATISTICS, "false")
                .config("spark.sql.adaptive.enabled", "true")
                .config("spark.sql.autoBroadcastJoinThreshold", "-1")
                .config("spark.sql.shuffle.partitions", String.valueOf(PARTITIONS))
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
        spark.conf().set(SkewJoinConf.HASH_JOIN_ENABLED, "true");
        spark.conf().unset(SkewJoinConf.HASH_BUILD_MAX_SIZE);
        spark.conf().unset(SkewJoinConf.UNION_POSITION);
        spark.conf().set(SkewJoinConf.LOG, "false");
    }

    @Test
    void apply_whenHotKeyAndSmallOppositePartition_joinsPiecesWithShuffledHashJoin() {
        // Execution
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> q = joinAggregate(gen.generateTransactions(8), gen.generateUsers(4), "inner");
        Row row = q.collectAsList().get(0);

        // Verification
        assertAnswer(gen.expectedJoinAggregate(gen.generateTransactions(8)), row);
        List<SparkPlan> nodes = nodes(q);
        assertTrue(nodes.stream().anyMatch(UnionExec.class::isInstance), plan(q));
        assertEquals(1, skewSortMergeJoins(nodes).size(), plan(q));
        assertTrue(skewSortMergeJoins(nodes).get(0).logicalLink().isDefined());
        assertHashJoinOverPieces(nodes, BuildRight$.MODULE$);
        assertFalse(readsOf(skewSortMergeJoins(nodes).get(0)).stream().anyMatch(AQEShuffleReadExec::hasSkewedPartition),
                plan(q));
    }

    @Test
    void apply_whenAggregateOverJoin_liftsUnionToStageRoot() {
        // Execution
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> q = joinAggregate(gen.generateTransactions(8), gen.generateUsers(4), "inner");
        Row row = q.collectAsList().get(0);

        // Verification: каждая ветка - один блок codegen, в котором частичная агрегация слита со своим join
        assertAnswer(gen.expectedJoinAggregate(gen.generateTransactions(8)), row);
        UnionExec union = unionInJoinStage(nodes(q));
        List<SparkPlan> joins = ScalaInterop.toJava(union.children()).stream()
                .map(HybridSkewJoinTest::joinFusedWithAggregate).toList();
        assertEquals(2, joins.size(), union.toString());
        assertTrue(joins.stream().anyMatch(SortMergeJoinExec.class::isInstance), union.toString());
        assertTrue(joins.stream().anyMatch(ShuffledHashJoinExec.class::isInstance), union.toString());
    }

    @Test
    void apply_whenUnionPositionJoin_putsUnionOverJoin() {
        // Execution
        spark.conf().set(SkewJoinConf.UNION_POSITION, SkewJoinConf.UNION_JOIN);
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> q = joinAggregate(gen.generateTransactions(8), gen.generateUsers(4), "inner");
        Row row = q.collectAsList().get(0);

        // Verification: каждая ветка union - блок codegen с корнем в join
        assertAnswer(gen.expectedJoinAggregate(gen.generateTransactions(8)), row);
        List<UnionExec> unions = nodes(q).stream().filter(UnionExec.class::isInstance).map(UnionExec.class::cast)
                .toList();
        assertEquals(1, unions.size(), plan(q));
        for (SparkPlan branch : ScalaInterop.toJava(unions.get(0).children())) {
            SparkPlan root = branch instanceof WholeStageCodegenExec codegen ? codegen.child() : branch;
            assertTrue(root instanceof SortMergeJoinExec || root instanceof ShuffledHashJoinExec, plan(q));
        }
        assertHashJoinOverPieces(nodes(q), BuildRight$.MODULE$);
    }

    @Test
    void apply_whenFilterOverJoin_duplicatesFilterInBranches() {
        // Execution: предикат по правой стороне, пропускающий строки с null, остаётся над left outer join
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> q = filteredLeftOuterJoin(gen);
        Row row = q.collectAsList().get(0);
        spark.conf().set(SkewJoinConf.HASH_JOIN_ENABLED, "false");
        Dataset<Row> reference = filteredLeftOuterJoin(gen);
        Row referenceRow = reference.collectAsList().get(0);

        // Verification
        assertEquals(referenceRow, row);
        assertTrue(localNodes(stageWithJoin(nodes(reference))).stream().anyMatch(FilterExec.class::isInstance),
                plan(reference));
        UnionExec union = unionInJoinStage(nodes(q));
        for (SparkPlan branch : ScalaInterop.toJava(union.children())) {
            assertTrue(localNodes(branch).stream().anyMatch(FilterExec.class::isInstance), union.toString());
        }
        assertHashJoinOverPieces(nodes(q), BuildRight$.MODULE$);
    }

    @Test
    void apply_whenGroupByAfterJoin_keepsAnswer() {
        // Execution
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> q = groupedByAmount(gen);
        List<Row> rows = sorted(q.collectAsList());
        spark.conf().set(SkewJoinConf.HASH_JOIN_ENABLED, "false");
        List<Row> reference = sorted(groupedByAmount(gen).collectAsList());

        // Verification: частичная агрегация с ключами группировки повторена в обеих ветках
        assertEquals(reference, rows);
        assertEquals(10, rows.size());
        UnionExec union = unionInJoinStage(nodes(q));
        for (SparkPlan branch : ScalaInterop.toJava(union.children())) {
            assertTrue(localNodes(branch).stream().anyMatch(node -> node instanceof HashAggregateExec agg
                    && !agg.groupingExpressions().isEmpty()), union.toString());
        }
        assertHashJoinOverPieces(nodes(q), BuildRight$.MODULE$);
    }

    @Test
    void apply_whenNondeterministicProjectOverJoin_keepsSortMergeJoin() {
        // Execution: monotonically_increasing_id берёт индекс партиции, который начинается заново в каждой ветке union;
        // amount остаётся в shuffle, иначе горячий ключ сжимается слишком хорошо и его не режут
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> transactions = gen.generateTransactions(8);
        Dataset<Row> users = gen.generateUsers(4);
        Dataset<Row> q = transactions.join(users, transactions.col("user_id").equalTo(users.col("user_id")))
                .withColumn("id", monotonically_increasing_id())
                .agg(count(lit(1)).as("rows"), sum("amount").as("checksum"), countDistinct("id").as("ids"));
        Row row = q.collectAsList().get(0);

        // Verification
        assertAnswer(gen.expectedJoinAggregate(gen.generateTransactions(8)), row);
        assertEquals(row.getLong(0), row.getLong(2));
        assertTrue(hashJoins(nodes(q)).isEmpty(), plan(q));
        assertEquals(1, skewSortMergeJoins(nodes(q)).size(), plan(q));
    }

    @Test
    void apply_whenCodegenNodeAboveJoin_keepsSortMergeJoin() {
        // Execution: GenerateExec (explode) поддерживает codegen и не повторяется в ветках
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> transactions = gen.generateTransactions(8);
        Dataset<Row> users = gen.generateUsers(4);
        Dataset<Row> q = transactions.join(users, transactions.col("user_id").equalTo(users.col("user_id")))
                .select(explode(array(transactions.col("amount"), transactions.col("amount"))).as("a"))
                .agg(count(lit(1)).as("rows"), sum("a").as("checksum"));
        Row row = q.collectAsList().get(0);

        // Verification
        long[] expected = gen.expectedJoinAggregate(gen.generateTransactions(8));
        assertAnswer(new long[]{2 * expected[0], 2 * expected[1]}, row);
        List<SparkPlan> nodes = nodes(q);
        assertTrue(nodes.stream().anyMatch(GenerateExec.class::isInstance), plan(q));
        assertTrue(hashJoins(nodes).isEmpty(), plan(q));
        assertEquals(1, skewSortMergeJoins(nodes).size(), plan(q));
    }

    @Test
    void apply_whenDisabled_keepsSortMergeJoinOnly() {
        // Execution
        spark.conf().set(SkewJoinConf.HASH_JOIN_ENABLED, "false");
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> q = joinAggregate(gen.generateTransactions(8), gen.generateUsers(4), "inner");
        q.collectAsList();

        // Verification
        List<SparkPlan> nodes = nodes(q);
        assertTrue(hashJoins(nodes).isEmpty(), plan(q));
        assertEquals(1, skewSortMergeJoins(nodes).size(), plan(q));
    }

    @Test
    void apply_whenEstimateExceedsLimit_keepsSortMergeJoin() {
        // Execution
        spark.conf().set(SkewJoinConf.HASH_BUILD_MAX_SIZE, "1KB");
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> q = joinAggregate(gen.generateTransactions(8), gen.generateUsers(4), "inner");
        Row row = q.collectAsList().get(0);

        // Verification
        assertAnswer(gen.expectedJoinAggregate(gen.generateTransactions(8)), row);
        assertTrue(hashJoins(nodes(q)).isEmpty(), plan(q));
        assertEquals(1, skewSortMergeJoins(nodes(q)).size(), plan(q));
    }

    @Test
    void apply_whenBuiltInSkewJoin_joinsPiecesWithShuffledHashJoin() {
        // Execution: вариант B2, режет OptimizeSkewedJoin, RuntimeSkewJoin выключен
        spark.conf().set(SkewJoinConf.ENABLED, "false");
        spark.conf().set("spark.sql.adaptive.skewJoin.enabled", "true");
        spark.conf().set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "100KB");
        spark.conf().set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "100KB");
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> q = joinAggregate(gen.generateTransactions(8), gen.generateUsers(4), "inner");
        Row row = q.collectAsList().get(0);

        // Verification
        assertAnswer(gen.expectedJoinAggregate(gen.generateTransactions(8)), row);
        assertHashJoinOverPieces(nodes(q), BuildRight$.MODULE$);
    }

    @Test
    void apply_whenBuiltInSkewJoinLeftOuterWithMissingKeys_keepsUnmatchedRows() {
        // Execution: вариант B2 на left outer join, в users нет каждого третьего ключа
        spark.conf().set(SkewJoinConf.ENABLED, "false");
        spark.conf().set("spark.sql.adaptive.skewJoin.enabled", "true");
        spark.conf().set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "100KB");
        spark.conf().set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "100KB");
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> users = gen.generateUsers(4).filter("user_id % 3 != 0");
        Dataset<Row> q = joinAggregate(gen.generateTransactions(8), users, "left_outer");
        Row row = q.collectAsList().get(0);

        // Verification
        Row reference = gen.generateTransactions(8).agg(count(lit(1)), sum("amount")).first();
        assertAnswer(new long[]{reference.getLong(0), reference.getLong(1)}, row);
        assertHashJoinOverPieces(nodes(q), BuildRight$.MODULE$);
    }

    @Test
    void apply_whenJoinIsSortedWithinPartitions_keepsSortMergeJoin() {
        // Execution: RemoveRedundantSorts убирает сортировку над join, финальная стадия полагается на порядок SMJ
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> transactions = gen.generateTransactions(8);
        Dataset<Row> users = gen.generateUsers(4);
        Dataset<Row> q = transactions.join(users, transactions.col("user_id").equalTo(users.col("user_id")))
                .sortWithinPartitions(transactions.col("user_id"));
        List<Row> rows = q.collectAsList();

        // Verification
        assertEquals(TRANSACTIONS, rows.size());
        List<SparkPlan> nodes = nodes(q);
        assertTrue(nodes.stream().filter(SortExec.class::isInstance)
                .noneMatch(sort -> localNodes(sort).stream().anyMatch(SortMergeJoinExec.class::isInstance)), plan(q));
        assertTrue(nodes.stream().noneMatch(UnionExec.class::isInstance), plan(q));
        assertTrue(hashJoins(nodes).isEmpty(), plan(q));
        assertEquals(1, skewSortMergeJoins(nodes).size(), plan(q));
    }

    @Test
    void apply_whenJoinIsWrittenPartitionedByKey_writesAllRows(@TempDir Path dir) throws Exception {
        // Execution: V1Writes сортирует строки по user_id, RemoveRedundantSorts убирает эту сортировку над SMJ;
        // 1 000 пользователей - чтобы каталогов партиций было немного
        SyntheticDataGenerator gen = new SyntheticDataGenerator(spark,
                new DataGenConfig(TRANSACTIONS, 1_000, KeyDistribution.hotKeys(1, 0.8)));
        Dataset<Row> transactions = gen.generateTransactions(8);
        Dataset<Row> users = gen.generateUsers(4);
        String path = dir.resolve("out").toString();
        PlanCapture writes = new PlanCapture();
        spark.listenerManager().register(writes);
        try {
            transactions.join(users, transactions.col("user_id").equalTo(users.col("user_id")))
                    .select(transactions.col("user_id"), transactions.col("amount"))
                    .write().partitionBy("user_id").parquet(path);
            spark.sparkContext().listenerBus().waitUntilEmpty();
        } finally {
            spark.listenerManager().unregister(writes);
        }

        // Verification
        Row row = spark.read().parquet(path).agg(count(lit(1)), sum("amount")).first();
        assertAnswer(gen.expectedJoinAggregate(gen.generateTransactions(8)), row);
        List<SparkPlan> nodes = nodes(writes.single());
        assertTrue(nodes.stream().anyMatch(WriteFilesExec.class::isInstance), writes.single().toString());
        assertTrue(hashJoins(nodes).isEmpty(), writes.single().toString());
        assertEquals(1, skewSortMergeJoins(nodes).size(), writes.single().toString());
    }

    @Test
    void apply_whenMapPartitionsReadsSortedJoin_keepsOrdering() {
        // Execution: RemoveRedundantSorts убирает sortWithinPartitions над SMJ, MapPartitionsExec не сообщает
        // порядок, поэтому только логический Sort над join говорит, что строки должны остаться отсортированными
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> transactions = gen.generateTransactions(8);
        Dataset<Row> users = gen.generateUsers(4);
        Dataset<Long> q = transactions.join(users, transactions.col("user_id").equalTo(users.col("user_id")))
                .select(transactions.col("user_id"), transactions.col("amount"))
                .sortWithinPartitions("user_id")
                .mapPartitions((MapPartitionsFunction<Row, Long>) HybridSkewJoinTest::rowsIfSorted, Encoders.LONG());
        List<Long> rowsPerPartition = q.collectAsList();

        // Verification
        assertTrue(rowsPerPartition.stream().allMatch(rows -> rows >= 0), rowsPerPartition.toString());
        assertEquals(TRANSACTIONS, rowsPerPartition.stream().mapToLong(Long::longValue).sum());
        List<SparkPlan> nodes = nodes(q);
        assertTrue(nodes.stream().filter(SortExec.class::isInstance)
                .noneMatch(sort -> localNodes(sort).stream().anyMatch(SortMergeJoinExec.class::isInstance)), plan(q));
        assertTrue(hashJoins(nodes).isEmpty(), plan(q));
        assertEquals(1, skewSortMergeJoins(nodes).size(), plan(q));
    }

    @Test
    void apply_whenTopNOverJoin_joinsPiecesWithShuffledHashJoin() {
        // Execution: TakeOrderedAndProjectExec над SMJ в финальной стадии связан с логическим Sort над join
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> q = topAmounts(gen);
        List<Long> amounts = amounts(q.collectAsList());
        spark.conf().set(SkewJoinConf.HASH_JOIN_ENABLED, "false");
        List<Long> reference = amounts(topAmounts(gen).collectAsList());

        // Verification: суммы могут повторяться, поэтому сравниваются только суммы, а не строки на границе отсечения
        assertEquals(reference, amounts);
        assertEquals(20, amounts.size());
        List<SparkPlan> nodes = nodes(q);
        assertTrue(nodes.stream().anyMatch(TakeOrderedAndProjectExec.class::isInstance), plan(q));
        assertTrue(nodes.stream().anyMatch(UnionExec.class::isInstance), plan(q));
        assertHashJoinOverPieces(nodes, BuildRight$.MODULE$);
    }

    @Test
    void apply_whenTopNOrderedByJoinKey_returnsSameKeysAsSortMergeJoin() {
        // Execution: при порядке по ключу join top-N над обычным SMJ берёт префикс каждой партиции
        // (limit.scala:325,358); лимит покрывает все строки ниже горячего ключа и часть горячего ключа
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(new long[]{HOT_KEY}, new double[]{0.8}));
        long rowsBelowHotKey = gen.generateTransactions(8).filter(col("user_id").lt(HOT_KEY)).count();
        int limit = Math.toIntExact(rowsBelowHotKey + 50);
        Dataset<Row> q = firstByUserId(gen, limit);
        List<Long> userIds = userIds(q.collectAsList());
        spark.conf().set(SkewJoinConf.HASH_JOIN_ENABLED, "false");
        Dataset<Row> reference = firstByUserId(gen, limit);
        List<Long> referenceUserIds = userIds(reference.collectAsList());

        // Verification: строки горячего ключа на границе отсечения могут различаться, поэтому сравниваются только ключи
        assertTrue(rowsBelowHotKey > 0);
        assertEquals(referenceUserIds, userIds);
        assertEquals(limit, userIds.size());
        assertEquals(HOT_KEY, userIds.get(limit - 1).longValue());
        assertTrue(nodes(reference).stream().noneMatch(UnionExec.class::isInstance), plan(reference));
        assertTrue(takesPrefixOfPartitions(nodes(reference)), plan(reference));
        List<SparkPlan> nodes = nodes(q);
        assertFalse(takesPrefixOfPartitions(nodes), plan(q));
        assertTrue(nodes.stream().anyMatch(UnionExec.class::isInstance), plan(q));
        assertHashJoinOverPieces(nodes, BuildRight$.MODULE$);
    }

    @Test
    void apply_whenSparkMode_joinsPiecesWithShuffledHashJoin() {
        // Execution
        spark.conf().set(SkewJoinConf.MODE, SkewJoinConf.MODE_SPARK);
        spark.conf().set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "100KB");
        spark.conf().set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "100KB");
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> q = joinAggregate(gen.generateTransactions(8), gen.generateUsers(4), "inner");
        Row row = q.collectAsList().get(0);

        // Verification
        assertAnswer(gen.expectedJoinAggregate(gen.generateTransactions(8)), row);
        assertHashJoinOverPieces(nodes(q), BuildRight$.MODULE$);
    }

    @Test
    void apply_whenLeftOuterWithMissingKeys_keepsUnmatchedRows() {
        // Execution: в users нет каждого третьего ключа; ключ там уникален, поэтому каждая транзакция даёт одну строку
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> users = gen.generateUsers(4).filter("user_id % 3 != 0");
        Dataset<Row> q = joinAggregate(gen.generateTransactions(8), users, "left_outer");
        Row row = q.collectAsList().get(0);

        // Verification
        Row reference = gen.generateTransactions(8).agg(count(lit(1)), sum("amount")).first();
        assertAnswer(new long[]{reference.getLong(0), reference.getLong(1)}, row);
        assertHashJoinOverPieces(nodes(q), BuildRight$.MODULE$);
    }

    @Test
    void apply_whenRightOuterSkewedOnRight_buildsLeftSide() {
        // Execution: transactions справа, резать можно только правую сторону
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> users = gen.generateUsers(4);
        Dataset<Row> transactions = gen.generateTransactions(8);
        Dataset<Row> q = users.join(transactions, users.col("user_id").equalTo(transactions.col("user_id")), "right_outer")
                .agg(count(lit(1)).as("rows"), sum("amount").as("checksum"));
        Row row = q.collectAsList().get(0);

        // Verification
        assertAnswer(gen.expectedJoinAggregate(gen.generateTransactions(8)), row);
        assertEquals(TRANSACTIONS, row.getLong(0));
        assertHashJoinOverPieces(nodes(q), BuildLeft$.MODULE$);
    }

    @Test
    void apply_whenKeyIsString_keepsSortMergeJoin() {
        // Execution
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> transactions = gen.generateTransactions(8).withColumn("k", col("user_id").cast("string"));
        Dataset<Row> users = gen.generateUsers(4).withColumn("k", col("user_id").cast("string"));
        Dataset<Row> q = transactions.join(users, transactions.col("k").equalTo(users.col("k")))
                .agg(count(lit(1)).as("rows"), sum("amount").as("checksum"));
        Row row = q.collectAsList().get(0);

        // Verification
        assertAnswer(gen.expectedJoinAggregate(gen.generateTransactions(8)), row);
        assertTrue(hashJoins(nodes(q)).isEmpty(), plan(q));
        assertEquals(1, skewSortMergeJoins(nodes(q)).size(), plan(q));
    }

    @Test
    void apply_whenKeysUniform_doesNotAddUnion() {
        // Execution
        SyntheticDataGenerator gen = generator(KeyDistribution.uniform());
        Dataset<Row> q = joinAggregate(gen.generateTransactions(8), gen.generateUsers(4), "inner");
        Row row = q.collectAsList().get(0);

        // Verification
        assertEquals(TRANSACTIONS, row.getLong(0));
        List<SparkPlan> nodes = nodes(q);
        assertTrue(nodes.stream().noneMatch(UnionExec.class::isInstance), plan(q));
        assertTrue(hashJoins(nodes).isEmpty(), plan(q));
    }

    @Test
    void apply_whenBothSidesSplit_keepsPartitionInSortMergeJoin() {
        // Execution: в users добавляется ~100 000 лишних ключей, которые попадают в горячую партицию и ни с чем не
        // совпадают, поэтому горячая партиция большая с обеих сторон без взрыва join; режим spark режет обе стороны
        spark.conf().set(SkewJoinConf.MODE, SkewJoinConf.MODE_SPARK);
        spark.conf().set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "100KB");
        spark.conf().set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "100KB");
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        int hot = gen.generateTransactions(8)
                .groupBy(pmod(hash(col("user_id")), lit(PARTITIONS)).as("p")).count()
                .orderBy(desc("count")).first().getInt(0);
        Dataset<Row> extra = spark.range(USERS, USERS + 5_000_000L, 1, 4).toDF("user_id")
                .filter(pmod(hash(col("user_id")), lit(PARTITIONS)).equalTo(hot));
        Dataset<Row> users = gen.generateUsers(4).select("user_id").union(extra);
        Dataset<Row> q = joinAggregate(gen.generateTransactions(8), users, "inner");
        Row row = q.collectAsList().get(0);

        // Verification
        assertAnswer(gen.expectedJoinAggregate(gen.generateTransactions(8)), row);
        List<SparkPlan> nodes = nodes(q);
        assertTrue(hashJoins(nodes).isEmpty(), plan(q));
        SortMergeJoinExec smj = skewSortMergeJoins(nodes).get(0);
        assertTrue(readsOf(smj).stream().allMatch(AQEShuffleReadExec::hasSkewedPartition), plan(q));
    }

    @Test
    void apply_whenHotKey_buildSizeMatchesEstimate() {
        // Execution
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> q = joinAggregate(gen.generateTransactions(8), gen.generateUsers(4), "inner");
        q.collectAsList();

        // Verification: buildDataSize на задачу против оценки по runtime-статистике users (H6)
        ShuffledHashJoinExec shj = hashJoins(nodes(q)).get(0);
        AQEShuffleReadExec build = readsOf(shj.right()).get(0);
        ShuffleQueryStageExec users = (ShuffleQueryStageExec) build.child();
        int reducer = ((CoalescedPartitionSpec) build.partitionSpecs().head()).startReducerIndex();
        long[] sizes = users.mapStats().get().bytesByPartitionId();
        Statistics stats = users.getRuntimeStatistics();
        long stageRows = stats.rowCount().get().longValue();
        long rows = HashBuildEstimate.rowsOf(sizes[reducer], Arrays.stream(sizes).sum(), stageRows);
        long rowBytes = HashBuildEstimate.rowBytesOf(stats.sizeInBytes().longValue(), stageRows);
        long estimate = HashBuildEstimate.size(rows, rowBytes);
        int tasks = build.partitionSpecs().size();
        long perTask = shj.metrics().apply("buildDataSize").value() / tasks;
        assertTrue(Math.abs(perTask - estimate) <= estimate / 10,
                "buildDataSize per task " + perTask + ", estimate " + estimate);
    }

    @Test
    void rewritePlan_whenValidationFails_returnsOriginalPlan() {
        // Execution: план стадии join стратегии 1 (частичная агрегация над join), до генерации кода
        SparkPlan stagePlan = strategy1JoinStage();
        SparkPlan rejected = HybridSkewJoin.rewritePlan(stagePlan, settings(), plan -> false);
        SparkPlan accepted = HybridSkewJoin.rewritePlan(stagePlan, settings(), ValidateRequirements::validate);

        // Verification
        assertSame(stagePlan, rejected);
        assertTrue(localNodes(accepted).stream().anyMatch(UnionExec.class::isInstance), accepted.toString());
    }

    @Test
    void rewritePlan_whenRewritten_newJoinsKeepLogicalLinkOfOriginalJoin() {
        // Execution
        SparkPlan stagePlan = strategy1JoinStage();
        SortMergeJoinExec original = skewSortMergeJoins(localNodes(stagePlan)).get(0);
        SparkPlan rewritten = HybridSkewJoin.rewritePlan(stagePlan, settings(), ValidateRequirements::validate);

        // Verification
        List<SparkPlan> nodes = localNodes(rewritten);
        assertTrue(original.logicalLink().isDefined());
        assertSame(original.logicalLink().get(), hashJoins(nodes).get(0).logicalLink().get());
        assertSame(original.logicalLink().get(), skewSortMergeJoins(nodes).get(0).logicalLink().get());
    }

    @Test
    void rewritePlan_whenLifted_unionIsStageRoot() {
        // Execution
        SparkPlan stagePlan = strategy1JoinStage();
        SparkPlan rewritten = HybridSkewJoin.rewritePlan(stagePlan, settings(), ValidateRequirements::validate);

        // Verification
        assertTrue(rewritten instanceof UnionExec, rewritten.toString());
        assertTrue(ScalaInterop.toJava(rewritten.children()).stream().allMatch(HashAggregateExec.class::isInstance),
                rewritten.toString());
    }

    @Test
    void rewritePlan_whenUnionPositionJoinAndStageOutputIsOrderedByJoin_returnsOriginalPlan() {
        // Execution
        SortMergeJoinExec join = (SortMergeJoinExec) localNodes(strategy1JoinStage()).stream()
                .filter(SortMergeJoinExec.class::isInstance).findFirst().orElseThrow();
        spark.conf().set(SkewJoinConf.UNION_POSITION, SkewJoinConf.UNION_JOIN);
        SparkPlan result = HybridSkewJoin.rewritePlan(join, settings(), ValidateRequirements::validate);

        // Verification
        assertSame(join, result);
    }

    @Test
    void rewritePlan_whenStageOutputIsOrderedByJoin_returnsOriginalPlan() {
        // Execution: сам join - корень стадии, его вывод отсортирован по ключу, а union - нет
        SortMergeJoinExec join = (SortMergeJoinExec) localNodes(strategy1JoinStage()).stream()
                .filter(SortMergeJoinExec.class::isInstance).findFirst().orElseThrow();
        SparkPlan result = HybridSkewJoin.rewritePlan(join, settings(), ValidateRequirements::validate);

        // Verification
        assertSame(join, result);
    }

    // ------------------------------------------------------------------ вспомогательные методы

    /** Ребёнок exchange над skew join стратегии 1 в том виде, в каком его видят правила оптимизации стадии. */
    private static SparkPlan strategy1JoinStage() {
        spark.conf().set(SkewJoinConf.HASH_JOIN_ENABLED, "false");
        SyntheticDataGenerator gen = generator(KeyDistribution.hotKeys(1, 0.8));
        Dataset<Row> q = joinAggregate(gen.generateTransactions(8), gen.generateUsers(4), "inner");
        q.collectAsList();
        return nodes(q).stream()
                .filter(ShuffleExchangeExec.class::isInstance)
                .map(exchange -> withoutCodegen(((ShuffleExchangeExec) exchange).child()))
                .filter(child -> !skewSortMergeJoins(localNodes(child)).isEmpty())
                .findFirst().orElseThrow();
    }

    /** Union стратегии 2 как корень стадии join: ребёнок её exchange. */
    private static UnionExec unionInJoinStage(List<SparkPlan> nodes) {
        return nodes.stream()
                .filter(node -> node instanceof ShuffleExchangeExec exchange && exchange.child() instanceof UnionExec)
                .map(node -> (UnionExec) ((ShuffleExchangeExec) node).child())
                .findFirst().orElseThrow(() -> new AssertionError("no union under an exchange: " + nodes.get(0)));
    }

    /** План под exchange стадии join. */
    private static SparkPlan stageWithJoin(List<SparkPlan> nodes) {
        return nodes.stream()
                .filter(ShuffleExchangeExec.class::isInstance)
                .map(exchange -> ((ShuffleExchangeExec) exchange).child())
                .filter(child -> localNodes(child).stream().anyMatch(SortMergeJoinExec.class::isInstance))
                .findFirst().orElseThrow();
    }

    /**
     * Join блока codegen, у которого цепочка от корня (без {@code InputAdapter}) проходит {@code HashAggregateExec}
     * раньше, чем доходит до join.
     */
    private static SparkPlan joinFusedWithAggregate(SparkPlan branch) {
        assertTrue(branch instanceof WholeStageCodegenExec, branch.toString());
        SparkPlan node = ((WholeStageCodegenExec) branch).child();
        boolean aggregate = false;
        while (!(node instanceof SortMergeJoinExec || node instanceof ShuffledHashJoinExec)) {
            assertFalse(node instanceof InputAdapter, branch.toString());
            assertEquals(1, node.children().size(), branch.toString());
            aggregate |= node instanceof HashAggregateExec;
            node = node.children().head();
        }
        assertTrue(aggregate, branch.toString());
        return node;
    }

    private static Dataset<Row> filteredLeftOuterJoin(SyntheticDataGenerator gen) {
        Dataset<Row> transactions = gen.generateTransactions(8);
        Dataset<Row> users = gen.generateUsers(4);
        return transactions.join(users, transactions.col("user_id").equalTo(users.col("user_id")), "left_outer")
                .filter(users.col("user_id").isNull().or(pmod(users.col("user_id"), lit(2)).equalTo(0)))
                .agg(count(lit(1)).as("rows"), sum("amount").as("checksum"));
    }

    private static Dataset<Row> groupedByAmount(SyntheticDataGenerator gen) {
        Dataset<Row> transactions = gen.generateTransactions(8);
        Dataset<Row> users = gen.generateUsers(4);
        return transactions.join(users, transactions.col("user_id").equalTo(users.col("user_id")))
                .groupBy(pmod(transactions.col("amount"), lit(10)).as("bucket"))
                .agg(count(lit(1)).as("rows"), sum("amount").as("checksum"));
    }

    private static List<Row> sorted(List<Row> rows) {
        return rows.stream().sorted(Comparator.comparingLong(r -> r.getLong(0))).toList();
    }

    private static SkewJoinConf settings() {
        return new SkewJoinConf(((org.apache.spark.sql.classic.SparkSession) spark).sessionState().conf(), spark,
                "HybridSkewJoin");
    }

    private static SyntheticDataGenerator generator(KeyDistribution distribution) {
        return new SyntheticDataGenerator(spark, new DataGenConfig(TRANSACTIONS, USERS, distribution));
    }

    private static Dataset<Row> joinAggregate(Dataset<Row> transactions, Dataset<Row> users, String joinType) {
        return transactions.join(users, transactions.col("user_id").equalTo(users.col("user_id")), joinType)
                .agg(count(lit(1)).as("rows"), sum("amount").as("checksum"));
    }

    private static Dataset<Row> topAmounts(SyntheticDataGenerator gen) {
        Dataset<Row> transactions = gen.generateTransactions(8);
        Dataset<Row> users = gen.generateUsers(4);
        return transactions.join(users, transactions.col("user_id").equalTo(users.col("user_id")))
                .select(transactions.col("user_id"), transactions.col("amount"))
                .orderBy(desc("amount")).limit(20);
    }

    private static Dataset<Row> firstByUserId(SyntheticDataGenerator gen, int limit) {
        Dataset<Row> transactions = gen.generateTransactions(8);
        Dataset<Row> users = gen.generateUsers(4);
        return transactions.join(users, transactions.col("user_id").equalTo(users.col("user_id")))
                .select(transactions.col("user_id"), transactions.col("amount"))
                .orderBy(transactions.col("user_id")).limit(limit);
    }

    /** Видит ли единственный top-N плана своего ребёнка упорядоченным по ключам сортировки (limit.scala:322,348). */
    private static boolean takesPrefixOfPartitions(List<SparkPlan> nodes) {
        List<TakeOrderedAndProjectExec> topN = nodes.stream()
                .filter(TakeOrderedAndProjectExec.class::isInstance).map(TakeOrderedAndProjectExec.class::cast)
                .toList();
        assertEquals(1, topN.size(), String.valueOf(nodes.get(0)));
        return SortOrder$.MODULE$.orderingSatisfies(topN.get(0).child().outputOrdering(), topN.get(0).sortOrder());
    }

    private static List<Long> userIds(List<Row> rows) {
        return rows.stream().map(row -> row.getLong(0)).toList();
    }

    private static List<Long> amounts(List<Row> rows) {
        return rows.stream().map(row -> row.getLong(1)).toList();
    }

    private static void assertAnswer(long[] expected, Row row) {
        assertEquals(expected[0], row.getLong(0));
        assertEquals(expected[1], row.getLong(1));
    }

    /** Один SHJ с {@code isSkewJoin}, заданной build-стороной и только кусками на потоковой стороне. */
    private static void assertHashJoinOverPieces(List<SparkPlan> nodes, Object buildSide) {
        List<ShuffledHashJoinExec> joins = hashJoins(nodes);
        assertEquals(1, joins.size(), String.valueOf(nodes.get(0)));
        ShuffledHashJoinExec shj = joins.get(0);
        assertTrue(shj.isSkewJoin());
        assertEquals(buildSide, shj.buildSide());
        assertTrue(shj.logicalLink().isDefined());
        SparkPlan streamed = buildSide == BuildRight$.MODULE$ ? shj.left() : shj.right();
        List<ShufflePartitionSpec> specs = ScalaInterop.toJava(readsOf(streamed).get(0).partitionSpecs());
        assertFalse(specs.isEmpty());
        assertTrue(specs.stream().allMatch(PartialReducerPartitionSpec.class::isInstance), specs.toString());
    }

    /** Число строк партиции, со знаком минус, когда её первая колонка не отсортирована. */
    private static Iterator<Long> rowsIfSorted(Iterator<Row> rows) {
        long count = 0;
        long previous = Long.MIN_VALUE;
        boolean sorted = true;
        while (rows.hasNext()) {
            long key = rows.next().getLong(0);
            sorted &= key >= previous;
            previous = key;
            count++;
        }
        return List.of(sorted ? count : -count).iterator();
    }

    /** Выполненные планы запросов, завершившихся, пока слушатель зарегистрирован. */
    private static final class PlanCapture implements QueryExecutionListener {
        private final List<SparkPlan> plans = new CopyOnWriteArrayList<>();

        @Override
        public void onSuccess(String funcName, QueryExecution qe, long durationNs) {
            plans.add(qe.executedPlan());
        }

        @Override
        public void onFailure(String funcName, QueryExecution qe, Exception exception) {
            plans.add(qe.executedPlan());
        }

        SparkPlan single() {
            assertEquals(1, plans.size(), plans.toString());
            return plans.get(0);
        }
    }

    /** Все узлы итогового плана, включая планы внутри стадий запроса. */
    private static List<SparkPlan> nodes(Dataset<?> q) {
        return nodes(((org.apache.spark.sql.classic.Dataset<?>) q).queryExecution().executedPlan());
    }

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

    private static List<ShuffledHashJoinExec> hashJoins(List<SparkPlan> nodes) {
        return nodes.stream().filter(ShuffledHashJoinExec.class::isInstance).map(ShuffledHashJoinExec.class::cast).toList();
    }

    private static List<SortMergeJoinExec> skewSortMergeJoins(List<SparkPlan> nodes) {
        return nodes.stream().filter(SortMergeJoinExec.class::isInstance).map(SortMergeJoinExec.class::cast)
                .filter(SortMergeJoinExec::isSkewJoin).toList();
    }

    /** Узлы под {@code root} без захода внутрь стадий запроса. */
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

    private static List<AQEShuffleReadExec> readsOf(SparkPlan node) {
        return localNodes(node).stream().filter(AQEShuffleReadExec.class::isInstance)
                .map(AQEShuffleReadExec.class::cast).toList();
    }

    /** План в том виде, в каком его видят правила оптимизации стадии: до {@code CollapseCodegenStages}. */
    private static SparkPlan withoutCodegen(SparkPlan plan) {
        return plan.transformUp(ScalaInterop.partial((SparkPlan node) -> {
            if (node instanceof WholeStageCodegenExec codegen) {
                return codegen.child();
            }
            return node instanceof InputAdapter adapter ? adapter.child() : null;
        }));
    }

    private static String plan(Dataset<?> q) {
        return ((org.apache.spark.sql.classic.Dataset<?>) q).queryExecution().executedPlan().toString();
    }
}
