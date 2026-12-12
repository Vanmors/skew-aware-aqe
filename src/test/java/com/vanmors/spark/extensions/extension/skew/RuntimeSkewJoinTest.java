package com.vanmors.spark.extensions.extension.skew;

import com.vanmors.spark.extensions.datagen.DataGenConfig;
import com.vanmors.spark.extensions.datagen.KeyDistribution;
import com.vanmors.spark.extensions.datagen.SyntheticDataGenerator;
import com.vanmors.spark.extensions.extension.SkewExtensions;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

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

    private static SyntheticDataGenerator generator(KeyDistribution distribution) {
        return new SyntheticDataGenerator(spark, new DataGenConfig(TRANSACTIONS, USERS, distribution));
    }

    private static Dataset<Row> joinAggregate(SyntheticDataGenerator gen, String joinType) {
        Dataset<Row> transactions = gen.generateTransactions(8);
        Dataset<Row> users = gen.generateUsers(4);
        return transactions.join(users, transactions.col("user_id").equalTo(users.col("user_id")), joinType)
                .agg(count(lit(1)).as("rows"), sum("amount").as("checksum"));
    }

    private static String finalPlan(Dataset<?> q) {
        return ((org.apache.spark.sql.classic.Dataset<?>) q).queryExecution().executedPlan().toString();
    }
}
