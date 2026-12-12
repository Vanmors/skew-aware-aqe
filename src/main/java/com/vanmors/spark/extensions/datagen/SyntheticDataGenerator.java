package com.vanmors.spark.extensions.datagen;

import org.apache.spark.api.java.function.MapPartitionsFunction;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.SplittableRandom;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.concat;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.sum;
import static org.apache.spark.sql.functions.when;

/**
 * Генератор синтетической нагрузки для соединения {@code transactions ⋈ users} по {@code user_id}.
 * <ul>
 *   <li>{@code transactions}: {@code transaction_id long, user_id long, amount long} - ключи распределены
 *   по {@link KeyDistribution} (Ципф, Парето, горячие ключи, равномерно); {@code amount} - сумма в копейках,
 *   0..99 999, целое число, чтобы контрольная сумма считалась точно.</li>
 *   <li>{@code users}: {@code user_id long, name string} - каждый ключ домена {@code [0, numUsers)} один раз,
 *   а горячие ключи из {@link DimensionDuplicates} - по {@code copies} раз.</li>
 * </ul>
 * Воспроизводимость: все случайные значения строки берутся из {@link SplittableRandom} с зерном
 * {@code mix(seed, transaction_id)}, поэтому данные зависят только от {@link DataGenConfig}, а не от числа
 * партиций, исполнителей или ядер - одинаковы в Docker и на облачном кластере.
 * <p>
 * Перенесено из DataSkewAnalysis ({@code com.vanmors.dataskew.datagen}) с двумя изменениями: целочисленный
 * {@code amount} и повтор горячих ключей в справочнике.
 */
public class SyntheticDataGenerator {

    public static final StructType TRANSACTIONS_SCHEMA = new StructType()
            .add("transaction_id", DataTypes.LongType, false)
            .add("user_id", DataTypes.LongType, false)
            .add("amount", DataTypes.LongType, false);

    /** Верхняя граница {@code amount} (не включая): суммы от 0 до 999,99 в копейках. */
    public static final long AMOUNT_BOUND = 100_000L;

    private static final long GOLDEN_GAMMA = 0x9E3779B97F4A7C15L;

    private final SparkSession spark;

    private final DataGenConfig config;

    public SyntheticDataGenerator(final SparkSession spark, final DataGenConfig config) {
        this.spark = spark;
        this.config = config;
    }

    public DataGenConfig config() {
        return config;
    }

    /**
     * @param numPartitions число map-задач чтения; влияет только на физическое разбиение, не на значения
     */
    public Dataset<Row> generateTransactions(final int numPartitions) {
        final DataGenConfig cfg = config;
        final MapPartitionsFunction<Long, Row> generate = ids -> generatePartition(cfg, ids);
        return spark.range(0, cfg.numTransactions(), 1, numPartitions)
                .mapPartitions(generate, Encoders.row(TRANSACTIONS_SCHEMA));
    }

    // Статический намеренно: замыкание не должно захватывать генератор (SparkSession не сериализуется)
    private static Iterator<Row> generatePartition(final DataGenConfig cfg, final Iterator<Long> ids) {
        // Сэмплер создаётся на исполнителе один раз на партицию (Zipf заранее считает константы)
        final KeyDistribution.KeySampler sampler = cfg.distribution().sampler(cfg.numUsers(), cfg.keyPermutation());
        return new Iterator<>() {
            @Override
            public boolean hasNext() {
                return ids.hasNext();
            }

            @Override
            public Row next() {
                final long id = ids.next();
                final SplittableRandom rnd = rowRandom(cfg.seed(), id);
                final long userId = sampler.sample(rnd);
                final long amount = rnd.nextLong(AMOUNT_BOUND);
                return RowFactory.create(id, userId, amount);
            }
        };
    }

    /**
     * Справочник: каждый ключ домена один раз; ключи из {@link DataGenConfig#duplicatedKeyIds()} ещё
     * {@code copies - 1} раз (строки различаются по {@code name}). Случайности нет.
     *
     * @param numPartitions число map-задач чтения
     */
    public Dataset<Row> generateUsers(final int numPartitions) {
        final Dataset<Row> base = spark.range(0, config.numUsers(), 1, numPartitions).toDF("user_id")
                .withColumn("name", concat(lit("user_"), col("user_id").cast(DataTypes.StringType)));
        final long[] duplicated = config.duplicatedKeyIds();
        if (duplicated.length == 0) {
            return base;
        }
        final List<Long> ids = Arrays.stream(duplicated).boxed().toList();
        final Dataset<Row> extra = spark.createDataset(ids, Encoders.LONG()).toDF("user_id")
                .crossJoin(spark.range(1, config.dimension().copies()).toDF("copy"))
                .select(col("user_id"),
                        concat(lit("user_"), col("user_id").cast(DataTypes.StringType),
                                lit("_"), col("copy").cast(DataTypes.StringType)).as("name"));
        return base.unionByName(extra);
    }

    /**
     * Эталон для {@code transactions ⋈ users} с {@code count(1)} и {@code sum(amount)}, посчитанный без
     * соединения: строка транзакции даёт столько строк результата, сколько строк с её ключом в справочнике.
     *
     * @return {@code [rows, checksum]}
     */
    public long[] expectedJoinAggregate(final Dataset<Row> transactions) {
        final long[] duplicated = config.duplicatedKeyIds();
        final Column multiplicity = duplicated.length == 0
                ? lit(1L)
                : when(col("user_id").isin((Object[]) Arrays.stream(duplicated).boxed().toArray(Long[]::new)),
                        lit((long) config.dimension().copies()))
                .otherwise(lit(1L));
        final Row r = transactions
                .select(sum(multiplicity).as("rows"), sum(col("amount").multiply(multiplicity)).as("checksum"))
                .first();
        return new long[]{r.getLong(0), r.getLong(1)};
    }

    /** Независимый поток для строки: финализатор SplitMix64 над {@code seed + id * golden gamma}. */
    static SplittableRandom rowRandom(final long seed, final long id) {
        long z = seed + (id + 1) * GOLDEN_GAMMA;
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return new SplittableRandom(z ^ (z >>> 31));
    }
}
