package com.vanmors.spark.extensions.extension.skew;

import org.apache.spark.network.util.JavaUtils;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.internal.SQLConf$;
import org.apache.spark.util.Utils;
import scala.Option;

import java.util.Locale;

/**
 * Настройки {@code RuntimeSkewJoin} и {@code HybridSkewJoin} и нужные им настройки Spark. Все runtime: их можно
 * менять через {@code spark.conf().set(...)} между запросами. Читаются из {@link SQLConf} текущего запроса.
 */
public final class SkewJoinConf {

    public static final String PREFIX = "spark.vanmors.skewJoin.";
    /** Включено ли правило. По умолчанию true. */
    public static final String ENABLED = PREFIX + "enabled";
    /** {@value #MODE_COST} - стратегия 1, {@value #MODE_SPARK} - повтор штатного правила. */
    public static final String MODE = PREFIX + "mode";
    /** Число ядер C в модели; по умолчанию {@code defaultParallelism}. */
    public static final String CORES = PREFIX + "cores";
    /** Партиции меньше этого размера не режутся (накладные расходы задачи). По умолчанию 1MB. */
    public static final String MIN_PARTITION_SIZE = PREFIX + "minPartitionSize";
    /** Печатать решения правила. По умолчанию true. */
    public static final String LOG = PREFIX + "log";
    /**
     * Стратегия 2: куски перекошенных партиций соединяются hash join ({@code HybridSkewJoin}). По умолчанию false.
     * Не зависит от {@link #ENABLED}: работает поверх любого разрезания, в том числе штатного.
     */
    public static final String HASH_JOIN_ENABLED = PREFIX + "hashJoin.enabled";
    /** Предел оценки памяти хеш-таблицы одной задачи ({@code HashBuildEstimate#peak}). По умолчанию 64MB. */
    public static final String HASH_BUILD_MAX_SIZE = PREFIX + "hashBuildMaxSize";
    /**
     * Где стратегия 2 ставит {@code Union}: {@value #UNION_LIFTED} (по умолчанию) - над цепочкой
     * {@code Project}/{@code Filter}/частичного {@code HashAggregate}, повторённой в каждой ветке ({@code UnionLift});
     * {@value #UNION_JOIN} - прямо над join (прежнее поведение, контроль в эксперименте).
     */
    public static final String UNION_POSITION = PREFIX + "hashJoin.unionPosition";
    /**
     * Модель времени стратегии 1: {@value #COST_MODEL_BOUND} (по умолчанию) - нижняя граница {@code CostModel};
     * {@value #COST_MODEL_WAVES} - списочное планирование задач после склейки ({@code WaveSplitPolicy}).
     */
    public static final String COST_MODEL = PREFIX + "costModel";

    public static final String MODE_COST = "cost";
    public static final String MODE_SPARK = "spark";
    public static final String UNION_LIFTED = "lifted";
    public static final String UNION_JOIN = "join";
    public static final String COST_MODEL_BOUND = "bound";
    public static final String COST_MODEL_WAVES = "waves";

    private final SQLConf conf;
    private final SparkSession session;
    /** Префикс строк журнала: имя правила. */
    private final String logTag;

    public SkewJoinConf(final SQLConf conf, final SparkSession session, final String logTag) {
        this.conf = conf;
        this.session = session;
        this.logTag = logTag;
    }

    public boolean enabled() {
        return Boolean.parseBoolean(conf.getConfString(ENABLED, "true"));
    }

    public String mode() {
        return conf.getConfString(MODE, MODE_COST);
    }

    public boolean isSparkMode() {
        return MODE_SPARK.equals(mode());
    }

    public int cores() {
        return Integer.parseInt(conf.getConfString(CORES, String.valueOf(session.sparkContext().defaultParallelism())));
    }

    public long minPartitionSize() {
        return JavaUtils.byteStringAsBytes(conf.getConfString(MIN_PARTITION_SIZE, "1MB"));
    }

    public boolean hashJoinEnabled() {
        return Boolean.parseBoolean(conf.getConfString(HASH_JOIN_ENABLED, "false"));
    }

    public long hashBuildMaxSize() {
        return JavaUtils.byteStringAsBytes(conf.getConfString(HASH_BUILD_MAX_SIZE, "64MB"));
    }

    public boolean liftUnion() {
        return !UNION_JOIN.equals(conf.getConfString(UNION_POSITION, UNION_LIFTED));
    }

    public boolean wavesModel() {
        return COST_MODEL_WAVES.equals(conf.getConfString(COST_MODEL, COST_MODEL_BOUND));
    }

    // ------------------------------------------------------------------ настройки Spark

    /** {@code spark.sql.adaptive.skewJoin.skewedPartitionFactor}, по умолчанию 5. */
    public double skewFactor() {
        return ((Number) conf.getConf(SQLConf$.MODULE$.SKEW_JOIN_SKEWED_PARTITION_FACTOR())).doubleValue();
    }

    /** {@code spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes}, по умолчанию 256MB. */
    public long skewThreshold() {
        return ((Number) conf.getConf(SQLConf$.MODULE$.SKEW_JOIN_SKEWED_PARTITION_THRESHOLD())).longValue();
    }

    /** {@code spark.sql.adaptive.advisoryPartitionSizeInBytes}, по умолчанию 64MB. */
    public long advisoryPartitionSize() {
        return ((Number) conf.getConf(SQLConf$.MODULE$.ADVISORY_PARTITION_SIZE_IN_BYTES())).longValue();
    }

    /**
     * {@code spark.sql.shuffledHashJoinFactor}, по умолчанию 3: build-сторона во столько раз меньше потоковой.
     * Штатная настройка Spark; стратегия 2 берёт её в условии {@code f * R <= наименьший кусок} (выгода по времени),
     * память ограничивает {@link #hashBuildMaxSize()}.
     */
    public int hashJoinFactor() {
        return ((Number) conf.getConf(SQLConf$.MODULE$.SHUFFLE_HASH_JOIN_FACTOR())).intValue();
    }

    /** {@code spark.sql.adaptive.coalescePartitions.enabled}, по умолчанию true. */
    public boolean coalesceEnabled() {
        return conf.coalesceShufflePartitionsEnabled();
    }

    /**
     * {@code minNumPartitions} склейки, как {@code CoalesceShufflePartitions.scala:59-69}: {@code minPartitionNum},
     * иначе {@code defaultParallelism} при {@code parallelismFirst}, иначе 1. Это не {@link #cores()}: C модели и
     * цель склейки - разные величины.
     */
    public int coalesceMinNumPartitions() {
        final Option<?> configured = (Option<?>) conf.getConf(SQLConf$.MODULE$.COALESCE_PARTITIONS_MIN_PARTITION_NUM());
        if (configured.isDefined()) {
            return Math.max(((Number) configured.get()).intValue(), 1);
        }
        final boolean parallelismFirst =
                (Boolean) conf.getConf(SQLConf$.MODULE$.COALESCE_PARTITIONS_PARALLELISM_FIRST());
        return parallelismFirst ? Math.max(session.sparkContext().defaultParallelism(), 1) : 1;
    }

    /**
     * {@code minPartitionSize} склейки, как {@code CoalesceShufflePartitions.scala:97-105}: в тестах Spark
     * ({@code Utils.isTesting}) не больше advisory / 5.
     */
    public long coalesceMinPartitionSize(final long advisory) {
        final long size = ((Number) conf.getConf(SQLConf$.MODULE$.COALESCE_PARTITIONS_MIN_PARTITION_SIZE())).longValue();
        return Utils.isTesting() ? Math.min(size, advisory / 5) : size;
    }

    // ------------------------------------------------------------------ журнал

    public void log(final String format, final Object... args) {
        if (Boolean.parseBoolean(conf.getConfString(LOG, "true"))) {
            System.out.println("[" + logTag + "] " + String.format(Locale.ROOT, format, args));
        }
    }
}
