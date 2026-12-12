package com.vanmors.spark.extensions.extension.skew;

import org.apache.spark.network.util.JavaUtils;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.internal.SQLConf$;

import java.util.Locale;

/**
 * Настройки {@link RuntimeSkewJoin} и {@link HybridSkewJoin} и нужные им настройки Spark. Все runtime: их можно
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
     * Стратегия 2: куски перекошенных партиций соединяются hash join ({@link HybridSkewJoin}). По умолчанию false.
     * Не зависит от {@link #ENABLED}: работает поверх любого разрезания, в том числе штатного.
     */
    public static final String HASH_JOIN_ENABLED = PREFIX + "hashJoin.enabled";
    /** Предел оценки памяти хеш-таблицы одной задачи ({@link HashBuildEstimate#peak}). По умолчанию 64MB. */
    public static final String HASH_BUILD_MAX_SIZE = PREFIX + "hashBuildMaxSize";

    public static final String MODE_COST = "cost";
    public static final String MODE_SPARK = "spark";

    private final SQLConf conf;
    private final SparkSession session;
    /** Префикс строк журнала: имя правила. */
    private final String logTag;

    SkewJoinConf(final SQLConf conf, final SparkSession session, final String logTag) {
        this.conf = conf;
        this.session = session;
        this.logTag = logTag;
    }

    boolean enabled() {
        return Boolean.parseBoolean(conf.getConfString(ENABLED, "true"));
    }

    String mode() {
        return conf.getConfString(MODE, MODE_COST);
    }

    boolean isSparkMode() {
        return MODE_SPARK.equals(mode());
    }

    int cores() {
        return Integer.parseInt(conf.getConfString(CORES, String.valueOf(session.sparkContext().defaultParallelism())));
    }

    long minPartitionSize() {
        return JavaUtils.byteStringAsBytes(conf.getConfString(MIN_PARTITION_SIZE, "1MB"));
    }

    boolean hashJoinEnabled() {
        return Boolean.parseBoolean(conf.getConfString(HASH_JOIN_ENABLED, "false"));
    }

    long hashBuildMaxSize() {
        return JavaUtils.byteStringAsBytes(conf.getConfString(HASH_BUILD_MAX_SIZE, "64MB"));
    }

    // ------------------------------------------------------------------ настройки Spark

    /** {@code spark.sql.adaptive.skewJoin.skewedPartitionFactor}, по умолчанию 5. */
    double skewFactor() {
        return ((Number) conf.getConf(SQLConf$.MODULE$.SKEW_JOIN_SKEWED_PARTITION_FACTOR())).doubleValue();
    }

    /** {@code spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes}, по умолчанию 256MB. */
    long skewThreshold() {
        return ((Number) conf.getConf(SQLConf$.MODULE$.SKEW_JOIN_SKEWED_PARTITION_THRESHOLD())).longValue();
    }

    /** {@code spark.sql.adaptive.advisoryPartitionSizeInBytes}, по умолчанию 64MB. */
    long advisoryPartitionSize() {
        return ((Number) conf.getConf(SQLConf$.MODULE$.ADVISORY_PARTITION_SIZE_IN_BYTES())).longValue();
    }

    /**
     * {@code spark.sql.shuffledHashJoinFactor}, по умолчанию 3: build-сторона во столько раз меньше потоковой.
     * Штатная настройка Spark; стратегия 2 берёт её в условии {@code f * R <= наименьший кусок} (выгода по времени),
     * память ограничивает {@link #hashBuildMaxSize()}.
     */
    int hashJoinFactor() {
        return ((Number) conf.getConf(SQLConf$.MODULE$.SHUFFLE_HASH_JOIN_FACTOR())).intValue();
    }

    // ------------------------------------------------------------------ журнал

    void log(final String format, final Object... args) {
        if (Boolean.parseBoolean(conf.getConfString(LOG, "true"))) {
            System.out.println("[" + logTag + "] " + String.format(Locale.ROOT, format, args));
        }
    }
}
