package com.vanmors.spark.extensions.extension.skew;

import org.apache.spark.network.util.JavaUtils;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.internal.SQLConf$;

import java.util.Locale;

/**
 * Настройки {@link RuntimeSkewJoin} и нужные ему настройки Spark. Все runtime: их можно менять через
 * {@code spark.conf().set(...)} между запросами. Читаются из {@link SQLConf} текущего запроса.
 */
public final class SkewJoinConf {

    public static final String PREFIX = "spark.vanmors.skewJoin.";
    /** Включено ли правило. По умолчанию true. */
    public static final String ENABLED = PREFIX + "enabled";
    /** {@value #MODE_COST} — стратегия 1, {@value #MODE_SPARK} — повтор штатного правила. */
    public static final String MODE = PREFIX + "mode";
    /** Число ядер C в модели; по умолчанию {@code defaultParallelism}. */
    public static final String CORES = PREFIX + "cores";
    /** Партиции меньше этого размера не режутся (накладные расходы задачи). По умолчанию 1MB. */
    public static final String MIN_PARTITION_SIZE = PREFIX + "minPartitionSize";
    /** Печатать решения правила. По умолчанию true. */
    public static final String LOG = PREFIX + "log";

    public static final String MODE_COST = "cost";
    public static final String MODE_SPARK = "spark";

    private final SQLConf conf;
    private final SparkSession session;

    SkewJoinConf(final SQLConf conf, final SparkSession session) {
        this.conf = conf;
        this.session = session;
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

    // ------------------------------------------------------------------ журнал

    void log(final String format, final Object... args) {
        if (Boolean.parseBoolean(conf.getConfString(LOG, "true"))) {
            System.out.println("[RuntimeSkewJoin] " + String.format(Locale.ROOT, format, args));
        }
    }
}
