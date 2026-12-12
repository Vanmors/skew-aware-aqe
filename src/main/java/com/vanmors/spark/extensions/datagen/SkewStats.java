package com.vanmors.spark.extensions.datagen;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.functions;

import java.util.List;
import java.util.Locale;

/**
 * Фактический перекос сгенерированной таблицы фактов: доли top-1/10/100 ключей против теории, число различных
 * ключей и контрольная сумма содержимого (чтобы проверить, что тот же seed воспроизводит те же данные).
 */
public record SkewStats(long rows,
                        long distinctKeys,
                        double top1Share,
                        double top10Share,
                        double top100Share,
                        double expectedTop1Share,
                        double expectedTop10Share,
                        double expectedTop100Share,
                        long checksum,
                        List<long[]> topKeys) {

    /**
     * Требует нескольких полных проходов по {@code transactions}; сначала закэшируйте датасет.
     */
    public static SkewStats compute(final Dataset<Row> transactions, final DataGenConfig config) {
        final long rows = transactions.count();
        final Dataset<Row> counts = transactions.groupBy("user_id").count();
        final long distinct = counts.count();
        final List<Row> top = counts.orderBy(functions.col("count").desc(), functions.col("user_id"))
                .limit(100).collectAsList();

        final long[] cumulative = new long[top.size() + 1];
        for (int i = 0; i < top.size(); i++) {
            cumulative[i + 1] = cumulative[i] + top.get(i).getLong(1);
        }
        final long checksum = transactions
                .select(functions.sum(functions.xxhash64(
                        functions.col("transaction_id"), functions.col("user_id"), functions.col("amount"))
                        .cast("decimal(38,0)")))
                .first().getDecimal(0).longValue();

        final KeyDistribution d = config.distribution();
        final long n = config.numUsers();
        return new SkewStats(rows, distinct,
                share(cumulative, 1, rows), share(cumulative, 10, rows), share(cumulative, 100, rows),
                d.expectedTopShare(n, 1), d.expectedTopShare(n, 10), d.expectedTopShare(n, 100),
                checksum,
                top.stream().limit(10).map(r -> new long[]{r.getLong(0), r.getLong(1)}).toList());
    }

    private static double share(final long[] cumulative, final int k, final long rows) {
        return cumulative[Math.min(k, cumulative.length - 1)] / (double) rows;
    }

    public String format() {
        final StringBuilder sb = new StringBuilder();
        sb.append(String.format(Locale.ROOT, "  rows=%,d distinct_keys=%,d checksum=%d%n", rows, distinctKeys, checksum));
        sb.append(String.format(Locale.ROOT, "  top-1   share: %7.3f%%  (expected %7.3f%%)%n", top1Share * 100, expectedTop1Share * 100));
        sb.append(String.format(Locale.ROOT, "  top-10  share: %7.3f%%  (expected %7.3f%%)%n", top10Share * 100, expectedTop10Share * 100));
        sb.append(String.format(Locale.ROOT, "  top-100 share: %7.3f%%  (expected %7.3f%%)%n", top100Share * 100, expectedTop100Share * 100));
        sb.append("  hottest keys (user_id:rows):");
        for (final long[] kv : topKeys) {
            sb.append(' ').append(kv[0]).append(':').append(kv[1]);
        }
        return sb.toString();
    }

    public static String csvHeader() {
        return "rows,distinct_keys,top1_share,top10_share,top100_share,"
                + "expected_top1_share,expected_top10_share,expected_top100_share,checksum";
    }

    public String toCsvRow() {
        return String.format(Locale.ROOT, "%d,%d,%.6f,%.6f,%.6f,%.6f,%.6f,%.6f,%d",
                rows, distinctKeys, top1Share, top10Share, top100Share,
                expectedTop1Share, expectedTop10Share, expectedTop100Share, checksum);
    }
}
