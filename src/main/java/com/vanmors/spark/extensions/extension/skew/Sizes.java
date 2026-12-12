package com.vanmors.spark.extensions.extension.skew;

import java.util.Arrays;
import java.util.Locale;

/**
 * Размеры партиций: медиана как в Spark и вывод для журнала.
 */
public final class Sizes {

    private Sizes() {
    }

    /** Медиана как {@code Utils.median} в Spark: по всем партициям, включая пустые, не меньше 1. */
    public static long median(final long[] sizes) {
        final long[] sorted = sizes.clone();
        Arrays.sort(sorted);
        final int n = sorted.length;
        final long m = n % 2 == 0 ? (sorted[n / 2] + sorted[n / 2 - 1]) / 2 : sorted[n / 2];
        return Math.max(m, 1);
    }

    public static String format(final long bytes) {
        if (bytes >= 1L << 20) {
            return String.format(Locale.ROOT, "%.1f MiB", bytes / 1048576.0);
        }
        if (bytes >= 1L << 10) {
            return String.format(Locale.ROOT, "%.1f KiB", bytes / 1024.0);
        }
        return bytes + " B";
    }
}
