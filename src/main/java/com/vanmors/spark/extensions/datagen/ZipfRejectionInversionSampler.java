package com.vanmors.spark.extensions.datagen;

import java.io.Serializable;
import java.util.SplittableRandom;

/**
 * Точный генератор Ципфа по рангам {@code 1..n} с {@code P(k) ~ k^-s}, ожидаемые время и память O(1).
 * <p>
 * Метод rejection-inversion: W. Hörmann, G. Derflinger, "Rejection-inversion to generate variates from
 * monotone discrete distributions", ACM TOMACS 6(3), 1996. Реализация повторяет
 * {@code org.apache.commons.math3.distribution.ZipfDistribution.ZipfRejectionInversionSampler}, обобщённый
 * на области {@code long}. Верен для любого {@code s > 0}, включая {@code s = 1} (вспомогательные функции
 * обходят особенность {@code 1 / (1 - s)}).
 */
public final class ZipfRejectionInversionSampler implements Serializable {

    private final long n;
    private final double s;
    private final double hIntegralX1;
    private final double hIntegralN;
    private final double sc;

    public ZipfRejectionInversionSampler(final long n, final double s) {
        if (n < 1) {
            throw new IllegalArgumentException("Number of elements must be positive, got " + n);
        }
        if (!(s > 0)) {
            throw new IllegalArgumentException("Exponent must be positive, got " + s);
        }
        this.n = n;
        this.s = s;
        this.hIntegralX1 = hIntegral(1.5) - 1.0;
        this.hIntegralN = hIntegral(n + 0.5);
        this.sc = 2.0 - hIntegralInverse(hIntegral(2.5) - h(2));
    }

    /**
     * @return ранг в {@code [1, n]}
     */
    public long sample(final SplittableRandom rnd) {
        while (true) {
            final double u = hIntegralN + rnd.nextDouble() * (hIntegralX1 - hIntegralN);
            final double x = hIntegralInverse(u);
            long k = (long) (x + 0.5);
            if (k < 1) {
                k = 1;
            } else if (k > n) {
                k = n;
            }
            if (k - x <= sc || u >= hIntegral(k + 0.5) - h(k)) {
                return k;
            }
        }
    }

    /** {@code H(x) = (x^(1-s) - 1) / (1 - s)} или {@code log(x)} при {@code s = 1}. */
    private double hIntegral(final double x) {
        final double logX = Math.log(x);
        return helper2((1.0 - s) * logX) * logX;
    }

    /** {@code h(x) = x^-s}. */
    private double h(final double x) {
        return Math.exp(-s * Math.log(x));
    }

    private double hIntegralInverse(final double x) {
        double t = x * (1.0 - s);
        if (t < -1.0) {
            // Ограничить значение диапазоном [-1, +inf); t < -1 возможно только из-за ошибок округления
            t = -1.0;
        }
        return Math.exp(helper1(t) * x);
    }

    /** {@code log1p(x) / x}, устойчиво около 0. */
    private static double helper1(final double x) {
        if (Math.abs(x) > 1e-8) {
            return Math.log1p(x) / x;
        }
        return 1.0 - x * (0.5 - x * (1.0 / 3.0 - 0.25 * x));
    }

    /** {@code expm1(x) / x}, устойчиво около 0. */
    private static double helper2(final double x) {
        if (Math.abs(x) > 1e-8) {
            return Math.expm1(x) / x;
        }
        return 1.0 + x * 0.5 * (1.0 + x * (1.0 / 3.0) * (1.0 + 0.25 * x));
    }
}
