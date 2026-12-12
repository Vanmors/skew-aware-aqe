package com.vanmors.spark.extensions.datagen;

import java.io.Serializable;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;
import java.util.SplittableRandom;

/**
 * Распределение ключей join ({@code user_id}) в таблице фактов.
 * <p>
 * Каждое распределение задано на конечной области ключей {@code [0, numKeys)}, где {@code numKeys} - размер
 * таблицы измерений, поэтому у каждого сгенерированного ключа есть пара в таблице измерений.
 * <p>
 * Поддерживаемые законы:
 * <ul>
 *     <li>{@link Uniform} - без перекоса;</li>
 *     <li>{@link Zipf} - закон Ципфа, {@code P(rank = k) ~ k^-s}, s в [0.5, 2.0];</li>
 *     <li>{@link Pareto} - дискретизированный Парето, {@code key = floor(X) - 1}, {@code X ~ Pareto(x_m = 1, alpha)},
 *     alpha в [1.1, 3.0];</li>
 *     <li>{@link HotKeys} - управляемый режим: 1..100 горячих ключей, в сумме 5..95% строк.</li>
 * </ul>
 * Для Ципфа и Парето самый частый ранг переводится в id ключа через {@link KeyPermutation}, чтобы горячие ключи
 * не скапливались в начале диапазона id.
 */
public sealed interface KeyDistribution extends Serializable
        permits KeyDistribution.Uniform, KeyDistribution.Zipf, KeyDistribution.Pareto, KeyDistribution.HotKeys {

    double ZIPF_S_MIN = 0.5;
    double ZIPF_S_MAX = 2.0;
    double PARETO_ALPHA_MIN = 1.1;
    double PARETO_ALPHA_MAX = 3.0;
    int HOT_KEYS_MIN = 1;
    int HOT_KEYS_MAX = 100;
    double HOT_FRACTION_MIN = 0.05;
    double HOT_FRACTION_MAX = 0.95;

    /**
     * Создаёт генератор для области ключей {@code [0, numKeys)}. Вызывается один раз на партицию на исполнителях.
     */
    KeySampler sampler(long numKeys, KeyPermutation permutation);

    /**
     * Теоретическая доля строк, которые приходятся на {@code topK} самых частых ключей.
     */
    double expectedTopShare(long numKeys, int topK);

    /**
     * Короткая понятная метка для журналов и файлов результатов (например, {@code zipf(s=1.20)}).
     */
    String label();

    /**
     * Выбирает один id ключа; использует только переданный источник случайности, чтобы результат воспроизводился.
     */
    @FunctionalInterface
    interface KeySampler {
        long sample(SplittableRandom rnd);
    }

    static Uniform uniform() {
        return new Uniform();
    }

    static Zipf zipf(final double s) {
        return new Zipf(s);
    }

    static Pareto pareto(final double alpha) {
        return new Pareto(alpha);
    }

    /**
     * {@code numHotKeys} горячих ключей поровну делят долю строк {@code totalFraction}; id ключей выбираются
     * через {@link KeyPermutation} из рангов {@code 0..numHotKeys-1}.
     */
    static HotKeys hotKeys(final int numHotKeys, final double totalFraction) {
        final double[] fractions = new double[numHotKeys];
        Arrays.fill(fractions, totalFraction / numHotKeys);
        return new HotKeys(null, fractions);
    }

    /**
     * Горячие ключи с явными id и долей для каждого ключа (например, старая настройка {@code user_id = 42}).
     */
    static HotKeys hotKeys(final long[] hotKeyIds, final double[] fractions) {
        return new HotKeys(hotKeyIds.clone(), fractions);
    }

    // ------------------------------------------------------------------------------------------------------

    record Uniform() implements KeyDistribution {

        @Override
        public KeySampler sampler(final long numKeys, final KeyPermutation permutation) {
            return rnd -> rnd.nextLong(numKeys);
        }

        @Override
        public double expectedTopShare(final long numKeys, final int topK) {
            return Math.min(topK, numKeys) / (double) numKeys;
        }

        @Override
        public String label() {
            return "uniform";
        }
    }

    // ------------------------------------------------------------------------------------------------------

    record Zipf(double s) implements KeyDistribution {

        public Zipf {
            requireInRange("Zipf exponent s", s, ZIPF_S_MIN, ZIPF_S_MAX);
        }

        @Override
        public KeySampler sampler(final long numKeys, final KeyPermutation permutation) {
            final ZipfRejectionInversionSampler zipf = new ZipfRejectionInversionSampler(numKeys, s);
            return rnd -> permutation.apply(zipf.sample(rnd) - 1);
        }

        @Override
        public double expectedTopShare(final long numKeys, final int topK) {
            final long k = Math.min(topK, numKeys);
            return generalizedHarmonic(k, s) / generalizedHarmonic(numKeys, s);
        }

        @Override
        public String label() {
            return String.format(Locale.ROOT, "zipf(s=%.2f)", s);
        }

        /**
         * H(n, s) = sum_{k=1..n} k^-s: точно для первых 10^6 слагаемых, дальше хвост по Эйлеру-Маклорену.
         */
        static double generalizedHarmonic(final long n, final double s) {
            final long exact = Math.min(n, 1_000_000L);
            double sum = 0;
            for (long k = exact; k >= 1; k--) {
                sum += Math.pow(k, -s);
            }
            if (n > exact) {
                final double a = exact;
                final double b = n;
                final double integral = Math.abs(s - 1.0) < 1e-12
                        ? Math.log(b / a)
                        : (Math.pow(b, 1 - s) - Math.pow(a, 1 - s)) / (1 - s);
                // sum_{k=a+1..b} f(k) ~ integral_a^b f + (f(b) - f(a)) / 2 + (f'(b) - f'(a)) / 12,
                // f'(x) = -s * x^(-s-1)
                sum += integral + (Math.pow(b, -s) - Math.pow(a, -s)) / 2
                        - s * (Math.pow(b, -s - 1) - Math.pow(a, -s - 1)) / 12;
            }
            return sum;
        }
    }

    // ------------------------------------------------------------------------------------------------------

    record Pareto(double alpha) implements KeyDistribution {

        public Pareto {
            requireInRange("Pareto shape alpha", alpha, PARETO_ALPHA_MIN, PARETO_ALPHA_MAX);
        }

        @Override
        public KeySampler sampler(final long numKeys, final KeyPermutation permutation) {
            final double invAlpha = 1.0 / alpha;
            return rnd -> {
                while (true) {
                    // X = (1 - U)^(-1/alpha) ~ Pareto(x_m = 1, alpha); 1 - U лежит в (0, 1]
                    final double x = Math.pow(1.0 - rnd.nextDouble(), -invAlpha);
                    final double rank = Math.floor(x) - 1;
                    // Обрезка до области ключей отбраковкой сохраняет форму головы распределения;
                    // отброшенная масса равна (numKeys + 1)^-alpha
                    if (rank < numKeys) {
                        return permutation.apply((long) rank);
                    }
                }
            };
        }

        @Override
        public double expectedTopShare(final long numKeys, final int topK) {
            // P(rank < k) = 1 - (k + 1)^-alpha, перенормировано с учётом обрезки на numKeys
            final long k = Math.min(topK, numKeys);
            return (1 - Math.pow(k + 1, -alpha)) / (1 - Math.pow(numKeys + 1, -alpha));
        }

        @Override
        public String label() {
            return String.format(Locale.ROOT, "pareto(alpha=%.2f)", alpha);
        }
    }

    // ------------------------------------------------------------------------------------------------------

    /**
     * Управляемый режим: строка попадает в горячий ключ {@code i} с вероятностью {@code fractions[i]}, иначе - в
     * холодный ключ, выбранный равномерно среди негорячих.
     *
     * @param hotKeyIds явные id или {@code null}, чтобы взять ранги {@code 0..k-1} через {@link KeyPermutation}
     */
    record HotKeys(long[] hotKeyIds, double[] fractions) implements KeyDistribution {

        public HotKeys {
            if (fractions.length < HOT_KEYS_MIN || fractions.length > HOT_KEYS_MAX) {
                throw new IllegalArgumentException(String.format(Locale.ROOT,
                        "Number of hot keys must be in [%d, %d], got %d", HOT_KEYS_MIN, HOT_KEYS_MAX, fractions.length));
            }
            if (hotKeyIds != null) {
                if (hotKeyIds.length != fractions.length) {
                    throw new IllegalArgumentException("hotKeyIds and fractions must have equal length");
                }
                if (Arrays.stream(hotKeyIds).distinct().count() != hotKeyIds.length) {
                    throw new IllegalArgumentException("hotKeyIds must be distinct: " + Arrays.toString(hotKeyIds));
                }
            }
            for (final double f : fractions) {
                if (!(f > 0)) {
                    throw new IllegalArgumentException("Hot key fractions must be positive: " + Arrays.toString(fractions));
                }
            }
            requireInRange("Total hot key fraction", Arrays.stream(fractions).sum(), HOT_FRACTION_MIN, HOT_FRACTION_MAX);
            fractions = fractions.clone();
        }

        public int numHotKeys() {
            return fractions.length;
        }

        public double totalFraction() {
            return Arrays.stream(fractions).sum();
        }

        /**
         * Фактические id горячих ключей для данной области ключей.
         */
        public long[] resolveHotKeyIds(final long numKeys, final KeyPermutation permutation) {
            if (numKeys <= fractions.length) {
                throw new IllegalArgumentException(String.format(Locale.ROOT,
                        "Key domain (%d) must be larger than the number of hot keys (%d)", numKeys, fractions.length));
            }
            final long[] ids = new long[fractions.length];
            for (int i = 0; i < ids.length; i++) {
                ids[i] = hotKeyIds != null ? hotKeyIds[i] : permutation.apply(i);
                if (ids[i] < 0 || ids[i] >= numKeys) {
                    throw new IllegalArgumentException(String.format(Locale.ROOT,
                            "Hot key id %d is outside the key domain [0, %d)", ids[i], numKeys));
                }
            }
            return ids;
        }

        @Override
        public KeySampler sampler(final long numKeys, final KeyPermutation permutation) {
            final long[] ids = resolveHotKeyIds(numKeys, permutation);
            final double[] thresholds = new double[fractions.length];
            double cumulative = 0;
            for (int i = 0; i < fractions.length; i++) {
                cumulative += fractions[i];
                thresholds[i] = cumulative;
            }
            final Set<Long> hot = new HashSet<>();
            for (final long id : ids) {
                hot.add(id);
            }
            return rnd -> {
                final double u = rnd.nextDouble();
                for (int i = 0; i < thresholds.length; i++) {
                    if (u < thresholds[i]) {
                        return ids[i];
                    }
                }
                // Холодный ключ: равномерно среди негорячих (горячих не больше 100, поэтому отбраковка дешёвая)
                long key;
                do {
                    key = rnd.nextLong(numKeys);
                } while (hot.contains(key));
                return key;
            };
        }

        @Override
        public double expectedTopShare(final long numKeys, final int topK) {
            final double[] sorted = fractions.clone();
            Arrays.sort(sorted);
            double share = 0;
            final int hotTaken = Math.min(topK, sorted.length);
            for (int i = 0; i < hotTaken; i++) {
                share += sorted[sorted.length - 1 - i];
            }
            final long coldTaken = Math.min(topK - hotTaken, numKeys - sorted.length);
            return share + coldTaken * (1 - totalFraction()) / (numKeys - sorted.length);
        }

        @Override
        public String label() {
            return String.format(Locale.ROOT, "hot_keys(k=%d,total=%.2f)", fractions.length, totalFraction());
        }

        @Override
        public boolean equals(final Object o) {
            return o instanceof HotKeys other
                    && Arrays.equals(hotKeyIds, other.hotKeyIds)
                    && Arrays.equals(fractions, other.fractions);
        }

        @Override
        public int hashCode() {
            return 31 * Arrays.hashCode(hotKeyIds) + Arrays.hashCode(fractions);
        }

        @Override
        public String toString() {
            return "HotKeys[hotKeyIds=" + Arrays.toString(hotKeyIds) + ", fractions=" + Arrays.toString(fractions) + "]";
        }
    }

    // ------------------------------------------------------------------------------------------------------

    private static void requireInRange(final String name, final double value, final double min, final double max) {
        // Небольшой эпсилон: суммы долей вида 0.07 + 0.05 + ... неточны в двоичной плавающей точке
        if (Double.isNaN(value) || value < min - 1e-9 || value > max + 1e-9) {
            throw new IllegalArgumentException(String.format(Locale.ROOT,
                    "%s must be in [%s, %s], got %s", name, min, max, value));
        }
    }
}
