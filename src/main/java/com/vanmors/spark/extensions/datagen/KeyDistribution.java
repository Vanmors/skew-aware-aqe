package com.vanmors.spark.extensions.datagen;

import java.io.Serializable;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;
import java.util.SplittableRandom;

/**
 * Distribution of join keys ({@code user_id}) in the fact table.
 * <p>
 * Every distribution is defined over a finite key domain {@code [0, numKeys)}, where {@code numKeys} is the
 * size of the dimension table, so every generated key has a match in the dimension table.
 * <p>
 * Supported laws:
 * <ul>
 *     <li>{@link Uniform} - no skew;</li>
 *     <li>{@link Zipf} - Zipf's law, {@code P(rank = k) ~ k^-s}, s in [0.5, 2.0];</li>
 *     <li>{@link Pareto} - discretized Pareto, {@code key = floor(X) - 1}, {@code X ~ Pareto(x_m = 1, alpha)},
 *     alpha in [1.1, 3.0];</li>
 *     <li>{@link HotKeys} - controlled mode: 1..100 hot keys holding 5..95% of rows in total.</li>
 * </ul>
 * For Zipf and Pareto the most frequent rank is mapped to a key id through {@link KeyPermutation}, so hot keys
 * are not clustered at the beginning of the id range.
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
     * Creates a sampler for the key domain {@code [0, numKeys)}. Called once per partition on executors.
     */
    KeySampler sampler(long numKeys, KeyPermutation permutation);

    /**
     * Theoretical share of rows that belong to the {@code topK} most frequent keys.
     */
    double expectedTopShare(long numKeys, int topK);

    /**
     * Short human-readable label, used in logs and result files (e.g. {@code zipf(s=1.20)}).
     */
    String label();

    /**
     * Samples one key id; must use only the given random source to stay reproducible.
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
     * {@code numHotKeys} hot keys sharing {@code totalFraction} of rows equally; key ids are chosen through
     * {@link KeyPermutation} from ranks {@code 0..numHotKeys-1}.
     */
    static HotKeys hotKeys(final int numHotKeys, final double totalFraction) {
        final double[] fractions = new double[numHotKeys];
        Arrays.fill(fractions, totalFraction / numHotKeys);
        return new HotKeys(null, fractions);
    }

    /**
     * Hot keys with explicit ids and per-key fractions (e.g. the legacy {@code user_id = 42} setup).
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
         * H(n, s) = sum_{k=1..n} k^-s: exact for the first 10^6 terms, Euler-Maclaurin tail beyond that.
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
                    // X = (1 - U)^(-1/alpha) ~ Pareto(x_m = 1, alpha); 1 - U is in (0, 1]
                    final double x = Math.pow(1.0 - rnd.nextDouble(), -invAlpha);
                    final double rank = Math.floor(x) - 1;
                    // Truncation to the key domain by rejection keeps the shape of the head intact;
                    // the rejected mass is (numKeys + 1)^-alpha
                    if (rank < numKeys) {
                        return permutation.apply((long) rank);
                    }
                }
            };
        }

        @Override
        public double expectedTopShare(final long numKeys, final int topK) {
            // P(rank < k) = 1 - (k + 1)^-alpha, renormalized for truncation at numKeys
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
     * Controlled mode: row goes to hot key {@code i} with probability {@code fractions[i]}, otherwise to a cold
     * key chosen uniformly among the non-hot keys.
     *
     * @param hotKeyIds explicit ids or {@code null} to take ranks {@code 0..k-1} through {@link KeyPermutation}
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
         * Actual hot key ids for the given key domain.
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
                // Cold key: uniform over non-hot keys (at most 100 hot keys, so rejection is cheap)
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
        // Small epsilon: sums of fractions like 0.07 + 0.05 + ... are not exact in binary floating point
        if (Double.isNaN(value) || value < min - 1e-9 || value > max + 1e-9) {
            throw new IllegalArgumentException(String.format(Locale.ROOT,
                    "%s must be in [%s, %s], got %s", name, min, max, value));
        }
    }
}
