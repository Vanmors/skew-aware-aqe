package com.vanmors.spark.extensions.datagen;

import java.io.Serializable;
import java.util.SplittableRandom;

/**
 * Seeded bijection of {@code [0, n)} onto itself: {@code id = (a * rank + b) mod n}, {@code gcd(a, n) = 1}.
 * <p>
 * Maps frequency ranks of Zipf / Pareto / hot keys to key ids, so the hottest keys are spread over the id range
 * instead of being {@code 0, 1, 2, ...}. {@link #identity()} keeps {@code id = rank}.
 */
public final class KeyPermutation implements Serializable {

    private final long n;
    private final long a;
    private final long b;

    private KeyPermutation(final long n, final long a, final long b) {
        this.n = n;
        this.a = a;
        this.b = b;
    }

    public static KeyPermutation identity() {
        return new KeyPermutation(0, 1, 0);
    }

    public static KeyPermutation affine(final long n, final long seed) {
        if (n < 1) {
            throw new IllegalArgumentException("Domain size must be positive, got " + n);
        }
        // Guard against overflow of a * rank (both < n) in apply()
        if (n > 3_000_000_000L) {
            throw new IllegalArgumentException("Domain size is too large for affine permutation: " + n);
        }
        final SplittableRandom rnd = new SplittableRandom(seed ^ 0x5DEECE66DL);
        long a;
        do {
            a = n == 1 ? 1 : 1 + rnd.nextLong(n - 1);
        } while (gcd(a, n) != 1);
        return new KeyPermutation(n, a, rnd.nextLong(n));
    }

    public long apply(final long rank) {
        return n == 0 ? rank : Math.floorMod(a * rank + b, n);
    }

    private static long gcd(long x, long y) {
        while (y != 0) {
            final long t = x % y;
            x = y;
            y = t;
        }
        return x;
    }
}
