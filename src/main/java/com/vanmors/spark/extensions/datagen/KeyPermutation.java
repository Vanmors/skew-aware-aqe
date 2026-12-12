package com.vanmors.spark.extensions.datagen;

import java.io.Serializable;
import java.util.SplittableRandom;

/**
 * Биекция {@code [0, n)} на себя, заданная seed: {@code id = (a * rank + b) mod n}, {@code gcd(a, n) = 1}.
 * <p>
 * Переводит ранги частоты Ципфа / Парето / горячих ключей в id ключей, чтобы самые горячие ключи были разбросаны
 * по диапазону id, а не шли как {@code 0, 1, 2, ...}. {@link #identity()} оставляет {@code id = rank}.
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
        // Защита от переполнения a * rank (оба < n) в apply()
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
