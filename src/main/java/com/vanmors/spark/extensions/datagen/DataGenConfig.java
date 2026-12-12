package com.vanmors.spark.extensions.datagen;

import java.io.Serializable;
import java.util.Comparator;
import java.util.Locale;
import java.util.stream.IntStream;

/**
 * Параметры одного синтетического набора: таблица фактов {@code transactions} и справочник {@code users}.
 *
 * @param numTransactions размер таблицы фактов
 * @param numUsers        число различных ключей = размер справочника без повторов
 * @param distribution    распределение {@code user_id} в таблице фактов
 * @param dimension       повтор горячих ключей в справочнике
 * @param seed            зерно генератора; одно зерно даёт одни и те же данные при любом разбиении на партиции
 * @param scrambleKeys    переводить ранги частоты в id через {@link KeyPermutation} (иначе id = ранг)
 */
public record DataGenConfig(long numTransactions,
                            long numUsers,
                            KeyDistribution distribution,
                            DimensionDuplicates dimension,
                            long seed,
                            boolean scrambleKeys) implements Serializable {

    public static final long DEFAULT_SEED = 42L;

    /** Диапазоны исследования из плана работ (этап 3). */
    public static final long TRANSACTIONS_MIN = 10_000_000L;
    public static final long TRANSACTIONS_MAX = 100_000_000L;
    public static final long USERS_MIN = 1_000_000L;
    public static final long USERS_MAX = 20_000_000L;

    public DataGenConfig {
        if (numTransactions < 1 || numUsers < 1) {
            throw new IllegalArgumentException("Table sizes must be positive");
        }
        if (distribution == null) {
            throw new IllegalArgumentException("distribution must be set");
        }
        if (dimension == null) {
            dimension = DimensionDuplicates.none();
        }
        if (dimension.topKeys() >= numUsers) {
            throw new IllegalArgumentException("dimension.topKeys must be less than numUsers");
        }
    }

    public DataGenConfig(final long numTransactions, final long numUsers, final KeyDistribution distribution) {
        this(numTransactions, numUsers, distribution, DimensionDuplicates.none(), DEFAULT_SEED, true);
    }

    public DataGenConfig withSeed(final long newSeed) {
        return new DataGenConfig(numTransactions, numUsers, distribution, dimension, newSeed, scrambleKeys);
    }

    public DataGenConfig withDimension(final DimensionDuplicates newDimension) {
        return new DataGenConfig(numTransactions, numUsers, distribution, newDimension, seed, scrambleKeys);
    }

    /** Размеры вне диапазонов исследования допустимы (отладка), но это стоит указывать в результатах. */
    public boolean isWithinResearchRanges() {
        return numTransactions >= TRANSACTIONS_MIN && numTransactions <= TRANSACTIONS_MAX
                && numUsers >= USERS_MIN && numUsers <= USERS_MAX;
    }

    public KeyPermutation keyPermutation() {
        return scrambleKeys ? KeyPermutation.affine(numUsers, seed) : KeyPermutation.identity();
    }

    /**
     * id {@code k} самых частых ключей таблицы фактов, от самого частого.
     * <p>
     * Для Zipf, Pareto и равномерного распределения ранг {@code r} (0 - самый частый) переходит в id
     * через {@link #keyPermutation()}, как и в сэмплерах. Для {@link KeyDistribution.HotKeys} - горячие ключи
     * в порядке убывания доли; больше, чем горячих ключей, взять нельзя.
     */
    public long[] hottestKeyIds(final int k) {
        if (distribution instanceof KeyDistribution.HotKeys hot) {
            if (k > hot.numHotKeys()) {
                throw new IllegalArgumentException(String.format(Locale.ROOT,
                        "Only %d hot keys are defined, requested %d", hot.numHotKeys(), k));
            }
            final long[] ids = hot.resolveHotKeyIds(numUsers, keyPermutation());
            final double[] fractions = hot.fractions();
            return IntStream.range(0, ids.length).boxed()
                    .sorted(Comparator.comparingDouble((Integer i) -> -fractions[i]))
                    .limit(k)
                    .mapToLong(i -> ids[i])
                    .toArray();
        }
        final KeyPermutation permutation = keyPermutation();
        return IntStream.range(0, k).mapToLong(permutation::apply).toArray();
    }

    /** id ключей, повторяемых в справочнике (пустой массив, если повторов нет). */
    public long[] duplicatedKeyIds() {
        return dimension.isNone() ? new long[0] : hottestKeyIds(dimension.topKeys());
    }

    public String label() {
        return String.format(Locale.ROOT, "%s tx=%d users=%d %s seed=%d%s",
                distribution.label(), numTransactions, numUsers, dimension.label(), seed,
                scrambleKeys ? "" : " ids=ranks");
    }
}
