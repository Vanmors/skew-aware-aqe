package com.vanmors.spark.extensions.datagen;

import java.io.Serializable;
import java.util.Locale;

/**
 * Повтор горячих ключей в таблице-справочнике {@code users}: у {@code topKeys} самых частых ключей
 * таблицы {@code transactions} в справочнике по {@code copies} строк, у остальных ключей - по одной.
 * <p>
 * Нужен для связи «многие-ко-многим»: при разрезании перекошенной партиции каждый кусок заново читает
 * соответствующую партицию справочника, и цена этой репликации растёт с {@code copies}
 * (проблема 3 стратегии 1). Результат соединения для горячего ключа растёт в {@code copies} раз.
 *
 * @param topKeys число самых частых ключей, которые повторяются; 0 - справочник с уникальным ключом
 * @param copies  число строк справочника на каждый такой ключ, не меньше 1
 */
public record DimensionDuplicates(int topKeys, int copies) implements Serializable {

    public static final int MAX_TOP_KEYS = 100;
    public static final int MAX_COPIES = 1_000_000;

    public DimensionDuplicates {
        if (topKeys < 0 || topKeys > MAX_TOP_KEYS) {
            throw new IllegalArgumentException(String.format(Locale.ROOT,
                    "topKeys must be in [0, %d], got %d", MAX_TOP_KEYS, topKeys));
        }
        if (copies < 1 || copies > MAX_COPIES) {
            throw new IllegalArgumentException(String.format(Locale.ROOT,
                    "copies must be in [1, %d], got %d", MAX_COPIES, copies));
        }
    }

    /** Уникальный ключ в справочнике (по умолчанию). */
    public static DimensionDuplicates none() {
        return new DimensionDuplicates(0, 1);
    }

    public static DimensionDuplicates of(final int topKeys, final int copies) {
        return new DimensionDuplicates(topKeys, copies);
    }

    public boolean isNone() {
        return topKeys == 0 || copies == 1;
    }

    public String label() {
        return isNone() ? "unique" : String.format(Locale.ROOT, "dup(top=%d,copies=%d)", topKeys, copies);
    }
}
