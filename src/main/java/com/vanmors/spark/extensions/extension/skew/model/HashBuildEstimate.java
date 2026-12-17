package com.vanmors.spark.extensions.extension.skew.model;

/**
 * Память хеш-таблицы {@code LongToUnsafeRowMap}, которую {@code ShuffledHashJoinExec} строит в одной задаче для
 * ключа типа long; {@link #size} равен метрике {@code buildDataSize}. Устройство таблицы и что оценка не учитывает -
 * {@code docs/strategy2-hash-join.md} §7.
 */
public final class HashBuildEstimate {

    private static final long MIN_INDEX_SLOTS = 128;
    private static final long FIRST_PAGE_WORDS = 1L << 17;
    private static final long POINTER_BYTES = 8;

    private HashBuildEstimate() {
    }

    /**
     * @param rows     строки build-партиции
     * @param rowBytes средний размер {@code UnsafeRow} build-стороны
     * @return байты индекса плюс страницы после построения
     */
    public static long size(final long rows, final long rowBytes) {
        return indexBytes(rows) + pageBytes(rows, rowBytes);
    }

    /** Во время последнего роста таблица держит и старый, и новый массив. Плотный режим {@code optimize()} не учтён. */
    public static long peak(final long rows, final long rowBytes) {
        final long page = pageBytes(rows, rowBytes);
        final long pageGrowth = page > FIRST_PAGE_WORDS * 8 ? page / 2 : 0;
        return size(rows, rowBytes) + Math.max(indexBytes(rows) / 2, pageGrowth);
    }

    /** Строки одной партиции по её доле в байтах стадии. */
    public static long rowsOf(final long partitionBytes, final long stageBytes, final long stageRows) {
        if (stageBytes <= 0) {
            return stageRows;
        }
        return (long) Math.ceil(stageRows * (double) partitionBytes / stageBytes);
    }

    /** Средний размер строки, с округлением вверх. */
    public static long rowBytesOf(final long dataSize, final long rowCount) {
        return rowCount <= 0 ? 0 : (dataSize + rowCount - 1) / rowCount;
    }

    static long indexBytes(final long rows) {
        long slots = MIN_INDEX_SLOTS;
        while (slots < 4 * rows) {
            slots *= 2;
        }
        return slots * 8;
    }

    static long pageBytes(final long rows, final long rowBytes) {
        final long neededWords = (rows * (rowBytes + POINTER_BYTES) + 7) / 8;
        long words = FIRST_PAGE_WORDS;
        while (words < neededWords) {
            words *= 2;
        }
        return words * 8;
    }
}
