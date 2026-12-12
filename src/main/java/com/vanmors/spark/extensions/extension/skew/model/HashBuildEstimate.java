package com.vanmors.spark.extensions.extension.skew.model;

/**
 * Память хеш-таблицы, которую {@code ShuffledHashJoinExec} строит в одной задаче, для одного ключа типа long
 * ({@code LongHashedRelation} над {@code LongToUnsafeRowMap}, Spark 4.1.3 {@code HashedRelation.scala}).
 * <ul>
 *   <li>индекс: {@code long[]}, начинается со 128 слотов и удваивается, пока {@code keys * 4 > length}
 *   ({@code updateIndex}, {@code growArray}, строки 806-815, 842-859);</li>
 *   <li>страница: {@code long[]}, начинается с 1 MiB и удваивается, пока не вмещает все строки, каждая строка плюс
 *   8-байтовый указатель ({@code init}, {@code grow}, строки 595-605, 824-840);</li>
 *   <li>{@link #size} равен {@code estimatedSize}, то есть метрике {@code buildDataSize} одной задачи
 *   ({@code getTotalMemoryConsumption}, строка 619).</li>
 * </ul>
 * Индекс зависит от числа различных ключей, страница - от числа строк; обе оцениваются по строкам, что даёт
 * верхнюю границу, когда у build-стороны есть повторяющиеся ключи. Другие типы ключей используют
 * {@code BytesToBytesMap} со страницей до 64 MiB, эта оценка их не покрывает. Чистые функции без Spark.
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

    /**
     * Во время последнего роста таблица держит и старый, и новый массив: индекс растёт до освобождения старого,
     * и страница тоже, когда она переросла 1 MiB.
     * <p>
     * Не покрыто: плотный режим {@code LongToUnsafeRowMap.optimize()} (строки 864-890) выделяет
     * {@code (maxKey - minKey + 1) * 8} байт, пока индекс жив, то есть до {@code size + index}. Он включается,
     * только когда {@code maxKey - minKey < index length in longs} (или {@code < 1024}); при hash-партиционировании
     * ключи одного reducer покрывают почти всю область ключей, а в индексе около {@code 4 * rows} слотов, поэтому
     * для этого нужно меньше примерно 4-8 shuffle-партиций (в проекте 50 в тестах и 200 в бенчмарке).
     */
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
