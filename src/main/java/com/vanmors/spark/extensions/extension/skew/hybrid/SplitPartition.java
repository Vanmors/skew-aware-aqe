package com.vanmors.spark.extensions.extension.skew.hybrid;

/**
 * Shuffle-партиция, у которой среди задач skew join есть куски: её находит {@link HybridBranches} в
 * спецификациях чтения, а решение по ней принимает {@link HashJoinPolicy}.
 *
 * @param reducer      id shuffle-партиции
 * @param splitsLeft   левая сторона читается кусками
 * @param splitsRight  правая сторона читается кусками
 * @param pieces       задачи, читающие эту партицию
 * @param minPieceSize самый маленький кусок разрезанной стороны, байт
 */
record SplitPartition(int reducer, boolean splitsLeft, boolean splitsRight, int pieces, long minPieceSize) {

    boolean bothSides() {
        return splitsLeft && splitsRight;
    }
}
