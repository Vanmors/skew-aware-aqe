package com.vanmors.spark.extensions.extension.skew;

/**
 * A shuffle partition that has pieces among the tasks of a skew join: what {@link HybridBranches} finds in the
 * read specs and {@link HashJoinPolicy} decides on.
 *
 * @param reducer      shuffle partition id
 * @param splitsLeft   the left side is read in pieces
 * @param splitsRight  the right side is read in pieces
 * @param pieces       tasks reading this partition
 * @param minPieceSize smallest piece of the split side, bytes
 */
record SplitPartition(int reducer, boolean splitsLeft, boolean splitsRight, int pieces, long minPieceSize) {

    boolean bothSides() {
        return splitsLeft && splitsRight;
    }
}
