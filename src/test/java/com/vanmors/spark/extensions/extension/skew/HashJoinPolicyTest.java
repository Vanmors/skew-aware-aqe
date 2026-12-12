package com.vanmors.spark.extensions.extension.skew;

import org.apache.spark.sql.catalyst.plans.FullOuter$;
import org.apache.spark.sql.catalyst.plans.Inner$;
import org.apache.spark.sql.catalyst.plans.LeftOuter$;
import org.apache.spark.sql.catalyst.plans.RightOuter$;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Join type rules and statistics-free decisions of {@link HashJoinPolicy}, without a Spark session.
 */
class HashJoinPolicyTest {

    @Test
    void canHashPieces_whenSplitSideMayBeSplit_allowsBuildingTheOtherSide() {
        // Verification
        assertTrue(HashJoinPolicy.canHashPieces(Inner$.MODULE$, true));
        assertTrue(HashJoinPolicy.canHashPieces(LeftOuter$.MODULE$, true));
        assertTrue(HashJoinPolicy.canHashPieces(RightOuter$.MODULE$, false));
    }

    @Test
    void canHashPieces_whenOuterSideWouldBeBuiltAgainstPieces_rejects() {
        // Verification: the right side of a left outer join and the left side of a right outer join are never split
        assertFalse(HashJoinPolicy.canHashPieces(LeftOuter$.MODULE$, false));
        assertFalse(HashJoinPolicy.canHashPieces(RightOuter$.MODULE$, true));
        assertFalse(HashJoinPolicy.canHashPieces(FullOuter$.MODULE$, true));
    }

    @Test
    void rejectWithoutStatistics_whenSplitOnBothSides_keepsSortMerge() {
        // Execution
        HashJoinPolicy.Decision decision = HashJoinPolicy.rejectWithoutStatistics(Inner$.MODULE$,
                new SplitPartition(7, true, true, 4, 1_000), 100).orElseThrow();

        // Verification
        assertFalse(decision.hash());
        assertEquals("no whole side to build", decision.reason());
        assertEquals("  partition 7 split on both sides -> sort-merge join: no whole side to build",
                decision.logLine());
    }

    @Test
    void rejectWithoutStatistics_whenLeftOuterSplitOnRight_keepsSortMerge() {
        // Execution
        HashJoinPolicy.Decision decision = HashJoinPolicy.rejectWithoutStatistics(LeftOuter$.MODULE$,
                new SplitPartition(3, false, true, 2, 1_000), 100).orElseThrow();

        // Verification
        assertFalse(decision.hash());
        assertEquals("join type LeftOuter cannot split the right side and build the left side", decision.reason());
        assertTrue(decision.logLine().startsWith("  partition 3 split on the right into 2 pieces"),
                decision.logLine());
    }

    @Test
    void rejectWithoutStatistics_whenNoMapStatistics_keepsSortMerge() {
        // Execution
        HashJoinPolicy.Decision decision = HashJoinPolicy.rejectWithoutStatistics(Inner$.MODULE$,
                new SplitPartition(3, true, false, 2, 1_000), -1).orElseThrow();

        // Verification
        assertEquals("no map statistics for the partition", decision.reason());
    }

    @Test
    void rejectWithoutStatistics_whenInnerSplitOnOneSide_leavesDecisionToStatistics() {
        // Execution
        Optional<HashJoinPolicy.Decision> decision = HashJoinPolicy.rejectWithoutStatistics(Inner$.MODULE$,
                new SplitPartition(3, true, false, 2, 1_000), 100);

        // Verification
        assertTrue(decision.isEmpty());
    }
}
