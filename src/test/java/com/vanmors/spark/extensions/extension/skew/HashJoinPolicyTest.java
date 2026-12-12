package com.vanmors.spark.extensions.extension.skew;

import org.apache.spark.sql.catalyst.plans.FullOuter$;
import org.apache.spark.sql.catalyst.plans.Inner$;
import org.apache.spark.sql.catalyst.plans.LeftOuter$;
import org.apache.spark.sql.catalyst.plans.RightOuter$;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Join type rules of {@link HashJoinPolicy}, without a Spark session.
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
}
