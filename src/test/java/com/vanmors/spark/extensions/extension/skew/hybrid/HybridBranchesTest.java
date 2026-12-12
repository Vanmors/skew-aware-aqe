package com.vanmors.spark.extensions.extension.skew.hybrid;

import org.apache.spark.sql.execution.CoalescedPartitionSpec$;
import org.apache.spark.sql.execution.PartialReducerPartitionSpec;
import org.apache.spark.sql.execution.ShufflePartitionSpec;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Распределение задач join по веткам {@link HybridSkewJoin} на собранных вручную спецификациях чтения: покрывает
 * случаи, которых не дают локальные данные (все задачи - куски, куски с обеих сторон, разрезаны обе стороны).
 */
class HybridBranchesTest {

    @Test
    void of_whenLeftSplit_movesPiecesToBuildRightInOrder() {
        // Execution: партиция 1 разрезана слева на два куска
        List<ShufflePartitionSpec> left = List.of(whole(0, 10), piece(1, 0, 2, 300), piece(1, 2, 4, 200), whole(2, 10));
        List<ShufflePartitionSpec> right = List.of(whole(0, 5), whole(1, 5), whole(1, 5), whole(2, 5));
        List<SplitPartition> asked = new ArrayList<>();
        HybridBranches branches = HybridBranches.of(left, right, p -> asked.add(p));

        // Verification
        assertEquals(List.of(new SplitPartition(1, true, false, 2, 200)), asked);
        assertEquals(List.of(left.get(0), left.get(3)), branches.sortMerge().left());
        assertEquals(List.of(right.get(0), right.get(3)), branches.sortMerge().right());
        assertEquals(List.of(left.get(1), left.get(2)), branches.buildRight().left());
        assertEquals(List.of(right.get(1), right.get(2)), branches.buildRight().right());
        assertTrue(branches.buildLeft().isEmpty());
    }

    @Test
    void of_whenBothSidesSplit_keepsPartitionInSortMerge() {
        // Execution: декартово произведение 2 x 2 кусков партиции 0
        List<ShufflePartitionSpec> left = List.of(piece(0, 0, 2, 300), piece(0, 0, 2, 300),
                piece(0, 2, 4, 300), piece(0, 2, 4, 300));
        List<ShufflePartitionSpec> right = List.of(piece(0, 0, 1, 100), piece(0, 1, 2, 100),
                piece(0, 0, 1, 100), piece(0, 1, 2, 100));
        HybridBranches branches = HybridBranches.of(left, right, p -> true);

        // Verification
        assertFalse(branches.hasHashJoin());
        assertEquals(4, branches.sortMerge().size());
    }

    @Test
    void of_whenAllTasksArePieces_hasNoSortMergeTasks() {
        // Execution
        List<ShufflePartitionSpec> left = List.of(piece(0, 0, 2, 300), piece(0, 2, 4, 300));
        List<ShufflePartitionSpec> right = List.of(whole(0, 5), whole(0, 5));
        HybridBranches branches = HybridBranches.of(left, right, p -> true);

        // Verification
        assertTrue(branches.sortMerge().isEmpty());
        assertEquals(2, branches.buildRight().size());
    }

    @Test
    void of_whenPiecesOnDifferentSides_buildsBothSides() {
        // Execution: партиция 0 разрезана слева, партиция 1 - справа
        List<ShufflePartitionSpec> left = List.of(piece(0, 0, 2, 300), piece(0, 2, 4, 300), whole(1, 5), whole(1, 5));
        List<ShufflePartitionSpec> right = List.of(whole(0, 5), whole(0, 5), piece(1, 0, 2, 300), piece(1, 2, 4, 300));
        HybridBranches branches = HybridBranches.of(left, right, p -> true);

        // Verification
        assertTrue(branches.sortMerge().isEmpty());
        assertEquals(2, branches.buildRight().size());
        assertEquals(List.of(right.get(2), right.get(3)), branches.buildLeft().right());
    }

    @Test
    void of_whenPartitionRejected_keepsItsPiecesInSortMerge() {
        // Execution
        List<ShufflePartitionSpec> left = List.of(whole(0, 10), piece(1, 0, 2, 300), piece(1, 2, 4, 300));
        List<ShufflePartitionSpec> right = List.of(whole(0, 5), whole(1, 5), whole(1, 5));
        HybridBranches branches = HybridBranches.of(left, right, p -> false);

        // Verification
        assertFalse(branches.hasHashJoin());
        assertEquals(left, branches.sortMerge().left());
    }

    private static ShufflePartitionSpec whole(int reducer, long size) {
        return CoalescedPartitionSpec$.MODULE$.apply(reducer, reducer + 1, size);
    }

    private static ShufflePartitionSpec piece(int reducer, int startMap, int endMap, long size) {
        return new PartialReducerPartitionSpec(reducer, startMap, endMap, size);
    }
}
