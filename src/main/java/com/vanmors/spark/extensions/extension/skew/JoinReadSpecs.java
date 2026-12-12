package com.vanmors.spark.extensions.extension.skew;

import org.apache.spark.sql.execution.ShufflePartitionSpec;

import java.util.List;

/**
 * Read specs of both join sides, one pair per task.
 */
record JoinReadSpecs(List<ShufflePartitionSpec> left, List<ShufflePartitionSpec> right) {

    JoinReadSpecs {
        left = List.copyOf(left);
        right = List.copyOf(right);
    }

    boolean isEmpty() {
        return left.isEmpty();
    }

    int size() {
        return left.size();
    }
}
