package com.vanmors.spark.extensions.extension.skew;

import org.apache.spark.sql.execution.ShufflePartitionSpec;

import java.util.List;

/**
 * Спецификации чтения обеих сторон join, по паре на задачу.
 */
public record JoinReadSpecs(List<ShufflePartitionSpec> left, List<ShufflePartitionSpec> right) {

    public JoinReadSpecs {
        left = List.copyOf(left);
        right = List.copyOf(right);
    }

    public boolean isEmpty() {
        return left.isEmpty();
    }

    public int size() {
        return left.size();
    }
}
