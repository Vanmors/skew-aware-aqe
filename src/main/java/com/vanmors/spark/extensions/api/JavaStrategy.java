package com.vanmors.spark.extensions.api;

import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.SparkStrategy;
import scala.collection.immutable.Seq;

import java.util.List;

/**
 * Базовый класс стратегий планировщика: превращает один логический узел в физические варианты.
 * <p>
 * Стратегии расширений опрашиваются раньше встроенных. Планировщик берёт первую стратегию,
 * вернувшую непустой список, поэтому для узлов, которые стратегия не обрабатывает, нужно вернуть пустой список.
 * Детей, которых стратегия не планирует сама, она отдаёт обратно планировщику через {@link #planLater}.
 */
public abstract class JavaStrategy extends SparkStrategy {

    /**
     * @return физические планы для {@code plan} или пустой список, если стратегия его не обрабатывает
     */
    protected abstract List<SparkPlan> planNode(LogicalPlan plan);

    @Override
    public final Seq<SparkPlan> apply(LogicalPlan plan) {
        List<SparkPlan> planned = planNode(plan);
        return ScalaInterop.toScala(planned != null ? planned : List.of());
    }
}
