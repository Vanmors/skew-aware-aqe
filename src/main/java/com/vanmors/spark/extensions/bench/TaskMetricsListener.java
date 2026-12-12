package com.vanmors.spark.extensions.bench;

import org.apache.spark.executor.ExecutorMetrics;
import org.apache.spark.executor.TaskMetrics;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerStageCompleted;
import org.apache.spark.scheduler.SparkListenerTaskEnd;
import org.apache.spark.scheduler.StageInfo;
import scala.jdk.javaapi.CollectionConverters;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Собирает метрики задач и стадий: время, GC time, пиковую память, spill.
 * События приходят асинхронно: перед чтением нужно дождаться
 * {@code sparkContext().listenerBus().waitUntilEmpty()}.
 */
public class TaskMetricsListener extends SparkListener {

    /**
     * Одна завершённая задача. Память в байтах, время в миллисекундах.
     * {@code peakExecutionMemory} - сумма явных отчётов операторов (сортировка, агрегат, broadcast hash join),
     * хеш-таблицу {@code ShuffledHashJoin} она не видит; {@code peakOnHeapExecutionMemory} - пик памяти
     * исполнения задачи в куче по {@code TaskMemoryManager}, видит всё.
     */
    public record TaskRecord(int stageId, long taskId, boolean successful,
                             long durationMs, long runTimeMs, long gcTimeMs,
                             long peakExecutionMemory, long memorySpilled, long diskSpilled,
                             long jvmHeapPeak, long shuffleReadBytes, long peakOnHeapExecutionMemory) {
    }

    /** Одна завершённая (не пропущенная) стадия. */
    public record StageRecord(int stageId, String name, int numTasks, List<Integer> parentIds, long durationMs) {
    }

    private final List<TaskRecord> tasks = new CopyOnWriteArrayList<>();
    private final List<StageRecord> stages = new CopyOnWriteArrayList<>();

    @Override
    public void onTaskEnd(SparkListenerTaskEnd taskEnd) {
        TaskMetrics m = taskEnd.taskMetrics();
        if (m == null) {
            return;
        }
        // Пик кучи исполнителя за время задачи; заполняется, только если
        // spark.executor.metrics.pollingInterval > 0, иначе раз в heartbeat (10 с)
        ExecutorMetrics em = taskEnd.taskExecutorMetrics();
        long heap = em == null ? 0 : em.getMetricValue("JVMHeapMemory");
        tasks.add(new TaskRecord(
                taskEnd.stageId(), taskEnd.taskInfo().taskId(), taskEnd.taskInfo().successful(),
                taskEnd.taskInfo().duration(), m.executorRunTime(), m.jvmGCTime(),
                m.peakExecutionMemory(), m.memoryBytesSpilled(), m.diskBytesSpilled(), heap,
                m.shuffleReadMetrics().totalBytesRead(), m.peakOnHeapExecutionMemory()));
    }

    @Override
    public void onStageCompleted(SparkListenerStageCompleted stageCompleted) {
        StageInfo info = stageCompleted.stageInfo();
        long duration = -1;
        if (info.submissionTime().isDefined() && info.completionTime().isDefined()) {
            duration = (Long) info.completionTime().get() - (Long) info.submissionTime().get();
        }
        List<Integer> parents = new ArrayList<>();
        for (Object id : CollectionConverters.asJava(info.parentIds())) {
            parents.add((Integer) id);
        }
        stages.add(new StageRecord(info.stageId(), info.name(), info.numTasks(), parents, duration));
    }

    public void reset() {
        tasks.clear();
        stages.clear();
    }

    public List<TaskRecord> tasks() {
        return List.copyOf(tasks);
    }

    public List<StageRecord> stages() {
        return List.copyOf(stages);
    }
}
