package com.vanmors.spark.extensions.extension.skew.split;

import com.vanmors.spark.extensions.extension.skew.JoinReadSpecs;
import com.vanmors.spark.extensions.extension.skew.Sizes;
import com.vanmors.spark.extensions.extension.skew.SkewJoinCandidate;
import com.vanmors.spark.extensions.extension.skew.SkewJoinConf;
import com.vanmors.spark.extensions.extension.skew.model.CostModel;
import com.vanmors.spark.extensions.extension.skew.model.WaveSchedule;
import com.vanmors.spark.extensions.extension.skew.split.CostSplitPolicy.Outlier;
import org.apache.spark.sql.execution.ShufflePartitionSpec;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Стратегия 1 с моделью волн ({@code costModel = waves}): k выбирается по времени списочного планирования задач,
 * которые останутся после склейки ({@link CoalescePrediction}, {@link WaveSchedule}). Только когда join один в своей
 * группе склейки. Подробно - {@code docs/strategy1-cost-model.md}, шаг 5.
 */
final class WaveSplitPolicy implements SplitPolicy {

    /** Кандидатов в куски на ядро, см. {@link #maxPieces}. */
    private static final int PIECES_PER_CORE = 2;

    private final SkewJoinCandidate join;
    private final SkewJoinConf conf;
    private final CostSplitPolicy bound;
    private final Map<Integer, SplitDecision> decisions = new HashMap<>();
    private final Map<Integer, List<ShufflePartitionSpec>> leftPieces = new HashMap<>();
    private final Map<Integer, List<ShufflePartitionSpec>> rightPieces = new HashMap<>();
    private final List<String> notes = new ArrayList<>();
    private final int predictedTasks;

    WaveSplitPolicy(final SkewJoinCandidate join, final SkewJoinConf conf) {
        this.join = join;
        this.conf = conf;
        this.bound = new CostSplitPolicy(join, conf);
        for (int i = 0; i < join.numPartitions(); i++) {
            final Outlier outlier = bound.outlier(i);
            if (outlier != null) {
                choose(outlier);
            }
        }
        this.predictedTasks = tasks().size();
    }

    @Override
    public SplitDecision decide(final int partition) {
        return decisions.getOrDefault(partition, SplitDecision.NONE);
    }

    @Override
    public String describe() {
        return String.format(Locale.ROOT, "W = %s, C = %d, W/C = %s, модель waves: задач после склейки %d%s",
                Sizes.format(bound.work()), bound.cores(), Sizes.format(bound.work() / bound.cores()),
                predictedTasks, notes.isEmpty() ? "" : "; " + String.join("; ", notes));
    }

    /** Задачи стадии join после склейки с принятыми решениями. */
    int predictedTasks() {
        return predictedTasks;
    }

    /**
     * {@code min(map tasks, max(2C, k модели bound))}: без ограничения перебор квадратичен по числу map-задач, а
     * больше 2C кусков выигрывает не больше одной задачи (оценка Грэхема). Эвристика, не точный оптимум.
     */
    private int maxPieces(final Outlier outlier) {
        return Math.min(outlier.mappers(), Math.max(PIECES_PER_CORE * bound.cores(), bound.boundSplits(outlier)));
    }

    private void choose(final Outlier outlier) {
        final int i = outlier.partition();
        final Map<Integer, List<ShufflePartitionSpec>> side = outlier.left() ? leftPieces : rightPieces;
        final List<Candidate> options = new ArrayList<>();
        List<ShufflePartitionSpec> previous = null;
        final int maxK = maxPieces(outlier);
        for (int k = 1; k <= maxK; k++) {
            final List<ShufflePartitionSpec> pieces = k == 1 ? null : SkewedPartitionSpecs.split(
                    outlier.left() ? join.left() : join.right(), i, (outlier.size() + k - 1) / k);
            if (k > 1 && (pieces == null || pieces.equals(previous))) {
                continue;
            }
            previous = pieces;
            put(side, i, pieces);
            final JoinReadSpecs tasks = tasks();
            options.add(new Candidate(k, pieces, tasks.size(),
                    WaveSchedule.makespan(CoalescePrediction.costs(tasks, join.leftSizes(), join.rightSizes()),
                            bound.cores())));
        }
        final double best = options.stream().mapToDouble(Candidate::time).min().orElse(0);
        final Candidate chosen = options.stream().filter(o -> o.time() <= best * CostModel.TOLERANCE)
                .findFirst().orElse(options.get(0));
        put(side, i, chosen.pieces());
        if (chosen.k() > 1) {
            decisions.put(i, CostSplitPolicy.decision(outlier, chosen.k()));
        }
        notes.add(String.format(Locale.ROOT, "партиция %d: k = %d, задач %d, T_w = %s (T_w(1) = %s), bound выбрал бы k = %d",
                i, chosen.k(), chosen.tasks(), Sizes.format((long) chosen.time()),
                Sizes.format((long) options.get(0).time()), bound.boundSplits(outlier)));
    }

    private JoinReadSpecs tasks() {
        final JoinReadSpecs specs = SkewedPartitionSpecs.expand(join, leftPieces::get, rightPieces::get);
        return CoalescePrediction.tasks(join.left(), join.right(), specs, conf);
    }

    private static void put(final Map<Integer, List<ShufflePartitionSpec>> side, final int partition,
                            final List<ShufflePartitionSpec> pieces) {
        if (pieces == null) {
            side.remove(partition);
        } else {
            side.put(partition, pieces);
        }
    }

    /** Кандидат k: его куски ({@code null} - целая партиция), задачи после склейки и время стадии. */
    private record Candidate(int k, List<ShufflePartitionSpec> pieces, int tasks, double time) {
    }
}
