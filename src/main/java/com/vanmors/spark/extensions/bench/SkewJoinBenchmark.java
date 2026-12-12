package com.vanmors.spark.extensions.bench;

import com.vanmors.spark.extensions.api.ScalaInterop;
import com.vanmors.spark.extensions.bench.TaskMetricsListener.StageRecord;
import com.vanmors.spark.extensions.datagen.DataGenConfig;
import com.vanmors.spark.extensions.datagen.DimensionDuplicates;
import com.vanmors.spark.extensions.datagen.KeyDistribution;
import com.vanmors.spark.extensions.datagen.SkewStats;
import com.vanmors.spark.extensions.datagen.SyntheticDataGenerator;
import com.vanmors.spark.extensions.extension.skew.SkewJoinConf;
import com.vanmors.spark.extensions.extension.SkewExtensions;
import com.vanmors.spark.extensions.bench.TaskMetricsListener.TaskRecord;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RuntimeConfig;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.optimizer.BuildRight$;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.adaptive.AQEShuffleReadExec;
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec;
import org.apache.spark.sql.execution.adaptive.QueryStageExec;
import org.apache.spark.sql.execution.joins.ShuffledHashJoinExec;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.Deque;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.function.Predicate;
import java.util.function.ToLongFunction;

import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.sum;

/**
 * Повторяемые замеры перекошенного соединения из {@code Main} в нескольких конфигурациях:
 * <ul>
 *   <li>A - AQE по умолчанию (skew join включён, пороги 256MB / 64MB);</li>
 *   <li>B - skew join включён, порог и advisory 1MB;</li>
 *   <li>C - skew join выключен, advisory 1MB;</li>
 *   <li>D - skew join выключен, {@code RuntimeSkewJoin} в режиме {@code spark} с настройками B
 *   (проверка: должно совпасть с B);</li>
 *   <li>E - skew join выключен, {@code RuntimeSkewJoin} в режиме {@code cost} (стратегия 1),
 *   остальные настройки AQE по умолчанию (сравнение с A - эффект только стратегии);</li>
 *   <li>E2 - E плюс {@code HybridSkewJoin} (стратегия 2): куски перекошенных партиций соединяются
 *   {@code ShuffledHashJoin}, остальные задачи остаются в sort-merge join;</li>
 *   <li>B2 - B плюс {@code HybridSkewJoin} поверх штатного разрезания: те же куски, другой алгоритм
 *   (изолирует эффект алгоритма);</li>
 *   <li>F - B плюс {@code maxShuffledHashJoinLocalMapThreshold = 64MB}: штатный {@code DynamicJoinSelection}
 *   переводит весь join в {@code ShuffledHashJoin}, штатное разрезание режет его (база сравнения для E2).</li>
 * </ul>
 * <p>Память задачи: {@code peakExecutionMemory} не учитывает хеш-таблицу {@code ShuffledHashJoin}, поэтому
 * для сравнения E2 / B2 / F с остальными смотреть {@code peakOnHeapExecutionMemory}. Задачи веток SMJ и SHJ
 * одной стадии слушатель по {@code stageId} не различает; «задачи без сортировки» - задачи стадии join с
 * {@code peakExecutionMemory == 0} и {@code peakOnHeapExecutionMemory > 0}, на этих данных это ровно задачи
 * SHJ (частичный агрегат без группировки память не берёт). Колонка «Пик задач без сортировки» имеет смысл только
 * для вариантов с hash join (E2, B2, F): у A-E в неё попадают пустые задачи или задачи без сортировки, и сравнивать
 * её с E2 нельзя.
 * <p>Расширение {@code SkewExtensions} подключено всегда, правило включается и выключается runtime-настройкой
 * {@code spark.vanmors.skewJoin.enabled} в каждом варианте. Набор вариантов: {@code bench.variants}
 * (по умолчанию {@code A,B,C,D,E}; E2, B2, F - только явно, например {@code -Dbench.variants=A,B,E,E2,B2,F}).
 * Все варианты выполняются в одной сессии: прогрев, затем {@code bench.runs} раундов,
 * порядок вариантов внутри раунда перемешивается. Результаты: CSV по каждому прогону и
 * сводка с медианами в {@code bench-results/}.
 *
 * <p>Параметры (-D):
 * <ul>
 *   <li>данные: {@code bench.rows} (2 000 000 транзакций), {@code bench.users} (= rows),
 *   {@code bench.dist} (zipf | pareto | hot | uniform), {@code bench.s} (1.2), {@code bench.alpha} (1.5),
 *   {@code bench.hotKeys} (1), {@code bench.hotFraction} (0.8), {@code bench.dupKeys} (0) и
 *   {@code bench.dupCopies} (1) - повтор горячих ключей в users, {@code bench.dataSeed} (42);</li>
 *   <li>прогоны: {@code bench.mapPartitions} (16), {@code bench.warmup} (1), {@code bench.runs} (5),
 *   {@code bench.seed} (42 - порядок вариантов);</li>
 *   <li>кластер: {@code spark.master}, {@code bench.executors} (2), {@code bench.executorCores} (3),
 *   {@code bench.executorMemory} (2g), {@code bench.coresMax} (6), {@code bench.printStatistics} (false - печать PrintStatisticsAQE).</li>
 * </ul>
 */
public final class SkewJoinBenchmark {

    private static final long ROWS = Long.getLong("bench.rows", 2_000_000L);
    private static final long USERS = Long.getLong("bench.users", ROWS);
    private static final int MAP_PARTITIONS = Integer.getInteger("bench.mapPartitions", 16);
    private static final int WARMUP = Integer.getInteger("bench.warmup", 1);
    private static final int RUNS = Integer.getInteger("bench.runs", 5);
    private static final long SEED = Long.getLong("bench.seed", 42L);

    private static final String SKEW_ENABLED = "spark.sql.adaptive.skewJoin.enabled";
    private static final String SKEW_THRESHOLD = "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes";
    private static final String ADVISORY = "spark.sql.adaptive.advisoryPartitionSizeInBytes";
    private static final String LOCAL_MAP_THRESHOLD = "spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold";

    enum Variant {
        A("AQE по умолчанию", true, null, null, null, false, null),
        B("skew вкл., 1MB / 1MB", true, "1MB", "1MB", null, false, null),
        C("skew выкл., advisory 1MB", false, null, "1MB", null, false, null),
        D("правило, режим spark, 1MB / 1MB", false, "1MB", "1MB", SkewJoinConf.MODE_SPARK, false, null),
        E("стратегия 1 (модель)", false, null, null, SkewJoinConf.MODE_COST, false, null),
        E2("стратегия 2 (модель + hash)", false, null, null, SkewJoinConf.MODE_COST, true, null),
        B2("skew вкл., 1MB / 1MB + hash", true, "1MB", "1MB", null, true, null),
        F("SHJ на весь join, skew вкл., 1MB / 1MB", true, "1MB", "1MB", null, false, "64MB");

        final String title;
        final boolean skewJoin;
        final String threshold;
        final String advisory;
        /** Режим RuntimeSkewJoin; {@code null} - правило выключено. */
        final String ruleMode;
        /** Включён ли HybridSkewJoin (стратегия 2). */
        final boolean hashJoin;
        /** {@code maxShuffledHashJoinLocalMapThreshold}; {@code null} - значение Spark по умолчанию (0, SHJ не выбирается). */
        final String localMapThreshold;

        Variant(String title, boolean skewJoin, String threshold, String advisory, String ruleMode,
                boolean hashJoin, String localMapThreshold) {
            this.title = title;
            this.skewJoin = skewJoin;
            this.threshold = threshold;
            this.advisory = advisory;
            this.ruleMode = ruleMode;
            this.hashJoin = hashJoin;
            this.localMapThreshold = localMapThreshold;
        }

        void apply(RuntimeConfig conf) {
            conf.set(SKEW_ENABLED, String.valueOf(skewJoin));
            setOrUnset(conf, SKEW_THRESHOLD, threshold);
            setOrUnset(conf, ADVISORY, advisory);
            conf.set(SkewJoinConf.ENABLED, String.valueOf(ruleMode != null));
            setOrUnset(conf, SkewJoinConf.MODE, ruleMode);
            conf.set(SkewJoinConf.HASH_JOIN_ENABLED, String.valueOf(hashJoin));
            setOrUnset(conf, LOCAL_MAP_THRESHOLD, localMapThreshold);
        }

        private static void setOrUnset(RuntimeConfig conf, String key, String value) {
            if (value == null) {
                conf.unset(key);   // вернуть значение Spark по умолчанию
            } else {
                conf.set(key, value);
            }
        }
    }

    /** Один прогон. Память в байтах, время в миллисекундах. */
    record RunResult(Variant variant, int round, boolean warmup, long wallMs, boolean correct, boolean skewInPlan,
                     int joinStageId, int joinTasks, long joinStageMs, long joinMaxTaskMs, long joinMedianTaskMs,
                     long joinGcMs, long joinMaxTaskGcMs, long joinMaxPeakExecMem,
                     long totalGcMs, long totalSpill, long maxJvmHeap, int failedTasks,
                     long joinMinTaskMs, long joinTotalTaskMs, long joinMaxTaskReadBytes, long joinTotalReadBytes,
                     long joinMaxPeakOnHeap, long joinSumPeakOnHeap, long joinMaxPeakOnHeapNoSort,
                     boolean hashInPlan, int shjTasks, long buildDataSizePerTask) {
    }

    private SkewJoinBenchmark() {
    }

    public static void main(String[] args) throws Exception {
        String master = System.getProperty("spark.master", "spark://localhost:7077");
        SparkSession spark = createSession(master);
        spark.sparkContext().setLogLevel("WARN");

        SyntheticDataGenerator generator = new SyntheticDataGenerator(spark, dataConfig());
        // Эталон и фактический перекос считаются один раз, до замеров
        Dataset<Row> sample = generator.generateTransactions(MAP_PARTITIONS).cache();
        long[] expected = generator.expectedJoinAggregate(sample);
        SkewStats skew = SkewStats.compute(sample, generator.config());
        sample.unpersist();
        System.out.println("[bench] данные: " + generator.config().label());
        System.out.println(skew.format());
        System.out.printf("[bench] эталон: rows=%d, checksum=%d%n", expected[0], expected[1]);

        int expectedExecutors = Integer.getInteger("bench.executors", master.startsWith("spark://") ? 2 : 0);
        waitForExecutors(spark, expectedExecutors);

        TaskMetricsListener listener = new TaskMetricsListener();
        spark.sparkContext().addSparkListener(listener);

        Random random = new Random(SEED);
        List<RunResult> results = new ArrayList<>();
        for (int round = 0; round < WARMUP + RUNS; round++) {
            boolean warmup = round < WARMUP;
            List<Variant> order = new ArrayList<>(variants());
            Collections.shuffle(order, random);
            for (Variant v : order) {
                RunResult r = runOnce(spark, generator, expected, listener, v, round, warmup);
                results.add(r);
                System.out.printf(Locale.ROOT,
                        "[bench] round %d%s %s: wall=%d ms, join: %d tasks, stage=%d ms, max task=%d ms, "
                                + "GC=%d ms, peak exec mem=%s, peak on-heap=%s, skew=%s, hash=%s (%d tasks), correct=%s%n",
                        round, warmup ? " (warmup)" : "", v, r.wallMs(), r.joinTasks(), r.joinStageMs(),
                        r.joinMaxTaskMs(), r.joinGcMs(), mib(r.joinMaxPeakExecMem()), mib(r.joinMaxPeakOnHeap()),
                        r.skewInPlan(), r.hashInPlan(), r.shjTasks(), r.correct());
            }
        }

        Path dir = Paths.get("bench-results");
        Files.createDirectories(dir);
        String stamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"));
        Path csv = dir.resolve("skew-join-" + stamp + ".csv");
        Path md = dir.resolve("skew-join-" + stamp + ".md");
        writeCsv(csv, results);
        String summary = environment(spark, master, generator.config(), skew) + "\n" + summary(results)
                + "\n" + workSummary(results, spark.sparkContext().defaultParallelism());
        Files.writeString(md, summary);

        System.out.println();
        System.out.println(summary);
        System.out.println("CSV:    " + csv.toAbsolutePath());
        System.out.println("Сводка: " + md.toAbsolutePath());
        spark.stop();
    }

    // ------------------------------------------------------------------ запрос

    private static List<Variant> variants() {
        return Arrays.stream(System.getProperty("bench.variants", "A,B,C,D,E").split(","))
                .map(String::trim)
                .filter(v -> !v.isEmpty())
                .map(Variant::valueOf)
                .toList();
    }

    private static DataGenConfig dataConfig() {
        String dist = System.getProperty("bench.dist", "zipf");
        KeyDistribution distribution = switch (dist) {
            case "zipf" -> KeyDistribution.zipf(Double.parseDouble(System.getProperty("bench.s", "1.2")));
            case "pareto" -> KeyDistribution.pareto(Double.parseDouble(System.getProperty("bench.alpha", "1.5")));
            case "hot" -> KeyDistribution.hotKeys(Integer.getInteger("bench.hotKeys", 1),
                    Double.parseDouble(System.getProperty("bench.hotFraction", "0.8")));
            case "uniform" -> KeyDistribution.uniform();
            default -> throw new IllegalArgumentException("Unknown bench.dist: " + dist);
        };
        DimensionDuplicates dimension = DimensionDuplicates.of(
                Integer.getInteger("bench.dupKeys", 0), Integer.getInteger("bench.dupCopies", 1));
        return new DataGenConfig(ROWS, USERS, distribution, dimension,
                Long.getLong("bench.dataSeed", DataGenConfig.DEFAULT_SEED), true);
    }

    private static Dataset<Row> buildQuery(SyntheticDataGenerator generator) {
        Dataset<Row> transactions = generator.generateTransactions(MAP_PARTITIONS);
        Dataset<Row> users = generator.generateUsers(MAP_PARTITIONS);
        return transactions.join(users, "user_id")
                .agg(count(lit(1)).as("rows"), sum("amount").as("checksum"));
    }

    private static RunResult runOnce(SparkSession spark, SyntheticDataGenerator generator, long[] expected,
                                     TaskMetricsListener listener, Variant v, int round, boolean warmup)
            throws Exception {
        v.apply(spark.conf());
        Dataset<Row> q = buildQuery(generator);   // новый Dataset - новый план под текущие настройки

        spark.sparkContext().listenerBus().waitUntilEmpty();
        listener.reset();
        long start = System.nanoTime();
        List<Row> rows = q.collectAsList();
        long wallMs = (System.nanoTime() - start) / 1_000_000;
        spark.sparkContext().listenerBus().waitUntilEmpty();   // дождаться событий onTaskEnd

        Row row = rows.get(0);
        boolean correct = row.getLong(0) == expected[0] && row.getLong(1) == expected[1];
        SparkPlan executed = ((org.apache.spark.sql.classic.Dataset<?>) q).queryExecution().executedPlan();
        boolean skewInPlan = executed.toString().contains("skew=true");
        List<ShuffledHashJoinExec> hashJoins = planNodes(executed).stream()
                .filter(ShuffledHashJoinExec.class::isInstance)
                .map(ShuffledHashJoinExec.class::cast)
                .toList();
        int shjTasks = hashJoins.stream().mapToInt(SkewJoinBenchmark::tasksOf).sum();
        long buildDataSize = hashJoins.stream().mapToLong(j -> j.metrics().apply("buildDataSize").value()).sum();

        List<TaskRecord> tasks = listener.tasks();
        // Стадия join читает обе стороны соединения: у неё два родителя
        StageRecord join = listener.stages().stream()
                .filter(s -> s.parentIds().size() == 2)
                .max(Comparator.comparingInt(StageRecord::numTasks))
                .orElse(null);
        List<TaskRecord> joinTasks = join == null ? List.of()
                : tasks.stream().filter(t -> t.stageId() == join.stageId()).toList();

        long[] runTimes = joinTasks.stream().mapToLong(TaskRecord::runTimeMs).sorted().toArray();
        return new RunResult(v, round, warmup, wallMs, correct, skewInPlan,
                join == null ? -1 : join.stageId(),
                joinTasks.size(),
                join == null ? -1 : join.durationMs(),
                max(joinTasks, TaskRecord::runTimeMs),
                runTimes.length == 0 ? 0 : runTimes[runTimes.length / 2],
                sumOf(joinTasks, TaskRecord::gcTimeMs),
                max(joinTasks, TaskRecord::gcTimeMs),
                max(joinTasks, TaskRecord::peakExecutionMemory),
                sumOf(tasks, TaskRecord::gcTimeMs),
                sumOf(tasks, t -> t.memorySpilled() + t.diskSpilled()),
                max(tasks, TaskRecord::jvmHeapPeak),
                (int) tasks.stream().filter(t -> !t.successful()).count(),
                runTimes.length == 0 ? 0 : runTimes[0],
                sumOf(joinTasks, TaskRecord::runTimeMs),
                max(joinTasks, TaskRecord::shuffleReadBytes),
                sumOf(joinTasks, TaskRecord::shuffleReadBytes),
                max(joinTasks, TaskRecord::peakOnHeapExecutionMemory),
                sumOf(joinTasks, TaskRecord::peakOnHeapExecutionMemory),
                max(joinTasks.stream().filter(t -> t.peakExecutionMemory() == 0).toList(),
                        TaskRecord::peakOnHeapExecutionMemory),
                !hashJoins.isEmpty(),
                shjTasks,
                shjTasks == 0 ? 0 : buildDataSize / shjTasks);
    }

    /** Все узлы итогового плана AQE, с заходом в стадии. */
    private static List<SparkPlan> planNodes(SparkPlan root) {
        List<SparkPlan> nodes = new ArrayList<>();
        Deque<SparkPlan> stack = new ArrayDeque<>(List.of(root));
        while (!stack.isEmpty()) {
            SparkPlan node = stack.pop();
            nodes.add(node);
            if (node instanceof AdaptiveSparkPlanExec adaptive) {
                stack.push(adaptive.executedPlan());
            } else if (node instanceof QueryStageExec stage) {
                stack.push(stage.plan());
            } else {
                ScalaInterop.toJava(node.children()).forEach(stack::push);
            }
        }
        return nodes;
    }

    /** Задачи SHJ: по одной на спецификацию чтения потоковой стороны. */
    private static int tasksOf(ShuffledHashJoinExec join) {
        SparkPlan streamed = join.buildSide() == BuildRight$.MODULE$ ? join.left() : join.right();
        return streamed instanceof AQEShuffleReadExec read ? read.partitionSpecs().size()
                : streamed.outputPartitioning().numPartitions();
    }

    // ------------------------------------------------------------------ сессия

    private static SparkSession createSession(String master) throws IOException {
        Path eventLogDir = Paths.get("spark-events").toAbsolutePath();
        Files.createDirectories(eventLogDir);

        SparkSession.Builder builder = SparkSession.builder()
                .appName("skew-join-benchmark")
                .master(master)
                .config("spark.eventLog.enabled", "true")
                .config("spark.eventLog.dir", eventLogDir.toUri().toString())
                .config("spark.sql.adaptive.enabled", "true")
                .config("spark.sql.shuffle.partitions", "200")
                .config("spark.sql.autoBroadcastJoinThreshold", "-1")       // во всех вариантах SortMergeJoin
                .config("spark.executor.metrics.pollingInterval", "50ms");  // пик кучи для коротких задач

        // Расширение подключено всегда; RuntimeSkewJoin включают варианты D, E, E2, HybridSkewJoin - E2 и B2
        builder.config("spark.sql.extensions", SkewExtensions.class.getName())
                .config(SkewExtensions.PRINT_STATISTICS, String.valueOf(Boolean.getBoolean("bench.printStatistics")));

        if (master.startsWith("spark://")) {
            builder
                    .config("spark.driver.host", "host.docker.internal")
                    .config("spark.driver.bindAddress", "0.0.0.0")
                    .config("spark.driver.port", "7078")
                    .config("spark.driver.blockManager.port", "7079")
                    .config("spark.jars", Paths.get("target/skew-aware-aqe-1.0-SNAPSHOT.jar").toAbsolutePath().toString())
                    .config("spark.task.maxDirectResultSize", "64m")
                    // воркер: 6 ядер, 6g → 2 исполнителя × 3 ядра × 2g (+384m overhead)
                    .config("spark.executor.cores", System.getProperty("bench.executorCores", "3"))
                    .config("spark.executor.memory", System.getProperty("bench.executorMemory", "2g"))
                    .config("spark.cores.max", System.getProperty("bench.coresMax", "6"));
        } else {
            builder.config("spark.driver.host", "localhost");
        }
        return builder.getOrCreate();
    }

    private static void waitForExecutors(SparkSession spark, int expected) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 60_000;
        // getExecutorInfos() включает драйвер
        while (spark.sparkContext().statusTracker().getExecutorInfos().length - 1 < expected) {
            if (System.currentTimeMillis() > deadline) {
                System.out.printf("[bench] за 60 с зарегистрировались не все исполнители (ожидалось %d)%n", expected);
                return;
            }
            Thread.sleep(200);
        }
    }

    // ------------------------------------------------------------------ вывод

    private static void writeCsv(Path file, List<RunResult> results) throws IOException {
        StringBuilder sb = new StringBuilder("variant,round,warmup,wall_ms,correct,skew_in_plan,join_stage_id,"
                + "join_tasks,join_stage_ms,join_max_task_ms,join_median_task_ms,join_gc_ms,join_max_task_gc_ms,"
                + "join_max_peak_exec_mem_bytes,total_gc_ms,total_spill_bytes,max_jvm_heap_bytes,failed_tasks,"
                + "join_min_task_ms,join_total_task_ms,join_max_task_read_bytes,join_total_read_bytes,"
                + "join_max_peak_on_heap_bytes,join_sum_peak_on_heap_bytes,join_max_peak_on_heap_no_sort_bytes,"
                + "hash_in_plan,shj_tasks,build_data_size_per_task_bytes\n");
        for (RunResult r : results) {
            sb.append(String.join(",",
                    r.variant().name(), str(r.round()), str(r.warmup()), str(r.wallMs()), str(r.correct()),
                    str(r.skewInPlan()), str(r.joinStageId()), str(r.joinTasks()), str(r.joinStageMs()),
                    str(r.joinMaxTaskMs()), str(r.joinMedianTaskMs()), str(r.joinGcMs()), str(r.joinMaxTaskGcMs()),
                    str(r.joinMaxPeakExecMem()), str(r.totalGcMs()), str(r.totalSpill()), str(r.maxJvmHeap()),
                    str(r.failedTasks()), str(r.joinMinTaskMs()), str(r.joinTotalTaskMs()),
                    str(r.joinMaxTaskReadBytes()), str(r.joinTotalReadBytes()),
                    str(r.joinMaxPeakOnHeap()), str(r.joinSumPeakOnHeap()), str(r.joinMaxPeakOnHeapNoSort()),
                    str(r.hashInPlan()), str(r.shjTasks()), str(r.buildDataSizePerTask()))).append('\n');
        }
        Files.writeString(file, sb.toString());
    }

    private static String environment(SparkSession spark, String master, DataGenConfig data, SkewStats skew) {
        var conf = spark.sparkContext().getConf();
        return String.format(Locale.ROOT, """
                        ## Стенд

                        | Параметр | Значение |
                        |---|---|
                        | Spark / Java | %s / %s |
                        | Master | %s |
                        | Приложение | `%s` |
                        | Исполнители | %d × %s ядра × %s (cores.max = %s) |
                        | defaultParallelism | %d |
                        | Данные | %s |
                        | Размер | %,d транзакций, %,d пользователей, %d map-задач, shuffle.partitions = 200%s |
                        | Перекос (факт / теория) | top-1 %.1f%% / %.1f%%, top-10 %.1f%% / %.1f%%, top-100 %.1f%% / %.1f%% |
                        | Прогоны | %d прогрев + %d замеров, порядок вариантов перемешан (seed %d) |
                        | Расширение | %s |
                        """,
                spark.version(), System.getProperty("java.version"), master, spark.sparkContext().applicationId(),
                spark.sparkContext().statusTracker().getExecutorInfos().length - 1,
                conf.get("spark.executor.cores", "?"), conf.get("spark.executor.memory", "?"),
                conf.get("spark.cores.max", "?"), spark.sparkContext().defaultParallelism(),
                data.distribution().label() + ", users: " + data.dimension().label() + ", seed " + data.seed(),
                data.numTransactions(), data.numUsers(), MAP_PARTITIONS,
                data.isWithinResearchRanges() ? "" : " (меньше диапазонов исследования - отладка)",
                skew.top1Share() * 100, skew.expectedTop1Share() * 100,
                skew.top10Share() * 100, skew.expectedTop10Share() * 100,
                skew.top100Share() * 100, skew.expectedTop100Share() * 100,
                WARMUP, RUNS, SEED,
                "SkewExtensions; RuntimeSkewJoin в вариантах D (spark), E и E2 (cost); "
                        + "HybridSkewJoin в вариантах E2 и B2");
    }

    private static String summary(List<RunResult> results) {
        StringBuilder sb = new StringBuilder("""
                ## Результаты (медиана по замерам, прогрев не учитывается)

                | Вариант | Время запроса, мс (мин-макс) | Задач join | Стадия join, мс | Самая долгая задача, мс | Медианная задача, мс | GC в join, мс | Макс. GC задачи, мс | Пик памяти задачи | Пик on-heap задачи (макс.) | Сумма пиков on-heap | Пик задач без сортировки | Пик кучи исполнителя | Spill | skew в плане | hash в плане | buildDataSize / задачу | Ответ верный |
                |---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
                """);
        for (Variant v : Variant.values()) {
            List<RunResult> rs = results.stream().filter(r -> r.variant() == v && !r.warmup()).toList();
            if (rs.isEmpty()) {
                continue;
            }
            sb.append(String.format(Locale.ROOT,
                    "| %s - %s | %d (%d-%d) | %d | %d | %d | %d | %d | %d | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |%n",
                    v, v.title,
                    median(rs, RunResult::wallMs), min(rs, RunResult::wallMs), maxR(rs, RunResult::wallMs),
                    median(rs, RunResult::joinTasks),
                    median(rs, RunResult::joinStageMs),
                    median(rs, RunResult::joinMaxTaskMs),
                    median(rs, RunResult::joinMedianTaskMs),
                    median(rs, RunResult::joinGcMs),
                    median(rs, RunResult::joinMaxTaskGcMs),
                    mib(median(rs, RunResult::joinMaxPeakExecMem)),
                    mib(median(rs, RunResult::joinMaxPeakOnHeap)),
                    mib(median(rs, RunResult::joinSumPeakOnHeap)),
                    mib(median(rs, RunResult::joinMaxPeakOnHeapNoSort)),
                    mib(median(rs, RunResult::maxJvmHeap)),
                    mib(median(rs, RunResult::totalSpill)),
                    yesNo(rs, RunResult::skewInPlan),
                    yesNo(rs, RunResult::hashInPlan),
                    mib(median(rs, RunResult::buildDataSizePerTask)),
                    rs.stream().allMatch(RunResult::correct) ? "да" : "НЕТ"));
        }
        sb.append("""

                «Пик задач без сортировки» имеет смысл только для вариантов с hash join (E2, B2, F): это пик задач SHJ.
                У A-E в колонку попадают пустые задачи или задачи без сортировки, сравнивать её с E2 нельзя.
                """);
        return sb.toString();
    }

    /**
     * Работа стадии join: сколько всего времени заняли задачи и сколько данных прочитано,
     * и тормозит ли стадию самая большая задача (S) по сравнению с долей одного ядра (W / C).
     */
    private static String workSummary(List<RunResult> results, int cores) {
        StringBuilder sb = new StringBuilder(String.format(Locale.ROOT, """
                ## Работа стадии join (медиана по замерам, ядер C = %d)

                | Вариант | Задач | Задача мин / медиана / макс, мс | Сумма задач, мс | Сумма / C, мс | Стадия, мс | Стадия / (сумма / C) | Всего прочитано W | W / C | Макс. чтение задачи S | S / (W / C) |
                |---|---|---|---|---|---|---|---|---|---|---|
                """, cores));
        for (Variant v : Variant.values()) {
            List<RunResult> rs = results.stream().filter(r -> r.variant() == v && !r.warmup()).toList();
            if (rs.isEmpty()) {
                continue;
            }
            long total = median(rs, RunResult::joinTotalTaskMs);
            long stage = median(rs, RunResult::joinStageMs);
            long read = median(rs, RunResult::joinTotalReadBytes);
            long maxRead = median(rs, RunResult::joinMaxTaskReadBytes);
            double ideal = total / (double) cores;
            double share = read / (double) cores;
            sb.append(String.format(Locale.ROOT,
                    "| %s | %d | %d / %d / %d | %d | %.0f | %d | %.2f | %s | %s | %s | %.2f |%n",
                    v, median(rs, RunResult::joinTasks),
                    median(rs, RunResult::joinMinTaskMs), median(rs, RunResult::joinMedianTaskMs),
                    median(rs, RunResult::joinMaxTaskMs),
                    total, ideal, stage, ideal == 0 ? 0 : stage / ideal,
                    mib(read), mib((long) share), mib(maxRead), share == 0 ? 0 : maxRead / share));
        }
        sb.append("""

                Сумма задач - вся работа стадии; сумма / C - время стадии, если бы работа идеально делилась
                между ядрами. Стадия / (сумма / C) ≈ 1 - ядра заняты равномерно; заметно больше 1 - ядра простаивают
                (страгглер или накладные расходы). S / (W / C) > 1 - самая большая задача больше доли ядра,
                то есть может тормозить стадию; у вариантов с разрезанием S - уже кусок, а не вся партиция.
                """);
        return sb.toString();
    }

    // ------------------------------------------------------------------ helpers

    private static long median(List<RunResult> rs, ToLongFunction<RunResult> f) {
        long[] values = rs.stream().mapToLong(f).sorted().toArray();
        int n = values.length;
        return n % 2 == 1 ? values[n / 2] : (values[n / 2 - 1] + values[n / 2]) / 2;
    }

    private static long min(List<RunResult> rs, ToLongFunction<RunResult> f) {
        return rs.stream().mapToLong(f).min().orElse(0);
    }

    private static long maxR(List<RunResult> rs, ToLongFunction<RunResult> f) {
        return rs.stream().mapToLong(f).max().orElse(0);
    }

    private static long max(List<TaskRecord> tasks, ToLongFunction<TaskRecord> f) {
        return tasks.stream().mapToLong(f).max().orElse(0);
    }

    private static long sumOf(List<TaskRecord> tasks, ToLongFunction<TaskRecord> f) {
        return tasks.stream().mapToLong(f).sum();
    }

    private static String mib(long bytes) {
        return String.format(Locale.ROOT, "%.1f MiB", bytes / 1024.0 / 1024.0);
    }

    private static String yesNo(List<RunResult> rs, Predicate<RunResult> f) {
        return rs.stream().allMatch(f) ? "да" : rs.stream().noneMatch(f) ? "нет" : "по-разному";
    }

    private static String str(Object o) {
        return String.valueOf(o);
    }
}
