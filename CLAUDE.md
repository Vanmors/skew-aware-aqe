# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

Educational project: custom Catalyst extensions (analyzer/optimizer rules, planner strategies, physical rules)
for Spark 4.1.3 / Scala 2.13, written in Java 17, plus a thin Java API that hides the Scala plumbing.
`README.md` is the main reference: extension points table, examples table, how-to snippets and pitfalls.
Keep it in sync when adding or changing an extension.

## Commands

```bash
mvn test                                    # all tests (offline: mvn -o -llr test)
mvn package -DskipTests                     # builds target/skew-aware-aqe-1.0-SNAPSHOT.jar
docker compose up -d                        # Spark master :7077 (UI :8089), worker (UI :8090), history server :18080
profiling/profile.sh                        # async-profiler run of ProfilingJob; needs `mvn package` first
make bench                                  # A/B/C skew-join measurements (warmup + 5 runs, GC/peak memory) -> bench-results/
```

Running `Main` / `ProfilingJob` outside surefire requires the `--add-opens` JVM flags from
`spark.java.opens` in `pom.xml` (already set in `.run/*.run.xml` and in the surefire `argLine`).

## Architecture

- `com.vanmors.spark.extensions.api`: the Java facade over `SparkSessionExtensions`.
  - `JavaExtensions` is the entry point (`SparkSessionExtensionsProvider`); subclasses implement `register(ExtensionRegistry)`.
  - `ExtensionRegistry` is a fluent wrapper, one method per injection point. `physicalRule` is registered via
    `injectColumnar` (pre-columnar transitions) because that is the only physical hook that runs without AQE;
    `queryStagePrepRule` runs only under AQE; `queryStageOptimizerRule` runs under AQE on the subtree of one new
    stage after `CoalesceShufflePartitions`, and Spark does not validate its result. `raw()` exposes the underlying
    `SparkSessionExtensions`.
  - `LogicalRule` / `PhysicalRule` wrap Scala `transform*` methods; the rewrite function returns `null` for
    "no change" (needed for idempotence in fixed-point optimizer batches).
  - `JavaStrategy`: override `planNode`, return an empty list for nodes it does not handle.
  - `ScalaInterop`: `Seq`/`List`, `Option`, Java function to `PartialFunction` conversions.
- `com.vanmors.spark.extensions.extension`: `SkewExtensions` registers `RuntimeSkewJoin` and `PrintStatisticsAQE` as
  `queryStagePrepRule`s (`spark.vanmors.printStatistics=false` disables the latter) and `HybridSkewJoin` as a
  `queryStageOptimizerRule`; it is what `Main` passes as `spark.sql.extensions`.
- `com.vanmors.spark.extensions.extension.skew`: runtime skew join rules (strategies 1 and 2), split into subpackages:
  `skew` (shared, public: `SkewJoinConf`, `SkewJoinCandidate`, `JoinReadSpecs`, `Sizes`), `skew.split` (strategy 1,
  prep phase: `RuntimeSkewJoin`, `SplitPolicy`, `CostSplitPolicy`, `WaveSplitPolicy`, `SparkSplitPolicy`,
  `SkewedPartitionSpecs`, `CoalescePrediction`), `skew.hybrid` (strategy 2, stage phase: `HybridSkewJoin`,
  `HashJoinPolicy`, `HybridBranches`, `SplitPartition`, `UnionLift`), `skew.model` (formulas without Spark, public:
  `CostModel`, `WaveSchedule`, `HashBuildEstimate`). Only what crosses a package boundary is public (the two rules,
  `UnionLift.findPath` for `CoalescePrediction`); strategy internals are package-private. Tests mirror the subpackages.
  `RuntimeSkewJoin` (rule: match -> decide -> build specs -> rewrite SMJ with `isSkewJoin=true` -> `ValidateRequirements`,
  revert on failure), `SkewJoinCandidate` (SMJ over two materialized `ShuffleQueryStageExec`), `SplitPolicy` with
  `CostSplitPolicy` (strategy 1, uses `CostModel`: k = argmin max((W + (k-1)R)/C, S/k + R), k = 1 means no split) and
  `SparkSplitPolicy` (reproduces `OptimizeSkewedJoin`, check D = B), `SkewedPartitionSpecs` (Coalesced/PartialReducer
  specs, cartesian product of pieces), `SkewJoinConf` (`spark.vanmors.skewJoin.enabled|mode|cores|minPartitionSize|log|
  hashJoin.enabled|hashBuildMaxSize|hashJoin.unionPosition|costModel`, plus the coalescing settings of Spark),
  `Sizes`. Joins already marked `isSkewJoin` are skipped; a join whose type allows splitting neither side is logged.
  Wave model (`costModel=waves`, default `bound`): `WaveSplitPolicy` takes the outliers of `CostSplitPolicy` and, greedily
  per partition, picks among k <= min(map tasks, max(2C, bound k)) the smallest k within 1% of the best `WaveSchedule.makespan` (list scheduling on C cores in task
  index order) of the tasks predicted by `CoalescePrediction` (the same `ShufflePartitionsUtil.coalescePartitions` call
  and parameters as `CoalesceShufflePartitions`); only when `CoalescePrediction.singleGroup` (the join stage has
  exactly the two stages of the join), otherwise `CostSplitPolicy`.
  Strategy 2: `HybridSkewJoin` (stage optimizer rule, off by default: `hashJoin.enabled=false`) takes a skew SMJ
  (from `RuntimeSkewJoin` or the built-in `OptimizeSkewedJoin`) on a single integral key (`hasSingleIntegralKey`)
  after coalescing and returns `Union(SMJ(skew) over the other tasks, ShuffledHashJoin(skew) over the pieces)`.
  `hashJoin.unionPosition`: `lifted` (default) repeats the chain of `Project`/`Filter`/partial `HashAggregate` over
  the join (deterministic, no subqueries, no required ordering) in every branch and puts the union above it
  (`UnionLift.find/build/replace`), only if that place is the stage root or under a node without codegen (else the
  join stays in strategy 1, logged): a union under a fused consumer makes the join a codegen block root that copies
  every output row (B2 x15 in N:M); `join` puts the union right over the join (control);
  `HashJoinPolicy` (counterpart of `CostSplitPolicy`) decides per `SplitPartition` whether its pieces go to the hash
  join (split side allowed by `canSplit*`, `shuffledHashJoinFactor`, `HashBuildEstimate` of the `LongToUnsafeRowMap`
  memory from the build stage runtime statistics against `hashBuildMaxSize`, 64MB); `HybridBranches` distributes the
  read specs into immutable `JoinReadSpecs` per branch (only partitions split on one side). The rule
  validates the stage plan itself and keeps it unchanged on failure. The union drops the SMJ ordering, so the rule
  also refuses a stage where (1) the root loses its `outputOrdering` (join under `Project`/`Filter` before a shuffle
  on another key, a repartition, or as the final stage root: a stage optimizer rule cannot tell the final stage),
  (2) a physical ancestor of the SMJ links to a logical `Sort` over the join (`RemoveRedundantSorts` dropped a
  `sortWithinPartitions` or planned-write sort, e.g. before `mapPartitions` or `write().partitionBy(key)`; the walk
  stops at a `SortExec` or a top-N `TakeOrderedAndProjectExec`, which sort by themselves), or
  (3) the stage writes files (`WriteFilesExec`, `DataWritingCommandExec`; conservative). Relaxing (1) for two joins
  on different keys is a separate task.
- `com.vanmors.spark.extensions.datagen`: synthetic `transactions ⋈ users` workload ported from DataSkewAnalysis.
  `KeyDistribution`: `zipf(s)`, `pareto(alpha)`, `hotKeys(k, total)`, `uniform()`; `DimensionDuplicates` repeats the
  top-k keys `copies` times in `users` (many-to-many). Values depend only on `DataGenConfig` (seed per row), not on
  partitioning. `amount` is a long, so `expectedJoinAggregate` gives an exact reference without a join.
  `Main` and `SkewJoinBenchmark` use Zipf s=1.2 on 2M rows by default (top-1 key ~19%).
- `com.vanmors.spark.extensions.bench`: `SkewJoinBenchmark` reruns the `Main` query under AQE configs A-E (default set)
  and E2 (strategy 2), B2 (built-in split + hash), F (whole join as SHJ via `maxShuffledHashJoinLocalMapThreshold`),
  B2J/E2J (union over the join), EW (wave model), F64 (F with the default advisory, large hash tables) in one
  session and writes per-run CSV plus a median summary; a failed run is recorded (`failed`, error class) and the
  benchmark goes on, medians use successful runs only; columns also include join stage spill, join output rows
  (ns per row) and whether the plan has whole-stage codegen; `TaskMetricsListener` collects task time, GC time, peak memory
  (`peakExecutionMemory` and `peakOnHeapExecutionMemory`: only the latter sees the SHJ hash table), spill.
- `com.vanmors.spark.profiling.ProfilingJob`: standalone local workload without the extensions, used by `profiling/profile.sh`.

Spark/Scala versions in `pom.xml` must match the docker image in `docker-compose.yml`.

## Conventions

- Tests: JUnit 5, one shared local `SparkSession` per class; names `method_whenCondition_result`,
  bodies split by `// Execution` and `// Verification` comments; assertions inspect
  `queryExecution().optimizedPlan()` / `executedPlan()` nodes rather than only query results.
- Scala sources are not supported: there is no `scala-maven-plugin` in the build.
- Comments and Javadoc in new code are in English. Older classes (e.g. `extension.skew`) still have Russian
  Javadoc; do not mix languages inside one class.
- Git: only the user commits. Changes are left in the working tree (staged only inside `research-dev` / `task-workflow`).
- Workflow: tasks are done with the local project skill `/research-dev` (`.claude/skills/research-dev/SKILL.md`):
  the main session orchestrates role agents (Researcher, Developer, Reviewer, Tester, Experimenter, Writer) that
  communicate through `.claude/tasks/<task>/`. Current state and the task queue: `HANDOFF-2026-12.md` §7.
- Explaining to the user (in Russian): simply, always with ASCII illustrations, re-explaining basic Spark terms
  (stage, task, partition, shuffle, AQE phases); `File.scala:line` references at the end of a paragraph.

## Context

Full project context (thesis goal, analysis before implementation, measurements, plan, thesis outline):
`/Users/imorikov/Education/masters/DataSkewAnalysis/HANDOFF-2026-11.md` (copy: `docs/HANDOFF-2026-11.md`).
Read it first in a new session, then `HANDOFF-2026-12.md` in the repository root (latest state, strategy 2 design).
`docs/` holds the analysis documents. HANDOFF files, personal plans (`docs/PLAN.md`, `docs/work-plan.md`,
`docs/meeting-prep.md`) and `docs/session-artifacts/` (outdated code snapshots) are local only, see `.gitignore`.
