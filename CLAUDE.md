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
    `queryStagePrepRule` runs only under AQE. `raw()` exposes the underlying `SparkSessionExtensions`.
  - `LogicalRule` / `PhysicalRule` wrap Scala `transform*` methods; the rewrite function returns `null` for
    "no change" (needed for idempotence in fixed-point optimizer batches).
  - `JavaStrategy`: override `planNode`, return an empty list for nodes it does not handle.
  - `ScalaInterop`: `Seq`/`List`, `Option`, Java function to `PartialFunction` conversions.
- `com.vanmors.spark.extensions.extension`: `SkewExtensions` registers `RuntimeSkewJoin` and `PrintStatisticsAQE` as
  `queryStagePrepRule`s (`spark.vanmors.printStatistics=false` disables the latter); it is what `Main` passes as
  `spark.sql.extensions`.
- `com.vanmors.spark.extensions.extension.skew`: runtime skew join rule (strategy 1).
  `RuntimeSkewJoin` (rule: match -> decide -> build specs -> rewrite SMJ with `isSkewJoin=true` -> `ValidateRequirements`,
  revert on failure), `SkewJoinCandidate` (SMJ over two materialized `ShuffleQueryStageExec`), `SplitPolicy` with
  `CostSplitPolicy` (strategy 1, uses `CostModel`: k = argmin max((W + (k-1)R)/C, S/k + R), k = 1 means no split) and
  `SparkSplitPolicy` (reproduces `OptimizeSkewedJoin`, check D = B), `SkewedPartitionSpecs` (Coalesced/PartialReducer
  specs, cartesian product of pieces), `SkewJoinConf` (`spark.vanmors.skewJoin.enabled|mode|cores|minPartitionSize|log`),
  `Sizes`. Joins already marked `isSkewJoin` are skipped.
- `com.vanmors.spark.extensions.datagen`: synthetic `transactions ⋈ users` workload ported from DataSkewAnalysis.
  `KeyDistribution`: `zipf(s)`, `pareto(alpha)`, `hotKeys(k, total)`, `uniform()`; `DimensionDuplicates` repeats the
  top-k keys `copies` times in `users` (many-to-many). Values depend only on `DataGenConfig` (seed per row), not on
  partitioning. `amount` is a long, so `expectedJoinAggregate` gives an exact reference without a join.
  `Main` and `SkewJoinBenchmark` use Zipf s=1.2 on 2M rows by default (top-1 key ~19%).
- `com.vanmors.spark.extensions.bench`: `SkewJoinBenchmark` reruns the `Main` query under AQE configs A/B/C in one session
  and writes per-run CSV plus a median summary; `TaskMetricsListener` collects task time, GC time, peak memory, spill.
- `com.vanmors.spark.profiling.ProfilingJob`: standalone local workload without the extensions, used by `profiling/profile.sh`.

Spark/Scala versions in `pom.xml` must match the docker image in `docker-compose.yml`.

## Conventions

- Tests: JUnit 5, one shared local `SparkSession` per class; names `method_whenCondition_result`,
  bodies split by `// Execution` and `// Verification` comments; assertions inspect
  `queryExecution().optimizedPlan()` / `executedPlan()` nodes rather than only query results.
- Scala sources are not supported: there is no `scala-maven-plugin` in the build.
- Comments and Javadoc in new code are in English. Older classes (e.g. `extension.skew`) still have Russian
  Javadoc; do not mix languages inside one class.
- Git: only the user commits. Changes are left in the working tree (staged only inside `task-workflow`).

## Context

Full project context (thesis goal, analysis before implementation, measurements, plan, thesis outline):
`/Users/imorikov/Education/masters/DataSkewAnalysis/HANDOFF-2026-11.md` (copy: `docs/HANDOFF-2026-11.md`).
Read it first in a new session, then `HANDOFF-2026-12.md` in the repository root (latest state, strategy 2 design).
`docs/` holds the analysis documents. HANDOFF files, personal plans (`docs/PLAN.md`, `docs/work-plan.md`,
`docs/meeting-prep.md`) and `docs/session-artifacts/` (outdated code snapshots) are local only, see `.gitignore`.
