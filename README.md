# Spark SQL extensions

Examples of custom Catalyst rules for Spark 4.1 written in Java, plus a thin Java API
(`com.vanmors.spark.extensions.api`) that hides the Scala plumbing.

## Running

| What                     | How                                                                        |
|--------------------------|----------------------------------------------------------------------------|
| Demo on local Spark      | IntelliJ run configuration **Spark (local)** (`-Dspark.master=local[*]`)   |
| Demo on docker cluster   | `docker compose up -d`, then run configuration **Spark (docker cluster)**  |
| Tests                    | `mvn test` (offline with a mirror change: `mvn -o -llr test`)              |

`Main` prints the optimized logical plan and the physical plan of a query per rule.

## Where a query can be extended

```
SQL text ──parser──► unresolved plan ──analyzer──► analyzed plan ──check rules──►
   ──optimizer──► optimized logical plan ──planner (strategies)──► physical plan (SparkPlan)
   ──preparation rules──► executed plan ──► RDDs
```

| Stage            | `ExtensionRegistry` method       | `SparkSessionExtensions` method     | You implement                                   |
|------------------|----------------------------------|-------------------------------------|-------------------------------------------------|
| Parser           | `raw().injectParser`             | `injectParser`                      | `ParserInterface` (usually delegating)          |
| Functions        | `function`                       | `injectFunction`                    | `List<Expression> -> Expression`                |
| Analyzer         | `resolutionRule`                 | `injectResolutionRule`              | `Rule<LogicalPlan>`                             |
| Analyzer         | `postHocResolutionRule`          | `injectPostHocResolutionRule`       | `Rule<LogicalPlan>`                             |
| Analysis check   | `checkRule`                      | `injectCheckRule`                   | `Consumer<LogicalPlan>`, throws to reject        |
| Optimizer        | `optimizerRule`                  | `injectOptimizerRule`               | `Rule<LogicalPlan>`                             |
| Optimizer (CBO)  | `preCboRule`                     | `injectPreCBORule`                  | `Rule<LogicalPlan>`                             |
| Planner          | `plannerStrategy`                | `injectPlannerStrategy`             | `SparkStrategy`                                 |
| Physical         | `physicalRule`                   | `injectColumnar`                    | `Rule<SparkPlan>`                               |
| Physical (AQE)   | `queryStagePrepRule`             | `injectQueryStagePrepRule`          | `Rule<SparkPlan>`                               |
| Physical (AQE, stage) | `queryStageOptimizerRule`   | `injectQueryStageOptimizerRule`     | `Rule<SparkPlan>`                               |

Every builder receives the `SparkSession`, so a rule can read its settings
(`session.conf().get(...)`) when it runs.

## Examples in this project

| Class                | Kind                     | Effect                                                                 |
|----------------------|--------------------------|------------------------------------------------------------------------|
| `PrintStatisticsAQE` | query stage prep (AQE)   | prints statistics of the query stages it finds in the plan, plan is unchanged |
| `RuntimeSkewJoin`    | query stage prep (AQE)   | strategy 1: splits skewed partitions of a sort-merge join, the number of pieces comes from a cost model (`cost`) or the `OptimizeSkewedJoin` formulas (`spark`). The cost model is a lower bound of the stage time (`bound`) or a list-scheduling simulation of the tasks that `CoalesceShufflePartitions` will produce, predicted with the same `ShufflePartitionsUtil.coalescePartitions` call (`waves`; only when the join is alone in its coalesce group) |
| `HybridSkewJoin`     | query stage optimizer (AQE) | strategy 2: after coalescing, moves the pieces of split partitions of a skew sort-merge join to a `ShuffledHashJoin` that builds the small whole side: `Union(SMJ, SHJ)` over the same query stages. By default the union is lifted above the `Project`/`Filter`/partial `HashAggregate` chain over the join, which is repeated in every branch (deterministic expressions only), and the join is rewritten only if the union lands at the stage root or under a node without codegen; `unionPosition = join` puts it right over the join. Skipped when the union could break an ordering someone relies on: the join ordering reaches the stage root (through `Project`/`Filter`, e.g. before a shuffle on another key or as the final stage), a logical `Sort` above the join was removed as redundant (`sortWithinPartitions` before `mapPartitions`, planned-write sort; a top-N `TakeOrderedAndProjectExec` sorts by itself and is rewritten), or the stage writes files |

Registration is in `SkewExtensions`, which `Main` passes as `spark.sql.extensions`.

Settings of the skew rules (runtime SQL conf, prefix `spark.vanmors.skewJoin.`):

| Key                | Default             | Meaning                                                                  |
|--------------------|---------------------|--------------------------------------------------------------------------|
| `enabled`          | `true`              | `RuntimeSkewJoin` on/off                                                 |
| `mode`             | `cost`              | `cost` (strategy 1) or `spark` (reproduces `OptimizeSkewedJoin`)         |
| `cores`            | `defaultParallelism`| C in the cost model                                                      |
| `minPartitionSize` | `1MB`               | smaller partitions are not split                                         |
| `log`              | `true`              | print the decisions of both rules                                        |
| `hashJoin.enabled` | `false`             | `HybridSkewJoin` on/off, independent of `enabled` (works on top of the built-in skew join too) |
| `hashBuildMaxSize` | `64MB`              | limit for the estimated peak memory of one hash table (`HashBuildEstimate`), the table cannot spill |
| `hashJoin.unionPosition` | `lifted`      | where `HybridSkewJoin` puts its union: `lifted` (above the repeated `Project`/`Filter`/partial `HashAggregate` chain, only at a safe place) or `join` (right over the join, the previous behaviour) |
| `costModel`        | `bound`             | stage time model of strategy 1: `bound` (`max((W + (k-1)R)/C, S/k + R)`) or `waves` (list scheduling of the predicted tasks after coalescing, falls back to `bound` when the stage has several coalesce groups) |

The `waves` model reads the coalescing settings of Spark the way `CoalesceShufflePartitions` does:
`spark.sql.adaptive.coalescePartitions.enabled`, `minPartitionNum` (else `defaultParallelism` with
`parallelismFirst`), `minPartitionSize` and `advisoryPartitionSizeInBytes`. `cores` (C) is a separate value.
It evaluates k only up to `min(map tasks, max(2C, k of bound))` so the driver cost does not grow quadratically with the number of map tasks.

`HybridSkewJoin` also reads the standard `spark.sql.shuffledHashJoinFactor` (default `3`, not a key of this project):
pieces of a partition go to the hash join only if `factor * R <= smallest piece`, where R is the whole side to build,
as `muchSmaller` in Spark planning. The factor stands for the time benefit, `hashBuildMaxSize` for the memory.

## Writing an extension in Java

### Entry point

```java
public class MyExtensions extends JavaExtensions {
    @Override
    protected void register(ExtensionRegistry registry) {
        registry
                .optimizerRule(session -> new MyOptimizerRule())
                .plannerStrategy(MyStrategy::new)          // constructor taking SparkSession
                .physicalRule(session -> new MyPhysicalRule());
    }
}
```

```java
SparkSession.builder().config("spark.sql.extensions", MyExtensions.class.getName())
```

Spark creates the class with its no-arg constructor. Several classes can be listed comma-separated.
Instead of the config you can also use a `ServiceLoader`. `JavaExtensions` implements
`SparkSessionExtensionsProvider`, so listing the class in
`META-INF/services/org.apache.spark.sql.SparkSessionExtensionsProvider` is enough.

### Logical rule: extend `LogicalRule`, override `apply(LogicalPlan)`

```java
public final class MyOptimizerRule extends LogicalRule {
    @Override
    public LogicalPlan apply(LogicalPlan plan) {
        return transformUp(plan, node -> {
            if (!(node instanceof Filter filter)) {
                return null;                 // null = leave the node unchanged
            }
            return ...;                      // replacement node
        });
    }
}
```

The helpers are `transformUp`, `transformDown`, `transformAllExpressions` (expression level) and
`resolveOperatorsUp` (for analyzer rules). Plan nodes and expressions are Scala case classes:
- Match them with `instanceof`.
- Read fields with accessors (`filter.condition()`, `filter.child()`).
- Build new ones with the constructor or `copy(...)`.

### Strategy: extend `JavaStrategy`, override `planNode(LogicalPlan)`

```java
@Override
protected List<SparkPlan> planNode(LogicalPlan plan) {
    if (plan instanceof Filter filter) {
        return List.of(new FilterExec(filter.condition(), planLater(filter.child())));
    }
    return List.of();                        // not mine: the next strategy is tried
}
```

`planLater(child)` leaves the child to the other strategies.

### Physical rule: extend `PhysicalRule`, override `apply(SparkPlan)`

This works the same way as a logical rule, but on `SparkPlan` nodes (`RangeExec`, `ProjectExec`, ...).

### Converting Scala types

`ScalaInterop` provides:
- `toJava(Seq)` and `toScala(List)` for collections.
- `some` and `none` for `Option`.
- `partial(Function)` turns a Java function into the `PartialFunction` that the raw Catalyst `transform*` methods expect.

## Pitfalls

- **Idempotence.** Optimizer rules run in a fixed-point batch, repeated until the plan stops changing (at most
  `spark.sql.optimizer.maxIterations`, default 100). A rule must return an equal plan when applied to its own
  output. Return `null`, i.e. "no change", when there is nothing to do, not a freshly built copy.
- **Keep attribute ids.** Parents reference columns by `exprId`. A rewritten node must expose the same `output`.
  For example, a rule that replaces a `Range` must copy `range.output()` into the new node.
- **Don't change types.** Removing `* 1` from `decimal(10,2) * 1` changes the type, because the product is
  `decimal(21,2)`.
- **Non-deterministic expressions.** Don't drop, duplicate or reorder them. Skip filters with `rand()` and the like.
- **Built-in rules run first.** The "User Provided Optimizers" batch is near the end of the optimizer, so
  constant folding is already done (`cast(1 as bigint)` is `1L`). Built-in simplifications may also change the
  query before your rule sees it. For example, `rand() < 2` is folded to `true`.
- **AQE-only hooks.** `queryStagePrepRule` and `queryStageOptimizerRule` run only when adaptive query
  execution applies, which requires an exchange or a subquery in the plan. For a rule that must always run, use
  `physicalRule` (a `ColumnarRule`).
- **Physical rules run after `EnsureRequirements`.** Exchanges and sorts are already in place. A rewrite must not
  weaken `outputPartitioning` or `outputOrdering`. Reducing to one partition is safe, because `SinglePartition`
  satisfies any distribution.
- **A `queryStageOptimizerRule` result is not validated by AQE.** Spark checks distribution requirements after
  its own `AQEShuffleReadRule`s only. A custom stage rule must call `ValidateRequirements.validate` itself and
  return the original plan when it fails.
- **No `UnionExec` over the same query stage in a prep rule.** `CoalesceShufflePartitions` treats each union
  branch as a separate group, asserts consecutive reducer indices (`ShufflePartitionsUtil.scala:178`) and keys
  the new read specs by stage id, which both branches share. Build such a union in a `queryStageOptimizerRule`,
  after coalescing.
- **A union under a fused consumer cuts whole-stage codegen.** `UnionExec` has no codegen, so a join under it
  becomes the root of its codegen block, and every join output row is copied into the block's row buffer
  (`needCopyResult`, `WholeStageCodegenExec.scala:802-811`) instead of flowing into the aggregate above. Put the
  union at the stage root or under a node without codegen (e.g. `TakeOrderedAndProjectExec`), repeating the
  deterministic per-partition nodes in between in every branch.
- **Strategies are consulted before the built-in ones.** Return an empty list for nodes you don't handle,
  otherwise you replace Spark's planning for them.

## Custom plan nodes (Scala)

Rules above only rearrange existing nodes. A new operator needs a custom `LogicalPlan` and `SparkPlan` class.
This is much easier in Scala. Catalyst copies nodes reflectively through the `Product` interface: constructor
arguments are read via `productIterator` and passed back to the constructor by `makeCopy`. A Scala `case class`
gets all of that for free. In Java you would implement `productArity`, `productElement`, `canEqual`,
`withNewChildrenInternal`, `output`, `children` by hand and keep them consistent with the constructor.

Scala sources need `scala-maven-plugin` in `pom.xml`. It is not part of this project.

```scala
// Logical node: what the operator means
case class Sample1(fraction: Double, child: LogicalPlan) extends UnaryNode {
  override def output: Seq[Attribute] = child.output
  override protected def withNewChildInternal(newChild: LogicalPlan): Sample1 = copy(child = newChild)
}

// Physical node: how it runs
case class Sample1Exec(fraction: Double, child: SparkPlan) extends UnaryExecNode {
  override def output: Seq[Attribute] = child.output
  override protected def doExecute(): RDD[InternalRow] =
    child.execute().sample(withReplacement = false, fraction)
  override protected def withNewChildInternal(newChild: SparkPlan): Sample1Exec = copy(child = newChild)
}

// Strategy: logical -> physical
object Sample1Strategy extends SparkStrategy {
  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case Sample1(fraction, child) => Sample1Exec(fraction, planLater(child)) :: Nil
    case _ => Nil
  }
}

// Rules are pattern matches on case classes
object RemoveMultiplyByOne extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformAllExpressions {
    case Multiply(left, Literal(1, _), _) => left
  }
}

class MyExtensions extends (SparkSessionExtensions => Unit) {
  override def apply(e: SparkSessionExtensions): Unit = {
    e.injectPlannerStrategy(_ => Sample1Strategy)
    e.injectOptimizerRule(_ => RemoveMultiplyByOne)
  }
}
```

The Scala `RemoveMultiplyByOne` is shortened: a real rule must also keep the expression type (see Pitfalls).
A logical node reaches a query either from a resolution rule that inserts it, or through
`injectParser` / `injectTableFunction`.
