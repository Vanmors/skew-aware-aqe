package com.vanmors.spark.extensions.extension.skew.hybrid;

import com.vanmors.spark.extensions.api.ScalaInterop;
import com.vanmors.spark.extensions.datagen.DataGenConfig;
import com.vanmors.spark.extensions.datagen.KeyDistribution;
import com.vanmors.spark.extensions.datagen.SyntheticDataGenerator;
import com.vanmors.spark.extensions.extension.SkewExtensions;
import com.vanmors.spark.extensions.extension.skew.SkewJoinConf;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.expressions.Alias;
import org.apache.spark.sql.catalyst.expressions.MonotonicallyIncreasingID;
import org.apache.spark.sql.catalyst.expressions.NamedExpression;
import org.apache.spark.sql.catalyst.expressions.NamedExpression$;
import org.apache.spark.sql.execution.InputAdapter;
import org.apache.spark.sql.execution.ProjectExec;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.UnionExec;
import org.apache.spark.sql.execution.WholeStageCodegenExec;
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec;
import org.apache.spark.sql.execution.adaptive.QueryStageExec;
import org.apache.spark.sql.execution.aggregate.HashAggregateExec;
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec;
import org.apache.spark.sql.execution.joins.SortMergeJoinExec;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.sum;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link UnionLift} на стадии join стратегии 1 ({@code HashAggregate(partial, Project(SortMergeJoin(skew)))})
 * в том виде, в каком её видят правила оптимизации стадии.
 */
class UnionLiftTest {

    private static SparkSession spark;
    private static SparkPlan stage;

    @BeforeAll
    static void startSpark() {
        spark = SparkSession.builder()
                .master("local[4]")
                .appName("UnionLiftTest")
                .config("spark.ui.enabled", "false")
                .config("spark.driver.host", "localhost")
                .config("spark.sql.extensions", SkewExtensions.class.getName())
                .config(SkewExtensions.PRINT_STATISTICS, "false")
                .config("spark.sql.adaptive.enabled", "true")
                .config("spark.sql.adaptive.skewJoin.enabled", "false")
                .config("spark.sql.autoBroadcastJoinThreshold", "-1")
                .config("spark.sql.shuffle.partitions", "50")
                .config(SkewJoinConf.MIN_PARTITION_SIZE, "0")
                .config(SkewJoinConf.LOG, "false")
                .getOrCreate();
        spark.sparkContext().setLogLevel("WARN");
        stage = strategy1JoinStage();
    }

    @AfterAll
    static void stopSpark() {
        spark.stop();
    }

    @Test
    void find_whenProjectAndPartialAggregateOverJoin_liftsToRoot() {
        // Execution
        UnionLift.Lift lift = UnionLift.find(stage, join(stage)).orElseThrow();

        // Verification
        assertEquals(2, lift.chain().size(), stage.toString());
        assertTrue(lift.chain().get(0) instanceof ProjectExec, stage.toString());
        assertTrue(lift.chain().get(1) instanceof HashAggregateExec, stage.toString());
        assertSame(stage, lift.top());
        assertNull(lift.parent());
        assertTrue(lift.safe());
    }

    @Test
    void find_whenNondeterministicProject_stopsBelowIt() {
        // Execution: project над join получает monotonically_increasing_id()
        SortMergeJoinExec join = join(stage);
        List<NamedExpression> projectList = new ArrayList<>(ScalaInterop.toJava(join.output()));
        projectList.add(new Alias(new MonotonicallyIncreasingID(), "id", NamedExpression$.MODULE$.newExprId(),
                ScalaInterop.toScala(List.of()), ScalaInterop.none(), ScalaInterop.toScala(List.of())));
        ProjectExec project = new ProjectExec(ScalaInterop.toScala(projectList), join);
        UnionLift.Lift lift = UnionLift.find(project, join).orElseThrow();

        // Verification
        assertTrue(lift.chain().isEmpty());
        assertSame(join, lift.top());
        assertSame(project, lift.parent());
        assertFalse(lift.safe());
    }

    @Test
    void build_whenTwoBranches_copiesChainIntoEach() {
        // Execution: join подставляется и вместо ветки SMJ, и вместо ветки SHJ
        SortMergeJoinExec join = join(stage);
        UnionLift.Lift lift = UnionLift.find(stage, join).orElseThrow();
        SparkPlan union = UnionLift.build(lift, List.of(join, join));

        // Verification
        assertTrue(union instanceof UnionExec, union.toString());
        List<SparkPlan> branches = ScalaInterop.toJava(union.children());
        assertEquals(2, branches.size());
        for (SparkPlan branch : branches) {
            assertTrue(branch instanceof HashAggregateExec, union.toString());
            assertEquals(stage.output(), branch.output());
        }
        assertEquals(stage.output(), union.output());
    }

    @Test
    void replace_whenTargetDeepInPlan_rebuildsOnlyItsAncestors() {
        // Execution
        SortMergeJoinExec join = join(stage);
        SparkPlan replaced = UnionLift.replace(stage, join, join.left());

        // Verification: цель ищется по ссылке, а не по равенству
        assertSame(join.left(), replaced.children().head().children().head());
        assertSame(stage, UnionLift.replace(stage, join.copy(join.leftKeys(), join.rightKeys(), join.joinType(),
                join.condition(), join.left(), join.right(), join.isSkewJoin()), join.left()));
    }

    // ------------------------------------------------------------------ вспомогательные методы

    private static SortMergeJoinExec join(SparkPlan plan) {
        return (SortMergeJoinExec) localNodes(plan).stream().filter(SortMergeJoinExec.class::isInstance)
                .findFirst().orElseThrow();
    }

    /** Ребёнок exchange над skew join стратегии 1, без генерации кода. */
    private static SparkPlan strategy1JoinStage() {
        SyntheticDataGenerator gen = new SyntheticDataGenerator(spark,
                new DataGenConfig(400_000, 100_000, KeyDistribution.hotKeys(1, 0.8)));
        Dataset<Row> transactions = gen.generateTransactions(8);
        Dataset<Row> users = gen.generateUsers(4);
        Dataset<Row> q = transactions.join(users, transactions.col("user_id").equalTo(users.col("user_id")))
                .agg(count(lit(1)).as("rows"), sum("amount").as("checksum"));
        q.collectAsList();
        return nodes(((org.apache.spark.sql.classic.Dataset<?>) q).queryExecution().executedPlan()).stream()
                .filter(ShuffleExchangeExec.class::isInstance)
                .map(exchange -> withoutCodegen(((ShuffleExchangeExec) exchange).child()))
                .filter(child -> localNodes(child).stream()
                        .anyMatch(node -> node instanceof SortMergeJoinExec smj && smj.isSkewJoin()))
                .findFirst().orElseThrow();
    }

    private static List<SparkPlan> nodes(SparkPlan root) {
        List<SparkPlan> nodes = new ArrayList<>();
        Deque<SparkPlan> stack = new ArrayDeque<>(List.of(root));
        while (!stack.isEmpty()) {
            SparkPlan node = stack.pop();
            nodes.add(node);
            if (node instanceof AdaptiveSparkPlanExec adaptive) {
                stack.push(adaptive.executedPlan());
            } else if (node instanceof QueryStageExec queryStage) {
                stack.push(queryStage.plan());
            } else {
                ScalaInterop.toJava(node.children()).forEach(stack::push);
            }
        }
        return nodes;
    }

    private static List<SparkPlan> localNodes(SparkPlan root) {
        List<SparkPlan> nodes = new ArrayList<>();
        Deque<SparkPlan> stack = new ArrayDeque<>(List.of(root));
        while (!stack.isEmpty()) {
            SparkPlan node = stack.pop();
            nodes.add(node);
            ScalaInterop.toJava(node.children()).forEach(stack::push);
        }
        return nodes;
    }

    private static SparkPlan withoutCodegen(SparkPlan plan) {
        return plan.transformUp(ScalaInterop.partial((SparkPlan node) -> {
            if (node instanceof WholeStageCodegenExec codegen) {
                return codegen.child();
            }
            return node instanceof InputAdapter adapter ? adapter.child() : null;
        }));
    }
}
