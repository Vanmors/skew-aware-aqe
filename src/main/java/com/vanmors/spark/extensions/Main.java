package com.vanmors.spark.extensions;

import com.vanmors.spark.extensions.datagen.DataGenConfig;
import com.vanmors.spark.extensions.datagen.KeyDistribution;
import com.vanmors.spark.extensions.datagen.SyntheticDataGenerator;
import com.vanmors.spark.extensions.extension.SkewExtensions;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.execution.QueryExecution;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;

import static org.apache.spark.sql.functions.*;

public class Main {
    public static void main(String[] args) throws Exception {
        SparkSession spark = createSession();

        // Данные: 2 млн транзакций, ключи по закону Ципфа (s = 1.2), 2 млн пользователей.
        // Самый частый ключ — ~19% строк, следующие — 8%, 5%, 3%...: на 6 ядрах это уже страгглер.
        // Повтор горячих ключей в users (связь «многие-ко-многим»): .withDimension(DimensionDuplicates.of(10, 100))
        DataGenConfig config = new DataGenConfig(2_000_000, 2_000_000, KeyDistribution.zipf(1.2));
        SyntheticDataGenerator generator = new SyntheticDataGenerator(spark, config);

        Dataset<Row> transactions = generator.generateTransactions(16);
        Dataset<Row> users = generator.generateUsers(16);

        Dataset<Row> joined = transactions.join(users, "user_id");

        // результат сворачиваем до двух чисел: число строк и контрольная сумма
        Dataset<Row> q = joined.agg(count(lit(1)).as("rows"), sum("amount").as("checksum"));

        showPlans("SkewJoin", q);                                 // план до выполнения
        List<Row> result = q.collectAsList();                     // выполняется именно q
        long[] expected = generator.expectedJoinAggregate(generator.generateTransactions(16));
        System.out.println(result + ", ожидалось [[" + expected[0] + "," + expected[1] + "]] (" + config.label() + ")");
        System.out.println(q.queryExecution().executedPlan());   // финальный план, isFinalPlan=true
    }

    private static void showPlans(String title, Dataset<?> dataset) {
        // Spark 4 splits the Dataset API and its implementation; the plans live in the classic one
        QueryExecution execution = ((org.apache.spark.sql.classic.Dataset<?>) dataset).queryExecution();
        System.out.println("\n=== " + title);
        System.out.println("--- Optimized logical plan\n" + execution.optimizedPlan());
        System.out.println("--- Physical plan\n" + execution.executedPlan());
    }

    private static SparkSession createSession() throws Exception {
        // Override with -Dspark.master=local[*] to run without the docker cluster
        String master = System.getProperty("spark.master", "spark://localhost:7077");

        Path eventLogDir = Paths.get("spark-events").toAbsolutePath();
        Files.createDirectories(eventLogDir);

        SparkSession.Builder builder = SparkSession.builder()
                .appName("extensions")
                .master(master)
                // Event logs are picked up by the history server (http://localhost:18080)
                .config("spark.eventLog.enabled", "true")
                .config("spark.eventLog.dir", eventLogDir.toUri().toString())
                .config("spark.sql.adaptive.enabled", "true")
                .config("spark.sql.adaptive.skewJoin.enabled", "false")
                .config("spark.sql.extensions", SkewExtensions.class.getName())
                .config("spark.sql.shuffle.partitions", "200")

                // ↓ только для отладки на маленьких данных
                .config("spark.sql.autoBroadcastJoinThreshold", "-1")                          // запретить broadcast, чтобы был SortMergeJoin
                .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "1MB")  // вместо 256 МБ
                .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "1MB");             // вместо 64 МБ — чтобы было на что резать

        if (master.startsWith("spark://")) {
            builder
                    // Executors in docker reach the driver on the host via host.docker.internal
                    .config("spark.driver.host", "host.docker.internal")
                    .config("spark.driver.bindAddress", "0.0.0.0")
                    .config("spark.driver.port", "7078")
                    .config("spark.driver.blockManager.port", "7079")
                    // Ship compiled classes (lambdas, UDFs) to executors; built by `mvn package`
                    .config("spark.jars", Paths.get("target/skew-aware-aqe-1.0-SNAPSHOT.jar").toAbsolutePath().toString())
                    // Host can't reach executor block managers, so return task results via RPC
                    .config("spark.task.maxDirectResultSize", "64m")
                    .config("spark.executor.cores", "3")    // по 4 ядра на исполнитель
                    .config("spark.executor.memory", "2g")  // 2 × (3 ГБ + ~0,4 ГБ overhead) ≈ 7 ГБ < 8 ГБ воркера
                    .config("spark.cores.max", "6");         // всего ядер на приложение
        } else {
            // macOS hostname often resolves to an address the driver can't bind to
            builder.config("spark.driver.host", "localhost");
        }
        return builder.getOrCreate();
    }
}
