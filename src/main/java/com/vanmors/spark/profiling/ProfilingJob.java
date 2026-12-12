package com.vanmors.spark.profiling;

import org.apache.spark.api.java.function.FilterFunction;
import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import static org.apache.spark.sql.functions.avg;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.countDistinct;
import static org.apache.spark.sql.functions.sum;

/**
 * Небольшая нагрузка Spark для профилирования, без собственных SQL-расширений.
 * Запускается локально, чтобы драйвер и исполнители были в одной JVM и в одном профиле.
 */
public class ProfilingJob {
    private static final long ROWS = 5_000_000;

    public static void main(String[] args) {
        SparkSession spark = SparkSession.builder()
                .appName("profiling-job")
                .master(System.getProperty("spark.master", "local[*]"))
                // имя хоста macOS часто разрешается в адрес, к которому драйвер не может привязаться
                .config("spark.driver.host", "localhost")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.shuffle.partitions", "8")
                .getOrCreate();

        long started = System.nanoTime();

        Dataset<Row> sales = spark.range(ROWS).selectExpr(
                "id",
                "id % 1000 AS product_id",
                "concat('user_', id % 50000) AS user",
                "rand(42) * 100 AS amount");
        Dataset<Row> products = spark.range(1000).selectExpr("id AS product_id", "concat('product_', id) AS name");

        // SQL с кодогенерацией: shuffle, hash-агрегация, broadcast join, сортировка
        Dataset<Row> top = sales.groupBy("product_id")
                .agg(sum("amount").as("revenue"), avg("amount").as("avg_amount"),
                        count("*").as("orders"), countDistinct("user").as("buyers"))
                .join(products, "product_id")
                .orderBy(col("revenue").desc());
        top.show(5);

        // Типизированный Dataset API: десериализация объекта на каждую строку, Java-лямбды и выделение строк
        long matches = sales.select("user").as(Encoders.STRING())
                .map((MapFunction<String, String>) user -> user.toUpperCase() + "#" + user.length(), Encoders.STRING())
                .filter((FilterFunction<String>) user -> user.hashCode() % 7 == 0)
                .count();
        System.out.println("Typed matches: " + matches);

        System.out.printf("Workload took %.1f s%n", (System.nanoTime() - started) / 1e9);
        spark.stop();
    }
}
