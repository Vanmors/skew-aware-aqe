# skew-aware-aqe

Расширение адаптивного выполнения запросов (AQE) Spark 4.1.3 для join с перекосом данных. После shuffle оно по
фактической статистике стадии решает, что делать с каждой перекошенной партицией sort-merge join: ничего, разрезать на
число кусков, выбранное по модели стоимости (стратегия 1), или соединить куски через hash join (стратегия 2).
Написано на Java 17, подключается через `spark.sql.extensions`, исходники Spark не меняются.

## Подключение

```bash
mvn package -DskipTests      # target/skew-aware-aqe-1.0-SNAPSHOT.jar
```

```java
SparkSession.builder()
        .config("spark.sql.extensions", "com.vanmors.spark.extensions.extension.SkewExtensions")
```

Штатную обработку перекоса Spark (`spark.sql.adaptive.skewJoin.enabled`) можно не выключать: наше правило работает
после неё и пропускает join, которые она уже разрезала.

## Настройки

Runtime SQL conf, префикс `spark.vanmors.skewJoin.`:

| Ключ                     | По умолчанию         | Что задаёт                                                                  |
|--------------------------|----------------------|-----------------------------------------------------------------------------|
| `enabled`                | `true`               | стратегия 1 вкл./выкл.                                                      |
| `mode`                   | `cost`               | `cost` (стратегия 1) или `spark` (повторяет `OptimizeSkewedJoin`)           |
| `costModel`              | `bound`              | `bound` (`max((W + (k-1)R)/C, S/k + R)`) или `waves` (с учётом волн задач)  |
| `cores`                  | `defaultParallelism` | C в модели стоимости                                                        |
| `minPartitionSize`       | `1MB`                | партиции меньше этого размера не режутся                                    |
| `hashJoin.enabled`       | `false`              | стратегия 2 вкл./выкл.                                                      |
| `hashBuildMaxSize`       | `64MB`               | предел оценки памяти одной хеш-таблицы                                      |
| `hashJoin.unionPosition` | `lifted`             | `lifted` (`Union` в корне стадии) или `join` (`Union` прямо над join)       |
| `log`                    | `true`               | печатать решения с причинами                                                |

## Разработка

```bash
mvn test                # тесты (офлайн: mvn -o -llr test)
make up                 # docker-кластер: master :7077, UI :8089, history server :18080
make run                # Main на кластере: планы и ответ против эталона
make bench              # бенчмарк вариантов AQE, результаты в bench-results/
make help               # все цели
```

## Документация

| Документ                                                           | Содержание                                                       |
|--------------------------------------------------------------------|------------------------------------------------------------------|
| [`docs/results-summary.md`](docs/results-summary.md)               | итоги: что сделано, замеры, планы                                |
| [`docs/strategy1-cost-model.md`](docs/strategy1-cost-model.md)     | стратегия 1 и её модель стоимости                                |
| [`docs/strategy2-hash-join.md`](docs/strategy2-hash-join.md)       | стратегия 2                                                      |
| [`docs/strategy-selection.md`](docs/strategy-selection.md)         | правило выбора стратегии                                         |
| [`docs/skew-join-measurements.md`](docs/skew-join-measurements.md) | все серии замеров                                                |
| [`DOCKER.md`](DOCKER.md), [`cloud/README.md`](cloud/README.md)     | docker-кластер, прогоны в Yandex Cloud                           |
