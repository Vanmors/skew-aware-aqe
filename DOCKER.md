# Running Spark in docker

The cluster from `docker-compose.yml` (image `apache/spark:4.1.3-scala2.13-java17-ubuntu`):

| Service         | Container       | Ports on host                   | UI                     |
|-----------------|-----------------|---------------------------------|------------------------|
| Master          | `spark-master`  | `7077` (RPC), `8089` (UI)       | http://localhost:8089  |
| Worker          | `spark-worker`  | `8090` (UI), 2 cores, 2g memory | http://localhost:8090  |
| History server  | `spark-history` | `18080`                         | http://localhost:18080 |

The driver (`Main`) runs on the host, executors run in the worker container and connect back to the driver
via `host.docker.internal:7078` (block manager `7079`). All commands below run from the `Extensions` directory.

## 1. Start the cluster

```bash
docker compose up -d
docker compose ps                     # all three containers must be "running"
```

The worker must be registered in the master UI (http://localhost:8089, "Alive Workers: 1").
To check it from the logs:

```bash
docker logs spark-master | grep "Registering worker"
docker logs spark-worker | grep "Successfully registered"
```

## 2. Build the jar

Executors load user classes (lambdas, UDFs, extensions) from `target/skew-aware-aqe-1.0-SNAPSHOT.jar`
(`spark.jars` in `Main`), so rebuild it after every code change:

```bash
mvn package -DskipTests
```

## 3. Run the driver

### From IntelliJ

Run configuration **Spark (docker cluster)**. It runs `mvn package -DskipTests` before start and already has
the `--add-opens` flags.

### From the terminal

```bash
mvn -q dependency:build-classpath -Dmdep.outputFile=target/classpath.txt

java -XX:+IgnoreUnrecognizedVMOptions \
  --add-opens=java.base/java.lang=ALL-UNNAMED \
  --add-opens=java.base/java.lang.invoke=ALL-UNNAMED \
  --add-opens=java.base/java.lang.reflect=ALL-UNNAMED \
  --add-opens=java.base/java.io=ALL-UNNAMED \
  --add-opens=java.base/java.net=ALL-UNNAMED \
  --add-opens=java.base/java.nio=ALL-UNNAMED \
  --add-opens=java.base/java.util=ALL-UNNAMED \
  --add-opens=java.base/java.util.concurrent=ALL-UNNAMED \
  --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED \
  --add-opens=java.base/jdk.internal.ref=ALL-UNNAMED \
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
  --add-opens=java.base/sun.nio.cs=ALL-UNNAMED \
  --add-opens=java.base/sun.security.action=ALL-UNNAMED \
  --add-opens=java.base/sun.util.calendar=ALL-UNNAMED \
  --add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED \
  -Djdk.reflect.useDirectMethodHandle=false \
  -Dio.netty.tryReflectionSetAccessible=true \
  -cp "target/classes:$(cat target/classpath.txt)" \
  com.vanmors.spark.extensions.Main
```

Add `-Dspark.master=local[*]` before `-cp` to run the same code without the cluster.

While the driver is running, its UI is at http://localhost:4040 and the application is listed in the master UI.

## 4. History server

The driver writes event logs to `./spark-events`, which is mounted into `spark-history`.
Finished applications appear at http://localhost:18080 (the directory is rescanned every 10 seconds).

## 5. Spark shell inside the cluster

A quick check without the IDE, the driver runs in the master container:

```bash
docker exec -it spark-master /opt/spark/bin/spark-shell --master spark://spark-master:7077
docker exec -it spark-master /opt/spark/bin/spark-sql   --master spark://spark-master:7077
```

## 6. Logs and debugging

```bash
docker compose logs -f                        # all services
docker logs -f spark-worker                   # worker
docker exec spark-worker ls /opt/spark/work   # executor dirs: <app-id>/<executor-id>/stdout, stderr
docker exec spark-worker cat /opt/spark/work/<app-id>/0/stderr
docker exec -it spark-master bash             # shell inside a container
```

Executor logs are also available in the worker UI (http://localhost:8090, `stdout` / `stderr` links).

## 7. Stop

```bash
docker compose stop                   # stop, keep containers
docker compose down                   # remove containers and the network
docker compose down --rmi all         # also remove the image
```

## Common problems

| Symptom                                                                   | Cause / fix                                                                                         |
|---------------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------|
| `Initial job has not accepted any resources`                              | Worker is not registered or has not enough resources: check `docker compose ps` and the master UI.    |
| Job hangs, executors fail with `Failed to connect to host.docker.internal` | Ports `7078` / `7079` on the host are busy or blocked by a firewall.                                 |
| `ClassNotFoundException` / `ClassCastException ... SerializedLambda` on executors | Jar is missing or outdated: run `mvn package -DskipTests`.                                   |
| `InvalidClassException` / `serialVersionUID` mismatch                     | Spark/Scala versions in `pom.xml` differ from the docker image.                                     |
| `IllegalAccessError` / `InaccessibleObjectException` on start             | `--add-opens` flags are missing in the driver JVM options.                                          |
| Application is not shown in the history server                            | Check that `spark-events` contains `eventlog_v2_*` files and wait for the 10 s rescan.               |
