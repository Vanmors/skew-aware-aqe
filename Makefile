# Spark docker cluster + Extensions demo driver. Run `make` to list targets.

MAIN_CLASS   := com.vanmors.spark.extensions.Main
JAR          := target/skew-aware-aqe-1.0-SNAPSHOT.jar
CP_FILE      := target/classpath.txt
MASTER_URL   := spark://spark-master:7077

# Same flags as spark.java.opens in pom.xml and .run/*.run.xml
OPENS_PKGS := java.lang java.lang.invoke java.lang.reflect java.io java.net java.nio java.util \
              java.util.concurrent java.util.concurrent.atomic jdk.internal.ref sun.nio.ch sun.nio.cs \
              sun.security.action sun.util.calendar
JAVA_OPTS := -XX:+IgnoreUnrecognizedVMOptions \
             $(foreach p,$(OPENS_PKGS),--add-opens=java.base/$(p)=ALL-UNNAMED) \
             --add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED \
             -Djdk.reflect.useDirectMethodHandle=false \
             -Dio.netty.tryReflectionSetAccessible=true

APP ?=
EXECUTOR ?= 0
BENCH_OPTS ?=

.DEFAULT_GOAL := help
.PHONY: help up ps check ui down stop restart build classpath run run-local bench test \
        shell sql bash logs logs-master logs-worker logs-history executors executor-log \
        clean-events profile

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

## --- Cluster

up: ## Start master, worker and history server
	docker compose up
	@echo "Master UI:  http://localhost:8089"
	@echo "Worker UI:  http://localhost:8090"
	@echo "History UI: http://localhost:18080"

ps: ## Show container status
	docker compose ps

check: ## Check that the worker is registered in the master
	@docker logs spark-master 2>&1 | grep "Registering worker" || echo "Worker is not registered yet"

ui: ## Open master, worker and history UIs in the browser
	open http://localhost:8089 http://localhost:8090 http://localhost:18080

stop: ## Stop containers, keep them
	docker compose stop

down: ## Remove containers and the network
	docker compose down

restart: down up ## Recreate the cluster

## --- Driver

build: ## Build the jar that executors load user classes from
	mvn package -DskipTests

classpath: build
	mvn -q dependency:build-classpath -Dmdep.outputFile=$(CP_FILE)

run: classpath ## Build and run Main on the docker cluster (start it with `make up` first)
	@docker ps --format '{{.Names}}' | grep -qx spark-master || (echo "Cluster is not running: start it with 'make up' in another terminal"; exit 1)
	java $(JAVA_OPTS) -cp "target/classes:$$(cat $(CP_FILE))" $(MAIN_CLASS)

run-local: classpath ## Build and run Main on local[*], no docker needed
	java $(JAVA_OPTS) -Dspark.master=local[*] -cp "target/classes:$$(cat $(CP_FILE))" $(MAIN_CLASS)

bench: classpath ## Re-run A/B/C skew-join measurements on the docker cluster (results in bench-results/)
	@docker ps --format '{{.Names}}' | grep -qx spark-master || (echo "Cluster is not running: start it with 'make up' in another terminal"; exit 1)
	java $(JAVA_OPTS) $(BENCH_OPTS) -cp "target/classes:$$(cat $(CP_FILE))" com.vanmors.spark.extensions.bench.SkewJoinBenchmark

test: ## Run tests
	mvn test

profile: build ## async-profiler flame graphs of ProfilingJob
	profiling/profile.sh

## --- Inside the cluster

shell: ## spark-shell in the master container
	docker exec -it spark-master /opt/spark/bin/spark-shell --master $(MASTER_URL)

sql: ## spark-sql in the master container
	docker exec -it spark-master /opt/spark/bin/spark-sql --master $(MASTER_URL)

bash: ## Shell in the master container
	docker exec -it spark-master bash

## --- Logs

logs: ## Follow logs of all services
	docker compose logs -f

logs-master: ## Follow master logs
	docker logs -f spark-master

logs-worker: ## Follow worker logs
	docker logs -f spark-worker

logs-history: ## Follow history server logs
	docker logs -f spark-history

executors: ## List executor dirs on the worker (app ids)
	docker exec spark-worker ls -R /opt/spark/work

executor-log: ## Executor stderr: make executor-log APP=app-... [EXECUTOR=0]
	@test -n "$(APP)" || (echo "Usage: make executor-log APP=<app-id> [EXECUTOR=0]"; exit 1)
	docker exec spark-worker cat /opt/spark/work/$(APP)/$(EXECUTOR)/stderr

clean-events: ## Delete event logs shown in the history server
	rm -rf spark-events/*
