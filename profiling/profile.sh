#!/bin/bash
# Runs ProfilingJob under async-profiler (CPU + allocations in one JFR) and renders flame graphs.
# Usage: profiling/profile.sh   (from the project root; needs `mvn package` done before)
set -euo pipefail

PROFILER_LIB="${PROFILER_LIB:-/opt/homebrew/opt/async-profiler/lib/libasyncProfiler.dylib}"
OUT_DIR="$(cd "$(dirname "$0")" && pwd)/out"
mkdir -p "$OUT_DIR"

CP_FILE="$OUT_DIR/classpath.txt"
mvn -q -o dependency:build-classpath -Dmdep.outputFile="$CP_FILE" >/dev/null
CP="target/classes:$(cat "$CP_FILE")"

OPENS=()
for pkg in java.lang java.lang.invoke java.lang.reflect java.io java.net java.nio java.util \
    java.util.concurrent java.util.concurrent.atomic jdk.internal.ref sun.nio.ch sun.nio.cs \
    sun.security.action sun.util.calendar; do
  OPENS+=("--add-opens=java.base/$pkg=ALL-UNNAMED")
done

JFR="$OUT_DIR/profile.jfr"
# Both events go into one JFR; jfrconv extracts each of them into a separate flame graph
java "${OPENS[@]}" \
  -Djdk.reflect.useDirectMethodHandle=false -Dio.netty.tryReflectionSetAccessible=true \
  -agentpath:"$PROFILER_LIB"=start,event=cpu,alloc,file="$JFR" \
  -cp "$CP" com.vanmors.spark.profiling.ProfilingJob

jfrconv --cpu --title "ProfilingJob: CPU" "$JFR" "$OUT_DIR/cpu.html"
jfrconv --alloc --title "ProfilingJob: allocations" "$JFR" "$OUT_DIR/alloc.html"
echo "Flame graphs: $OUT_DIR/cpu.html $OUT_DIR/alloc.html"
