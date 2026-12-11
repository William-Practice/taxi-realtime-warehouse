#!/usr/bin/env bash
# 编译 UDF 并跑单测（不依赖 Maven / 外网：jar 由 scripts/fetch-jars.sh 预取）
set -euo pipefail
cd "$(dirname "$0")/.."

LIB=udf/.lib
OUT=udf/build
rm -rf "$OUT"
mkdir -p "$OUT/classes" "$OUT/test-classes"

TC="$LIB/flink-table-common-1.17.2.jar"
CORE="$LIB/flink-core-1.17.2.jar:$LIB/flink-annotations-1.17.2.jar:$LIB/flink-metrics-core-1.17.2.jar"
JUNIT="$LIB/junit-platform-console-standalone-1.10.2.jar"
[[ -s "$TC" && -s "$JUNIT" ]] || { echo "缺 jar，先跑 bash scripts/fetch-jars.sh" >&2; exit 1; }

echo '>> javac main (release 11, Flink 1.17 运行时是 Java 11)'
find udf/src/main/java -name '*.java' > "$OUT/main-sources.txt"
javac --release 11 -encoding UTF-8 -cp "$TC:$CORE" -d "$OUT/classes" @"$OUT/main-sources.txt"

echo '>> jar'
jar --create --file "$OUT/taxi-udf.jar" -C "$OUT/classes" .

echo '>> javac test'
find udf/src/test/java -name '*.java' > "$OUT/test-sources.txt"
javac --release 11 -encoding UTF-8 -cp "$TC:$JUNIT:$OUT/classes" -d "$OUT/test-classes" @"$OUT/test-sources.txt"

echo '>> junit'
java -jar "$JUNIT" execute \
  --class-path "$TC:$CORE:$OUT/classes:$OUT/test-classes" \
  --select-package io.github.williampractice.taxi.udf \
  --details=tree --disable-ansi-colors

echo '>> done: udf/build/taxi-udf.jar'
