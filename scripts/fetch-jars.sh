#!/usr/bin/env bash
# 下载 Flink 1.17.2 侧依赖 jar 到 lib/ 与 udf/.lib/（幂等，已有文件跳过）
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p lib udf/.lib

MIRROR="${MAVEN_MIRROR:-https://repo1.maven.org/maven2}"

fetch() { # $1=相对路径 $2=目标目录
  local rel="$1" dir="$2" name
  name="$(basename "$rel")"
  if [[ -s "$dir/$name" ]] && unzip -tq "$dir/$name" >/dev/null 2>&1; then
    echo "skip $name"
    return
  fi
  for attempt in 1 2 3 4 5; do
    echo "get  $name (attempt $attempt)"
    if curl -fsSL -C - --retry 2 --retry-delay 2 --connect-timeout 15 --max-time 900 \
        "$MIRROR/$rel" -o "$dir/$name.part" || true; then :; fi
    if [[ -s "$dir/$name.part" ]] && unzip -tq "$dir/$name.part" >/dev/null 2>&1; then
      mv "$dir/$name.part" "$dir/$name"
      return
    fi
    sleep 2
  done
  echo "FAIL $name" >&2
  return 1
}

# --- Flink /opt/flink/lib ---
if [[ "${1:-}" != "--udf-only" ]]; then
# Paimon 的 FileSystemCatalog 需要 Hadoop Path/Configuration（flink 不内置 hadoop）
fetch org/apache/flink/flink-shaded-hadoop-2-uber/2.8.3-10.0/flink-shaded-hadoop-2-uber-2.8.3-10.0.jar lib
fetch org/apache/paimon/paimon-flink-1.17/0.8.0/paimon-flink-1.17-0.8.0.jar lib
fetch com/ververica/flink-sql-connector-mysql-cdc/2.4.2/flink-sql-connector-mysql-cdc-2.4.2.jar lib
fetch org/apache/flink/flink-connector-jdbc/3.1.2-1.17/flink-connector-jdbc-3.1.2-1.17.jar lib
fetch com/mysql/mysql-connector-j/8.0.33/mysql-connector-j-8.0.33.jar lib
fi

# --- UDF 编译/测试 ---
fetch org/apache/flink/flink-table-common/1.17.2/flink-table-common-1.17.2.jar udf/.lib
fetch org/apache/flink/flink-core/1.17.2/flink-core-1.17.2.jar udf/.lib
fetch org/apache/flink/flink-annotations/1.17.2/flink-annotations-1.17.2.jar udf/.lib
fetch org/apache/flink/flink-metrics-core/1.17.2/flink-metrics-core-1.17.2.jar udf/.lib
fetch org/junit/platform/junit-platform-console-standalone/1.10.2/junit-platform-console-standalone-1.10.2.jar udf/.lib

echo '--- sha256 ---'
shopt -s nullglob
lib_jars=(lib/*.jar)
udf_jars=(udf/.lib/*.jar)
if [ ${#lib_jars[@]} -gt 0 ]; then
  sha256sum "${lib_jars[@]}" | tee lib/SHA256SUMS.txt
fi
if [ ${#udf_jars[@]} -gt 0 ]; then
  sha256sum "${udf_jars[@]}" | tee udf/.lib/SHA256SUMS.txt
fi
