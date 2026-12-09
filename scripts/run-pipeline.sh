#!/usr/bin/env bash
# 启动本地栈并提交 4 个流作业（dim → ods → ads 窗口 → 延迟探针）
set -euo pipefail
cd "$(dirname "$0")/.."

FLINK="${FLINK_REST:-http://127.0.0.1:8081}"
COMPOSE=(docker compose)
# 本机端口不要走 Clash/系统代理
export no_proxy="localhost,127.0.0.1${no_proxy:+,$no_proxy}"
export NO_PROXY="$no_proxy"

echo '>> 等待 MySQL healthy'
for _ in $(seq 1 60); do
  if "${COMPOSE[@]}" exec -T mysql mysqladmin ping -h 127.0.0.1 -uroot -proot_pw >/dev/null 2>&1; then
    echo '   mysql ok'; break
  fi
  sleep 2
done

echo '>> 等待 JobManager'
for _ in $(seq 1 60); do
  if curl -fsS "$FLINK/overview" >/dev/null 2>&1; then echo '   flink ok'; break; fi
  sleep 2
done

submit() { # $1=sql 相对路径
  local file="$1" base
  base="$(basename "$file")"
  echo ">> 提交 $file"
  if ! "${COMPOSE[@]}" run --rm -T sql-client sql-client -f "/opt/sql/$file" 2>&1 | tail -40; then
    echo "   提交失败: $file" >&2
    return 1
  fi
  sleep 3
}

submit 02-ods-paimon/pa-dim.sql
submit 02-ods-paimon/pa-ods.sql
sleep 5
submit 03-dwd/dwd_enrich.sql
sleep 5
submit 05-ads/d2-stream.sql
submit 05-ads/d3-latency-probe.sql

echo '>> 当前作业'
curl -fsS "$FLINK/jobs/overview" | jq -r '.jobs[] | "  \(.state)\t\(.name)"'
