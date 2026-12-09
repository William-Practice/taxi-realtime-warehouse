#!/usr/bin/env bash
# 自建 Flink 镜像 + 起栈 + 提交作业 + 跑一轮基准（一条命令，便于后台执行）
# 用法: bash scripts/bootstrap-benchmark.sh [tps] [duration]
set -euo pipefail
cd "$(dirname "$0")/.."

TPS="${1:-200}"
DURATION="${2:-180}"
TGZ=lib/flink-1.17.2-bin-scala_2.12.tgz
export no_proxy="localhost,127.0.0.1${no_proxy:+,$no_proxy}"
export NO_PROXY="$no_proxy"

log() { echo "[$(date +%H:%M:%S)] $*"; }

# ---------- 1. 取 Flink 二进制 ----------
if [[ ! -s "$TGZ" ]] || ! tar tzf "$TGZ" >/dev/null 2>&1; then
  CANDIDATES=(
    "https://archive.apache.org/dist/flink/flink-1.17.2"
    "https://mirrors.huaweicloud.com/apache/flink/flink-1.17.2"
    "https://repo.huaweicloud.com/apache/flink/flink-1.17.2"
    "https://mirrors.ustc.edu.cn/apache/flink/flink-1.17.2"
    "https://mirrors.aliyun.com/apache/flink/flink-1.17.2"
    "https://mirrors.tuna.tsinghua.edu.cn/apache/flink/flink-1.17.2"
  )
  BASE=""
  for c in "${CANDIDATES[@]}"; do
    code=$(curl -sIL -o /dev/null -w '%{http_code}' --connect-timeout 10 --max-time 20 "$c/flink-1.17.2-bin-scala_2.12.tgz" || true)
    log "probe $c -> $code"
    if [[ "$code" == "200" ]]; then BASE="$c"; break; fi
  done
  [[ -n "$BASE" ]] || { log "所有镜像都没有 1.17.2，请设置 FLINK_MIRROR"; exit 1; }

  log "download from $BASE"
  curl -fL --retry 3 --retry-delay 2 -C - --connect-timeout 15 --max-time 2400 \
    "$BASE/flink-1.17.2-bin-scala_2.12.tgz" -o "$TGZ.part"
  curl -fsSL --retry 3 "$BASE/flink-1.17.2-bin-scala_2.12.tgz.sha512" -o "$TGZ.sha512" || true
  mv "$TGZ.part" "$TGZ"
  tar tzf "$TGZ" >/dev/null
  sha512sum "$TGZ" | tee "$TGZ.sha512.computed"
fi
log "flink tgz ok: $(du -h "$TGZ" | cut -f1)"

# ---------- 2. 构建镜像 ----------
log "build image"
docker compose build jobmanager

# ---------- 3. 起栈 ----------
log "up"
docker compose up -d mysql jobmanager taskmanager

for _ in $(seq 1 90); do
  if curl -fsS http://127.0.0.1:8081/overview >/dev/null 2>&1; then log "flink rest up"; break; fi
  sleep 2
done
for _ in $(seq 1 90); do
  if docker compose exec -T mysql mysqladmin ping -h127.0.0.1 -uroot -proot_pw >/dev/null 2>&1; then log "mysql up"; break; fi
  sleep 2
done

# ---------- 4. 提交作业 ----------
log "submit jobs"
bash scripts/run-pipeline.sh

# ---------- 5. 基准 ----------
log "benchmark tps=$TPS duration=$DURATION"
.venv/bin/python scripts/benchmark.py --tps "$TPS" --duration "$DURATION"

log "done"
