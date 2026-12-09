#!/usr/bin/env bash
# 下载 Apache Flink 1.17.2 二进制包（自建镜像用，绕开 Docker Hub 的 flink 大层）
# 默认走阿里云镜像；可用 FLINK_MIRROR 覆盖。下载后校验 .sha512。
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p lib

VER=1.17.2
TGZ="flink-${VER}-bin-scala_2.12.tgz"
MIRROR="${FLINK_MIRROR:-https://mirrors.aliyun.com/apache/flink/flink-${VER}}"

if [[ -s "lib/$TGZ" ]] && sha512sum -c "lib/$TGZ.sha512" >/dev/null 2>&1; then
  echo "skip $TGZ"; exit 0
fi

echo "get  $TGZ from $MIRROR"
curl -fL --retry 3 --retry-delay 2 -C - --connect-timeout 15 --max-time 1800 \
  "$MIRROR/$TGZ" -o "lib/$TGZ.part"
curl -fsSL --retry 3 "$MIRROR/$TGZ.sha512" -o "lib/$TGZ.sha512"
mv "lib/$TGZ.part" "lib/$TGZ"
( cd lib && sha512sum -c "$TGZ.sha512" )
ls -lh "lib/$TGZ"
