#!/usr/bin/env bash
# 容器入口：把 FLINK_PROPERTIES 写进 flink-conf.yaml，再按第一个参数启动对应进程
set -euo pipefail

if [[ -n "${FLINK_PROPERTIES:-}" ]]; then
  echo "$FLINK_PROPERTIES" >> /opt/flink/conf/flink-conf.yaml
fi

case "${1:-}" in
  jobmanager)
    exec /opt/flink/bin/jobmanager.sh start-foreground
    ;;
  taskmanager)
    exec /opt/flink/bin/taskmanager.sh start-foreground
    ;;
  sql-client)
    shift
    exec /opt/flink/bin/sql-client.sh "$@"
    ;;
  *)
    exec "$@"
    ;;
esac
