# 复现手册（Docker 单机版）

本手册对应 2026-12 的改造：把原来的「虚机手工装 8 个组件」收敛成 `docker compose` 一条命令，
并把 ADS 从「按天累计 upsert」换成「事件时间 1 分钟窗口」，补上数据生成器与 5 类指标。

> 全部命令在仓库根目录执行。首次运行需要联网拉镜像与 jar（约 600 MB）。

## 1. 前置

- Docker 24+ 与 Docker Compose v2
- Python 3.10+（只用于生成器和指标脚本）
- 空闲端口：3307（MySQL 映射）、8081（Flink UI）

## 2. 一条命令起栈

```bash
python3 -m venv .venv
.venv/bin/pip install pymysql
bash scripts/fetch-jars.sh          # Paimon/CDC/JDBC 驱动 + UDF 编译依赖
bash scripts/build-udf.sh           # 编译 UDF 并跑 JUnit（4 个用例）
docker compose up -d --build
bash scripts/run-pipeline.sh        # 提交 dim / ods / dwd / ads-window / probe 五个作业
```

`docker compose ps` 应看到 `taxi-mysql`、`taxi-jobmanager`、`taxi-taskmanager` 三个容器。
Flink UI：<http://127.0.0.1:8081>。

## 3. 灌数据 + 测指标

```bash
.venv/bin/python scripts/benchmark.py --tps 200 --duration 180
```

生成器单独跑也可以：

```bash
.venv/bin/python scripts/gen_taxi_gps.py --tps 200 --duration 600
```

`benchmark.py` 会：启动生成器 → 每秒采样 ADS 新鲜度 → 停止后等 CDC 追平 →
从探针表算 ingest 延迟 → 从 Flink REST 取 checkpoint 时长与 state 大小 →
从 taskmanager 容器里数 Paimon parquet 文件 → 写 `evidence/benchmark_*.json`。

## 4. 作业与文件对应

| 作业名 | SQL | 作用 |
|---|---|---|
| `dim_city_to_paimon` | `sql/02-ods-paimon/pa-dim.sql` | MySQL `dim_city` → Paimon DIM（主键表） |
| `ods_taxi_gps_to_paimon` | `sql/02-ods-paimon/pa-ods.sql` | MySQL CDC → Paimon ODS（追加表，2 bucket） |
| `dwd_taxi_gps_enrich` | `sql/03-dwd/dwd_enrich.sql` | CDC + DIM lookup join → Paimon DWD 宽表（带 city_name） |
| `ads_city_window_1m` | `sql/05-ads/d2-stream.sql` | 读 DWD，事件时间 1 分钟窗口 + UDF 分档 → MySQL ADS |
| `ads_latency_probe` | `sql/05-ads/d3-latency-probe.sql` | 1% 采样 → `ads_latency_probe`，用于算 ingest 延迟 |
| `ads_city_daily_cumulative_legacy` | `sql/05-ads/d2-stream-cumulative.sql` | 旧口径对照，默认不提交 |

## 5. 指标口径（写论文/简历只能用这里定义的数）

| 指标 | 计算方式 | 说明 |
|---|---|---|
| TPS | 生成器实际写入行数 / 墙钟时间 | 含 MySQL 提交开销，不是 Flink 吞吐上限 |
| ingest p50/p99 | `flink_ts - client_ms`（探针表，1% 采样） | CDC 读取 + 处理 + JDBC 写入探针表 |
| event lag | `flink_ts - event_ms` | 事件时间到处理时间的落后量 |
| ADS 新鲜度 | 每秒采样 `NOW(3) - max(window_end)` | 受窗口长度（60s）与分层 checkpoint 约束 |
| 窗口可见延迟 | `updated_at - window_end` | DWD checkpoint（约 10s）+ ADS JDBC flush（约 10s） |
| checkpoint | 最近一次 completed 的 `end_to_end_duration` | 来自 `/jobs/<id>/checkpoints` |
| state size | 同一 checkpoint 的 `state_size`（字节） | 作业级总状态，不是单算子 |
| 小文件 | `find /opt/paimon/warehouse -type f \( -name '*.parquet' -o -name '*.orc' \)` | 按表统计文件数与平均大小 |

## 6. 已知限制

1. **不是高并发压测**：单机 Docker、单 TM（3 GB / 8 slots）、2 并行度，200 TPS 是演示规模；没有做 10k+ TPS。
2. **小文件结论只对当前 checkpoint 间隔有效**：10s checkpoint 下 Paimon 每个 bucket 每次提交都会产生新文件，
   实测 3 分钟 / 36,000 行产生 77 个数据文件（ODS 38 个 parquet、DWD 39 个 orc，均值 22–37 KB）；
   生产必须做 compaction，或拉长 checkpoint 间隔（会推高可见延迟）。
3. **延迟分两段**：窗口关闭 → ADS 可见约 19s（DWD checkpoint 10s + ADS JDBC flush 10s）；
   ADS 数据新鲜度 47–78s（1 分钟窗口 + 上述 19s）。不要再用「10s 实时」描述这条链路。DB 里存的
   `window_end` 是窗口边界，采样时可能晚于 `NOW()`，所以新鲜度必须用窗口关闭后到可见的差值来读。
4. **CDC 快照模式**：`scan.startup.mode=initial`，每次重建栈会把历史行重放一遍；压测前用 `docker compose down -v` 清库。
5. **没有 Kafka**：原虚机栈里的 Kafka 在这条链路中不承担数据通路，compose 里省略；需要时可以加。
