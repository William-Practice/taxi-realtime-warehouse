# 基准结果（本机实测，原始数据可复跑）

- 运行时间：2026-12-09 22:37–22:41（UTC 14:37–14:41）
- 原始 JSON：`evidence/benchmark_20261209_224038.json`
- 主机：Legion Y7000P / i7-12700H / 32 GB / Ubuntu 24.04；Docker 单机
- 拓扑：1 JobManager（1 GB）+ 1 TaskManager（3 GB、8 slots），5 个流作业
- 负载：`scripts/gen_taxi_gps.py --tps 200 --duration 180`，60 辆车、6 个城市，共 36,000 行

## 命令

```bash
docker compose down -v && docker compose up -d
bash scripts/run-pipeline.sh
.venv/bin/python scripts/benchmark.py --tps 200 --duration 180
```

## 结果

| 指标 | 数值 | 口径 |
|---|---:|---|
| 写入 TPS | 199.99 | 36,000 行 / 180.01 s，含 MySQL 提交 |
| ingest 延迟 p50 / p95 / p99 | 201 / 364 / 378 ms | 探针表 1% 采样，`flink_ts - client_ms`，n=360 |
| 事件滞后 p50 / p95 / p99 | 201 / 364 / 378 ms | `flink_ts - event_ms`（本负载 event=client） |
| ADS 数据新鲜度 p50 / p95 / p99 | 47.4 / 75.5 / 78.5 s | `NOW(3) - max(window_end)`，每秒采样，n=127 |
| 窗口关闭 → ADS 可见 p50 / p95 | 19.1 / 19.2 s | `updated_at - window_end`，n=127 |
| checkpoint 时长（ADS / DWD / ODS / probe / DIM） | 7 / 24 / 10 / 4 / 4 ms | 最近一次 completed，`end_to_end_duration` |
| checkpoint state（ADS / DWD / ODS / probe / DIM） | 32.8 / 7.3 / 7.8 / 55.4 / 2.9 KB | 同一 checkpoint 的 `state_size` |
| Paimon 数据文件 | ODS 38 个 parquet，1.36 MB，均值 36.7 KB；DWD 39 个 orc，864 KB，均值 22.1 KB | 10 s checkpoint 下 3 分钟的量 |

## 怎么读这些数

1. **19.1 s 的「窗口关闭 → 可见」不是 SQL 慢**。ADS 读 DWD（Paimon）要等 DWD 的 checkpoint 提交后数据才可见（10 s 间隔），ADS 自己的 JDBC sink 又按 checkpoint 刷一次（10 s 间隔），两层叠起来约 19 s。这是分层湖仓的固有代价，不是引擎吞吐问题。
2. **新鲜度 47–78 s 由 1 分钟窗口决定**，不能拿去和「10 秒」比较。窗口语义的收益是：结果只在窗口关闭时整窗输出一次，状态随窗口清理，不会像旧版 `COUNT(DISTINCT)` 那样随基数无限增长。
3. **小文件是实打实的问题**：3 分钟、200 TPS、10 s checkpoint 就产生 77 个数据文件（平均 22–37 KB）。要上线必须做 compaction / 拉长 checkpoint，这两件事都会反过来推高延迟，属于明确的取舍，不是「调优一下就好」。
4. **ingest 延迟 200 ms 量级**说明 CDC 读取 + 处理链路本身很快；瓶颈在窗口语义与 checkpoints，不在读 binlog。

## 与旧口径的差别

旧 README 写「插入 1 条 GPS，ADS/大屏 ~10 s 内自动更新」，没有任何测量记录；且作业是 `GROUP BY 城市+日期` 的无界累计 + `COUNT(DISTINCT)`。现在：

- 主链路是 1 分钟事件时间窗口（`sql/05-ads/d2-stream.sql`）；
- 旧口径保留为 `sql/05-ads/d2-stream-cumulative.sql`（默认不提交），用来解释状态增长；
- 上表的每个数字都能用上面的命令重跑得到，原始 JSON 在 `evidence/`。

## 已知波动与限制

- 单机 Docker、单 TM、2 并行度；200 TPS 是演示规模，不能外推为生产吞吐。
- checkpoint 历史只保留最近 10 次（Flink 默认），表中取最近一次 completed。
- Paimon 表按 2 bucket 写入，文件数随 checkpoint 次数线性增长；本次 DWD 用默认 ORC（DDL 已改为 parquet，下次重建生效）。
- 每次 `docker compose down -v` 会清空 MySQL 与湖仓，保证从零开始；不清理则 CDC `initial` 会重放历史数据。
