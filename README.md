# 出租车 GPS 实时数仓（Flink CDC + Paimon 湖仓）

[![CI](https://github.com/William-Practice/taxi-realtime-warehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/William-Practice/taxi-realtime-warehouse/actions/workflows/ci.yml)
![Flink](https://img.shields.io/badge/Flink-1.17.2-E6526F?logo=apacheflink&logoColor=white)
![Paimon](https://img.shields.io/badge/Paimon-0.8.0-1E88E5)
![MySQL](https://img.shields.io/badge/MySQL-8.0-4479A1?logo=mysql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker_Compose-2496ED?logo=docker&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-green)

> MySQL 业务库 → Flink CDC → Paimon（ODS/DWD/DIM）→ 1 分钟事件时间窗口 → MySQL ADS → WebSocket 大屏。
> 一条 `docker compose up -d` 可复现，指标有实测脚本和原始 JSON，不靠形容词。
>
> **关于本项目**：学习实践产出。开发过程中使用了 **AI 辅助编码**；分层建模（ODS/DWD/DIM/ADS）与星型模型参照某大数据课程的设计思路；环境搭建、链路排障、窗口改造、指标测量与结果验证由本人完成。

---

## 一、做了什么

- **CDC 入湖**：Flink CDC 读 MySQL binlog，原始明细写 Paimon ODS（追加表，2 bucket）。
- **DWD 拉宽**：明细流 `LEFT JOIN` Paimon 城市维表（`FOR SYSTEM_TIME AS OF proc_time`），得到带 `city_name` 的宽表。
- **窗口指标**：1 分钟**事件时间**滚动窗口 + 5 s watermark，聚合 GPS 点数、车辆数、平均车速、载客次数、车速分档；`table.exec.state.ttl` 兜底，窗口结束即清理状态。
- **自定义 UDF**：Java `SpeedBandFunction`（含 JUnit 单测），把车速分为 idle/slow/normal/overspeed，异常值不抛异常。
- **ADS 与大屏**：窗口结果整窗 UPSERT 到 MySQL，Python WebSocket 每 2 s 轮询推送到 HTML 大屏。
- **可测量**：数据生成器 + 探针作业 + 基准脚本，输出 TPS、ingest 延迟、窗口可见延迟、checkpoint 时长/state、小文件数。结果见 [docs/benchmark.md](docs/benchmark.md)。

**一句话**：`MySQL → CDC → Paimon ODS/DWD → 1min 窗口 → MySQL ADS → WS 大屏`，全链路 docker 化。

---

## 二、仓库结构

```
taxi-realtime-warehouse/
├── docker-compose.yml              # MySQL + Flink JM/TM + sql-client
├── Dockerfile.flink                # Flink 1.17.2 + Paimon/CDC/JDBC + 自建 UDF
├── Makefile                        # jars / udf / up / submit / bench
├── docs/
│   ├── reproduce.md                # 复现手册 + 指标口径 + 已知限制
│   ├── benchmark.md                # 实测结果（含原始 JSON 指针）
│   └── implementation-plan.md      # 原虚机实施计划与逐阶段踩坑（历史记录）
├── infra/
│   ├── mysql/init/01-schema.sql    # 业务表、维表、ADS、探针表、CDC 权限
│   └── flink/docker-entrypoint.sh
├── sql/
│   ├── 00-setup/ 01-cdc/           # 早期 CDC 验证（虚机版，保留）
│   ├── 02-ods-paimon/              # pa-dim.sql / pa-ods.sql
│   ├── 03-dwd/                     # dwd_enrich.sql（维表 lookup join）
│   ├── 04-dwm-dws/ 05-ads/         # 窗口作业、延迟探针、旧累计口径对照
│   ├── 06-hive-sync/ legacy-hudi/  # Hive 同步 / 旧 Hudi 版（不在 compose 内）
├── udf/                            # Java UDF + JUnit
├── scripts/
│   ├── fetch-jars.sh / fetch-flink.sh / build-udf.sh
│   ├── gen_taxi_gps.py             # 可配置 TPS 的数据生成器
│   ├── benchmark.py                # 5 类指标采集
│   ├── run-pipeline.sh             # 提交 5 个流作业
│   ├── bootstrap-benchmark.sh      # 下载 → 构建 → 起栈 → 提交 → 基准
│   ├── ads_ws.py / ws_test.py      # 大屏推送与测试
│   └── dc-stack.sh                 # 原虚机 8 组件起停（历史）
├── web/ads_dashboard.html
├── evidence/                       # 基准原始 JSON
└── lib/                            # 依赖 jar（不入库，脚本重建）
```

---

## 三、技术栈

| 组件 | 版本 | 作用 |
|---|---|---|
| Flink | 1.17.2（Java 11） | 流式计算，SQL + 1 个 Java UDF |
| Flink CDC | 2.4.2 | MySQL binlog 捕获 |
| Apache Paimon | 0.8.0 | 湖仓：ODS 追加表 + DWD 宽表 + DIM 主键表 |
| MySQL | 8.0 | 业务库（源）+ ADS serving |
| Docker Compose | v2 | 一条命令起 MySQL + Flink 集群 |
| Python | 3.12 | 生成器、指标脚本、WebSocket |

> 与最初的课程虚机版相比：Hudi → Paimon；ClickHouse/Phoenix → Paimon + MySQL serving；
> 手工 8 组件 → docker compose；无界累计 → 事件时间窗口；无数字 → 有 benchmark。
> Kafka 在这条链路里不承担数据通路，compose 中没有；虚机版的 `dc-stack.sh` 仍保留。

---

## 四、整体架构

```
MySQL traffic.taxi_gps_detail (binlog ROW)
   │
   ├─ Flink CDC ──► Paimon ods.ods_taxi_gps        （原始明细，parquet，2 bucket）
   │
   ├─ Flink CDC ──► Paimon dim.dim_pub_city_info   （城市维表，主键表）
   │
   └─ Flink CDC + lookup join ──► Paimon dwd.dwd_taxi_gps （明细 + city_name）
                                        │
                                        ▼
                     1 分钟事件时间窗口（watermark 5 s）
                     UDF speed_band 分档 + COUNT(DISTINCT taxi_key)
                                        │
                                        ▼
                     MySQL traffic.ads_city_realtime（整窗 UPSERT）
                                        │  Python WS，2 s 轮询
                                        ▼
                             web/ads_dashboard.html
```

为什么 DWD 单独一层：窗口 TVF 要求 append-only 输入。若把 lookup join 放在窗口之上，
规划器会退化成普通 `GROUP BY`，每个 checkpoint 都 upsert 当前窗口的部分结果（不是窗口关闭才出数）；
把维表关联收敛到 DWD 后，ADS 是纯窗口聚合，结果只在 watermark 越过 `window_end` 时输出一次。

---

## 五、关键实现

1. **CDC 事实表按 insert-only 消费**：不声明主键，避免 `-U/+U` 变化流进窗口；快照阶段显式给
   `scan.incremental.snapshot.chunk.key-column=taxi_key`。
2. **窗口语义**：`TUMBLE(TABLE dwd_taxi_gps, DESCRIPTOR(gps_time_key), INTERVAL '1' MINUTE)`，
   `WATERMARK ... - INTERVAL '5' SECOND`；`table.exec.state.ttl=2h` 兜底。
3. **维表 lookup**：DWD 层 `LEFT JOIN paimon.dim.dim_pub_city_info FOR SYSTEM_TIME AS OF o.proc_time`。
4. **UDF**：`io.github.williampractice.taxi.udf.SpeedBandFunction`（Java 11 编译），null/NaN/超范围都返回标记值，不中断作业。
5. **延迟探针**：每 100 行标 1 行，写 `ads_latency_probe`（生成时刻、事件时刻、Flink 处理时刻），
   用 `flink_ts - client_ms` 算 ingest 延迟。
6. **ADS 与大屏**：JDBC sink 主键 `(city_name, window_start)`；`ads_ws.py` 只取最新窗口，前端按城市渲染。

---

## 六、快速开始

前置：Docker 24+、Compose v2、Python 3.10+；空闲端口 3307、8081。

```bash
python3 -m venv .venv && .venv/bin/pip install pymysql
bash scripts/fetch-jars.sh          # 驱动 + UDF 编译依赖（约 130 MB）
bash scripts/build-udf.sh           # 编译 UDF，跑 4 个 JUnit 用例
docker compose up -d --build
bash scripts/run-pipeline.sh        # 提交 dim / ods / dwd / ads / probe 五个作业

# 灌数据并测指标
.venv/bin/python scripts/benchmark.py --tps 200 --duration 180
```

失败排查顺序：`docker compose ps` → `docker compose logs --tail=100 jobmanager taskmanager` →
Flink UI <http://127.0.0.1:8081>。完整口径见 [docs/reproduce.md](docs/reproduce.md)。

---

## 七、实测结果（2026-12-09，本机）

| 指标 | 数值 |
|---|---|
| 写入 TPS | 199.99（36,000 行 / 180 s） |
| ingest 延迟 p50 / p95 / p99 | 201 / 364 / 378 ms |
| 窗口关闭 → ADS 可见 p50 / p95 | 19.1 / 19.2 s |
| ADS 数据新鲜度 p50 / p95 / p99 | 47.4 / 75.5 / 78.5 s |
| checkpoint 时长（ADS） | 7 ms，state 32.8 KB |
| Paimon 数据文件 | ODS 38 个 / 1.36 MB；DWD 39 个 / 864 KB |

口径、原始 JSON、怎么读这些数（为什么是 19 s 不是 10 s，小文件为什么是问题）见
[docs/benchmark.md](docs/benchmark.md)。所有数字都能用第六节的命令重跑。

---

## 八、已知限制

1. **不是高并发压测**：单机 Docker、单 TM、2 并行度，200 TPS 是演示规模。
2. **延迟由窗口和 checkpoint 决定**：19 s 的可见延迟 = DWD checkpoint（10 s）+ ADS JDBC flush（10 s）；
   新鲜度 47–78 s 由 1 分钟窗口决定。把 checkpoint 调小可以降延迟，但小文件会更多。
3. **小文件**：10 s checkpoint 下 3 分钟产生 77 个数据文件，均值 22–37 KB；生产必须做 compaction。
4. **CDC 快照重放**：`scan.startup.mode=initial`，不清库重跑会把历史行再放一遍。
5. **没有 Kafka / HDFS**：本地 compose 用文件系统 warehouse；虚机版 HDFS 路径见 `docs/implementation-plan.md`。

---

## 九、踩坑记录（这次改造新增）

1. **Paimon 需要 Hadoop 类**：Flink 发行包不带 Hadoop，`CREATE CATALOG paimon` 报
   `ClassNotFoundException: org.apache.hadoop.conf.Configuration`；补 `flink-shaded-hadoop-2-uber` 解决。
2. **窗口 TVF 只吃 append-only**：CDC 表声明主键会产出 `-U/+U`，窗口聚合直接拒绝；
   事实流按 insert-only 消费（不声明主键 + 显式 chunk key）。
3. **lookup join 放在窗口前面会让窗口退化成普通 GROUP BY**：表现为每个 checkpoint 都能看到当前窗口的部分结果；
   改为「DWD 关联 → ADS 纯窗口」。
4. **slot 不够会静默排队**：4 个 slot 时第 5 个作业报 `NoResourceAvailableException`，
   探针表一直为空；扩到 8 slots 才正常。
5. **容器里的 localhost 不是宿主**：SQL Client 需要 `rest.address=jobmanager`，否则提交作业连自己的 127.0.0.1:8081。
6. **Flink REST 要绑 0.0.0.0**：只绑容器 127.0.0.1 时，端口映射到宿主是 502。
7. **本机代理会劫持 127.0.0.1**：脚本里导出 `no_proxy`，否则 `curl localhost:8081` 得到代理的 502。

（虚机时代的 HDFS 副本、checkpoint declined、时区等旧坑见 `docs/implementation-plan.md`。）

---

## 十、Paimon → Hive 同步（可选，未纳入 compose）

方式一：建表时加 `hive_sync` 表属性，见 `sql/06-hive-sync/01-hive-sync-options.sql`。
方式二：Hive-backed Paimon Catalog，把表注册进 Hive metastore：

```sql
CREATE CATALOG paimon_hive WITH (
  'type'      = 'paimon',
  'metastore' = 'hive',
  'uri'       = 'thrift://<host>:9083',
  'warehouse' = 'file:///opt/paimon/warehouse'
);
```

依赖：Hive 侧 `paimon-hive-connector-3.1-0.8.0.jar` + `paimon-hive-catalog-0.8.0.jar` 放 `$HIVE_HOME/auxlib/`；
Flink 侧 `flink-sql-connector-hive-2.3.9_2.12-1.17.2.jar`。这部分只在原虚机环境验证过，未在 compose 中复现。

---

## 十一、CI

每次 push / PR 跑 4 个 job（`.github/workflows/ci.yml`）：仓库结构检查、`shellcheck -S error`、
`py_compile` + `pyflakes`、敏感信息扫描。CI 不跑 Flink 作业（需要 Docker 与数 GB 镜像）。

---

## 十二、凭据说明

compose 里的 `root_pw` / `cdc_pw` 是本地演示固定值，服务只监听 `127.0.0.1`，不对外；
`ads_ws.py` 从环境变量读连接信息，默认值仅为本地使用。仓库不保存任何真实可用的外部凭据。
