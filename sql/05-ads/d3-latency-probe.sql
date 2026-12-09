SET 'execution.attached' = 'false';
-- 延迟探针：只取 1% 样本（生成器按每 100 行标 1 行），记录
--   client_ms = 生成器写 MySQL 的时刻（epoch ms, UTC）
--   event_ms  = 该条 GPS 的事件时间（epoch ms, UTC）
--   flink_ts  = Flink 处理到该行时的处理时间（UTC，毫秒字符串）
-- 之后 scripts/benchmark.py 用 flink_ts - client_ms 得到 ingest 延迟。
-- 注意：这是“CDC + 处理 + JDBC 写入探针表”的延迟，不等于窗口结果可见延迟；
-- 后者由 ads_city_realtime 的 max(window_end) 新鲜度单独度量。
SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '10 s';
SET 'execution.checkpointing.min-pause' = '5 s';
SET 'state.checkpoints.dir' = 'file:///opt/flink/checkpoints';
SET 'table.local-time-zone' = 'UTC';
SET 'pipeline.name' = 'ads_latency_probe';
SET 'parallelism.default' = '2';

CREATE TEMPORARY TABLE mysql_taxi_gps_detail (
  taxi_key         STRING,
  seq              BIGINT,
  gps_date_key     TIMESTAMP(3),
  gps_time_key     TIMESTAMP(3),
  event_ms         BIGINT,
  client_ms        BIGINT,
  city_key         STRING,
  taxi_company_key STRING,
  taxi_type_key    STRING,
  taxi_longitude   STRING,
  taxi_latitude    STRING,
  taxi_speed       DOUBLE,
  taxi_direction   STRING,
  taxi_status      STRING,
  probe_flag       TINYINT,
  PRIMARY KEY (taxi_key, seq) NOT ENFORCED,
  proc_time        AS PROCTIME()
) WITH (
  'connector'      = 'mysql-cdc',
  'hostname'       = 'mysql',
  'port'           = '3306',
  'username'       = 'cdc',
  'password'       = 'cdc_pw',
  'database-name'  = 'traffic',
  'table-name'     = 'taxi_gps_detail',
  'scan.startup.mode' = 'initial',
  'server-time-zone'  = 'UTC'
);

CREATE TABLE ads_latency_probe (
  id        STRING,
  client_ms BIGINT,
  event_ms  BIGINT,
  flink_ts  STRING,
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector'  = 'jdbc',
  'url'        = 'jdbc:mysql://mysql:3306/traffic',
  'table-name' = 'ads_latency_probe',
  'username'   = 'cdc',
  'password'   = 'cdc_pw',
  'driver'     = 'com.mysql.cj.jdbc.Driver',
  -- 探针要尽快落库，否则测到的是 JDBC 攒批而不是处理链路
  'sink.buffer-flush.max-rows' = '20',
  'sink.buffer-flush.interval' = '1 s'
);

INSERT INTO ads_latency_probe
SELECT CONCAT(taxi_key, '-', CAST(seq AS STRING)) AS id,
       client_ms,
       event_ms,
       DATE_FORMAT(CAST(PROCTIME() AS TIMESTAMP(3)), 'yyyy-MM-dd HH:mm:ss.SSS') AS flink_ts
FROM mysql_taxi_gps_detail
WHERE probe_flag = 1;
