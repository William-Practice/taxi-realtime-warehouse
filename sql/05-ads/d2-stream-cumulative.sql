SET 'execution.attached' = 'false';
-- 旧口径（对照，不推荐）：按 (city_name, dt) 的无界 GROUP BY + COUNT(DISTINCT)
-- 保留原因：它对应 README/简历里原来的“~10s 实时”说法，用于说明两个问题：
--   1) 没有事件时间/窗口，输出是“按天累计值”，跨天也不清状态；
--   2) COUNT(DISTINCT) 的状态随基数增长，table.exec.state.ttl 只能兜底，不能根治。
-- 新主口径见同目录 d2-stream.sql（1 分钟事件时间窗口）。
SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '10 s';
SET 'execution.checkpointing.min-pause' = '5 s';
SET 'execution.checkpointing.timeout' = '10 min';
SET 'state.checkpoints.dir' = 'file:///opt/flink/checkpoints';
SET 'table.local-time-zone' = 'UTC';
SET 'table.exec.state.ttl' = '24 h';
SET 'pipeline.name' = 'ads_city_daily_cumulative_legacy';
SET 'parallelism.default' = '2';

CREATE CATALOG paimon WITH (
  'type'      = 'paimon',
  'warehouse' = 'file:///opt/paimon/warehouse'
);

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

CREATE TABLE ads_city_realtime_daily (
  city_name  STRING,
  dt         STRING,
  gps_points BIGINT,
  taxi_cnt   BIGINT,
  avg_speed  DOUBLE,
  load_cnt   BIGINT,
  PRIMARY KEY (city_name, dt) NOT ENFORCED
) WITH (
  'connector'  = 'jdbc',
  'url'        = 'jdbc:mysql://mysql:3306/traffic',
  'table-name' = 'ads_city_realtime_daily',
  'username'   = 'cdc',
  'password'   = 'cdc_pw',
  'driver'     = 'com.mysql.cj.jdbc.Driver'
);

INSERT INTO ads_city_realtime_daily
SELECT c.city_name,
       DATE_FORMAT(o.gps_date_key, 'yyyyMMdd') AS dt,
       COUNT(*)                                 AS gps_points,
       COUNT(DISTINCT o.taxi_key)               AS taxi_cnt,
       AVG(o.taxi_speed)                        AS avg_speed,
       SUM(CASE WHEN o.taxi_status = '载客' THEN 1 ELSE 0 END) AS load_cnt
FROM mysql_taxi_gps_detail AS o
LEFT JOIN `paimon`.`dim`.`dim_pub_city_info`
     FOR SYSTEM_TIME AS OF o.proc_time AS c
     ON o.city_key = c.city_key
GROUP BY c.city_name, DATE_FORMAT(o.gps_date_key, 'yyyyMMdd');
