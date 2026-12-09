-- 阶段 DWD：CDC 明细 + Paimon 维表 lookup join → 带 city_name 的明细宽表
-- 为什么单独一层：窗口聚合要求输入是 append-only；如果把 lookup join 放在窗口后面，
-- 规划器会退化成普通 GROUP BY，按 checkpoint 不断 upsert 当前窗口（不是窗口关闭才出结果）。
-- 因此把维表关联收敛到 DWD，ADS 只做纯窗口聚合。
SET 'execution.attached' = 'false';
SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '10 s';
SET 'execution.checkpointing.min-pause' = '5 s';
SET 'state.checkpoints.dir' = 'file:///opt/flink/checkpoints';
SET 'table.local-time-zone' = 'UTC';
SET 'pipeline.name' = 'dwd_taxi_gps_enrich';
SET 'parallelism.default' = '1';

CREATE CATALOG paimon WITH (
  'type'      = 'paimon',
  'warehouse' = 'file:///opt/paimon/warehouse'
);
CREATE DATABASE IF NOT EXISTS paimon.dwd;

CREATE TABLE IF NOT EXISTS paimon.dwd.dwd_taxi_gps (
  taxi_key     STRING,
  seq          BIGINT,
  gps_time_key TIMESTAMP(3),
  city_key     STRING,
  city_name    STRING,
  taxi_speed   DOUBLE,
  taxi_status  STRING
) WITH (
  'bucket'     = '2',
  'bucket-key' = 'taxi_key',
  'file.format' = 'parquet'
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
  'scan.incremental.snapshot.chunk.key-column' = 'taxi_key',
  'server-time-zone'  = 'UTC'
);

INSERT INTO paimon.dwd.dwd_taxi_gps
SELECT o.taxi_key,
       o.seq,
       o.gps_time_key,
       o.city_key,
       c.city_name,
       o.taxi_speed,
       o.taxi_status
FROM mysql_taxi_gps_detail AS o
LEFT JOIN `paimon`.`dim`.`dim_pub_city_info`
     FOR SYSTEM_TIME AS OF o.proc_time AS c
     ON o.city_key = c.city_key;
