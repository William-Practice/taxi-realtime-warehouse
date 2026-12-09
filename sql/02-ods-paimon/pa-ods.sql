SET 'execution.attached' = 'false';
-- 阶段 A：MySQL CDC → Paimon ODS（追加表，保留原始 GPS 明细）
-- 仓库化版本：warehouse 用容器内本地文件系统，可 docker compose 直接复现；
-- 原虚机版是 hdfs://bigdata-live01-01:9000/warehouse/paimon，见 git 历史 9af5ae0。
SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '10 s';
SET 'execution.checkpointing.min-pause' = '5 s';
SET 'execution.checkpointing.timeout' = '10 min';
SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';
SET 'state.checkpoints.dir' = 'file:///opt/flink/checkpoints';
SET 'table.local-time-zone' = 'UTC';
SET 'pipeline.name' = 'ods_taxi_gps_to_paimon';

CREATE CATALOG paimon WITH (
  'type'      = 'paimon',
  'warehouse' = 'file:///opt/paimon/warehouse'
);
USE CATALOG paimon;
CREATE DATABASE IF NOT EXISTS ods;
USE ods;

CREATE TABLE IF NOT EXISTS ods_taxi_gps (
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
  probe_flag       TINYINT
) WITH (
  'bucket'              = '2',
  'bucket-key'          = 'taxi_key',
  'file.format'         = 'parquet',
  'snapshot.time-retained' = '1 h'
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
  PRIMARY KEY (taxi_key, seq) NOT ENFORCED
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

INSERT INTO ods_taxi_gps
SELECT * FROM mysql_taxi_gps_detail;
