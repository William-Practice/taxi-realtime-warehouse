SET 'execution.attached' = 'false';
-- 阶段 A2：MySQL CDC → Paimon DIM（城市维表，主键表）
SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '10 s';
SET 'execution.checkpointing.min-pause' = '5 s';
SET 'state.checkpoints.dir' = 'file:///opt/flink/checkpoints';
SET 'table.local-time-zone' = 'UTC';
SET 'pipeline.name' = 'dim_city_to_paimon';

CREATE CATALOG paimon WITH (
  'type'      = 'paimon',
  'warehouse' = 'file:///opt/paimon/warehouse'
);
USE CATALOG paimon;
CREATE DATABASE IF NOT EXISTS dim;
USE dim;

CREATE TABLE IF NOT EXISTS dim_pub_city_info (
  city_key  STRING,
  city_name STRING,
  PRIMARY KEY (city_key) NOT ENFORCED
) WITH (
  'bucket' = '1'
);

CREATE TEMPORARY TABLE mysql_dim_city (
  city_key  STRING,
  city_name STRING,
  PRIMARY KEY (city_key) NOT ENFORCED
) WITH (
  'connector'     = 'mysql-cdc',
  'hostname'      = 'mysql',
  'port'          = '3306',
  'username'      = 'cdc',
  'password'      = 'cdc_pw',
  'database-name' = 'traffic',
  'table-name'    = 'dim_city',
  'scan.startup.mode' = 'initial',
  'server-time-zone'  = 'UTC'
);

INSERT INTO dim_pub_city_info
SELECT city_key, city_name FROM mysql_dim_city;
