SET 'execution.attached' = 'false';
-- 阶段 D（新主口径）：事件时间 1 分钟滚动窗口 → 城市级实时指标
-- 输入是 DWD 宽表（已带 city_name），所以这里只做纯窗口聚合：
--   * 有 WATERMARK，窗口按事件时间推进，迟到 5s 内仍可修正；
--   * 聚合键是 (window_start, city_name)，不是 (dt, city_name) 的无界累计；
--   * COUNT(DISTINCT) 的状态随窗口结束清理，并显式设 table.exec.state.ttl；
--   * 窗口结果只在 watermark 越过 window_end 时输出，JDBC 侧是整窗 upsert。
SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '10 s';
SET 'execution.checkpointing.min-pause' = '5 s';
SET 'execution.checkpointing.timeout' = '10 min';
SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';
SET 'state.checkpoints.dir' = 'file:///opt/flink/checkpoints';
SET 'table.local-time-zone' = 'UTC';
-- 窗口状态在窗口关闭后由 timer 清理；TTL 是兜底，防止异常长尾键永久占内存
SET 'table.exec.state.ttl' = '2 h';
SET 'pipeline.name' = 'ads_city_window_1m';
SET 'parallelism.default' = '2';

CREATE FUNCTION speed_band AS 'io.github.williampractice.taxi.udf.SpeedBandFunction';

-- 源：DWD 宽表（Paimon 追加表，streaming 读）
CREATE TEMPORARY TABLE dwd_taxi_gps (
  taxi_key     STRING,
  seq          BIGINT,
  gps_time_key TIMESTAMP(3),
  city_key     STRING,
  city_name    STRING,
  taxi_speed   DOUBLE,
  taxi_status  STRING,
  WATERMARK FOR gps_time_key AS gps_time_key - INTERVAL '5' SECOND
) WITH (
  'connector'   = 'paimon',
  'path'        = 'file:///opt/paimon/warehouse/dwd.db/dwd_taxi_gps',
  'scan.mode'   = 'latest-full'
);

CREATE TABLE ads_city_realtime (
  city_name      STRING,
  window_start   TIMESTAMP(3),
  window_end     TIMESTAMP(3),
  gps_points     BIGINT,
  taxi_cnt       BIGINT,
  avg_speed      DOUBLE,
  load_cnt       BIGINT,
  band_idle      BIGINT,
  band_slow      BIGINT,
  band_normal    BIGINT,
  band_overspeed BIGINT,
  PRIMARY KEY (city_name, window_start) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url'       = 'jdbc:mysql://mysql:3306/traffic',
  'table-name' = 'ads_city_realtime',
  'username'  = 'cdc',
  'password'  = 'cdc_pw',
  'driver'    = 'com.mysql.cj.jdbc.Driver'
);

INSERT INTO ads_city_realtime
SELECT city_name,
       window_start,
       window_end,
       COUNT(*)                                                  AS gps_points,
       COUNT(DISTINCT taxi_key)                                  AS taxi_cnt,
       AVG(taxi_speed)                                           AS avg_speed,
       SUM(CASE WHEN taxi_status = '载客' THEN 1 ELSE 0 END)     AS load_cnt,
       SUM(CASE WHEN speed_band(taxi_speed) = 'idle'      THEN 1 ELSE 0 END) AS band_idle,
       SUM(CASE WHEN speed_band(taxi_speed) = 'slow'      THEN 1 ELSE 0 END) AS band_slow,
       SUM(CASE WHEN speed_band(taxi_speed) = 'normal'    THEN 1 ELSE 0 END) AS band_normal,
       SUM(CASE WHEN speed_band(taxi_speed) = 'overspeed' THEN 1 ELSE 0 END) AS band_overspeed
FROM TABLE(
  TUMBLE(TABLE dwd_taxi_gps, DESCRIPTOR(gps_time_key), INTERVAL '1' MINUTE)
)
GROUP BY window_start, window_end, city_name;
