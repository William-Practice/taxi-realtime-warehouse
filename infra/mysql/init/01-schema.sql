-- 本文件只用于本地 / CI 演示环境：所有口令均为固定占位值，且服务只监听 127.0.0.1。
CREATE DATABASE IF NOT EXISTS traffic DEFAULT CHARSET utf8mb4;
USE traffic;

-- 维表：城市（生成器与 DIM job 的数据源）
CREATE TABLE IF NOT EXISTS dim_city (
  city_key  VARCHAR(16)  NOT NULL,
  city_name VARCHAR(64)  NOT NULL,
  PRIMARY KEY (city_key)
) ENGINE=InnoDB;

INSERT INTO dim_city (city_key, city_name) VALUES
  ('310000', '上海'),
  ('110000', '北京'),
  ('440300', '深圳'),
  ('330100', '杭州'),
  ('510100', '成都'),
  ('420100', '武汉')
ON DUPLICATE KEY UPDATE city_name = VALUES(city_name);

-- 事实表：GPS 明细（生成器写入；seq 为每车单调序号，probe_flag 标记 1% 延迟探针样本）
CREATE TABLE IF NOT EXISTS taxi_gps_detail (
  taxi_key         VARCHAR(32) NOT NULL,
  seq              BIGINT      NOT NULL,
  gps_date_key     DATETIME(3) NOT NULL,
  gps_time_key     DATETIME(3) NOT NULL,
  event_ms         BIGINT      NOT NULL COMMENT '事件时间 epoch ms（UTC），生成器写入',
  client_ms        BIGINT      NOT NULL COMMENT '生成器写入时刻 epoch ms（UTC）',
  city_key         VARCHAR(16) NOT NULL,
  taxi_company_key VARCHAR(16),
  taxi_type_key    VARCHAR(16),
  taxi_longitude   VARCHAR(24),
  taxi_latitude    VARCHAR(24),
  taxi_speed       DOUBLE,
  taxi_direction   VARCHAR(8),
  taxi_status      VARCHAR(16),
  probe_flag       TINYINT     NOT NULL DEFAULT 0,
  PRIMARY KEY (taxi_key, seq),
  KEY idx_time (gps_time_key)
) ENGINE=InnoDB;

-- ADS：1 分钟事件时间窗口结果（新主口径）
CREATE TABLE IF NOT EXISTS ads_city_realtime (
  city_name      VARCHAR(64) NOT NULL,
  window_start   DATETIME(3) NOT NULL,
  window_end     DATETIME(3) NOT NULL,
  gps_points     BIGINT,
  taxi_cnt       BIGINT,
  avg_speed      DOUBLE,
  load_cnt       BIGINT,
  band_idle      BIGINT,
  band_slow      BIGINT,
  band_normal    BIGINT,
  band_overspeed BIGINT,
  updated_at     TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  PRIMARY KEY (city_name, window_start)
) ENGINE=InnoDB;

-- ADS：旧的按天累计口径（对照，仅用于说明状态增长问题）
CREATE TABLE IF NOT EXISTS ads_city_realtime_daily (
  city_name  VARCHAR(64) NOT NULL,
  dt         VARCHAR(8)  NOT NULL,
  gps_points BIGINT,
  taxi_cnt   BIGINT,
  avg_speed  DOUBLE,
  load_cnt   BIGINT,
  updated_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  PRIMARY KEY (city_name, dt)
) ENGINE=InnoDB;

-- 延迟探针：1% 采样，client_ms 由生成器写，flink_ts 由 Flink 处理时写
CREATE TABLE IF NOT EXISTS ads_latency_probe (
  id        VARCHAR(64) NOT NULL,
  client_ms BIGINT      NOT NULL,
  event_ms  BIGINT      NOT NULL,
  flink_ts  VARCHAR(32) NOT NULL,
  PRIMARY KEY (id)
) ENGINE=InnoDB;

-- CDC 账号（容器创建）：补复制权限
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'cdc'@'%';
FLUSH PRIVILEGES;
