#!/usr/bin/env python3
"""向 MySQL traffic.taxi_gps_detail 持续写入 GPS 明细，模拟出租车上报。

用法:
    .venv/bin/python scripts/gen_taxi_gps.py --tps 200 --duration 180

输出最后一行是 JSON 摘要（benchmark.py 会解析），同时每 5s 打印一次实际速率。
probe_flag 每 100 行标 1 行，供 d3-latency-probe.sql 采样。
"""
from __future__ import annotations

import argparse
import json
import random
import time
from datetime import datetime, timezone

CITIES = ["310000", "110000", "440300", "330100", "510100", "420100"]
COLUMNS = (
    "taxi_key, seq, gps_date_key, gps_time_key, event_ms, client_ms, city_key, "
    "taxi_company_key, taxi_type_key, taxi_longitude, taxi_latitude, taxi_speed, "
    "taxi_direction, taxi_status, probe_flag"
)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=3307)
    p.add_argument("--user", default="cdc")
    p.add_argument("--password", default="cdc_pw")
    p.add_argument("--database", default="traffic")
    p.add_argument("--tps", type=int, default=200, help="目标行/秒")
    p.add_argument("--duration", type=int, default=180, help="持续秒数")
    p.add_argument("--taxis", type=int, default=60, help="车辆数（决定 COUNT DISTINCT 基数）")
    p.add_argument("--batch", type=int, default=50, help="每批插入行数上限")
    return p.parse_args()


def main() -> None:
    args = parse_args()
    import pymysql

    conn = pymysql.connect(
        host=args.host, port=args.port, user=args.user, password=args.password,
        database=args.database, autocommit=False, charset="utf8mb4",
    )
    cur = conn.cursor()

    seq = {i: 0 for i in range(args.taxis)}
    sent = 0
    start = time.monotonic()
    next_report = start + 5.0
    rows_since_report = 0

    sql = f"INSERT INTO taxi_gps_detail ({COLUMNS}) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"

    try:
        while True:
            elapsed = time.monotonic() - start
            if elapsed >= args.duration:
                break
            # 本轮到目前应发的总行数；落后时一次补一批，但不无限追
            due = int(elapsed * args.tps) + 1 - sent
            n = max(0, min(due, args.batch))
            if n == 0:
                time.sleep(0.005)
                continue

            now = datetime.now(timezone.utc)
            now_naive = now.replace(tzinfo=None)
            day_start = now_naive.replace(hour=0, minute=0, second=0, microsecond=0)
            event_ms = int(now.timestamp() * 1000)
            batch = []
            for _ in range(n):
                t = random.randrange(args.taxis)
                seq[t] += 1
                speed = round(min(120.0, max(0.0, random.gauss(38, 16))), 2)
                status = "载客" if random.random() < 0.6 else "空车"
                global_n = sent + len(batch) + 1
                batch.append((
                    f"T{t:04d}", seq[t], day_start, now_naive, event_ms, event_ms,
                    random.choice(CITIES), f"C{random.randrange(1, 9):02d}", "1",
                    f"{121.0 + random.random():.6f}", f"{31.0 + random.random():.6f}",
                    speed, f"{random.randrange(0, 360):03d}", status,
                    1 if global_n % 100 == 0 else 0,
                ))
            cur.executemany(sql, batch)
            conn.commit()
            sent += len(batch)
            rows_since_report += len(batch)

            if time.monotonic() >= next_report:
                rate = rows_since_report / (time.monotonic() - (next_report - 5.0))
                print(f"[{int(time.monotonic() - start):>4}s] rows={sent} rate={rate:.1f}/s", flush=True)
                rows_since_report = 0
                next_report += 5.0
    finally:
        conn.close()

    wall = time.monotonic() - start
    summary = {
        "rows": sent,
        "duration_s": round(wall, 2),
        "achieved_tps": round(sent / wall, 2),
        "target_tps": args.tps,
        "taxis": args.taxis,
        "probe_rows_expected": sent // 100,
    }
    print(json.dumps(summary, ensure_ascii=False))


if __name__ == "__main__":
    main()
