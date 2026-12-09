#!/usr/bin/env python3
"""跑一轮基准并采集 5 类指标，结果写 JSON + 终端摘要。

指标口径：
  tps            生成器实际写入速率（行/秒，含提交开销）
  ingest_p50/p99 生成器写库 → Flink 处理（探针表 flink_ts - client_ms），1% 采样
  event_lag      事件时间 → Flink 处理（flink_ts - event_ms）
  fresh_*        ADS 数据新鲜度 = 采样时刻 - max(window_end)，每秒采样
  emit_*         窗口关闭 → ADS 可见 = updated_at - window_end（JDBC 提交/checkpoint 延迟）
  ckpt_*         各作业最近一次 completed checkpoint 的 end_to_end_duration / state_size
  small_files    Paimon warehouse 里 parquet 文件数与平均大小（按表分组）

用法:
    .venv/bin/python scripts/benchmark.py --tps 200 --duration 180
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timezone

FLINK = os.environ.get("FLINK_REST", "http://127.0.0.1:8081")
NO_PROXY = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def pct(values, p):
    if not values:
        return None
    s = sorted(values)
    k = max(0, min(len(s) - 1, int(round((p / 100) * (len(s) - 1)))))
    return s[k]


def stats(values):
    clean = [v for v in values if v is not None]
    if not clean:
        return {"n": 0}
    return {
        "n": len(clean),
        "p50": round(pct(clean, 50), 2),
        "p95": round(pct(clean, 95), 2),
        "p99": round(pct(clean, 99), 2),
        "max": round(max(clean), 2),
        "mean": round(statistics.fmean(clean), 2),
    }


def rest(path):
    with NO_PROXY.open(f"{FLINK}{path}", timeout=10) as r:
        return json.load(r)


def collect_checkpoints():
    out = {}
    try:
        jobs = rest("/jobs/overview")["jobs"]
    except Exception as e:  # noqa: BLE001
        return {"error": str(e)}
    for j in jobs:
        name = j.get("name", "")
        jid = j["jid"]
        try:
            ck = rest(f"/jobs/{jid}/checkpoints")
        except Exception:  # noqa: BLE001
            continue
        latest = ck.get("latest", {}).get("completed") or {}
        if not latest:
            continue
        out[name] = {
            "jid": jid,
            "state": j.get("state"),
            "checkpoint_id": latest.get("id"),
            "duration_ms": latest.get("end_to_end_duration"),
            "state_size_bytes": latest.get("state_size"),
            "completed_count": len(ck.get("history", [])),
        }
    return out


def paimon_files():
    cmd = [
        "docker", "compose", "exec", "-T", "taskmanager", "sh", "-c",
        r"""find /opt/paimon/warehouse -type f \( -name '*.parquet' -o -name '*.orc' \) -printf '%p %s\n' 2>/dev/null""",
    ]
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=60, check=False)
    except Exception as e:  # noqa: BLE001
        return {"error": str(e)}
    per_table = {}
    total_n = 0
    total_b = 0
    for line in p.stdout.splitlines():
        parts = line.rsplit(" ", 1)
        if len(parts) != 2:
            continue
        path, size = parts[0], int(parts[1])
        # /opt/paimon/warehouse/<db>.db/<table>/bucket-*/...
        seg = path.split("/")
        try:
            db, table = seg[4], seg[5]
        except IndexError:
            continue
        key = f"{db}.{table}" if not db.endswith(".db") else f"{db}/{table}"
        per_table.setdefault(key, {"files": 0, "bytes": 0})
        per_table[key]["files"] += 1
        per_table[key]["bytes"] += size
        total_n += 1
        total_b += size
    for v in per_table.values():
        v["avg_kb"] = round(v["bytes"] / v["files"] / 1024, 1) if v["files"] else 0
        v["bytes"] = round(v["bytes"] / 1024 / 1024, 2)
    return {"total_files": total_n, "total_mb": round(total_b / 1024 / 1024, 2), "tables": per_table}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tps", type=int, default=200)
    ap.add_argument("--duration", type=int, default=180)
    ap.add_argument("--drain", type=int, default=45, help="生成器停止后再等的秒数")
    ap.add_argument("--out", default="")
    args = ap.parse_args()

    import pymysql

    conn = pymysql.connect(host="127.0.0.1", port=3307, user="cdc", password="cdc_pw",
                           database="traffic", charset="utf8mb4", autocommit=True)
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM ads_latency_probe")
    probe_before = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM taxi_gps_detail")
    rows_before = cur.fetchone()[0]
    started = datetime.now(timezone.utc)
    start_ms = int(started.timestamp() * 1000)

    gen = subprocess.Popen(
        [sys.executable, "scripts/gen_taxi_gps.py", "--tps", str(args.tps),
         "--duration", str(args.duration)],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )

    fresh = []
    emit = []
    samples = []
    while gen.poll() is None:
        cur.execute(
            "SELECT MAX(window_end), NOW(3),"
            " TIMESTAMPDIFF(MICROSECOND, MAX(window_end), NOW(3))/1000"
            " FROM ads_city_realtime"
        )
        row = cur.fetchone()
        if row and row[0]:
            f = float(row[2])
            fresh.append(f)
            cur.execute(
                "SELECT TIMESTAMPDIFF(MICROSECOND, MAX(window_end), MAX(updated_at))/1000 "
                "FROM ads_city_realtime"
            )
            e = cur.fetchone()[0]
            if e is not None:
                emit.append(float(e))
            samples.append({
                "now_sql": str(row[1]),
                "max_window_end": str(row[0]),
                "freshness_ms": round(f, 1),
            })
        time.sleep(1.0)

    gen_out = gen.stdout.read() if gen.stdout else ""
    print(gen_out[-800:])
    gen_summary = {}
    for line in reversed(gen_out.strip().splitlines()):
        try:
            gen_summary = json.loads(line)
            break
        except json.JSONDecodeError:
            continue

    # 等 CDC 追平
    deadline = time.time() + args.drain
    last = -1
    stable = 0
    while time.time() < deadline:
        cur.execute("SELECT COUNT(*) FROM ads_latency_probe")
        n = cur.fetchone()[0]
        if n == last:
            stable += 1
            if stable >= 5:
                break
        else:
            stable = 0
            last = n
        time.sleep(2)

    cur.execute(
        "SELECT client_ms, event_ms, flink_ts FROM ads_latency_probe WHERE client_ms >= %s",
        (start_ms,),
    )
    ingest, elag = [], []
    for client_ms, event_ms, flink_ts in cur.fetchall():
        try:
            ft = datetime.strptime(str(flink_ts)[:23], "%Y-%m-%d %H:%M:%S.%f")
        except ValueError:
            continue
        ft_ms = ft.replace(tzinfo=timezone.utc).timestamp() * 1000
        ingest.append(ft_ms - client_ms)
        elag.append(ft_ms - event_ms)

    cur.execute("SELECT COUNT(*) FROM taxi_gps_detail")
    rows_after = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM ads_city_realtime")
    ads_rows = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM ads_latency_probe")
    probe_rows = cur.fetchone()[0]

    result = {
        "started_at": started.isoformat(),
        "target_tps": args.tps,
        "duration_s": args.duration,
        "generator": gen_summary,
        "rows_inserted": rows_after - rows_before,
        "probe_rows": probe_rows - probe_before,
        "ads_rows": ads_rows,
        "ingest_latency_ms": stats(ingest),
        "event_lag_ms": stats(elag),
        "freshness_ms": stats(fresh),
        "emit_latency_ms": stats(emit),
        "checkpoints": collect_checkpoints(),
        "paimon_files": paimon_files(),
        "freshness_samples_head": samples[:5],
    }
    out = args.out or f"evidence/benchmark_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    os.makedirs(os.path.dirname(out), exist_ok=True)
    with open(out, "w", encoding="utf-8") as fh:
        json.dump(result, fh, ensure_ascii=False, indent=2)

    print("\n=== 结果 ===")
    print(json.dumps({k: v for k, v in result.items() if k != "freshness_samples_head"},
                     ensure_ascii=False, indent=2))
    print(f"\n写入 {out}")


if __name__ == "__main__":
    main()
