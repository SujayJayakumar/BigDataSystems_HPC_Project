#!/usr/bin/env python3
"""Summarize per-stage task, shuffle, and spill metrics from Spark event logs."""
import csv
import json
import statistics
from pathlib import Path

ROOT = Path("/workspace/evidence/spark_study")

def q(xs, p):
    ys = sorted(xs)
    return ys[min(len(ys)-1, round((len(ys)-1)*p))] if ys else 0

rows = []
for path in sorted((ROOT / "eventlogs").glob("local-*")):
    stage_group, stage_name, tasks = {}, {}, {}
    with path.open(encoding="utf-8") as f:
        for line in f:
            try: e = json.loads(line)
            except json.JSONDecodeError: continue
            typ = e.get("Event")
            if typ == "SparkListenerJobStart":
                group = e.get("Properties", {}).get("spark.jobGroup.id", "unlabeled")
                for st in e.get("Stage Infos", []):
                    sid = st.get("Stage ID")
                    stage_group[sid] = group
                    stage_name[sid] = st.get("Stage Name", "")
            elif typ == "SparkListenerTaskEnd":
                sid = e.get("Stage ID")
                tm = e.get("Task Metrics") or {}
                sr = tm.get("Shuffle Read Metrics") or {}
                sw = tm.get("Shuffle Write Metrics") or {}
                inp = tm.get("Input Metrics") or {}
                key = (stage_group.get(sid, "unlabeled"), sid, stage_name.get(sid, ""))
                tasks.setdefault(key, []).append({
                    "runtime": tm.get("Executor Run Time", 0),
                    "shuffle_read": sr.get("Remote Bytes Read", 0) + sr.get("Local Bytes Read", 0),
                    "shuffle_write": sw.get("Shuffle Bytes Written", 0),
                    "input_bytes": inp.get("Bytes Read", 0),
                    "input_records": inp.get("Records Read", 0),
                    "memory_spill": tm.get("Memory Bytes Spilled", 0),
                    "disk_spill": tm.get("Disk Bytes Spilled", 0),
                })
    for (group, sid, name), vals in tasks.items():
        rt = [x["runtime"] for x in vals]
        rows.append({"event_log": path.name, "job_group": group, "stage_id": sid,
                     "stage_name": name, "tasks": len(vals), "runtime_min_ms": min(rt),
                     "runtime_median_ms": statistics.median(rt), "runtime_p95_ms": q(rt, .95),
                     "runtime_max_ms": max(rt), "max_over_median": round(max(rt)/statistics.median(rt), 3) if statistics.median(rt) else None,
                     "shuffle_read_bytes": sum(x["shuffle_read"] for x in vals),
                     "shuffle_write_bytes": sum(x["shuffle_write"] for x in vals),
                     "input_bytes": sum(x["input_bytes"] for x in vals),
                     "input_records": sum(x["input_records"] for x in vals),
                     "memory_spill_bytes": sum(x["memory_spill"] for x in vals),
                     "disk_spill_bytes": sum(x["disk_spill"] for x in vals)})

out = ROOT / "stage_metrics.csv"
with out.open("w", newline="", encoding="utf-8") as f:
    w = csv.DictWriter(f, fieldnames=list(rows[0]) if rows else ["no_events"])
    w.writeheader(); w.writerows(rows)
print(f"STAGE_ROWS={len(rows)}")
print(f"OUTPUT={out}")
for r in rows:
    print(json.dumps(r))
