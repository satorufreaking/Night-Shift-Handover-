import argparse
import csv
import json
import math
import heapq
import multiprocessing as mp
import os
import sys
import time
import zlib
import hashlib
from datetime import datetime, timedelta, timezone
from pathlib import Path

UTC = timezone.utc
IST = timezone(timedelta(hours=5, minutes=30))


def parse_ts(value):
    if not value:
        return None
    try:
        text = str(value).strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        dt = datetime.fromisoformat(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        return dt.astimezone(UTC)
    except Exception:
        return None


def iso_utc(dt):
    return dt.astimezone(UTC).isoformat().replace("+00:00", "Z")


def load_cells(path):
    cells = {}
    with open(path, "r", encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f):
            cell_id = (row.get("cell_id") or "").strip()
            if not cell_id:
                continue
            decomm = parse_ts(row.get("decommissioned_at"))
            cells[cell_id] = {
                "site_id": (row.get("site_id") or cell_id.rsplit("-", 1)[0]).strip(),
                "cluster": (row.get("cluster") or "").strip(),
                "vendor": (row.get("vendor") or "").strip().upper(),
                "status": (row.get("status") or "").strip().lower(),
                "decommissioned_at": decomm,
            }
    return cells


def load_maintenance(path):
    windows = {}
    with open(path, "r", encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f):
            site = (row.get("site_id") or "").strip()
            try:
                start = datetime.strptime((row.get("start_ist") or "").strip(), "%Y-%m-%d %H:%M").replace(tzinfo=IST)
                end = datetime.strptime((row.get("end_ist") or "").strip(), "%Y-%m-%d %H:%M").replace(tzinfo=IST)
            except Exception:
                continue
            windows.setdefault(site, []).append({
                "ticket": (row.get("ticket") or "").strip(),
                "activity": (row.get("activity") or "").strip(),
                "start": start.astimezone(UTC),
                "end": end.astimezone(UTC),
            })
    return windows


def worker_main(worker_id, in_queue, out_queue, cells):
    candidates = {}
    candidate_heap = []
    finalized_count = 0
    audit = {
        "negative_values": 0,
        "avail_sec_gt_300": 0,
        "avail_sec_lt_0": 0,
        "invalid_rows": 0,
        "unknown_cells": 0,
        "prb_out_of_range": 0,
        "charlie_prb_normalized": 0,
        "late_rows_dropped": 0,
        "duplicate_rows_won": 0,
    }

    def flush(cutoff):
        nonlocal finalized_count
        batch = []
        while candidate_heap and (cutoff is None or candidate_heap[0][0] < cutoff):
            _, key = heapq.heappop(candidate_heap)
            reading = candidates.pop(key, None)
            if reading is not None:
                batch.append((reading["cell_id"], reading["ts"], reading))
                if len(batch) >= 5000:
                    out_queue.put(("batch", batch))
                    finalized_count += len(batch)
                    batch = []
        if batch:
            out_queue.put(("batch", batch))
            finalized_count += len(batch)

    while True:
        message = in_queue.get()
        if message is None:
            flush(None)
            out_queue.put(("done", worker_id, audit, finalized_count))
            return

        kind, row, cutoff = message
        if kind != "row":
            continue

        flush(cutoff)
        cell_id = (row.get("cell_id") or "").strip()
        ts = parse_ts(row.get("ts"))
        if not cell_id or ts is None or cell_id not in cells:
            if cell_id and cell_id not in cells:
                audit["unknown_cells"] += 1
            else:
                audit["invalid_rows"] += 1
            continue

        decomm = cells[cell_id].get("decommissioned_at")
        if decomm is not None and ts >= decomm:
            continue

        if ts < cutoff:
            audit["late_rows_dropped"] += 1
            continue

        try:
            ingest_seq = int(str(row.get("ingest_seq") or "").strip())
            dl = int(str(row.get("dl_bytes_total") or "").strip())
            avail = int(str(row.get("avail_sec") or "").strip())
            rrc = int(str(row.get("rrc_conn") or "").strip()) if str(row.get("rrc_conn") or "").strip() else None
            drops = int(str(row.get("drop_calls") or "").strip()) if str(row.get("drop_calls") or "").strip() else None
            attempts = int(str(row.get("call_attempts") or "").strip()) if str(row.get("call_attempts") or "").strip() else None
        except Exception:
            audit["invalid_rows"] += 1
            continue

        numeric_values = [dl, avail]
        for optional in (rrc, drops, attempts):
            if optional is not None:
                numeric_values.append(optional)
        if any(value < 0 for value in numeric_values):
            audit["negative_values"] += 1
            continue
        if avail < 0:
            audit["avail_sec_lt_0"] += 1
            continue
        if avail > 300:
            audit["avail_sec_gt_300"] += 1
            continue

        prb = None
        prb_text = str(row.get("prb_util") or "").strip()
        if prb_text:
            try:
                prb = float(prb_text)
                if cells[cell_id]["vendor"] == "CHARLIE":
                    prb *= 100.0
                    audit["charlie_prb_normalized"] += 1
                if not math.isfinite(prb) or prb < 0 or prb > 100:
                    audit["prb_out_of_range"] += 1
                    prb = None
            except Exception:
                audit["prb_out_of_range"] += 1

        key = (cell_id, ts)
        old = candidates.get(key)
        if old is not None:
            if ingest_seq <= old["ingest_seq"]:
                continue
            audit["duplicate_rows_won"] += 1
        else:
            audit["duplicate_rows_won"] += 0

        candidates[key] = {
            "cell_id": cell_id,
            "ts": ts,
            "ingest_seq": ingest_seq,
            "dl_bytes_total": dl,
            "prb_util": prb,
            "avail_sec": avail,
            "rrc_conn": rrc,
        }
        heapq.heappush(candidate_heap, (ts, key))


def merge_intervals(intervals):
    if not intervals:
        return []
    ordered = sorted(intervals, key=lambda x: (x[0], x[1]))
    merged = []
    for start, end in ordered:
        if not merged or start >= merged[-1][1]:
            merged.append([start, end])
        else:
            merged[-1][1] = max(merged[-1][1], end)
    return [(start, end) for start, end in merged]


def compute_results(cells, maintenance, readings, interval_start, interval_count, incident_threshold=2):
    readings_by_cell = {}
    prb_values = []
    for (cell_id, ts), reading in readings.items():
        readings_by_cell.setdefault(cell_id, []).append(reading)
        prb = reading.get("prb_util")
        if prb is not None:
            prb_values.append(prb)

    clean_count = len(readings)
    mean_prb = round(sum(prb_values) / len(prb_values), 2) if prb_values else 0.0

    traffic_by_cell = {}
    total_traffic = 0
    hourly_traffic = {}

    for cell_id, rows in readings_by_cell.items():
        rows.sort(key=lambda r: r["ts"])
        previous = None
        volume_by_ts = {}
        for reading in rows:
            curr = reading["dl_bytes_total"]
            if previous is None:
                volume = 0
            elif curr >= previous:
                volume = curr - previous
            else:
                volume = curr
            volume_by_ts[reading["ts"]] = volume
            total_traffic += volume
            hour = reading["ts"].replace(minute=0, second=0, microsecond=0)
            hourly_traffic.setdefault(cell_id, {})[hour] = hourly_traffic.setdefault(cell_id, {}).get(hour, 0) + volume
            previous = curr
        traffic_by_cell[cell_id] = volume_by_ts

    cell_down_runs = {}
    for cell_id, rows in readings_by_cell.items():
        rows.sort(key=lambda r: r["ts"])
        runs = []
        run_start = None
        run_end = None
        previous_down = False
        previous_ts = None
        for reading in rows:
            ts = reading["ts"]
            down = reading["avail_sec"] == 0
            consecutive = previous_down and previous_ts is not None and ts - previous_ts == timedelta(minutes=5)
            if down:
                if consecutive:
                    run_end = ts
                else:
                    if run_start is not None and run_end is not None:
                        end_exclusive = run_end + timedelta(minutes=5)
                        if end_exclusive - run_start >= timedelta(minutes=incident_threshold * 5):
                            runs.append((run_start, end_exclusive))
                    run_start = ts
                    run_end = ts
            else:
                if run_start is not None and run_end is not None:
                    end_exclusive = run_end + timedelta(minutes=5)
                    if end_exclusive - run_start >= timedelta(minutes=incident_threshold * 5):
                        runs.append((run_start, end_exclusive))
                run_start = None
                run_end = None
            previous_down = down
            previous_ts = ts
        if run_start is not None and run_end is not None:
            end_exclusive = run_end + timedelta(minutes=5)
            if end_exclusive - run_start >= timedelta(minutes=incident_threshold * 5):
                runs.append((run_start, end_exclusive))
        if runs:
            cell_down_runs[cell_id] = runs

    raw_site_intervals = {}
    for cell_id, runs in cell_down_runs.items():
        site = cells[cell_id]["site_id"]
        raw_site_intervals.setdefault(site, []).extend(runs)

    incidents = []
    unplanned_count = 0
    for site, intervals in raw_site_intervals.items():
        merged = merge_intervals(intervals)
        for start, end in merged:
            matching_windows = []
            for window in maintenance.get(site, []):
                if start >= window["start"] and end <= window["end"]:
                    matching_windows.append(window)
            planned = bool(matching_windows)
            if not planned:
                unplanned_count += 1
            affected = sorted({
                cell_id for cell_id, runs in cell_down_runs.items()
                if cells[cell_id]["site_id"] == site
                and any(start < run_end and run_start < end for run_start, run_end in runs)
            })
            incident = {
                "site_id": site,
                "cell_ids": affected,
                "start_utc": iso_utc(start),
                "end_utc": iso_utc(end),
                "start_ist": start.astimezone(IST).strftime("%Y-%m-%d %H:%M"),
                "end_ist": end.astimezone(IST).strftime("%Y-%m-%d %H:%M"),
                "planned": planned,
                "status": "planned" if planned else "unplanned",
                "maintenance": [{"ticket": w["ticket"], "activity": w["activity"]} for w in matching_windows],
            }
            incidents.append(incident)

    day1 = interval_start
    day2 = interval_start + timedelta(hours=24)
    suspects = []
    for cell_id, meta in cells.items():
        if meta["status"] != "active" or meta["decommissioned_at"] is not None:
            continue
        rows = readings_by_cell.get(cell_id, [])
        if not rows:
            continue

        active = {}
        for hour in [day1 + timedelta(hours=h) for h in range(48)]:
            hour_rows = [r for r in rows if r["ts"] >= hour and r["ts"] < hour + timedelta(hours=1)]
            active[hour] = len(hour_rows) == 12 and all(r["avail_sec"] == 300 for r in hour_rows)

        by_hour = hourly_traffic.get(cell_id, {})
        day1_busy_hours = []
        for h in range(24):
            hour = day1 + timedelta(hours=h)
            if active.get(hour) and by_hour.get(hour, 0) > 0:
                day1_busy_hours.append(hour)

        if len(day1_busy_hours) < 3:
            continue

        zero_run_start = None
        zero_run = []
        longest_run = []
        for h in range(24):
            hour = day2 + timedelta(hours=h)
            is_zero_active = active.get(hour, False) and by_hour.get(hour, 0) == 0
            if is_zero_active:
                if not zero_run:
                    zero_run_start = hour
                zero_run.append(hour)
                if len(zero_run) > len(longest_run):
                    longest_run = list(zero_run)
            else:
                if len(zero_run) >= 3:
                    pass
                zero_run = []

        if len(longest_run) < 3:
            continue

        matching_busy = True
        evidence_hours = []
        for hour in longest_run:
            clock_day1 = day1 + timedelta(hours=hour.hour)
            if not active.get(clock_day1, False) or by_hour.get(clock_day1, 0) <= 0:
                matching_busy = False
                break
            evidence_hours.append({
                "clock_hour": hour.hour,
                "day1_traffic_bytes": by_hour.get(clock_day1, 0),
                "day2_traffic_bytes": by_hour.get(hour, 0),
                "day1_available": active.get(clock_day1, False),
                "day2_available": active.get(hour, False),
            })

        if matching_busy:
            suspects.append({
                "cell_id": cell_id,
                "site_id": meta["site_id"],
                "vendor": meta["vendor"],
                "sustained_zero_hours": len(longest_run),
                "day2_start_utc": iso_utc(longest_run[0]),
                "day2_end_utc": iso_utc(longest_run[-1] + timedelta(hours=1)),
                "evidence": evidence_hours,
            })

    suspects.sort(key=lambda x: x["cell_id"])

    timeline_axis = [interval_start + timedelta(minutes=5 * i) for i in range(interval_count)]
    timeline_grid = {}
    for cell_id in sorted(cells):
        states = []
        row_map = {r["ts"]: r for r in readings_by_cell.get(cell_id, [])}
        decomm = cells[cell_id].get("decommissioned_at")
        for ts in timeline_axis:
            if decomm is not None and ts >= decomm:
                state = "X"
            elif ts not in row_map:
                state = "M"
            elif row_map[ts]["avail_sec"] == 0:
                state = "D"
            else:
                state = "A"
            states.append(state)
        timeline_grid[cell_id] = states

    return {
        "clean_count": clean_count,
        "total_traffic_bytes": total_traffic,
        "total_traffic_gb": round(total_traffic / 1_000_000_000, 2),
        "mean_prb": mean_prb,
        "unplanned_incidents": unplanned_count,
        "incidents": incidents,
        "sleeping_cells": suspects,
        "timeline_grid": timeline_grid,
        "timeline_axis": [iso_utc(ts) for ts in timeline_axis],
    }


def run_stream(kpi_path, cells_path, maintenance_path, workers, state_path):
    started = time.perf_counter()
    cells = load_cells(cells_path)
    maintenance = load_maintenance(maintenance_path)

    ctx = mp.get_context("spawn")
    queues = [ctx.Queue(maxsize=500) for _ in range(workers)]
    out_queue = ctx.Queue()
    processes = [ctx.Process(target=worker_main, args=(i, queues[i], out_queue, cells), daemon=False) for i in range(workers)]
    for process in processes:
        process.start()

    total_rows = 0
    max_ts = None
    with open(kpi_path, "r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            total_rows += 1
            ts = parse_ts(row.get("ts"))
            if ts is not None:
                if max_ts is None or ts > max_ts:
                    max_ts = ts
            cutoff = max_ts - timedelta(hours=2) if max_ts is not None else datetime.min.replace(tzinfo=UTC)
            cell_id = (row.get("cell_id") or "").strip()
            site_id = cells.get(cell_id, {}).get("site_id", cell_id.rsplit("-", 1)[0])
            worker_id = zlib.crc32(site_id.encode("utf-8")) % workers
            queues[worker_id].put(("row", row, cutoff))

    for queue in queues:
        queue.put(None)

    readings = {}
    combined_audit = {
        "negative_values": 0,
        "avail_sec_gt_300": 0,
        "avail_sec_lt_0": 0,
        "invalid_rows": 0,
        "unknown_cells": 0,
        "prb_out_of_range": 0,
        "charlie_prb_normalized": 0,
        "late_rows_dropped": 0,
        "duplicate_rows_won": 0,
    }
    done_count = 0
    while done_count < workers:
        message = out_queue.get()
        if message[0] == "batch":
            for cell_id, ts, reading in message[1]:
                readings[(cell_id, ts)] = reading
        elif message[0] == "done":
            done_count += 1
            _, _, audit, _ = message
            for key in combined_audit:
                combined_audit[key] += audit.get(key, 0)

    for process in processes:
        process.join()
        if process.exitcode != 0:
            raise RuntimeError(f"Worker {process.pid} exited with code {process.exitcode}")

    elapsed = time.perf_counter() - started
    rows_per_second = total_rows / elapsed if elapsed else 0

    if readings:
        interval_start = min(ts for _, ts in readings)
        interval_start = interval_start.replace(hour=0, minute=0, second=0, microsecond=0)
    else:
        interval_start = datetime(2026, 12, 7, 0, 0, tzinfo=UTC)

    interval_count = 576
    result = compute_results(cells, maintenance, readings, interval_start, interval_count)

    benchmark = {"workers": workers, "rows_processed": total_rows, "elapsed_seconds": round(elapsed, 3), "rows_per_second": round(rows_per_second, 2)}

    deduplicated_readings = {}
    for (cell_id, ts), reading in readings.items():
        deduplicated_readings[f"{cell_id}|{iso_utc(ts)}"] = {
            "cell_id": cell_id,
            "ts": iso_utc(ts),
            "ingest_seq": reading["ingest_seq"],
            "dl_bytes_total": reading["dl_bytes_total"],
            "prb_util": reading["prb_util"],
            "avail_sec": reading["avail_sec"],
            "rrc_conn": reading.get("rrc_conn"),
        }

    state = {}
    if state_path.exists():
        try:
            state = json.loads(state_path.read_text(encoding="utf-8"))
        except Exception:
            state = {}

    benchmarks = state.get("benchmarks", {})
    benchmarks[str(workers)] = benchmark
    state.update({
        "handover_ref": "NOC-2009",
        "A1_clean_readings": result["clean_count"],
        "A2_total_traffic_gb": result["total_traffic_gb"],
        "A3_unplanned_incidents": result["unplanned_incidents"],
        "A4_mean_prb_pct": result["mean_prb"],
        "A5_sleeping_cells": [s["cell_id"] for s in result["sleeping_cells"]],
        "answers": {
            "A1": result["clean_count"],
            "A2_gb": result["total_traffic_gb"],
            "A3": result["unplanned_incidents"],
            "A4_pct": result["mean_prb"],
            "A5": [s["cell_id"] for s in result["sleeping_cells"]],
        },
        "total_traffic_bytes": result["total_traffic_bytes"],
        "sleeping_cell_suspects": result["sleeping_cells"],
        "incidents": result["incidents"],
        "benchmarks": benchmarks,
        "benchmark": benchmark,
        "audit": combined_audit,
        "timeline_axis": result["timeline_axis"],
        "timeline_grid": result["timeline_grid"],
        "timeline_dimensions": {"cells": len(result["timeline_grid"]), "intervals": interval_count},
        "deduplicated_readings": deduplicated_readings,
    })

    state_path.write_text(json.dumps(state, indent=2), encoding="utf-8")

    print("\n=== A1–A5 ===")
    print(f"A1 Clean readings: {result['clean_count']}")
    print(f"A2 Total traffic: {result['total_traffic_gb']:.2f} GB")
    print(f"A3 Unplanned incidents: {result['unplanned_incidents']}")
    print(f"A4 Mean PRB: {result['mean_prb']:.2f}%")
    print("A5 Sleeping cells: " + (",".join(s["cell_id"] for s in result["sleeping_cells"]) if result["sleeping_cells"] else "none"))
    print("\nSleeping-cell evidence:")
    if result["sleeping_cells"]:
        for suspect in result["sleeping_cells"]:
            print(f"  {suspect['cell_id']} (site {suspect['site_id']}): {suspect['sustained_zero_hours']} consecutive active zero-traffic hours")
            for evidence in suspect["evidence"]:
                print(f"    clock hour {evidence['clock_hour']:02d}: Day 1={evidence['day1_traffic_bytes']} bytes, Day 2={evidence['day2_traffic_bytes']} bytes, available={evidence['day2_available']}")
    else:
        print("  none")
    print("\nData audit:")
    for key, value in combined_audit.items():
        print(f"  {key}: {value}")
    print("\nBenchmark:")
    print(f"  rows processed: {total_rows}")
    print(f"  elapsed seconds: {elapsed:.3f}")
    print(f"  rows/sec: {rows_per_second:.2f}")


def resolve_default(base, name):
    local = base / name
    downloads = Path(os.path.expanduser("~")) / "Downloads" / name
    if local.exists():
        return local
    if downloads.exists():
        return downloads
    return local


def main():
    base = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(description="Night-shift NOC streaming pipeline")
    parser.add_argument("--kpi", default=str(resolve_default(base, "kpi_5min.csv")))
    parser.add_argument("--cells", default=str(resolve_default(base, "cells.csv")))
    parser.add_argument("--maintenance", default=str(resolve_default(base, "maintenance.csv")))
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--state", default=str(base / "noc_state.json"))
    parser.add_argument("--apply-late", metavar="KPI_LATE_CSV")
    args = parser.parse_args()

    if args.workers < 1:
        parser.error("--workers must be at least 1")

    if args.apply_late:
        late_path = Path(args.apply_late)
        if not late_path.is_absolute():
            late_path = base / late_path
        apply_late_feed(late_path, Path(args.cells), Path(args.maintenance), Path(args.state))
        return

    run_stream(Path(args.kpi), Path(args.cells), Path(args.maintenance), args.workers, Path(args.state))


def apply_late_feed(late_path, cells_path, maintenance_path, state_path):
    started = time.perf_counter()
    if not state_path.exists():
        raise RuntimeError("noc_state.json is missing; run the base pipeline once first")
    state = json.loads(state_path.read_text(encoding="utf-8"))
    if "deduplicated_readings" not in state:
        raise RuntimeError("deduplicated_readings is missing; run the base pipeline once first")

    cells = load_cells(cells_path)
    maintenance = load_maintenance(maintenance_path)
    readings = {}
    for reading in state["deduplicated_readings"].values():
        ts = parse_ts(reading["ts"])
        if ts is None:
            continue
        readings[(reading["cell_id"], ts)] = {
            "cell_id": reading["cell_id"],
            "ts": ts,
            "ingest_seq": int(reading["ingest_seq"]),
            "dl_bytes_total": int(reading["dl_bytes_total"]),
            "prb_util": reading.get("prb_util"),
            "avail_sec": int(reading["avail_sec"]),
            "rrc_conn": reading.get("rrc_conn"),
        }

    stats = {"late_rows_processed": 0, "late_rows_added": 0, "late_rows_replaced": 0, "late_rows_ignored": 0, "charlie_prb_normalized": 0, "invalid_rows": 0, "negative_values": 0, "avail_sec_lt_0": 0, "avail_sec_gt_300": 0, "prb_out_of_range": 0}
    with open(late_path, "r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            stats["late_rows_processed"] += 1
            cell_id = (row.get("cell_id") or "").strip()
            ts = parse_ts(row.get("ts"))
            if not cell_id or ts is None or cell_id not in cells:
                stats["invalid_rows"] += 1
                continue
            decomm = cells[cell_id].get("decommissioned_at")
            if decomm is not None and ts >= decomm:
                stats["late_rows_ignored"] += 1
                continue
            try:
                ingest_seq = int(str(row.get("ingest_seq") or "").strip())
                dl = int(str(row.get("dl_bytes_total") or "").strip())
                avail = int(str(row.get("avail_sec") or "").strip())
                rrc_text = str(row.get("rrc_conn") or "").strip()
                rrc = int(rrc_text) if rrc_text else None
            except Exception:
                stats["invalid_rows"] += 1
                continue
            if dl < 0 or (rrc is not None and rrc < 0):
                stats["negative_values"] += 1
                continue
            if avail < 0:
                stats["avail_sec_lt_0"] += 1
                continue
            if avail > 300:
                stats["avail_sec_gt_300"] += 1
                continue
            prb = None
            prb_text = str(row.get("prb_util") or "").strip()
            if prb_text:
                try:
                    prb = float(prb_text)
                    if cells[cell_id]["vendor"] == "CHARLIE":
                        prb *= 100.0
                        stats["charlie_prb_normalized"] += 1
                    if not math.isfinite(prb) or prb < 0 or prb > 100:
                        stats["prb_out_of_range"] += 1
                        prb = None
                except Exception:
                    stats["prb_out_of_range"] += 1
                    prb = None

            key = (cell_id, ts)
            old = readings.get(key)
            if old is None:
                readings[key] = {"cell_id": cell_id, "ts": ts, "ingest_seq": ingest_seq, "dl_bytes_total": dl, "prb_util": prb, "avail_sec": avail, "rrc_conn": rrc}
                stats["late_rows_added"] += 1
            elif ingest_seq > old["ingest_seq"]:
                readings[key] = {"cell_id": cell_id, "ts": ts, "ingest_seq": ingest_seq, "dl_bytes_total": dl, "prb_util": prb, "avail_sec": avail, "rrc_conn": rrc}
                stats["late_rows_replaced"] += 1
            else:
                stats["late_rows_ignored"] += 1

    interval_start = min((ts for _, ts in readings), default=datetime(2026, 12, 7, 0, 0, tzinfo=UTC))
    interval_start = interval_start.replace(hour=0, minute=0, second=0, microsecond=0)
    result = compute_results(cells, maintenance, readings, interval_start, 576, incident_threshold=3)

    deduplicated_readings = {}
    for (cell_id, ts), reading in readings.items():
        deduplicated_readings[f"{cell_id}|{iso_utc(ts)}"] = {
            "cell_id": cell_id,
            "ts": iso_utc(ts),
            "ingest_seq": reading["ingest_seq"],
            "dl_bytes_total": reading["dl_bytes_total"],
            "prb_util": reading["prb_util"],
            "avail_sec": reading["avail_sec"],
            "rrc_conn": reading.get("rrc_conn"),
        }

    elapsed = time.perf_counter() - started
    receipt_payload = json.dumps({"A6": result["total_traffic_gb"], "A7": result["unplanned_incidents"]}, sort_keys=True).encode()
    receipt = "NOC-" + hashlib.sha256(receipt_payload).hexdigest()[:12].upper()

    state["handover_ref"] = "NOC-2009"
    state["A6_total_traffic_gb"] = result["total_traffic_gb"]
    state["A7_unplanned_incidents"] = result["unplanned_incidents"]
    state["answers"] = {
        **state.get("answers", {}),
        "A6_gb": result["total_traffic_gb"],
        "A7": result["unplanned_incidents"],
    }
    state["A6"] = result["total_traffic_gb"]
    state["A7"] = result["unplanned_incidents"]
    state["total_traffic_bytes"] = result["total_traffic_bytes"]
    state["change_request"] = {"late_feed": str(late_path), "incident_threshold_intervals": 3, "stats": stats, "elapsed_seconds": round(elapsed, 3), "receipt": receipt}
    state["incidents_after_change"] = result["incidents"]
    state["timeline_grid"] = result["timeline_grid"]
    state["timeline_axis"] = result["timeline_axis"]
    state["timeline_dimensions"] = {"cells": len(result["timeline_grid"]), "intervals": 576}
    state["sleeping_cell_suspects"] = result["sleeping_cells"]
    state["A5_sleeping_cells"] = [item["cell_id"] for item in result["sleeping_cells"]]
    state["deduplicated_readings"] = deduplicated_readings
    state["receipt"] = receipt
    state_path.write_text(json.dumps(state, indent=2), encoding="utf-8")

    print("\n=== Change Request A6–A7 ===")
    print(f"A6 Total traffic after change: {result['total_traffic_gb']:.2f} GB")
    print(f"A7 Unplanned incidents after change: {result['unplanned_incidents']}")
    print(f"Receipt: {receipt}")
    print("Late-feed audit:")
    for key, value in stats.items():
        print(f"  {key}: {value}")
    print(f"Elapsed seconds: {elapsed:.3f}")


if __name__ == "__main__":
    main()
