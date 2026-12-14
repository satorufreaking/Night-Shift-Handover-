from pathlib import Path
from datetime import datetime, timezone, timedelta
import csv
import json
import math
import threading

from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

BASE_DIR = Path(__file__).resolve().parent
STATE_FILE = BASE_DIR / "noc_state.json"
STATIC_DIR = BASE_DIR / "static"
HANDOVER_REF = "NOC-2009"

app = FastAPI(title="NOC Shift Handover Console")
STATIC_DIR.mkdir(exist_ok=True)
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


def load_state():
    if not STATE_FILE.exists():
        return {"handover_ref": HANDOVER_REF}
    with STATE_FILE.open("r", encoding="utf-8") as handle:
        state = json.load(handle)
    state["handover_ref"] = HANDOVER_REF
    return state


def contract(payload):
    if not isinstance(payload, dict):
        payload = {"data": payload}
    payload["handover_ref"] = HANDOVER_REF
    return payload


@app.middleware("http")
async def enforce_handover_contract(request: Request, call_next):
    response = await call_next(request)
    if request.url.path.startswith("/api/") and response.headers.get("content-type", "").startswith("application/json"):
        body = b"".join([chunk async for chunk in response.body_iterator])
        try:
            payload = json.loads(body)
            if isinstance(payload, dict):
                payload["handover_ref"] = HANDOVER_REF
                body = json.dumps(payload).encode("utf-8")
        except Exception:
            pass
        return JSONResponse(content=json.loads(body), status_code=response.status_code, headers={k: v for k, v in response.headers.items() if k.lower() not in {"content-length", "content-type"}})
    return response


@app.get("/")
def index():
    redesign = STATIC_DIR / "redesign.html"
    return FileResponse(redesign if redesign.exists() else STATIC_DIR / "index.html")


@app.get("/api/overview")
def overview():
    state = load_state()
    benchmarks = state.get("benchmarks", {})
    return contract({
        "A1": state.get("A1_clean_readings"),
        "A2_gb": state.get("A2_total_traffic_gb"),
        "A3": state.get("A3_unplanned_incidents"),
        "A4_pct": state.get("A4_mean_prb_pct"),
        "A5": state.get("A5_sleeping_cells", []),
        "A6_gb": state.get("A6_total_traffic_gb"),
        "A7": state.get("A7_unplanned_incidents"),
        "receipt": state.get("receipt"),
        "summary": {
            "clean_readings": state.get("A1_clean_readings", 0),
            "total_traffic_gb": state.get("A2_total_traffic_gb", 0),
            "unplanned_incidents": state.get("A3_unplanned_incidents", 0),
            "mean_prb_pct": state.get("A4_mean_prb_pct", 0),
            "sleeping_cell_count": len(state.get("A5_sleeping_cells", [])),
        },
        "benchmarks": benchmarks,
        "rows_per_second": benchmarks.get("4", benchmarks.get("1", {})).get("rows_per_second", 0),
        "handover_ref": HANDOVER_REF,
    })


@app.get("/api/incidents")
def incidents():
    state = load_state()
    result = []
    incidents_source = state.get("incidents_after_change", state.get("incidents", []))
    for incident in incidents_source:
        def parse(text):
            return datetime.strptime(text, "%Y-%m-%d %H:%M")
        duration_minutes = 0
        try:
            start = parse(incident["start_ist"])
            end = parse(incident["end_ist"])
            duration_minutes = int((end - start).total_seconds() // 60)
        except Exception:
            pass
        result.append({
            **incident,
            "duration_minutes": duration_minutes,
            "maintenance_tickets": [ticket["ticket"] for ticket in incident.get("maintenance", [])],
        })
    return contract({"incidents": result, "handover_ref": HANDOVER_REF})


@app.get("/api/sleeping-cells")
def sleeping_cells():
    state = load_state()
    return contract({
        "sleeping_cell_suspects": state.get("sleeping_cell_suspects", []),
        "handover_ref": HANDOVER_REF,
    })


@app.get("/api/timelines")
def timelines():
    state = load_state()
    grid = state.get("timeline_grid", {})
    cache = require_details_cache()
    sites = {}
    for cell_id, meta in cache["cells"].items():
        sites.setdefault(meta["site_id"], []).append(cell_id)
    for site_id in sites:
        sites[site_id].sort()

    counts = {"healthy": 0, "down": 0, "missing": 0, "decommissioned": 0}
    for cell_id, states in grid.items():
        state_at_end = states[-1] if states else "M"
        if state_at_end == "A": counts["healthy"] += 1
        elif state_at_end == "D": counts["down"] += 1
        elif state_at_end == "X": counts["decommissioned"] += 1
        else: counts["missing"] += 1

    return contract({
        "timeline_grid": grid,
        "timeline_axis": state.get("timeline_axis", []),
        "timeline_dimensions": state.get("timeline_dimensions", {}),
        "sleeping_cells": state.get("A5_sleeping_cells", []),
        "sites": sites,
        "network_counts": counts,
        "handover_ref": HANDOVER_REF,
    })


@app.get("/api/network-overview")
def network_overview():
    state = load_state()
    cache = require_details_cache()
    grid = state.get("timeline_grid", {})
    counts = {"healthy": 0, "down": 0, "missing": 0, "decommissioned": 0}
    for states in grid.values():
        state_at_end = states[-1] if states else "M"
        if state_at_end == "A": counts["healthy"] += 1
        elif state_at_end == "D": counts["down"] += 1
        elif state_at_end == "X": counts["decommissioned"] += 1
        else: counts["missing"] += 1
    return contract({
        "total_cells": len(cache["cells"]),
        "healthy_cells": counts["healthy"],
        "down_cells": counts["down"],
        "missing_readings": counts["missing"],
        "decommissioned_cells": counts["decommissioned"],
        "sleeping_cell_count": len(state.get("A5_sleeping_cells", [])),
        "A1": state.get("A1_clean_readings"),
        "A2_gb": state.get("A2_total_traffic_gb"),
        "A3": state.get("A3_unplanned_incidents"),
        "A4_pct": state.get("A4_mean_prb_pct"),
        "A5": state.get("A5_sleeping_cells", []),
        "A6_gb": state.get("A6_total_traffic_gb"),
        "A7": state.get("A7_unplanned_incidents"),
        "receipt": state.get("receipt"),
        "benchmarks": state.get("benchmarks", {}),
        "handover_ref": HANDOVER_REF,
    })


@app.get("/api/traffic")
def traffic():
    state = load_state()
    cache = require_details_cache()
    points = []
    for hour in sorted(cache["network_hourly"]):
        points.append({
            "utc": hour.isoformat().replace("+00:00", "Z"),
            "ist": hour.astimezone(IST).strftime("%Y-%m-%d %H:%M"),
            "traffic_bytes": cache["network_hourly"][hour],
        })
    return contract({
        "network_hourly": points,
        "total_traffic_bytes": state.get("total_traffic_bytes", 0),
        "sleeping_cells": state.get("A5_sleeping_cells", []),
        "handover_ref": HANDOVER_REF,
    })


@app.get("/api/cell/{cell_id}")
def cell_details(cell_id: str):
    cache = require_details_cache()
    if cell_id not in cache["cells"]:
        return JSONResponse(status_code=404, content=contract({"detail": "Unknown cell_id", "handover_ref": HANDOVER_REF}))
    meta = cache["cells"][cell_id]
    intervals = []
    traffic_by_ts = cache["traffic_by_cell"].get(cell_id, {})
    for ts in cache["axis"]:
        value = cache["clean"].get((cell_id, ts))
        if value is None:
            status = "M"; traffic = None; avail = None; prb = None; rrc = None
        else:
            status = "D" if value["avail"] == 0 else "A"
            traffic = traffic_by_ts.get(ts, 0); avail = value["avail"]
            prb = value["prb"]; rrc = value["rrc"]
            if meta["decommissioned_at"] is not None and ts >= meta["decommissioned_at"]:
                status = "X"
        if meta["decommissioned_at"] is not None and ts >= meta["decommissioned_at"]:
            status = "X"
        ist = ts.astimezone(IST) if ts is not None else None
        intervals.append({
            "ts": ts.isoformat().replace("+00:00", "Z") if ts else None,
            "ist": ist.strftime("%Y-%m-%d %H:%M") if ist else None,
            "status": status, "avail_sec": avail, "traffic_bytes": traffic,
            "prb_pct": prb, "rrc": rrc,
        })
    return contract({
        "cell_id": cell_id,
        "site_id": meta["site_id"],
        "vendor": meta["vendor"],
        "cluster": meta["cluster"],
        "intervals": intervals,
        "handover_ref": HANDOVER_REF,
    })


UTC = timezone.utc
IST = timezone(timedelta(hours=5, minutes=30))
CELLS_FILE = BASE_DIR / "cells.csv"
_DETAIL_CACHE = None
_DETAIL_CACHE_MTIME = None
_DETAIL_CACHE_LOCK = threading.Lock()


def parse_ts(value):
    if not value:
        return None
    text = str(value).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=UTC)
        return parsed.astimezone(UTC)
    except Exception:
        return None


def load_details_cache():
    with _DETAIL_CACHE_LOCK:
        return build_details_cache()


def build_details_cache():
    global _DETAIL_CACHE, _DETAIL_CACHE_MTIME

    if not STATE_FILE.exists():
        raise RuntimeError("noc_state.json is missing; run the pipeline before starting the dashboard")
    state_mtime = STATE_FILE.stat().st_mtime_ns
    if _DETAIL_CACHE is not None and _DETAIL_CACHE_MTIME == state_mtime:
        return _DETAIL_CACHE

    state = load_state()
    merged = state.get("deduplicated_readings")
    if not isinstance(merged, dict) or not merged:
        raise RuntimeError("noc_state.json has no deduplicated_readings; run the base pipeline and optional late feed")

    cells = {}
    if not CELLS_FILE.exists():
        raise RuntimeError("cells.csv is missing")
    with CELLS_FILE.open("r", encoding="utf-8-sig", newline="") as handle:
        for row in csv.DictReader(handle):
            cell_id = row["cell_id"]
            cells[cell_id] = {
                "site_id": row["site_id"],
                "vendor": row["vendor"],
                "cluster": row["cluster"],
                "status": row["status"],
                "decommissioned_at": parse_ts(row.get("decommissioned_at")),
            }

    axis = [parse_ts(ts) for ts in state.get("timeline_axis", [])]
    clean = {}
    clean_by_cell = {}

    for reading in merged.values():
        if not isinstance(reading, dict):
            continue
        cell_id = str(reading.get("cell_id") or "").strip()
        ts = parse_ts(reading.get("ts"))
        if not cell_id or ts is None or cell_id not in cells:
            continue
        decomm = cells[cell_id]["decommissioned_at"]
        if decomm is not None and ts >= decomm:
            continue
        try:
            seq = int(reading["ingest_seq"])
            dl = int(reading["dl_bytes_total"])
            avail = int(reading["avail_sec"])
            rrc = int(reading["rrc_conn"]) if reading.get("rrc_conn") is not None else None
        except Exception:
            continue
        if dl < 0 or avail < 0 or avail > 300 or (rrc is not None and rrc < 0):
            continue
        prb = reading.get("prb_util")
        try:
            prb = float(prb) if prb is not None else None
        except Exception:
            prb = None
        if prb is not None and (not math.isfinite(prb) or prb < 0 or prb > 100):
            prb = None
        key = (cell_id, ts)
        old = clean.get(key)
        if old is not None and seq <= old["seq"]:
            continue
        clean[key] = {"seq": seq, "dl": dl, "avail": avail, "prb": prb, "rrc": rrc}

    for (cell_id, ts), value in clean.items():
        clean_by_cell.setdefault(cell_id, []).append((ts, value))

    network_hourly = {}
    traffic_by_cell = {}
    for cell_id, meta in cells.items():
        rows = sorted(clean_by_cell.get(cell_id, []), key=lambda item: item[0])
        previous = None
        traffic_by_ts = {}
        for ts, value in rows:
            dl = value["dl"]
            traffic = 0 if previous is None else (dl - previous if dl >= previous else dl)
            traffic_by_ts[ts] = traffic
            previous = dl
            hour = ts.replace(minute=0, second=0, microsecond=0)
            network_hourly[hour] = network_hourly.get(hour, 0) + traffic
        traffic_by_cell[cell_id] = traffic_by_ts

    _DETAIL_CACHE = {
        "cells": cells,
        "clean": clean,
        "axis": axis,
        "traffic_by_cell": traffic_by_cell,
        "network_hourly": network_hourly,
    }
    _DETAIL_CACHE_MTIME = state_mtime
    return _DETAIL_CACHE


detail_cache_lock = threading.Lock()


def require_details_cache():
    with detail_cache_lock:
        try:
            return load_details_cache()
        except RuntimeError as exc:
            raise HTTPException(status_code=503, detail={"error": str(exc), "handover_ref": HANDOVER_REF})
