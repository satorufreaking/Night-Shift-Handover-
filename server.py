from pathlib import Path
from datetime import datetime
import json

from fastapi import FastAPI, Request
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
    return FileResponse(STATIC_DIR / "index.html")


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
    for incident in state.get("incidents", []):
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
    return contract({
        "timeline_grid": state.get("timeline_grid", {}),
        "timeline_axis": state.get("timeline_axis", []),
        "timeline_dimensions": state.get("timeline_dimensions", {}),
        "sleeping_cells": state.get("A5_sleeping_cells", []),
        "handover_ref": HANDOVER_REF,
    })
