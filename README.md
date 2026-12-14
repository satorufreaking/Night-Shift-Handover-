[DGP1.eyJ2IjoxLCJyIjoiMjMzMDUyIiwibiI6IkRhdHRhdHJheSBLZXNoYXYgTmFpayIsInMiOjE3OTcyMjc0NDkzMDksImEiOnsiYTEiOiIyNzMwMDYiLCJhMiI6Ijc3LDc5Mi4xMSBHQiIsImEzIjoiMTkiLCJhNCI6IjQyLjE3JSIsImE1IjoiMSIsImE2IjoiNzcsODAwLjk2IEdCIiwiYTciOiIxNyJ9LCJ0Ijp7ImExIjpbNTgzOTk4MSw1ODM5OTgxXSwiYTIiOls1ODU5MjUxLDU4NTkyNTFdLCJhMyI6WzU4NzExMDAsNTg3MTEwMF0sImE0IjpbNTg4NTE4Nyw1ODg1MTg3XSwiYTUiOls1ODk0MTY1LDU4OTQxNjVdLCJhNiI6WzY3OTM2NTEsNjc5MzY1MV0sImE3IjpbNjgwMzMzMiw2ODAzNTY1XX0sImNyIjo1MDY3MzA4LCJnIjo3MTE1MDUyfQ.1sa52mz]

# NOC Shift Handover

A FastAPI and HTML5 Canvas NOC operations console for 480 network cells across 48 hours.

## How to run from a clean clone

### Windows PowerShell

```powershell
git clone https://github.com/satorufreaking/Night-Shift-Handover-.git
cd Night-Shift-Handover-

python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt

python pipeline.py --workers 1
python pipeline.py --workers 4
python pipeline.py --apply-late kpi_late.csv

uvicorn server:app --port 8000
```

Open [http://127.0.0.1:8000](http://127.0.0.1:8000).

Every JSON response from `/api/*` includes the top-level contract field:

```json
{"handover_ref":"NOC-2009"}
```

The late-feed command deliberately streams only `kpi_late.csv`; it loads the persisted deduplicated reading map from `noc_state.json` and does not read `kpi_5min.csv`.

## Data dictionary findings

The raw data is authoritative when the data dictionary and CSV disagree.

- `CHARLIE` reports `prb_util` as a decimal fraction in the `0.0–1.0` range, for example `0.1219`. That represents `12.19%`, not `0.1219%`. `ALPHA` and `BRAVO` report PRB in the normal `0–100` percentage scale.
- The pipeline normalizes `CHARLIE` by multiplying `prb_util` by `100.0` before R7 averaging. Invalid or empty PRB values are excluded.
- `kpi_5min.csv` and `kpi_late.csv` use UTC timestamps. `cells.csv` `decommissioned_at` values are also UTC. `maintenance.csv` `start_ist` and `end_ist` values are IST, so the pipeline converts UTC incidents to IST (`UTC + 05:30`) before planned-window matching.
- Five cells are recorded as decommissioned and are excluded from post-decommission outage checks: `MH3664-2`, `MH2561-1`, `MH1068-3`, `MH4502-1`, and `MH7399-1`. Reading timestamps at or after their UTC decommission time are ignored for incident and traffic state.

## Initial results

| Answer | Result |
|---|---:|
| A1 Clean readings | 273,006 |
| A2 Total traffic | 77,792.11 GB |
| A3 Unplanned incidents | 19 |
| A4 Mean PRB | 42.17% |
| A5 Sleeping cells | `MH9671-3` |

## Change-request results

| Answer | Result |
|---|---:|
| A6 Total traffic after late feed | 77,800.96 GB |
| A7 Unplanned incidents with 3-down rule | 17 |

The late feed added 78 readings and replaced 33 readings using highest `ingest_seq`. It normalized 56 `CHARLIE` PRB readings. Invalid timestamps, unknown cells, negative counters, availability outside 0–300, malformed numbers, and invalid PRB values are rejected with audit counts rather than crashing the pipeline.

## Throughput benchmarks

Exact values stored in `noc_state.json`:

| Workers | Rows processed | Elapsed seconds | Rows/sec |
|---|---:|---:|---:|
| 1 | 278,475 | 10.006 | 27,830.25 |
| 4 | 278,475 | 13.736 | 20,273.78 |

## What was cut

To finish reliably within the three-hour assessment window:

- The bounded-memory Python heap watermark and JSON snapshot replace a disk-backed state store such as RocksDB or Kafka.
- The dashboard uses a lightweight HTML/Canvas implementation instead of introducing a charting framework or build system.
- Sleeping-cell detection uses deterministic evidence (`avail_sec == 300`, Day 1 busy traffic, sustained Day 2 zero traffic) rather than manual threshold sliders or a machine-learning model.
- The 48-hour map is organized into collapsible site lanes instead of compressing all 480 cells into one unreadable canvas.
- Automated alert paging, webhooks, authentication, historical database retention, and an event-stream collector are intentionally outside the current scope.

## Repository and state files

`kpi_5min.csv` and `kpi_late.csv` are below 50 MB and are therefore retained in this repository for reproducible submission. `.gitignore` excludes local virtual environments and Python cache files rather than project inputs. Tracked project files include `cells.csv`, `maintenance.csv`, `kpi_5min.csv`, `kpi_late.csv`, `pipeline.py`, `server.py`, `static/index.html`, `noc_state.json`, `requirements.txt`, and this README.

## Dashboard capabilities

- Site-grouped, searchable, collapsible 5-minute timelines
- 48-hour, 24-hour, 6-hour, and detailed zoom views
- Real availability, missing, down, and decommissioned interval colours
- UTC/IST tooltips with availability, traffic, PRB, and RRC values
- Network and individual-cell traffic charts
- Incident filtering and site/cell search
- Day 1 versus Day 2 sleeping-cell evidence
