NOC-2009 | Night Shift Handover receipt: pending submission

# Night Shift Handover

FastAPI + HTML5 Canvas console for cleaning 5-minute network KPI readings, finding site incidents and sleeping cells, and displaying a 48-hour 480-cell timeline.

## Run

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install fastapi uvicorn
python pipeline.py --workers 1
python pipeline.py --workers 4
python -m uvicorn server:app --host 127.0.0.1 --port 8000
```

Open `http://127.0.0.1:8000`.

## Data audit

- The data wins over the written dictionary: `CHARLIE` PRB readings were reported as 0–1 fractions even though PRB utilisation is 0–100%. The pipeline multiplies CHARLIE values by 100 before averaging.
- No negative values, invalid rows, unknown cells, or `avail_sec > 300` readings were found in the processed dataset.
- 43,503 CHARLIE PRB readings were normalized.
- 5,469 duplicate replacements used a higher `ingest_seq`.

## Results

- A1 clean readings: 273,006
- A2 traffic: 77,792.11 GB
- A3 unplanned incidents: 19
- A4 mean PRB: 42.17%
- A5 sleeping cells: `MH9671-3`

## Benchmarks

| Workers | Rows processed | Elapsed seconds | Rows/sec |
|---|---:|---:|---:|
| 1 | 278,475 | 16.664 | 16,711.23 |
| 4 | 278,475 | 24.724 | 11,263.43 |

## What was cut

- No authentication or login screen.
- No external database: `noc_state.json` is the persisted application state.
- The canvas is a compact 480-row heatmap for the 576 intervals rather than a DOM element per cell.
- The submitted data and computed `noc_state.json` are included for reproducibility.

## Redesigned operations console

The root dashboard is a professional NOC view with:

- Real-time network health counts derived from the final interval timeline
- Collapsible, searchable site timelines for all 480 cells
- 48-hour, 24-hour, 6-hour, and detailed 5-minute zoom modes
- Interval tooltips with UTC/IST, availability, traffic, PRB, and RRC data
- Separate network and individual-cell traffic analytics
- Incident search and planned/unplanned filtering
- Day 1 versus Day 2 sleeping-cell evidence

The original `index.html` remains available for reference at `static/index.html`; the active console is `static/redesign.html`.
