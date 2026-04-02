from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any, Dict, List

import yaml
from fastapi import FastAPI, HTTPException, Request, WebSocket
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles

from database import get_db
from state import pythonlive_state


def _load_config() -> Dict[str, Any]:
    with open(Path(__file__).resolve().parent / "config.yaml", "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


cfg = _load_config()
app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.middleware("http")
async def reject_mutations(request: Request, call_next):
    if request.method in {"POST", "PUT", "DELETE", "PATCH"}:
        return JSONResponse(status_code=405, content={"detail": "Method Not Allowed"})
    return await call_next(request)


@app.get("/api/status")
async def api_status():
    return pythonlive_state


@app.get("/api/config/channels")
async def api_config_channels() -> List[Dict[str, Any]]:
    cfg_local = _load_config()
    extras = list((cfg_local.get("registers") or {}).get("extra") or [])
    out: List[Dict[str, Any]] = []
    for ch in extras:
        out.append(
            {
                "key": ch.get("key"),
                "label": ch.get("label"),
                "unit": ch.get("unit"),
                "enabled": bool(ch.get("enabled", False)),
            }
        )
    return out


@app.get("/api/roasts")
async def api_roasts() -> List[Dict[str, Any]]:
    conn = await get_db()
    try:
        cur = await conn.execute(
            """
SELECT id, machine_name, date, start_time, end_time, duration_s, peak_bt, status
FROM roasts
ORDER BY start_time DESC
"""
        )
        rows = await cur.fetchall()
        await cur.close()
    finally:
        await conn.close()

    out: List[Dict[str, Any]] = []
    for (rid, machine_name, date_str, start_time, end_time, duration_s, peak_bt, status) in rows:
        out.append(
            {
                "id": rid,
                "machine_name": machine_name,
                "date": date_str,
                "start_time": start_time,
                "end_time": end_time,
                "duration_s": duration_s,
                "peak_bt": (peak_bt / 10.0) if peak_bt is not None else None,
                "status": status,
            }
        )
    return out


@app.get("/api/roasts/{roast_id}")
async def api_roast_detail(roast_id: str) -> Dict[str, Any]:
    conn = await get_db()
    try:
        cur = await conn.execute(
            """
SELECT id, machine_name, date, start_time, end_time, duration_s, peak_bt, status
FROM roasts
WHERE id = ?
""",
            (roast_id,),
        )
        meta = await cur.fetchone()
        await cur.close()
        if not meta:
            raise HTTPException(status_code=404, detail="Roast not found")

        cur2 = await conn.execute(
            """
SELECT
  elapsed, bt, et, ror,
  inlet_temp, drum_inlet, air_temp, burner_pct, drum_speed,
  ch9, ch10, ch11, ch12
FROM readings
WHERE roast_id = ?
ORDER BY elapsed ASC
""",
            (roast_id,),
        )
        readings_rows = await cur2.fetchall()
        await cur2.close()
    finally:
        await conn.close()

    (rid, machine_name, date_str, start_time, end_time, duration_s, peak_bt, status) = meta
    def _d10(v):
        return None if v is None else (v / 10.0)

    readings = []
    for row in readings_rows:
        (
            el,
            bt,
            et,
            ror,
            inlet_temp,
            drum_inlet,
            air_temp,
            burner_pct,
            drum_speed,
            ch9,
            ch10,
            ch11,
            ch12,
        ) = row
        readings.append(
            {
                "elapsed": int(el),
                "bt": bt / 10.0,
                "et": et / 10.0,
                "ror": ror / 10.0,
                "inlet_temp": _d10(inlet_temp),
                "drum_inlet": _d10(drum_inlet),
                "air_temp": _d10(air_temp),
                "burner_pct": _d10(burner_pct),
                "drum_speed": _d10(drum_speed),
                "ch9": _d10(ch9),
                "ch10": _d10(ch10),
                "ch11": _d10(ch11),
                "ch12": _d10(ch12),
            }
        )

    return {
        "id": rid,
        "machine_name": machine_name,
        "date": date_str,
        "start_time": start_time,
        "end_time": end_time,
        "duration_s": duration_s,
        "peak_bt": (peak_bt / 10.0) if peak_bt is not None else None,
        "status": status,
        "readings": readings,
    }


@app.websocket("/ws/live")
async def ws_live(ws: WebSocket):
    await ws.accept()
    try:
        while True:
            await ws.send_text(json.dumps(pythonlive_state))
            await asyncio.sleep(1)
    except Exception:
        return


frontend_dir = Path(__file__).resolve().parent / "frontend"
app.mount("/", StaticFiles(directory=str(frontend_dir), html=True), name="frontend")

