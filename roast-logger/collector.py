import sys

if sys.platform == "win32":
    import asyncio

    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

import asyncio
import json
import os
import sys as _sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml

from ema import EMAFilter, RoRCalculator
from database import get_db
from state import pythonlive_state

try:
    from snap7.asyncio import Client as AsyncS7Client

    USE_ASYNC = True
except ImportError:  # pragma: no cover
    import snap7
    from concurrent.futures import ThreadPoolExecutor

    USE_ASYNC = False
    _executor = ThreadPoolExecutor(max_workers=4)


def _load_config() -> Dict[str, Any]:
    with open(Path(__file__).resolve().parent / "config.yaml", "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def _today_date_str() -> str:
    return datetime.now().date().isoformat()


def _utc_epoch_s() -> int:
    return int(datetime.now(tz=timezone.utc).timestamp())


@dataclass
class _RoastRuntime:
    state: str = "IDLE"  # IDLE | WARMING | ROASTING
    roast_id: Optional[str] = None
    charge_time: Optional[float] = None


async def _ensure_snap7_dll_present_or_exit() -> None:
    if _sys.platform != "win32":
        return
    dll_path = Path(os.getcwd()) / "snap7.dll"
    if dll_path.exists():
        return
    print("ERROR: snap7.dll not found in current directory.")
    print("Download from: https://github.com/gijzelaerr/python-snap7/releases")
    print("Place snap7.dll in the roast-logger/ folder and try again.")
    raise SystemExit(1)


def _read_real_from_bytes(data: bytes) -> float:
    if USE_ASYNC:
        from snap7.util import get_real

        return float(get_real(data, 0))
    else:  # pragma: no cover
        from snap7.util import get_real

        return float(get_real(data, 0))


async def _async_connect(client: Any, ip: str, rack: int, slot: int, port: int) -> None:
    if USE_ASYNC:
        try:
            await client.connect(ip, rack, slot, port)
        except TypeError:
            await client.connect(ip, rack, slot)
    else:  # pragma: no cover
        loop = asyncio.get_running_loop()
        try:
            await loop.run_in_executor(_executor, client.connect, ip, rack, slot, port)
        except TypeError:
            await loop.run_in_executor(_executor, client.connect, ip, rack, slot)


async def _async_db_read(client: Any, db: int, start: int, size: int) -> bytes:
    if USE_ASYNC:
        return await client.db_read(db, start, size)
    else:  # pragma: no cover
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(_executor, client.db_read, db, start, size)


async def _async_disconnect(client: Any) -> None:
    if USE_ASYNC:
        try:
            await client.disconnect()
        except Exception:
            pass
    else:  # pragma: no cover
        try:
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(_executor, client.disconnect)
        except Exception:
            pass


async def _get_today_roast_count(machine_code: str, date_str: str) -> int:
    conn = await get_db()
    try:
        cur = await conn.execute(
            "SELECT COUNT(*) FROM roasts WHERE machine_code = ? AND date = ?",
            (machine_code, date_str),
        )
        row = await cur.fetchone()
        await cur.close()
        return int(row[0] if row else 0)
    finally:
        await conn.close()


async def _insert_roast_start(
    roast_id: str,
    machine_code: str,
    machine_name: str,
    date_str: str,
    roast_number: int,
    start_time: int,
) -> None:
    conn = await get_db()
    try:
        await conn.execute(
            """
INSERT INTO roasts (id, machine_code, machine_name, date, roast_number, start_time, status)
VALUES (?, ?, ?, ?, ?, ?, 'active')
""",
            (roast_id, machine_code, machine_name, date_str, roast_number, start_time),
        )
        await conn.commit()
    finally:
        await conn.close()


async def _update_roast_end(
    roast_id: str,
    end_time: int,
    peak_bt_tenths: Optional[int],
    duration_s: int,
    status: str,
) -> None:
    conn = await get_db()
    try:
        await conn.execute(
            """
UPDATE roasts
SET end_time = ?, peak_bt = ?, duration_s = ?, status = ?
WHERE id = ?
""",
            (end_time, peak_bt_tenths, duration_s, status, roast_id),
        )
        await conn.commit()
    finally:
        await conn.close()


async def _insert_reading(
    roast_id: str,
    ts_epoch: int,
    elapsed_s: int,
    bt_tenths: int,
    et_tenths: int,
    ror_tenths: int,
    extra_tenths: Dict[str, Optional[int]],
) -> None:
    conn = await get_db()
    try:
        await conn.execute(
            """
INSERT INTO readings (
  roast_id, ts, elapsed, bt, et, ror,
  inlet_temp, drum_inlet, air_temp, burner_pct, drum_speed,
  ch9, ch10, ch11, ch12
)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
""",
            (
                roast_id,
                ts_epoch,
                elapsed_s,
                bt_tenths,
                et_tenths,
                ror_tenths,
                extra_tenths.get("inlet_temp"),
                extra_tenths.get("drum_inlet"),
                extra_tenths.get("air_temp"),
                extra_tenths.get("burner_pct"),
                extra_tenths.get("drum_speed"),
                extra_tenths.get("ch9"),
                extra_tenths.get("ch10"),
                extra_tenths.get("ch11"),
                extra_tenths.get("ch12"),
            ),
        )
        await conn.commit()
    finally:
        await conn.close()


def _extra_key_to_db_column(key: str) -> Optional[str]:
    mapping = {
        "inlet_temp": "inlet_temp",
        "drum_inlet_temp": "drum_inlet",
        "air_temp": "air_temp",
        "burner_pct": "burner_pct",
        "drum_speed": "drum_speed",
        "channel_9": "ch9",
        "channel_10": "ch10",
        "channel_11": "ch11",
        "channel_12": "ch12",
    }
    return mapping.get(key)


async def _read_extra_channels(
    client: Any, extras_cfg: List[Dict[str, Any]]
) -> Dict[str, Optional[float]]:
    extra_values: Dict[str, Optional[float]] = {}
    for ch in extras_cfg:
        key = str(ch.get("key", "")).strip()
        enabled = bool(ch.get("enabled", False))
        if not key:
            continue
        if not enabled:
            extra_values[key] = None
            continue

        try:
            db = int(ch["db"])
            offset = int(ch["offset"])
            typ = str(ch.get("type", "float")).lower()
            if typ == "float":
                raw = await _async_db_read(client, db, offset, 4)
                from snap7.util import get_real

                extra_values[key] = float(get_real(raw, 0))
            elif typ == "intfloat":
                raw = await _async_db_read(client, db, offset, 2)
                from snap7.util import get_int

                extra_values[key] = float(get_int(raw, 0)) / 10.0
            else:
                extra_values[key] = None
        except Exception:
            extra_values[key] = None
    return extra_values


def _format_roast_id(code: str, date_str: str, roast_number: int) -> str:
    return f"{code}-{date_str}-{roast_number:03d}"


async def run_collector() -> None:
    cfg = _load_config()
    machine = cfg["yamlmachine"]
    regs = cfg["registers"]
    sig = cfg["signal"]
    detect = cfg["roast_detection"]
    paths = cfg["paths"]

    pythonlive_state["machine_name"] = str(machine.get("name", pythonlive_state.get("machine_name", "Vajra")))

    await _ensure_snap7_dll_present_or_exit()

    bt_filter = EMAFilter(alpha=float(sig["ema_alpha"]))
    et_filter = EMAFilter(alpha=float(sig["ema_alpha"]))
    ror_calc = RoRCalculator()

    rt = _RoastRuntime()

    bt_db = int(regs["bt_db"])
    bt_off = int(regs["bt_offset"])
    et_db = int(regs["et_db"])
    et_off = int(regs["et_offset"])
    extras_cfg: List[Dict[str, Any]] = list(regs.get("extra") or [])

    ip = str(machine["ip"])
    port = int(machine["port"])
    rack = int(machine["rack"])
    slot = int(machine["slot"])

    machine_name = str(machine["name"])
    machine_code = str(machine["code"])

    shutdown_flag = Path(str(paths["shutdown_flag"]))

    client: Any = AsyncS7Client() if USE_ASYNC else snap7.client.Client()  # type: ignore[name-defined]

    # Roast detection variables (reset per potential roast)
    ror_peak = 0.0
    ror_peak_bt = 0.0
    ror_decline_count = 0
    drop_confirm_count = 0
    roast_peak_bt = 0.0

    while True:
        try:
            await _async_connect(client, ip, rack, slot, port)
            pythonlive_state["connected"] = True
            if rt.state == "IDLE":
                pythonlive_state["status"] = "IDLE"

            while True:
                cycle_start = time.perf_counter()
                now_ts = time.time()

                try:
                    bt_bytes = await _async_db_read(client, bt_db, bt_off, 4)
                    et_bytes = await _async_db_read(client, et_db, et_off, 4)
                    raw_bt = _read_real_from_bytes(bt_bytes)
                    raw_et = _read_real_from_bytes(et_bytes)

                    sm_bt = bt_filter.update(raw_bt)
                    sm_et = et_filter.update(raw_et)

                    ror = ror_calc.update(sm_bt)

                    extra_values = await _read_extra_channels(client, extras_cfg)
                    pythonlive_state["extra"] = extra_values

                    pythonlive_state["bt"] = float(round(sm_bt, 2))
                    pythonlive_state["et"] = float(round(sm_et, 2))
                    pythonlive_state["ror"] = float(ror)
                    pythonlive_state["connected"] = True
                    pythonlive_state["ror_peak"] = float(ror_peak)
                    pythonlive_state["drop_countdown"] = int(
                        max(0, int(detect.get("drop_confirm_s", 3)) - drop_confirm_count)
                    ) if drop_confirm_count > 0 else 0

                    # State machine
                    if rt.state == "IDLE":
                        pythonlive_state["status"] = "IDLE"
                        pythonlive_state["machine_state"] = "IDLE"
                        pythonlive_state["roast_id"] = None
                        pythonlive_state["elapsed"] = 0
                        if sm_bt >= float(detect["charge_bt_min_c"]):
                            rt.state = "WARMING"
                            ror_peak = 0.0
                            ror_peak_bt = 0.0
                            ror_decline_count = 0
                            drop_confirm_count = 0

                    elif rt.state == "WARMING":
                        pythonlive_state["status"] = "IDLE"
                        pythonlive_state["machine_state"] = "WARMING"
                        pythonlive_state["roast_id"] = None
                        pythonlive_state["elapsed"] = 0
                        pythonlive_state["drop_countdown"] = 0

                        # WARMING -> IDLE hysteresis
                        if sm_bt < float(detect["charge_bt_min_c"]) - 20.0:
                            rt.state = "IDLE"
                            continue

                        # Track RoR peak
                        if ror > ror_peak:
                            ror_peak = float(ror)
                            ror_peak_bt = float(sm_bt)
                            ror_decline_count = 0

                        # CHARGE detection: RoR peak turning point
                        if (
                            ror_peak >= float(detect["charge_ror_min_threshold"])
                            and (ror_peak - ror) >= float(detect["charge_ror_peak_decline"])
                        ):
                            ror_decline_count += 1
                        else:
                            ror_decline_count = 0

                        if ror_decline_count >= int(detect["charge_ror_confirm_s"]):
                            date_str = _today_date_str()
                            count = await _get_today_roast_count(machine_code, date_str)
                            roast_number = count + 1
                            roast_id = _format_roast_id(machine_code, date_str, roast_number)
                            charge_time = time.time()
                            start_epoch = int(charge_time)
                            await _insert_roast_start(
                                roast_id=roast_id,
                                machine_code=machine_code,
                                machine_name=machine_name,
                                date_str=date_str,
                                roast_number=roast_number,
                                start_time=start_epoch,
                            )
                            rt.state = "ROASTING"
                            rt.roast_id = roast_id
                            rt.charge_time = charge_time
                            roast_peak_bt = float(sm_bt)
                            drop_confirm_count = 0
                            pythonlive_state["status"] = "ROASTING"
                            pythonlive_state["machine_state"] = "ROASTING"
                            pythonlive_state["roast_id"] = roast_id
                            pythonlive_state["elapsed"] = 0
                            pythonlive_state["ror_peak"] = float(ror_peak)
                            pythonlive_state["drop_countdown"] = 0

                            ror_calc.reset()
                            bt_filter.reset()
                            et_filter.reset()

                            print(f"CHARGE — Roast {roast_id} started (RoR peak was {ror_peak:.1f}°C/min)")

                    elif rt.state == "ROASTING":
                        pythonlive_state["status"] = "ROASTING"
                        pythonlive_state["machine_state"] = "ROASTING"
                        pythonlive_state["roast_id"] = rt.roast_id
                        elapsed = 0
                        if rt.charge_time is not None:
                            elapsed = int(max(0, time.time() - rt.charge_time))
                        pythonlive_state["elapsed"] = elapsed

                        # Track peak BT
                        if sm_bt > roast_peak_bt:
                            roast_peak_bt = float(sm_bt)

                        # Persist readings
                        if rt.roast_id is not None:
                            extra_tenths: Dict[str, Optional[int]] = {}
                            for k, v in extra_values.items():
                                col = _extra_key_to_db_column(k)
                                if not col:
                                    continue
                                extra_tenths[col] = None if v is None else int(round(float(v) * 10))
                            await _insert_reading(
                                roast_id=rt.roast_id,
                                ts_epoch=int(time.time()),
                                elapsed_s=elapsed,
                                bt_tenths=int(round(sm_bt * 10)),
                                et_tenths=int(round(sm_et * 10)),
                                ror_tenths=int(round(ror * 10)),
                                extra_tenths=extra_tenths,
                            )

                        # DROP detection
                        margin = float(detect["drop_bt_near_et_margin_c"])
                        confirm_need = int(detect["drop_confirm_s"])
                        if sm_bt >= (sm_et - margin):
                            drop_confirm_count += 1
                        else:
                            drop_confirm_count = 0
                        pythonlive_state["drop_countdown"] = int(max(0, confirm_need - drop_confirm_count)) if drop_confirm_count > 0 else 0

                        if rt.roast_id is not None and drop_confirm_count >= confirm_need:
                            end_time = int(time.time())
                            duration_s = int(end_time - int(rt.charge_time or end_time))
                            peak_tenths = int(round(roast_peak_bt * 10))
                            await _update_roast_end(
                                roast_id=rt.roast_id,
                                end_time=end_time,
                                peak_bt_tenths=peak_tenths,
                                duration_s=duration_s,
                                status="complete",
                            )
                            print(f"DROP — Roast {rt.roast_id} complete. Duration: {duration_s}s, Peak BT: {roast_peak_bt:.1f}°C")

                            # reset
                            rt = _RoastRuntime()
                            bt_filter.reset()
                            et_filter.reset()
                            ror_calc.reset()
                            ror_peak = 0.0
                            ror_peak_bt = 0.0
                            ror_decline_count = 0
                            drop_confirm_count = 0
                            roast_peak_bt = 0.0
                            pythonlive_state["status"] = "IDLE"
                            pythonlive_state["roast_id"] = None
                            pythonlive_state["elapsed"] = 0
                            pythonlive_state["ror_peak"] = 0.0
                            pythonlive_state["drop_countdown"] = 0
                            pythonlive_state["machine_state"] = "WARMING"
                            rt.state = "WARMING"

                    # Shutdown flag
                    if shutdown_flag.exists():
                        if rt.state == "ROASTING" and rt.roast_id and rt.charge_time is not None:
                            elapsed = int(max(0, time.time() - rt.charge_time))
                            peak_tenths = int(round(roast_peak_bt * 10)) if roast_peak_bt > 0 else None
                            await _update_roast_end(
                                roast_id=rt.roast_id,
                                end_time=int(time.time()),
                                peak_bt_tenths=peak_tenths,
                                duration_s=elapsed,
                                status="interrupted",
                            )
                        try:
                            shutdown_flag.unlink()
                        except Exception:
                            pass
                        break

                except Exception as e:
                    pythonlive_state["connected"] = False
                    pythonlive_state["status"] = "OFFLINE"
                    pythonlive_state["roast_id"] = None
                    pythonlive_state["elapsed"] = 0
                    pythonlive_state["machine_state"] = "IDLE"
                    pythonlive_state["ror_peak"] = 0.0
                    pythonlive_state["drop_countdown"] = 0
                    print(f"Collector error: {e}")
                    await asyncio.sleep(5)
                    break

                cycle_elapsed = time.perf_counter() - cycle_start
                if cycle_elapsed > 1.1:
                    print(f"WARNING: collector cycle slow: {cycle_elapsed:.3f}s")
                await asyncio.sleep(max(0.0, 1.0 - cycle_elapsed))

            await _async_disconnect(client)
            if shutdown_flag.exists() is False:
                # if we broke due to error, retry connect after short wait
                await asyncio.sleep(5)
            else:
                break

        except SystemExit:
            raise
        except Exception as e:
            pythonlive_state["connected"] = False
            pythonlive_state["status"] = "OFFLINE"
            print(f"Connection error: {e}")
            await asyncio.sleep(5)
            continue

