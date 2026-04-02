from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Dict

import aiosqlite
import yaml


def _load_config() -> Dict[str, Any]:
    with open(Path(__file__).resolve().parent / "config.yaml", "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


async def get_db() -> aiosqlite.Connection:
    cfg = _load_config()
    base_dir = Path(__file__).resolve().parent
    db_path_cfg = Path(str(cfg["paths"]["database"]))
    db_path = str((base_dir / db_path_cfg).resolve()) if not db_path_cfg.is_absolute() else str(db_path_cfg)

    conn = await aiosqlite.connect(db_path)
    await conn.execute("PRAGMA journal_mode = WAL;")
    await conn.execute("PRAGMA synchronous = EXTRA;")
    await conn.execute("PRAGMA cache_size = -16000;")
    await conn.execute("PRAGMA busy_timeout = 5000;")
    await conn.execute("PRAGMA foreign_keys = ON;")
    return conn


async def init_db() -> None:
    cfg = _load_config()
    base_dir = Path(__file__).resolve().parent
    db_path_cfg = Path(str(cfg["paths"]["database"]))
    db_path = (base_dir / db_path_cfg).resolve() if not db_path_cfg.is_absolute() else db_path_cfg
    data_dir = db_path.parent
    os.makedirs(data_dir, exist_ok=True)

    conn = await get_db()
    try:
        await conn.executescript(
            """
CREATE TABLE IF NOT EXISTS roasts (
    id           TEXT PRIMARY KEY,
    machine_code TEXT NOT NULL,
    machine_name TEXT NOT NULL,
    date         TEXT NOT NULL,
    roast_number INTEGER NOT NULL,
    start_time   INTEGER NOT NULL,
    end_time     INTEGER,
    peak_bt      INTEGER,
    duration_s   INTEGER,
    status       TEXT DEFAULT 'active'
);

CREATE TABLE IF NOT EXISTS readings (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    roast_id     TEXT NOT NULL,
    ts           INTEGER NOT NULL,
    elapsed      INTEGER NOT NULL,
    bt           INTEGER NOT NULL,
    et           INTEGER NOT NULL,
    ror          INTEGER NOT NULL,
    inlet_temp   INTEGER,
    drum_inlet   INTEGER,
    air_temp     INTEGER,
    burner_pct   INTEGER,
    drum_speed   INTEGER,
    ch9          INTEGER,
    ch10         INTEGER,
    ch11         INTEGER,
    ch12         INTEGER,
    FOREIGN KEY (roast_id) REFERENCES roasts(id)
);

CREATE INDEX IF NOT EXISTS idx_readings_roast
    ON readings(roast_id);
CREATE INDEX IF NOT EXISTS idx_roasts_machine_date
    ON roasts(machine_code, date);
"""
        )

        # Migrate existing databases gracefully (SQLite doesn't support ADD COLUMN IF NOT EXISTS)
        for col_ddl in [
            "ALTER TABLE readings ADD COLUMN inlet_temp INTEGER",
            "ALTER TABLE readings ADD COLUMN drum_inlet INTEGER",
            "ALTER TABLE readings ADD COLUMN air_temp INTEGER",
            "ALTER TABLE readings ADD COLUMN burner_pct INTEGER",
            "ALTER TABLE readings ADD COLUMN drum_speed INTEGER",
            "ALTER TABLE readings ADD COLUMN ch9 INTEGER",
            "ALTER TABLE readings ADD COLUMN ch10 INTEGER",
            "ALTER TABLE readings ADD COLUMN ch11 INTEGER",
            "ALTER TABLE readings ADD COLUMN ch12 INTEGER",
        ]:
            try:
                await conn.execute(col_ddl)
            except Exception:
                pass

        await conn.commit()
    finally:
        await conn.close()

