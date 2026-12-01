#!/usr/bin/env python3
"""
browser_sync.py — Incremental Browser History Synchronizer to ClickHouse

Extracts visits from Safari (History.db), Brave/Chrome/Chromium (History), and Firefox/Zen Browser (places.sqlite),
tracks cursor in ~/.local/state/brain/browser_history_cursor.json,
and streams them in non-blocking batches to ClickHouse brain_events.web_history.

Zero performance overhead:
- Read-only SQLite (mode=ro with immutable=1 fallback)
- Micro-batched inserts with backoff sleep to protect CPU and IOPS
- Idempotent deduplication via ClickHouse ReplacingMergeTree
"""

import os
import sys
import time
import json
import socket
import sqlite3
import shutil
import argparse
import logging
from pathlib import Path
from datetime import datetime, timezone
from typing import Optional
import urllib.request
import urllib.parse

# Logging setup
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger("browser-sync")

# Auto-load config files if present
def _load_env_file():
    candidates = [
        Path.home() / ".config" / "hyperself" / "browser-sync.env",
        Path.home() / ".config" / "hyperself" / "env",
        Path.home() / ".config" / "brain" / "browser-sync.env",
        Path.home() / ".config" / "brain" / "env",
    ]
    for env_file in candidates:
        if env_file.exists():
            try:
                with open(env_file, "r", encoding="utf-8") as f:
                    for line in f:
                        line = line.strip()
                        if line and not line.startswith("#") and "=" in line:
                            k, v = line.split("=", 1)
                            k = k.strip()
                            v = v.strip().strip("'\"")
                            if k not in os.environ:
                                os.environ[k] = v
            except Exception:
                pass

_load_env_file()

HOSTNAME = os.getenv("HOST_NAME", socket.gethostname().split(".")[0])
CLICKHOUSE_URL = os.getenv("CLICKHOUSE_URL", "http://localhost:8123").rstrip("/")
CH_TABLE = os.getenv("CLICKHOUSE_TABLE", "brain_events.web_history")
CH_USER = os.getenv("CLICKHOUSE_USER", "brain_ingest")
CH_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "")

STATE_DIR = Path.home() / ".local" / "state" / "brain"
CURSOR_FILE = STATE_DIR / "browser_history_cursor.json"

BATCH_SIZE = int(os.getenv("BATCH_SIZE", "1500"))
BATCH_PAUSE_SEC = float(os.getenv("BATCH_PAUSE_SEC", "0.1"))

# Mapping Firefox/Zen visit_type
ZEN_TRANSITIONS = {
    1: "link",
    2: "typed",
    3: "bookmark",
    4: "embed",
    5: "redirect_perm",
    6: "redirect_temp",
    7: "download",
    8: "framed"
}

# Mapping Chromium/Chrome transition bitmask
def parse_chrome_transition(val: int) -> str:
    core = (val or 0) & 0xFF
    mapping = {
        0: "link",
        1: "typed",
        2: "auto_bookmark",
        3: "auto_subframe",
        4: "manual_subframe",
        5: "generated",
        6: "start_page",
        7: "form_submit",
        8: "reload",
        9: "keyword",
        10: "keyword_generated"
    }
    return mapping.get(core, "other")


def open_sqlite_readonly(db_path: Path) -> sqlite3.Connection:
    """Opens SQLite in read-only mode, trying mode=ro (to observe WAL) with fallback to immutable=1."""
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        conn.row_factory = sqlite3.Row
        conn.execute("SELECT 1").fetchone()
        return conn
    except Exception:
        conn = sqlite3.connect(f"file:{db_path}?immutable=1", uri=True)
        conn.row_factory = sqlite3.Row
        return conn


def load_cursor() -> dict:
    if CURSOR_FILE.exists():
        try:
            with open(CURSOR_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception as e:
            logger.warning(f"Could not read cursor file {CURSOR_FILE}: {e}")
    return {}


def save_cursor(data: dict):
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    tmp = CURSOR_FILE.with_suffix(".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)
    tmp.replace(CURSOR_FILE)


def send_to_clickhouse(records: list) -> bool:
    if not records:
        return True

    lines = [json.dumps(r) for r in records]
    payload = "\n".join(lines).encode("utf-8")
    query = f"INSERT INTO {CH_TABLE} FORMAT JSONEachRow"
    url = f"{CLICKHOUSE_URL}/?query={urllib.parse.quote(query)}"

    headers = {"Content-Type": "application/json", "User-Agent": "BrainBrowserSync/1.0"}
    if CH_USER:
        headers["X-ClickHouse-User"] = CH_USER
    if CH_PASSWORD:
        headers["X-ClickHouse-Key"] = CH_PASSWORD

    req = urllib.request.Request(
        url,
        data=payload,
        headers=headers,
        method="POST"
    )

    try:
        with urllib.request.urlopen(req, timeout=10.0) as resp:
            if resp.status == 200:
                return True
            logger.critical(f"ClickHouse returned unexpected status: {resp.status}")
            raise RuntimeError(f"ClickHouse HTTP status {resp.status}")
    except Exception as e:
        logger.critical(f"❌ KRYTYCZNY BŁĄD WYSYŁKI DO CLICKHOUSE ({CLICKHOUSE_URL}): {e}", exc_info=True)
        raise RuntimeError(f"KRYTYCZNA AWARIA: Połączenie z ClickHouse ({CLICKHOUSE_URL}) zerwane: {e}") from e


def find_browser_dbs() -> dict:
    dbs = {}
    home = Path.home()

    # 1. Safari (macOS)
    try:
        safari_history = home / "Library" / "Safari" / "History.db"
        if safari_history.exists():
            dbs["safari"] = {"type": "safari", "source": "safari", "path": safari_history}
    except (PermissionError, OSError) as e:
        logger.warning(f"Safari history not accessible: {e}")

    # Helper for Chromium-based browsers (Brave, Chrome, Chromium)
    def scan_chromium_base(base_dirs: list[Path], browser_name: str):
        for b_dir in base_dirs:
            try:
                if not b_dir.is_dir():
                    continue
            except (PermissionError, OSError):
                continue

            try:
                default_h = b_dir / "Default" / "History"
                if default_h.exists():
                    dbs[browser_name] = {"type": "chrome", "source": browser_name, "path": default_h}
            except (PermissionError, OSError):
                pass

            try:
                for p in b_dir.iterdir():
                    try:
                        if p.is_dir() and p.name.startswith("Profile "):
                            p_hist = p / "History"
                            if p_hist.exists():
                                clean_name = p.name.lower().replace(" ", "_")
                                dbs[f"{browser_name}_{clean_name}"] = {
                                    "type": "chrome",
                                    "source": browser_name,
                                    "path": p_hist
                                }
                    except (PermissionError, OSError):
                        continue
            except (PermissionError, OSError):
                pass

    # 2. Brave Browser
    scan_chromium_base([
        home / "Library" / "Application Support" / "BraveSoftware" / "Brave-Browser",
        home / ".config" / "BraveSoftware" / "Brave-Browser",
    ], "brave")

    # 3. Google Chrome
    scan_chromium_base([
        home / "Library" / "Application Support" / "Google" / "Chrome",
        home / ".config" / "google-chrome",
    ], "chrome")

    # 4. Chromium
    scan_chromium_base([
        home / "Library" / "Application Support" / "Chromium",
        home / ".config" / "chromium",
    ], "chromium")

    # Helper for Gecko-based browsers (Zen, Firefox)
    def scan_gecko_base(base_dirs: list[Path], browser_name: str):
        for g_dir in base_dirs:
            try:
                if not g_dir.is_dir():
                    continue
            except (PermissionError, OSError):
                continue

            try:
                for p in g_dir.iterdir():
                    try:
                        if p.is_dir() and (p / "places.sqlite").exists():
                            clean_name = p.name.lower()
                            name = f"{browser_name}_{clean_name.replace(' ', '_')}"
                            if "release" in clean_name or "default" in clean_name:
                                name = browser_name
                            dbs[name] = {"type": "gecko", "source": browser_name, "path": p / "places.sqlite"}
                    except (PermissionError, OSError):
                        continue
            except (PermissionError, OSError):
                continue

    # 5. Zen Browser
    scan_gecko_base([
        home / "Library" / "Application Support" / "zen" / "Profiles",
        home / ".zen",
        home / ".var" / "app" / "io.github.zen_browser.zen" / ".zen",
    ], "zen")

    # 6. Firefox
    scan_gecko_base([
        home / "Library" / "Application Support" / "Firefox" / "Profiles",
        home / ".mozilla" / "firefox",
        home / ".var" / "app" / "org.mozilla.firefox" / ".mozilla" / "firefox",
        home / "snap" / "firefox" / "common" / ".mozilla" / "firefox",
    ], "firefox")

    return dbs


def sync_safari_history(key: str, db_path: Path, cursor: dict, dry_run: bool = False, max_records: int = None) -> int:
    last_id = cursor.get(key, 0)

    # Safari's History.db in ~/Library/Safari is intercepted by Apple's libsqlite3
    # which returns SQLITE_AUTH ("authorization denied") if opened directly without Safari entitlements.
    # Copying to a snapshot file in STATE_DIR completely bypasses this libsqlite3 path check
    # and allows reading both the database and active WAL safely.
    snap_db = STATE_DIR / "safari_history_snap.db"
    snap_wal = STATE_DIR / "safari_history_snap.db-wal"
    wal_path = db_path.parent / f"{db_path.name}-wal"

    try:
        STATE_DIR.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(db_path, snap_db)
        if wal_path.exists():
            shutil.copyfile(wal_path, snap_wal)
        elif snap_wal.exists():
            try: snap_wal.unlink()
            except OSError: pass
        conn = open_sqlite_readonly(snap_db)
    except Exception as e:
        if isinstance(e, PermissionError) or getattr(e, "errno", None) == 1 or "authorization denied" in str(e).lower():
            logger.warning(
                "Safari History.db zablokowane przez macOS TCC: brak uprawnień Pełnego dostępu do dysku (Full Disk Access). "
                "Nadaj uprawnienie w Ustawienia systemowe → Prywatność i ochrona → Pełny dostęp do dysku dla interpretera Pythona."
            )
        else:
            logger.error(f"Cannot open Safari history snapshot {db_path}: {e}")
        if snap_db.exists():
            try: snap_db.unlink()
            except OSError: pass
        if snap_wal.exists():
            try: snap_wal.unlink()
            except OSError: pass
        return 0

    total_synced = 0
    current_cursor = last_id
    COCOA_EPOCH_OFFSET = 978307200  # seconds between 1970-01-01 and 2001-01-01

    try:
        while True:
            limit = BATCH_SIZE
            if max_records and (total_synced + limit > max_records):
                limit = max_records - total_synced
            if limit <= 0:
                break

            query = """
                SELECT 
                    v.id AS visit_id,
                    v.redirect_source AS from_visit,
                    v.visit_time,
                    v.title AS visit_title,
                    i.url
                FROM history_visits v
                JOIN history_items i ON v.history_item = i.id
                WHERE v.id > ?
                ORDER BY v.id ASC
                LIMIT ?
            """
            try:
                rows = conn.execute(query, (current_cursor, limit)).fetchall()
            except Exception as e:
                logger.error(f"Cannot read Safari history visits from {db_path}: {e}")
                break

            if not rows:
                break

            batch = []
            max_batch_id = current_cursor

            for r in rows:
                v_id = r["visit_id"]
                if v_id > max_batch_id:
                    max_batch_id = v_id

                v_time = r["visit_time"] or 0
                if v_time > 0:
                    epoch_sec = v_time + COCOA_EPOCH_OFFSET
                    dt = datetime.fromtimestamp(max(0.0, float(epoch_sec)), tz=timezone.utc)
                    ts_str = dt.strftime("%Y-%m-%d %H:%M:%S.%f")
                else:
                    ts_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")

                raw_url = r["url"] or ""
                domain = urllib.parse.urlparse(raw_url).netloc.lower()
                if ":" in domain:
                    domain = domain.split(":")[0]

                v_type_str = "redirect" if r["from_visit"] else "link"

                batch.append({
                    "timestamp": ts_str,
                    "source": "safari",
                    "url": raw_url,
                    "domain": domain,
                    "title": (r["visit_title"] or "").strip(),
                    "visit_type": v_type_str,
                    "visit_duration_ms": 0,
                    "from_visit_id": int(r["from_visit"] or 0),
                    "visit_id": int(v_id),
                    "host": HOSTNAME
                })

            if not dry_run:
                send_to_clickhouse(batch)
                cursor[key] = max_batch_id
                save_cursor(cursor)

            current_cursor = max_batch_id
            total_synced += len(rows)

            if len(rows) >= BATCH_SIZE and BATCH_PAUSE_SEC > 0:
                time.sleep(BATCH_PAUSE_SEC)

    finally:
        conn.close()
        if snap_db.exists():
            try: snap_db.unlink()
            except OSError: pass
        if snap_wal.exists():
            try: snap_wal.unlink()
            except OSError: pass

    return total_synced


def sync_gecko_history(key: str, db_path: Path, cursor: dict, source_name: Optional[str] = None, dry_run: bool = False, max_records: int = None) -> int:
    last_id = cursor.get(key, 0)
    resolved_source = source_name or ("zen" if "zen" in key else "firefox")

    # On macOS, SQLite databases in ~/Library/Application Support/{Firefox,zen} may be locked
    # or intercepted by libsqlite3. Copying to a temporary snapshot file in STATE_DIR avoids lockups
    # and provides read consistency with WAL.
    snap_db = STATE_DIR / f"{key}_snap.db"
    snap_wal = STATE_DIR / f"{key}_snap.db-wal"
    wal_path = db_path.parent / f"{db_path.name}-wal"

    try:
        STATE_DIR.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(db_path, snap_db)
        if wal_path.exists():
            shutil.copyfile(wal_path, snap_wal)
        elif snap_wal.exists():
            try: snap_wal.unlink()
            except OSError: pass
    except (PermissionError, OSError) as e:
        logger.warning(
            f"{resolved_source} ({key}) zablokowane przez macOS TCC: brak uprawnień Pełnego dostępu do dysku (Full Disk Access). "
            f"Nadaj uprawnienie w Ustawienia systemowe → Prywatność i ochrona → Pełny dostęp do dysku dla interpretera Pythona."
        )
        return 0

    try:
        conn = open_sqlite_readonly(snap_db)
    except Exception as e:
        logger.error(f"Cannot open {resolved_source} snapshot {snap_db}: {e}")
        return 0

    total_synced = 0
    current_cursor = last_id

    try:
        while True:
            limit = BATCH_SIZE
            if max_records and (total_synced + limit > max_records):
                limit = max_records - total_synced
            if limit <= 0:
                break

            query = """
                SELECT 
                    v.id AS visit_id,
                    v.from_visit,
                    v.visit_type,
                    v.visit_date,
                    p.url,
                    p.title
                FROM moz_historyvisits v
                JOIN moz_places p ON v.place_id = p.id
                WHERE v.id > ?
                ORDER BY v.id ASC
                LIMIT ?
            """
            rows = conn.execute(query, (current_cursor, limit)).fetchall()
            if not rows:
                break

            batch = []
            max_batch_id = current_cursor

            for r in rows:
                v_id = r["visit_id"]
                if v_id > max_batch_id:
                    max_batch_id = v_id

                v_date = r["visit_date"] or 0
                if v_date > 0:
                    dt = datetime.fromtimestamp(v_date / 1_000_000, tz=timezone.utc)
                    ts_str = dt.strftime("%Y-%m-%d %H:%M:%S.%f")
                else:
                    ts_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")

                raw_url = r["url"] or ""
                domain = urllib.parse.urlparse(raw_url).netloc.lower()
                if ":" in domain:
                    domain = domain.split(":")[0]

                v_type_str = ZEN_TRANSITIONS.get(r["visit_type"], "other")

                batch.append({
                    "timestamp": ts_str,
                    "source": resolved_source,
                    "url": raw_url,
                    "domain": domain,
                    "title": (r["title"] or "").strip(),
                    "visit_type": v_type_str,
                    "visit_duration_ms": 0,
                    "from_visit_id": int(r["from_visit"] or 0),
                    "visit_id": int(v_id),
                    "host": HOSTNAME
                })

            if not dry_run:
                send_to_clickhouse(batch)
                cursor[key] = max_batch_id
                save_cursor(cursor)

            current_cursor = max_batch_id
            total_synced += len(rows)

            if len(rows) >= BATCH_SIZE and BATCH_PAUSE_SEC > 0:
                time.sleep(BATCH_PAUSE_SEC)

    finally:
        conn.close()
        if snap_db.exists():
            try: snap_db.unlink()
            except OSError: pass
        if snap_wal.exists():
            try: snap_wal.unlink()
            except OSError: pass

    return total_synced


sync_zen_history = sync_gecko_history


def sync_chrome_history(key: str, db_path: Path, cursor: dict, source_name: Optional[str] = None, dry_run: bool = False, max_records: int = None) -> int:
    last_id = cursor.get(key, 0)
    resolved_source = source_name or ("brave" if "brave" in key else ("chrome" if "chrome" in key else "chromium"))

    # On macOS, Apple's libsqlite3 intercepts SQLite connections to paths inside
    # ~/Library/Application Support/Google/Chrome or BraveSoftware and raises SQLITE_AUTH
    # ("authorization denied") if opened directly.
    # Copying to a temporary snapshot file in STATE_DIR bypasses this path-based check.
    snap_db = STATE_DIR / f"{key}_snap.db"
    snap_wal = STATE_DIR / f"{key}_snap.db-wal"
    wal_path = db_path.parent / f"{db_path.name}-wal"

    try:
        STATE_DIR.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(db_path, snap_db)
        if wal_path.exists():
            shutil.copyfile(wal_path, snap_wal)
        elif snap_wal.exists():
            try: snap_wal.unlink()
            except OSError: pass
    except (PermissionError, OSError) as e:
        logger.warning(
            f"{resolved_source} ({key}) zablokowane przez macOS TCC: brak uprawnień Pełnego dostępu do dysku (Full Disk Access). "
            f"Nadaj uprawnienie w Ustawienia systemowe → Prywatność i ochrona → Pełny dostęp do dysku dla interpretera Pythona."
        )
        return 0

    try:
        conn = open_sqlite_readonly(snap_db)
    except Exception as e:
        logger.error(f"Cannot open {key} snapshot {snap_db}: {e}")
        return 0

    total_synced = 0
    current_cursor = last_id

    try:
        while True:
            limit = BATCH_SIZE
            if max_records and (total_synced + limit > max_records):
                limit = max_records - total_synced
            if limit <= 0:
                break

            query = """
                SELECT 
                    v.id AS visit_id,
                    v.from_visit,
                    v.visit_time,
                    v.visit_duration,
                    v.transition,
                    u.url,
                    u.title
                FROM visits v
                JOIN urls u ON v.url = u.id
                WHERE v.id > ?
                ORDER BY v.id ASC
                LIMIT ?
            """
            rows = conn.execute(query, (current_cursor, limit)).fetchall()
            if not rows:
                break

            batch = []
            max_batch_id = current_cursor

            for r in rows:
                v_id = r["visit_id"]
                if v_id > max_batch_id:
                    max_batch_id = v_id

                v_time = r["visit_time"] or 0
                if v_time > 0:
                    epoch_sec = (v_time - 11644473600000000) / 1_000_000
                    dt = datetime.fromtimestamp(max(0.0, float(epoch_sec)), tz=timezone.utc)
                    ts_str = dt.strftime("%Y-%m-%d %H:%M:%S.%f")
                else:
                    ts_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")

                raw_url = r["url"] or ""
                domain = urllib.parse.urlparse(raw_url).netloc.lower()
                if ":" in domain:
                    domain = domain.split(":")[0]

                v_type_str = parse_chrome_transition(r["transition"])
                dur_ms = int((r["visit_duration"] or 0) / 1000)

                batch.append({
                    "timestamp": ts_str,
                    "source": resolved_source,
                    "url": raw_url,
                    "domain": domain,
                    "title": (r["title"] or "").strip(),
                    "visit_type": v_type_str,
                    "visit_duration_ms": dur_ms,
                    "from_visit_id": int(r["from_visit"] or 0),
                    "visit_id": int(v_id),
                    "host": HOSTNAME
                })

            if not dry_run:
                send_to_clickhouse(batch)
                cursor[key] = max_batch_id
                save_cursor(cursor)

            current_cursor = max_batch_id
            total_synced += len(rows)

            if len(rows) >= BATCH_SIZE and BATCH_PAUSE_SEC > 0:
                time.sleep(BATCH_PAUSE_SEC)

    finally:
        conn.close()
        if snap_db.exists():
            try: snap_db.unlink()
            except OSError: pass
        if snap_wal.exists():
            try: snap_wal.unlink()
            except OSError: pass

    return total_synced


def run_sync_cycle(dry_run: bool = False, max_records: int = None) -> int:
    dbs = find_browser_dbs()
    cursor = load_cursor()
    total_cycle = 0

    for key, info in dbs.items():
        itype = info.get("type")
        isource = info.get("source")
        if itype == "safari":
            synced = sync_safari_history(key, info["path"], cursor, dry_run=dry_run, max_records=max_records)
        elif itype in ("zen", "firefox", "gecko"):
            synced = sync_gecko_history(key, info["path"], cursor, source_name=isource, dry_run=dry_run, max_records=max_records)
        else:
            synced = sync_chrome_history(key, info["path"], cursor, source_name=isource, dry_run=dry_run, max_records=max_records)

        if synced > 0:
            logger.info(f"[{key}] Synced {synced} visit records to ClickHouse.")
            total_cycle += synced

    if total_cycle > 0 and not dry_run:
        cursor["last_sync_utc"] = datetime.now(timezone.utc).isoformat()
        save_cursor(cursor)

    return total_cycle


def main():
    parser = argparse.ArgumentParser(description="Synchronize Browser History (Safari / Brave / Chrome / Chromium / Zen) to ClickHouse.")
    parser.add_argument("--daemon", action="store_true", help="Run continuously in background polling every 60s")
    parser.add_argument("--interval", type=int, default=60, help="Polling interval in seconds (default: 60)")
    parser.add_argument("--dry-run", action="store_true", help="Scan and parse without inserting to ClickHouse")
    parser.add_argument("--limit", type=int, default=None, help="Maximum records to sync per browser source")
    args = parser.parse_args()

    logger.info(f"Starting Browser History Synchronizer (target: {CLICKHOUSE_URL} -> {CH_TABLE})")

    if args.daemon:
        logger.info(f"Running in daemon mode (interval: {args.interval}s)")
        while True:
            try:
                run_sync_cycle(dry_run=args.dry_run, max_records=args.limit)
            except Exception as e:
                logger.error(f"Cycle failed: {e}")
            time.sleep(args.interval)
    else:
        synced = run_sync_cycle(dry_run=args.dry_run, max_records=args.limit)
        logger.info(f"Sync complete. Total new records pushed: {synced}")


if __name__ == "__main__":
    main()
