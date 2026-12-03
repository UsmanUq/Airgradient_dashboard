"""
Karachi outdoor air-quality dashboard: everything in one file.

`python app.py` (one terminal) serves a Dash website where people pick
which monitors to view, any date range that has data, and compare them in
line and bar charts; and, in background threads of the same process,
collects the data into a local SQLite database:

  - AirGradient outdoor monitors (REST API): the latest readings every
    REFRESH_SECONDS, holes in the stored data filled from the API, and
    each monitor's full history downloaded once.
  - The Sindh EPA (SEPA) reference station (live websocket): readings
    stored as they arrive. The feed has no history, so readings sent while
    this is not running are lost.

Other ways to run it:

    python app.py --collector-only            collect, no website
    RUN_COLLECTOR=0 python app.py             website, no collecting
    python app.py --import-sepa FILE [...]    load old SEPA message logs
    gunicorn app:server ...                   production web server

A lock file next to the database lets only one process collect per
database, however many processes start.

Sections:
     1-3   shared settings, parameters, database
     4-8   collector (AirGradient API, live polling, gap fill and backfill,
           SEPA websocket, starting it)
     9-17  website (settings, style, queries, charts, page, callbacks)
    18     start
"""

import os
import sys
import json
import time
import sqlite3
import logging
import threading
from contextlib import closing
from pathlib import Path
from datetime import datetime, timezone, timedelta

import certifi
import numpy as np
import pandas as pd
import plotly.graph_objects as go
import requests
import websocket
from dash import (
    Dash, html, dcc, Input, Output, State, ctx, dash_table, no_update
)
from dotenv import load_dotenv


# ============================================================
# 1. SHARED SETTINGS
# ============================================================

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)

# The monitors, in display order. Order fixes each monitor's colour, so a
# monitor keeps its colour whatever is selected.
# Set in .env (never in code), e.g. MONITOR_IDS=111111,222222
MONITOR_IDS = [
    int(x) for x in os.getenv("MONITOR_IDS", "").split(",") if x.strip()
]
if not MONITOR_IDS:
    raise SystemExit(
        "MONITOR_IDS is not set. Copy .env.example to .env and fill in "
        "your AirGradient location IDs."
    )

REFRESH_SECONDS = int(os.getenv("REFRESH_SECONDS", "60"))

# How far back the history backfill looks.
HISTORY_START = datetime.fromisoformat(
    os.getenv("HISTORY_START", "2024-01-01")
).replace(tzinfo=timezone.utc)

DB_PATH = Path(os.getenv("DATABASE_PATH", "data/airgradient.sqlite"))
DB_PATH.parent.mkdir(parents=True, exist_ok=True)

# Sindh EPA (SEPA) reference station, read from its live websocket.
# Set SEPA_WS_URL to an empty value to turn the station off.
SEPA_WS_URL = os.getenv("SEPA_WS_URL",
                        "wss://api.aqsindh.com/ws/live").strip()
SEPA_ENABLED = bool(SEPA_WS_URL)
SEPA_SITE_ID = int(os.getenv("SEPA_SITE_ID", "1"))
SEPA_SITE_NAME = os.getenv("SEPA_SITE_NAME", "SEPA station")


# ============================================================
# 2. PARAMETERS
# ============================================================

# Column name -> how it is shown and which API fields feed it. The first
# field that has a value wins, so AirGradient's corrected values are used
# when present.
METRICS = {
    "pm25": dict(label="PM2.5", unit="µg/m³", dp=1, who=15,
                 keys=["pm02_corrected", "pm02"]),
    "pm10": dict(label="PM10", unit="µg/m³", dp=1, who=45,
                 keys=["pm10_corrected", "pm10"]),
    "co2": dict(label="CO₂", unit="ppm", dp=0,
                keys=["rco2_corrected", "rco2"]),
    "temp": dict(label="Temperature", unit="°C", dp=1,
                 keys=["atmp_corrected", "atmp"]),
    "rh": dict(label="Humidity", unit="%", dp=0,
               keys=["rhum_corrected", "rhum"]),
    "tvoc": dict(label="TVOC index", unit="index", dp=0,
                 keys=["tvocIndex"]),
    "nox": dict(label="NOx index", unit="index", dp=0,
                keys=["noxIndex"]),
}
COLS = list(METRICS)


# ============================================================
# 3. DATABASE
# ============================================================

def connect():
    con = sqlite3.connect(DB_PATH, timeout=30)
    con.execute("PRAGMA journal_mode=WAL")
    return con


def init_database():
    metric_cols = ", ".join(f"{c} REAL" for c in COLS)
    with closing(connect()) as con, con:
        con.executescript(f"""
            CREATE TABLE IF NOT EXISTS measurements (
                location_id INTEGER NOT NULL,
                ts TEXT NOT NULL,            -- UTC, 'YYYY-MM-DD HH:MM:SS'
                {metric_cols},
                PRIMARY KEY (location_id, ts)
            ) WITHOUT ROWID;

            CREATE TABLE IF NOT EXISTS monitors (
                location_id INTEGER PRIMARY KEY,
                name TEXT,
                model TEXT,
                last_seen TEXT
            );

            -- Progress of the history backfill for each monitor.
            CREATE TABLE IF NOT EXISTS backfill (
                location_id INTEGER PRIMARY KEY,
                oldest_done TEXT NOT NULL,
                complete INTEGER NOT NULL DEFAULT 0
            );

            -- One row, written by the collector after every live poll,
            -- so the website can show whether collection is working.
            CREATE TABLE IF NOT EXISTS collector_status (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                last_poll TEXT,              -- UTC, last successful poll
                last_error TEXT,             -- NULL when the last poll worked
                heartbeat TEXT NOT NULL      -- UTC, last poll attempt
            );

            -- SEPA station readings, at most one row per pollutant per
            -- minute (the last value received in that minute). Long
            -- format, because the set of pollutants the station sends
            -- changes (wind every 15 min, O3 sometimes empty).
            CREATE TABLE IF NOT EXISTS sepa_readings (
                site_id INTEGER NOT NULL,
                pollutant TEXT NOT NULL,     -- as sent: PM2.5, NO2, TEMP, ...
                ts TEXT NOT NULL,            -- UTC minute of recorded_at
                value REAL,
                received TEXT NOT NULL,      -- UTC, when it reached us
                PRIMARY KEY (site_id, pollutant, ts)
            ) WITHOUT ROWID;

            -- SEPA's own AQI, at most one row per minute.
            CREATE TABLE IF NOT EXISTS sepa_aqi (
                site_id INTEGER NOT NULL,
                ts TEXT NOT NULL,            -- UTC minute of recorded_at
                aqi REAL,
                category TEXT,
                sub_indices TEXT,            -- JSON: pollutant -> sub-index
                received TEXT NOT NULL,
                PRIMARY KEY (site_id, ts)
            ) WITHOUT ROWID;
        """)


def query(sql, params=()):
    with closing(connect()) as con:
        return pd.read_sql_query(sql, con, params=list(params))


def utc_str(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def parse_utc(text):
    return datetime.strptime(text, "%Y-%m-%d %H:%M:%S").replace(
        tzinfo=timezone.utc
    )


def save_rows(rows):
    if not rows:
        return
    placeholders = ",".join("?" * (2 + len(COLS)))
    with closing(connect()) as con, con:
        con.executemany(
            f"INSERT OR REPLACE INTO measurements "
            f"(location_id, ts, {', '.join(COLS)}) "
            f"VALUES ({placeholders})",
            rows,
        )


def write_status(ok, error=None):
    """Record the result of a live poll (called by the collector)."""
    now = utc_str(datetime.now(timezone.utc))
    with closing(connect()) as con, con:
        con.execute("""
            INSERT INTO collector_status (id, last_poll, last_error, heartbeat)
            VALUES (1, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
                last_poll = COALESCE(excluded.last_poll,
                                     collector_status.last_poll),
                last_error = excluded.last_error,
                heartbeat = excluded.heartbeat
        """, (now if ok else None, error, now))


def read_status():
    """{'last_poll', 'last_error', 'heartbeat'} as UTC datetimes / text,
    or None if the collector has never run."""
    df = query("SELECT last_poll, last_error, heartbeat "
               "FROM collector_status WHERE id = 1")
    if df.empty:
        return None
    row = df.iloc[0]
    return {
        "last_poll": parse_utc(row["last_poll"]) if row["last_poll"] else None,
        "last_error": row["last_error"],
        "heartbeat": parse_utc(row["heartbeat"]),
    }



log = logging.getLogger("collector")
# AirGradient only accepts the token as a ?token= URL parameter. Requests
# go server-to-server over HTTPS; keep the HTTP library from ever logging
# those URLs, even if someone turns on debug logging.
logging.getLogger("urllib3").setLevel(logging.WARNING)

API_BASE = os.getenv(
    "AIRGRADIENT_BASE_URL",
    "https://api.airgradient.com/public/api/v1",
).rstrip("/")
API_TOKEN = os.getenv("AIRGRADIENT_API_TOKEN", "").strip()
AUTH_MODE = os.getenv("AIRGRADIENT_AUTH_MODE", "query").lower()
AUTH_HEADER = os.getenv("AIRGRADIENT_AUTH_HEADER", "X-API-Key")

BACKFILL_WINDOW_DAYS = 10   # the API's maximum range per history request


# ============================================================
# 4. AIRGRADIENT API
# ============================================================

def api_get(path, **params):
    """GET an API path, retrying on errors. Never puts the token in logs."""
    headers = {"Accept": "application/json"}
    if AUTH_MODE == "header":
        headers[AUTH_HEADER] = API_TOKEN
    else:
        params["token"] = API_TOKEN

    problem = "unknown error"
    for attempt in range(4):
        try:
            response = requests.get(
                f"{API_BASE}{path}", params=params,
                headers=headers, timeout=60,
            )
            if response.status_code == 429:
                problem = "rate limited (429)"
                time.sleep(30 * (attempt + 1))
                continue
            if response.status_code >= 400:
                problem = f"HTTP {response.status_code}"
                if response.status_code < 500:
                    break           # a client error will not fix itself
                time.sleep(5 * (attempt + 1))
                continue
            return response.json()
        except requests.RequestException as error:
            problem = type(error).__name__
            time.sleep(5 * (attempt + 1))
    raise RuntimeError(f"AirGradient API request failed: {problem}")


def api_time(dt):
    return dt.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def first_number(measure, keys):
    for key in keys:
        value = measure.get(key)
        if value is None:
            continue
        try:
            return float(value)
        except (TypeError, ValueError):
            continue
    return None


def to_row(location_id, measure):
    stamp = measure.get("timestamp")
    if not stamp:
        return None
    try:
        ts = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
    except ValueError:
        return None
    return (
        int(location_id),
        utc_str(ts),
        *[first_number(measure, METRICS[c]["keys"]) for c in COLS],
    )


def fetch_past(location_id, start, end):
    data = api_get(
        f"/locations/{location_id}/measures/past",
        **{"from": api_time(start), "to": api_time(end)},
    )
    if not isinstance(data, list):
        return []
    return [r for r in (to_row(location_id, m) for m in data) if r]


# ============================================================
# 5. LIVE READINGS
# ============================================================

def poll_current():
    """Store the latest reading of every monitor (one API request)."""
    data = api_get("/locations/measures/current")
    rows, monitors = [], []
    for measure in data if isinstance(data, list) else []:
        location_id = measure.get("locationId")
        if location_id not in MONITOR_IDS:
            continue
        row = to_row(location_id, measure)
        if row:
            rows.append(row)
        monitors.append((
            int(location_id),
            measure.get("locationName") or f"Monitor {location_id}",
            measure.get("model"),
            row[1] if row else None,
        ))
    save_rows(rows)
    with closing(connect()) as con, con:
        con.executemany("""
            INSERT INTO monitors (location_id, name, model, last_seen)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(location_id) DO UPDATE SET
                name = excluded.name,
                model = excluded.model,
                last_seen = COALESCE(excluded.last_seen, monitors.last_seen)
        """, monitors)


def live_loop():
    while True:
        try:
            poll_current()
            write_status(ok=True)
        except Exception as error:     # keep collecting whatever happens
            log.warning("Live poll failed: %s", error)
            try:
                write_status(ok=False, error=str(error))
            except Exception as db_error:
                log.warning("Could not record status: %s", db_error)
        time.sleep(REFRESH_SECONDS)


# ============================================================
# 6. GAP FILL AND HISTORY BACKFILL
# ============================================================

# Holes in the stored data are found by scanning it, not by looking at the
# newest reading: the live poll stores a fresh reading within seconds of
# start-up, which used to hide the hole left while the collector was off
# (only the first monitor checked got filled).
GAP_MINUTES = 30            # readings this far apart = a hole to fetch
GAP_SCAN_DAYS = 30          # how far back the start-up scan looks
GAP_RESCAN_HOURS = 6        # then re-check recent data this often...
GAP_RESCAN_DAYS = 2         # ...this far back (API outages while running)


def find_gaps(location_id, since, until):
    """(start, end) holes longer than GAP_MINUTES in [since, until)."""
    stamps = query(
        "SELECT ts FROM measurements "
        "WHERE location_id = ? AND ts >= ? AND ts < ? ORDER BY ts",
        [location_id, utc_str(since), utc_str(until)],
    )["ts"]
    times = [since, *(parse_utc(t) for t in stamps), until]
    limit = timedelta(minutes=GAP_MINUTES)
    return [(a, b) for a, b in zip(times, times[1:]) if b - a > limit]


def fill_gaps(since, until):
    """Fetch every monitor's holes between since and until."""
    for location_id in MONITOR_IDS:
        filled = 0
        for start, end in find_gaps(location_id, since, until):
            cursor = start
            while cursor < end:
                window_end = min(
                    cursor + timedelta(days=BACKFILL_WINDOW_DAYS), end)
                rows = fetch_past(location_id, cursor, window_end)
                save_rows(rows)
                filled += len(rows)
                cursor = window_end
                time.sleep(0.3)
        if filled:
            log.info("Gap check: fetched %d readings for monitor %d "
                     "(already-stored ones are overwritten, not doubled).",
                     filled, location_id)


def gap_worker(started_at):
    """At start-up, fill holes from the last GAP_SCAN_DAYS up to the moment
    the collector started; then keep re-checking recent data."""
    since = started_at - timedelta(days=GAP_SCAN_DAYS)
    until = started_at
    while True:
        try:
            fill_gaps(since, until)
        except Exception as error:
            log.warning("Gap fill failed: %s", error)
        time.sleep(GAP_RESCAN_HOURS * 3600)
        # Stop short of now: the latest readings may not be in the API yet.
        until = datetime.now(timezone.utc) - timedelta(minutes=GAP_MINUTES)
        since = until - timedelta(days=GAP_RESCAN_DAYS)


def backfill_worker():
    """Walk back through each monitor's history, 10 days per request.

    Monitors take turns, so all of them get their recent history first.
    Progress is saved, so a restart continues where it stopped.
    """
    now_text = utc_str(datetime.now(timezone.utc))
    with closing(connect()) as con, con:
        con.executemany(
            "INSERT OR IGNORE INTO backfill (location_id, oldest_done) "
            "VALUES (?, ?)",
            [(m, now_text) for m in MONITOR_IDS],
        )

    while True:
        pending = query(
            f"SELECT location_id, oldest_done FROM backfill "
            f"WHERE complete = 0 AND location_id IN "
            f"({','.join('?' * len(MONITOR_IDS))})",
            MONITOR_IDS,
        )
        if pending.empty:
            log.info("History backfill complete.")
            return

        for location_id, oldest in pending.itertuples(index=False):
            end = parse_utc(oldest)
            start = max(end - timedelta(days=BACKFILL_WINDOW_DAYS),
                        HISTORY_START)
            try:
                save_rows(fetch_past(int(location_id), start, end))
            except Exception as error:
                log.warning("Backfill %s failed: %s", location_id, error)
                time.sleep(60)
                continue
            with closing(connect()) as con, con:
                con.execute(
                    "UPDATE backfill SET oldest_done = ?, complete = ? "
                    "WHERE location_id = ?",
                    (utc_str(start), int(start <= HISTORY_START),
                     int(location_id)),
                )
            time.sleep(0.3)


# ============================================================
# 7. SEPA STATION (live websocket)
# ============================================================

# The station pushes a reading every ~30 s per pollutant and an AQI update
# about every second. Only the last value per minute is kept, and a
# message is not written again if it changes nothing.
SEPA_PING_SECONDS = 30      # websocket ping; a dead link drops in ~40 s
SEPA_PING_TIMEOUT = 10
SEPA_IDLE_SECONDS = 300     # connected but silent this long: reconnect
SEPA_MAX_DELAY = 300        # longest wait between reconnect attempts

_sepa_written = {}          # (table, site, pollutant) -> (minute, value)
_sepa_link = {"ws": None, "last_message": 0.0}


def to_float(value):
    try:
        return None if value is None else float(value)
    except (TypeError, ValueError):
        return None


def utc_minute(recorded_at):
    """'2026-12-01T06:37:06.67+00:00' -> '2026-12-01 06:37:00' (UTC)."""
    ts = datetime.fromisoformat(recorded_at.replace("Z", "+00:00"))
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return utc_str(ts.replace(second=0, microsecond=0))


def save_sepa_message(data, received=None, con=None):
    """Store one websocket message. Returns True if a row was written.

    received: when it arrived (datetime); now if not given.
    con: an open connection to write with (the caller commits); a new
    connection and transaction per message if not given.
    """
    kind = data.get("type")
    site = data.get("site_id")
    recorded = data.get("recorded_at")
    if kind not in ("reading", "aqi") or site is None or not recorded:
        return False
    if int(site) != SEPA_SITE_ID:
        return False                   # other sites (site 2: wind only)
    if data.get("demo_mode"):
        return False                   # SEPA test data, not measurements

    minute = utc_minute(recorded)
    received = utc_str(received or datetime.now(timezone.utc))

    if kind == "reading":
        pollutant = data.get("pollutant")
        if not pollutant:
            return False
        value = to_float(data.get("conc_ppb"))   # see README for units
        key = ("reading", int(site), pollutant)
        sql = ("INSERT OR REPLACE INTO sepa_readings "
               "(site_id, pollutant, ts, value, received) "
               "VALUES (?, ?, ?, ?, ?)")
        params = (int(site), pollutant, minute, value, received)
    else:
        value = to_float(data.get("aqi_value"))
        key = ("aqi", int(site), None)
        sql = ("INSERT OR REPLACE INTO sepa_aqi "
               "(site_id, ts, aqi, category, sub_indices, received) "
               "VALUES (?, ?, ?, ?, ?, ?)")
        params = (int(site), minute, value, data.get("category"),
                  json.dumps(data.get("sub_indices") or {}), received)

    if _sepa_written.get(key) == (minute, value):
        return False
    if con is not None:
        con.execute(sql, params)
    else:
        with closing(connect()) as new, new:
            new.execute(sql, params)
    _sepa_written[key] = (minute, value)
    return True


def sepa_on_message(ws, message):
    _sepa_link["last_message"] = time.time()
    try:
        save_sepa_message(json.loads(message))
    except Exception as error:     # one bad message must not stop the feed
        log.warning("SEPA message skipped: %s", error)


def sepa_watchdog():
    """Force a reconnect if the link is open but nothing arrives."""
    while True:
        time.sleep(30)
        ws = _sepa_link["ws"]
        silent = time.time() - _sepa_link["last_message"]
        if ws is not None and silent > SEPA_IDLE_SECONDS:
            log.warning("SEPA feed silent for %ds; reconnecting.", silent)
            _sepa_link["last_message"] = time.time()
            ws.close()


def sepa_worker():
    """Stay connected to the SEPA websocket, reconnecting with backoff."""
    delay = 5
    while True:
        started = time.time()
        _sepa_link["last_message"] = started
        ws = websocket.WebSocketApp(
            SEPA_WS_URL,
            on_open=lambda ws: log.info("SEPA feed connected."),
            on_message=sepa_on_message,
            on_error=lambda ws, error: log.warning(
                "SEPA feed error: %s", type(error).__name__),
        )
        _sepa_link["ws"] = ws
        try:
            # certifi's CA list: this machine's built-in one is out of date
            # and rejects SEPA's (valid) certificate.
            ws.run_forever(
                sslopt={"ca_certs": certifi.where()},
                ping_interval=SEPA_PING_SECONDS,
                ping_timeout=SEPA_PING_TIMEOUT,
            )
        except Exception as error:
            log.warning("SEPA feed failed: %s", type(error).__name__)
        _sepa_link["ws"] = None

        # A connection that worked for a while: retry soon. Repeated quick
        # failures: back off so we do not hammer SEPA's server.
        delay = 5 if time.time() - started > 60 else \
            min(delay * 2, SEPA_MAX_DELAY)
        log.info("SEPA feed disconnected; reconnecting in %ds.", delay)
        time.sleep(delay)


# ============================================================
# 8. STARTING THE COLLECTOR
# ============================================================

LOCK_PATH = DB_PATH.with_name(DB_PATH.name + ".collector.lock")
_lock_file = None           # kept open while this process is the collector


def acquire_collector_lock():
    """True if this process is now the only collector for this database.

    The operating system releases the lock when the process exits, even
    after a crash, so a stale lock cannot block the next start.
    """
    global _lock_file
    if _lock_file is not None:
        return True
    f = open(LOCK_PATH, "a+")
    try:
        if os.name == "nt":
            import msvcrt
            f.seek(0)
            msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        f.close()
        return False
    _lock_file = f
    return True


def start_collector(block=False):
    """Start collecting AirGradient and SEPA data.

    block=False (from the website): everything runs in background threads
    and this returns at once. block=True (--collector-only): the live
    poll runs in the calling thread until Ctrl+C.
    Returns False, and collects nothing, if there is no API token or
    another process is already collecting for this database.
    """
    if not API_TOKEN:
        log.error("AIRGRADIENT_API_TOKEN is missing from .env; "
                  "no data will be collected.")
        return False
    if not acquire_collector_lock():
        log.info("Another process is already collecting for %s; "
                 "not starting a second collector.", DB_PATH)
        return False

    init_database()
    # Taken before the live poll starts, so the gap scan is not fooled by
    # the readings it stores.
    started_at = datetime.now(timezone.utc)
    log.info("Collector started: %d monitors, polling every %ds.",
             len(MONITOR_IDS), REFRESH_SECONDS)
    threading.Thread(target=gap_worker, args=(started_at,), daemon=True,
                     name="gaps").start()
    threading.Thread(target=backfill_worker, daemon=True,
                     name="backfill").start()
    if SEPA_ENABLED:
        threading.Thread(target=sepa_worker, daemon=True,
                         name="sepa").start()
        threading.Thread(target=sepa_watchdog, daemon=True,
                         name="sepa-watchdog").start()

    if not block:
        threading.Thread(target=live_loop, daemon=True,
                         name="live").start()
        return True
    try:
        live_loop()
    except KeyboardInterrupt:
        log.info("Collector stopped.")
    return True


# ============================================================
# 9. WEBSITE SETTINGS
# ============================================================

# The SEPA station is shown as one more monitor under this stand-in
# location ID (AirGradient IDs are positive). SITES = everything shown.
SEPA_ID = -1
SITES = MONITOR_IDS + ([SEPA_ID] if SEPA_ENABLED else [])

# The browser only ever sees these neutral keys (m1, m2, ...), never the
# real location IDs; the server translates them back.
PUBLIC_KEY = {m: f"m{i + 1}" for i, m in enumerate(MONITOR_IDS)}
if SEPA_ENABLED:
    PUBLIC_KEY[SEPA_ID] = "sepa"
FROM_PUBLIC_KEY = {k: m for m, k in PUBLIC_KEY.items()}


def ids_from_keys(keys):
    """Selected checklist keys -> location IDs, in display order."""
    chosen = {FROM_PUBLIC_KEY[k] for k in (keys or [])
              if k in FROM_PUBLIC_KEY}
    return [m for m in SITES if m in chosen]


# Times are shown in local time. Pakistan has no daylight saving, so a
# fixed offset is exact and needs no timezone database.
UTC_OFFSET_HOURS = float(os.getenv("DISPLAY_UTC_OFFSET_HOURS", "5"))
TZ_LABEL = os.getenv("DISPLAY_TZ_LABEL", "PKT")
OFFSET = timedelta(hours=UTC_OFFSET_HOURS)
SQL_OFFSET = f"{UTC_OFFSET_HOURS * 60:+.0f} minutes"

STALE_MINUTES = 30          # a monitor silent this long is shown as offline

# The collector is treated as stopped if it has not tried a poll for this
# long (a poll can take a few minutes while the API is retried).
COLLECTOR_STALE = timedelta(seconds=max(5 * REFRESH_SECONDS, 600))


# ============================================================
# 10. AIR-QUALITY CATEGORIES
# ============================================================

# The parameters themselves (METRICS) are in section 2, because the
# collector needs them too.

# US EPA PM2.5 categories (2024 breakpoints, µg/m³).
AQI_BANDS = [
    (9.0, "Good", "#00e400"),
    (35.4, "Moderate", "#ffff00"),
    (55.4, "Unhealthy for sensitive groups", "#ff7e00"),
    (125.4, "Unhealthy", "#ff0000"),
    (225.4, "Very unhealthy", "#8f3f97"),
    (float("inf"), "Hazardous", "#7e0023"),
]


# ============================================================
# 11. VISUAL STYLE
# ============================================================

FONT = "Inter, 'Segoe UI', system-ui, -apple-system, sans-serif"
SURFACE = "#ffffff"
TEXT_1 = "#0b0b0b"
TEXT_2 = "#52514e"
MUTED = "#8a8984"
GRID = "#ebeae6"

# Categorical palette, fixed order (validated reference palette).
PALETTE = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100",
           "#e87ba4", "#008300", "#6250d6", "#e34948"]
SYMBOLS = ["circle", "square", "diamond", "triangle-up",
           "triangle-down", "cross", "x", "star"]
COLOR = {m: PALETTE[i % len(PALETTE)] for i, m in enumerate(SITES)}
SYMBOL = {m: SYMBOLS[i % len(SYMBOLS)] for i, m in enumerate(SITES)}
# The SEPA station takes the next colour after the monitors.
SEPA_COLOR = PALETTE[len(MONITOR_IDS) % len(PALETTE)]

# Small values on the SEPA card: (pollutant as sent, label, unit, decimals).
# The feed calls every value "conc_ppb"; these units are inferred from the
# values and SEPA's AQI sub-indices, so confirm them with SEPA.
SEPA_SMALL = [
    ("PM10", "PM10", "µg/m³", 1),
    ("TEMP", "Temp", "°C", 1),
    ("RH", "Humidity", "%", 0),
    ("NO2", "NO₂", "ppb", 1),
    ("SO2", "SO₂", "ppb", 1),
    ("CO", "CO", "ppm", 2),
    ("O3", "O₃", "ppb", 1),
    ("WS", "Wind", "m/s", 1),
]
# A SEPA value older than this is shown as "–" rather than as current
# (wind arrives every 15 min, the rest every ~30 s).
SEPA_MAX_AGE = timedelta(minutes=60)

# Diverging scale for correlations: orange (-1), grey (0), blue (+1).
DIVERGING = [[0, "#eb6834"], [0.5, "#e8e7e3"], [1, "#2a78d6"]]



# ============================================================
# 12. READING DATA FOR THE SITE
# ============================================================

def monitor_names():
    names = {m: f"Monitor {i + 1}" for i, m in enumerate(MONITOR_IDS)}
    df = query("SELECT location_id, name FROM monitors")
    for location_id, name in df.itertuples(index=False):
        if int(location_id) in names and name:
            names[int(location_id)] = name
    if SEPA_ENABLED:
        names[SEPA_ID] = SEPA_SITE_NAME
    return names


# SEPA pollutant names for the shared chart columns. SEPA has no CO₂,
# TVOC or NOx index, so those stay empty for the station.
SEPA_COLUMNS = {"pm25": "PM2.5", "pm10": "PM10", "temp": "TEMP", "rh": "RH"}
# A UTC minute 'YYYY-MM-DD HH:MM:00' -> the start of its 5-minute slot.
FIVE_MINUTES = ("strftime('%Y-%m-%d %H:', ts) || printf('%02d', "
                "CAST(strftime('%M', ts) AS INTEGER) / 5 * 5) || ':00'")


def readings_from(start_text, end_text):
    """FROM clause with every reading in [start, end), and its parameters.

    AirGradient's measurements, plus the SEPA station as 5-minute averages
    (matching the monitors' 5-minute readings) in the same columns, under
    location_id SEPA_ID. Times are UTC 'YYYY-MM-DD HH:MM:SS' strings.
    """
    if not SEPA_ENABLED:
        return "measurements", []
    sepa_cols = ", ".join(
        f"AVG(CASE WHEN pollutant = '{SEPA_COLUMNS[c]}' THEN value END) "
        f"AS {c}" if c in SEPA_COLUMNS else f"NULL AS {c}"
        for c in COLS
    )
    wanted = ", ".join(f"'{p}'" for p in SEPA_COLUMNS.values())
    sql = (f"(SELECT location_id, ts, {', '.join(COLS)} FROM measurements "
           f"UNION ALL "
           f"SELECT {SEPA_ID} AS location_id, {FIVE_MINUTES} AS ts, "
           f"{sepa_cols} FROM sepa_readings "
           f"WHERE site_id = {SEPA_SITE_ID} AND pollutant IN ({wanted}) "
           f"AND ts >= ? AND ts < ? GROUP BY 2)")
    return sql, [start_text, end_text]


def coverage():
    """First and last reading (local time) of each monitor."""
    source, params = readings_from("0", "9")      # all of it
    df = query(f"""
        SELECT location_id,
               datetime(MIN(ts), '{SQL_OFFSET}') AS first,
               datetime(MAX(ts), '{SQL_OFFSET}') AS last,
               COUNT(*) AS readings
        FROM {source} GROUP BY location_id
    """, params)
    return df[df["location_id"].isin(SITES)]


def backfill_progress():
    df = query("SELECT location_id, oldest_done, complete FROM backfill")
    # Ignore monitors that were removed from MONITOR_IDS.
    df = df[df["location_id"].isin(MONITOR_IDS)]
    if df.empty:
        return 0.0
    now = datetime.now(timezone.utc)
    total = (now - HISTORY_START).total_seconds()
    done = [
        1.0 if c else (now - parse_utc(o)).total_seconds() / total
        for _, o, c in df.itertuples(index=False)
    ]
    return min(1.0, sum(done) / len(MONITOR_IDS))


BUCKETS = {
    "hour": "%Y-%m-%d %H:00:00",
    "day": "%Y-%m-%d",
    "month": "%Y-%m-01",
}


def load_series(monitors, start, end, resolution, cols=COLS):
    """Readings in [start, end) (UTC datetimes), times in local time.

    resolution: 'raw' (5-minute readings) or a key of BUCKETS (averages).
    """
    if not monitors:
        return pd.DataFrame(columns=["location_id", "t", *cols])
    marks = ",".join("?" * len(monitors))
    where = (f"location_id IN ({marks}) AND ts >= ? AND ts < ?")
    source, params = readings_from(utc_str(start), utc_str(end))
    params += [*monitors, utc_str(start), utc_str(end)]

    if resolution == "raw":
        sql = (f"SELECT location_id, datetime(ts, '{SQL_OFFSET}') AS t, "
               f"{', '.join(cols)} FROM {source} WHERE {where} "
               f"ORDER BY t")
    else:
        bucket = f"strftime('{BUCKETS[resolution]}', ts, '{SQL_OFFSET}')"
        averages = ", ".join(f"AVG({c}) AS {c}" for c in cols)
        sql = (f"SELECT location_id, {bucket} AS t, {averages}, "
               f"COUNT(*) AS readings FROM {source} WHERE {where} "
               f"GROUP BY location_id, t ORDER BY t")

    df = query(sql, params)
    df["t"] = pd.to_datetime(df["t"])
    return df


def load_hour_of_day(monitors, start, end, col):
    marks = ",".join("?" * len(monitors))
    source, params = readings_from(utc_str(start), utc_str(end))
    df = query(f"""
        SELECT location_id,
               CAST(strftime('%H', ts, '{SQL_OFFSET}') AS INTEGER) AS hour,
               AVG({col}) AS value
        FROM {source}
        WHERE location_id IN ({marks}) AND ts >= ? AND ts < ?
        GROUP BY location_id, hour ORDER BY hour
    """, [*params, *monitors, utc_str(start), utc_str(end)])
    return df


def load_summary(monitors, start, end):
    marks = ",".join("?" * len(monitors))
    stats = ", ".join(
        f"AVG({c}) AS {c}_avg, MIN({c}) AS {c}_min, MAX({c}) AS {c}_max, "
        f"COUNT({c}) AS {c}_n"
        for c in COLS
    )
    source, params = readings_from(utc_str(start), utc_str(end))
    return query(
        f"SELECT location_id, {stats} FROM {source} "
        f"WHERE location_id IN ({marks}) AND ts >= ? AND ts < ? "
        f"GROUP BY location_id",
        [*params, *monitors, utc_str(start), utc_str(end)],
    )


def load_sepa_latest():
    """(readings, aqi) for the SEPA station: the latest value of each
    pollutant from the last SEPA_MAX_AGE, and the latest AQI row."""
    since = utc_str(datetime.now(timezone.utc) - SEPA_MAX_AGE)
    readings = query("""
        SELECT r.pollutant, r.ts, r.value
        FROM sepa_readings r
        JOIN (SELECT pollutant, MAX(ts) AS ts FROM sepa_readings
              WHERE site_id = ? AND ts >= ? GROUP BY pollutant) x
          ON r.pollutant = x.pollutant AND r.ts = x.ts
        WHERE r.site_id = ?
    """, [SEPA_SITE_ID, since, SEPA_SITE_ID])
    aqi = query("""
        SELECT ts, aqi, category FROM sepa_aqi
        WHERE site_id = ? AND ts >= ? ORDER BY ts DESC LIMIT 1
    """, [SEPA_SITE_ID, since])
    return readings, aqi


def load_latest(monitors):
    marks = ",".join("?" * len(monitors))
    return query(f"""
        SELECT m.location_id, m.ts, {', '.join('m.' + c for c in COLS)}
        FROM measurements m
        JOIN (SELECT location_id, MAX(ts) AS ts FROM measurements
              WHERE location_id IN ({marks}) GROUP BY location_id) x
          ON m.location_id = x.location_id AND m.ts = x.ts
    """, monitors)


# ============================================================
# 13. TIME RANGE AND RESOLUTION
# ============================================================

QUICK_RANGES = {
    "24h": timedelta(hours=24),
    "7d": timedelta(days=7),
    "30d": timedelta(days=30),
    "90d": timedelta(days=90),
    "1y": timedelta(days=365),
}

RES_LABEL = {"raw": "5-minute readings", "hour": "hourly averages",
             "day": "daily averages", "month": "monthly averages"}

# The finest resolution allowed for a span, to keep pages fast.
RAW_MAX = timedelta(days=14)
HOURLY_MAX = timedelta(days=180)


def local_now():
    return datetime.now(timezone.utc) + OFFSET


def selected_range(quick, start_date, end_date):
    """(start, end) in UTC for the chosen range."""
    now = datetime.now(timezone.utc)
    if quick in QUICK_RANGES:
        return now - QUICK_RANGES[quick], now + timedelta(minutes=1)
    if quick == "all":
        cov = coverage()
        if cov.empty:
            return now - timedelta(days=1), now
        first = pd.to_datetime(cov["first"]).min().to_pydatetime()
        return (first - OFFSET).replace(tzinfo=timezone.utc), \
            now + timedelta(minutes=1)
    # Custom: whole local days from start_date to end_date.
    start = datetime.fromisoformat(start_date[:10])
    end = datetime.fromisoformat(end_date[:10]) + timedelta(days=1)
    return ((start - OFFSET).replace(tzinfo=timezone.utc),
            (end - OFFSET).replace(tzinfo=timezone.utc))


def choose_resolution(choice, span):
    """The resolution to draw, and a note if the choice was coarsened."""
    if choice == "auto":
        if span <= timedelta(days=2):
            return "raw", None
        if span <= timedelta(days=60):
            return "hour", None
        return "day", None
    if choice == "raw" and span > RAW_MAX:
        return ("hour" if span <= HOURLY_MAX else "day",
                "5-minute readings are available for ranges up to 14 days; "
                "showing averages instead.")
    if choice == "hour" and span > HOURLY_MAX:
        return "day", ("Hourly averages are available for ranges up to "
                       "180 days; showing daily averages instead.")
    return choice, None


def gap_threshold(resolution):
    return {"raw": pd.Timedelta(minutes=20), "hour": pd.Timedelta(hours=3),
            "day": pd.Timedelta(days=2),
            "month": pd.Timedelta(days=62)}[resolution]


def with_gaps(part, threshold):
    """Insert blank rows where data is missing so lines break there."""
    jumps = part["t"].diff() > threshold
    if not jumps.any():
        return part
    blanks = pd.DataFrame({
        "t": part.loc[jumps, "t"] - pd.Timedelta(seconds=1)
    })
    return pd.concat([part, blanks]).sort_values("t")


# ============================================================
# 14. CHARTS
# ============================================================

def style(fig, height=360, ytitle=None, legend=True, hover="x unified"):
    fig.update_layout(
        template="plotly_white",
        height=height,
        margin=dict(l=56, r=16, t=36 if legend else 12, b=40),
        font=dict(family=FONT, size=12, color=TEXT_2),
        paper_bgcolor=SURFACE,
        plot_bgcolor=SURFACE,
        hovermode=hover,
        hoverlabel=dict(bgcolor="white", bordercolor=GRID,
                        font=dict(family=FONT, color=TEXT_1, size=12)),
        showlegend=legend,
        legend=dict(orientation="h", x=0, y=1.02, yanchor="bottom",
                    font=dict(color=TEXT_1), title=None),
    )
    fig.update_xaxes(showgrid=False, linecolor=GRID, tickcolor=GRID,
                     ticks="outside", zeroline=False)
    fig.update_yaxes(gridcolor=GRID, zeroline=False, linecolor=GRID,
                     title=dict(text=ytitle, font=dict(color=TEXT_2)))
    return fig


def empty_figure(message="No data for this selection", height=320):
    fig = go.Figure()
    fig.add_annotation(text=message, x=0.5, y=0.5, xref="paper",
                       yref="paper", showarrow=False,
                       font=dict(size=13, color=MUTED))
    fig.update_xaxes(visible=False)
    fig.update_yaxes(visible=False)
    return style(fig, height=height, legend=False)


def fig_over_time(df, col, monitors, names, resolution, height=380,
                  legend=True, slider=True, uirev=None):
    if df.empty or df[col].isna().all():
        return empty_figure(height=height)
    info = METRICS[col]
    fig = go.Figure()
    threshold = gap_threshold(resolution)
    for m in monitors:
        part = df[df["location_id"] == m][["t", col]].dropna()
        if part.empty:
            continue
        part = with_gaps(part, threshold)
        sparse = len(part) <= 60
        fig.add_trace(go.Scatter(
            x=part["t"], y=part[col].round(info["dp"]),
            name=names[m], mode="lines+markers" if sparse else "lines",
            line=dict(color=COLOR[m], width=2),
            marker=dict(size=8, symbol=SYMBOL[m], color=COLOR[m],
                        line=dict(width=2, color=SURFACE)),
            connectgaps=False,
            hovertemplate=f"%{{y}} {info['unit']}<extra>{names[m]}</extra>",
        ))
    style(fig, height=height, ytitle=info["unit"], legend=legend)
    if slider:
        fig.update_xaxes(rangeslider=dict(visible=True, thickness=0.07,
                                          bgcolor="#f6f6f4"))
    fig.update_layout(uirevision=uirev)
    return fig


def fig_average_bars(summary, col, monitors, names):
    info = METRICS[col]
    rows = summary.set_index("location_id")
    present = [m for m in monitors
               if m in rows.index and pd.notna(rows.loc[m, f"{col}_avg"])]
    if not present:
        return empty_figure()
    fig = go.Figure()
    for m in present:
        avg = rows.loc[m, f"{col}_avg"]
        fig.add_trace(go.Bar(
            y=[names[m]], x=[avg], orientation="h", name=names[m],
            marker=dict(color=COLOR[m], cornerradius=4),
            text=[f"{avg:.{info['dp']}f}"], textposition="outside",
            textfont=dict(color=TEXT_1),
            customdata=[[rows.loc[m, f"{col}_min"], rows.loc[m, f"{col}_max"],
                         rows.loc[m, f"{col}_n"]]],
            hovertemplate=(
                f"<b>{names[m]}</b><br>Average %{{x:.{info['dp']}f}} "
                f"{info['unit']}<br>Lowest %{{customdata[0]:.{info['dp']}f}}"
                f" · Highest %{{customdata[1]:.{info['dp']}f}}"
                f"<br>%{{customdata[2]:,}} readings<extra></extra>"
            ),
        ))
    style(fig, height=80 + 56 * len(present), ytitle=None, legend=False,
          hover="closest")
    fig.update_layout(bargap=0.35, margin=dict(l=16, r=48, t=12, b=40))
    fig.update_yaxes(autorange="reversed", gridcolor="rgba(0,0,0,0)",
                     automargin=True, ticks="")
    fig.update_xaxes(showgrid=True, gridcolor=GRID,
                     title=dict(text=info["unit"]))
    return fig


def fig_period_bars(df, col, monitors, names, period):
    if df.empty or df[col].isna().all():
        return empty_figure()
    info = METRICS[col]
    fmt = {"hour": "%d %b %H:00", "day": "%d %b %Y",
           "month": "%b %Y"}[period]
    fig = go.Figure()
    for m in monitors:
        part = df[df["location_id"] == m].dropna(subset=[col])
        if part.empty:
            continue
        fig.add_trace(go.Bar(
            x=part["t"], y=part[col].round(info["dp"]), name=names[m],
            marker=dict(color=COLOR[m], cornerradius=4,
                        line=dict(width=0)),
            hovertemplate=(f"%{{y}} {info['unit']}"
                           f"<extra>{names[m]}</extra>"),
        ))
    style(fig, height=380, ytitle=info["unit"])
    fig.update_layout(barmode="group", bargap=0.25, bargroupgap=0.08)
    fig.update_xaxes(tickformat=fmt, hoverformat=fmt)
    if info.get("who") and period == "day":
        fig.add_hline(
            y=info["who"], line=dict(color=TEXT_2, width=1.5, dash="dot"),
            annotation_text=f"WHO 24-hour guideline ({info['who']} "
                            f"{info['unit']})",
            annotation_position="top left",
            annotation_font=dict(color=TEXT_2, size=11),
        )
    return fig


def fig_hour_of_day(df, col, monitors, names):
    if df.empty or df["value"].isna().all():
        return empty_figure()
    info = METRICS[col]
    fig = go.Figure()
    for m in monitors:
        part = df[df["location_id"] == m].dropna()
        if part.empty:
            continue
        fig.add_trace(go.Scatter(
            x=part["hour"], y=part["value"].round(info["dp"]),
            name=names[m], mode="lines+markers",
            line=dict(color=COLOR[m], width=2),
            marker=dict(size=8, symbol=SYMBOL[m], color=COLOR[m],
                        line=dict(width=2, color=SURFACE)),
            hovertemplate=f"%{{y}} {info['unit']}<extra>{names[m]}</extra>",
        ))
    style(fig, height=340, ytitle=info["unit"])
    fig.update_xaxes(
        tickmode="array", tickvals=list(range(0, 24, 3)),
        ticktext=[f"{h:02d}:00" for h in range(0, 24, 3)],
        title=dict(text=f"Hour of day ({TZ_LABEL})"),
        range=[-0.5, 23.5],
    )
    return fig


def fig_correlation(df, col, monitors, names):
    if len(monitors) < 2 or df.empty:
        return empty_figure("Select two or more monitors to compare")
    wide = df.pivot_table(index="t", columns="location_id", values=col)
    wide = wide[[m for m in monitors
                 if m in wide.columns and wide[m].count() >= 24]]
    if wide.shape[1] < 2:
        return empty_figure("Not enough overlapping data to compare yet")
    # Pairwise: each pair uses the hours both monitors have data for.
    corr = wide.corr(min_periods=24)
    labels = [names[m] for m in corr.columns]
    z = corr.to_numpy()
    fig = go.Figure(go.Heatmap(
        z=z, x=labels, y=labels, zmin=-1, zmax=1, colorscale=DIVERGING,
        xgap=2, ygap=2,
        text=[["–" if np.isnan(v) else f"{v:.2f}" for v in row]
              for row in z],
        texttemplate="%{text}", textfont=dict(color=TEXT_1, size=13),
        colorbar=dict(title=dict(text="r"), thickness=12, outlinewidth=0),
        hovertemplate="%{y} vs %{x}<br>r = %{z:.2f}<extra></extra>",
    ))
    style(fig, height=360, legend=False, hover="closest")
    fig.update_yaxes(autorange="reversed", gridcolor="rgba(0,0,0,0)")
    fig.update_xaxes(side="bottom")
    return fig


# ============================================================
# 15. PAGE PIECES
# ============================================================

def aqi_band(pm25):
    for limit, label, color in AQI_BANDS:
        if pm25 <= limit:
            return label, color
    return AQI_BANDS[-1][1:]


def fmt(value, dp):
    return "–" if value is None or pd.isna(value) else f"{value:,.{dp}f}"


def reading_card(color, title, seen, pm25, small, tag=None, extra=None):
    """A 'Latest readings' card: name, live/offline, big PM2.5 value with
    its US EPA category, and a grid of small values.

    seen: UTC datetime of the latest reading, or None if there is none.
    small: [(label, formatted value, unit), ...]
    """
    head = html.Div([
        html.Span(className="swatch", style={"background": color}),
        html.Span(title, className="card-title"),
        html.Span(tag, className="card-tag") if tag else None,
    ], className="card-head")

    if seen is None:
        return html.Div([head, html.P("No readings yet.", className="muted")],
                        className="card monitor-card")

    age = datetime.now(timezone.utc) - seen
    minutes = int(age.total_seconds() // 60)
    if minutes < 1:
        age_text = "just now"
    elif minutes < 90:
        age_text = f"{minutes} min ago"
    elif minutes < 48 * 60:
        age_text = f"{minutes // 60} h ago"
    else:
        age_text = f"{minutes // 1440} days ago"
    offline = age > timedelta(minutes=STALE_MINUTES)

    pm = pm25
    if pm is not None and pd.notna(pm):
        band, band_color = aqi_band(pm)
        badge = html.Span([
            html.Span(className="dot", style={"background": band_color}),
            band,
        ], className="aqi")
    else:
        badge = None

    return html.Div([
        head,
        html.Div([
            html.Span("Offline" if offline else "Live",
                      className="pill offline" if offline else "pill live"),
            html.Span(
                f"{(seen + OFFSET).strftime('%d %b, %H:%M')} {TZ_LABEL} "
                f"· {age_text}", className="muted small"),
        ], className="card-sub"),
        html.Div([
            html.Span(fmt(pm, 1), className="hero"),
            html.Span(" µg/m³ PM2.5", className="hero-unit"),
        ]),
        badge,
        extra,
        html.Div([
            html.Div([html.Div(label, className="mini-label"),
                      html.Div([value, html.Span(f" {unit}",
                                                 className="mini-unit")],
                               className="mini-value")],
                     className="mini")
            for label, value, unit in small
        ], className="mini-grid"),
    ], className="card monitor-card")


def monitor_card(m, names, latest):
    rows = latest[latest["location_id"] == m]
    if rows.empty:
        return reading_card(COLOR[m], names[m], None, None, [])
    r = rows.iloc[0]
    small = [
        ("PM10", fmt(r["pm10"], 1), "µg/m³"),
        ("Temp", fmt(r["temp"], 1), "°C"),
        ("Humidity", fmt(r["rh"], 0), "%"),
        ("CO₂", fmt(r["co2"], 0), "ppm"),
        ("TVOC", fmt(r["tvoc"], 0), ""),
        ("NOx", fmt(r["nox"], 0), ""),
    ]
    return reading_card(COLOR[m], names[m], parse_utc(r["ts"]), r["pm25"],
                        small)


COMPASS = ["N", "NE", "E", "SE", "S", "SW", "W", "NW"]


def sepa_card(readings, aqi):
    """Card for the SEPA reference station (see load_sepa_latest)."""
    if readings.empty:
        return reading_card(SEPA_COLOR, SEPA_SITE_NAME, None, None, [],
                            tag="SEPA")
    value = dict(zip(readings["pollutant"], readings["value"]))

    def v(key, dp):
        return fmt(value.get(key), dp)

    wd = value.get("WD")
    direction = "–" if wd is None or pd.isna(wd) else \
        COMPASS[int((wd % 360 + 22.5) // 45) % 8]
    small = [(label, v(key, dp), unit)
             for key, label, unit, dp in SEPA_SMALL]
    small.append(("Wind from", direction, ""))

    extra = None
    if not aqi.empty and pd.notna(aqi.iloc[0]["aqi"]):
        a = aqi.iloc[0]
        extra = html.Div(
            f"SEPA's own AQI: {a['aqi']:.0f} ({a['category']})",
            className="muted small")

    seen = max(parse_utc(t) for t in readings["ts"])
    return reading_card(SEPA_COLOR, SEPA_SITE_NAME, seen,
                        value.get("PM2.5"), small, tag="SEPA", extra=extra)


def card(title, body, subtitle=None, extra=None):
    return html.Div([
        html.Div([
            html.Div([html.H3(title),
                      html.P(subtitle, className="muted small")
                      if subtitle else None]),
            extra,
        ], className="card-header"),
        body,
    ], className="card")


def table(df, page_size=15, id=None):
    if df.empty:
        return html.P("No data for this selection.", className="muted")
    props = dict(
        data=df.to_dict("records"),
        columns=[{"name": c, "id": c} for c in df.columns],
        page_size=page_size,
        sort_action="native",
        filter_action="native",
        style_as_list_view=True,
        style_table={"overflowX": "auto"},
        style_cell={"padding": "8px 12px", "fontFamily": FONT,
                    "fontSize": 13, "textAlign": "right",
                    "color": TEXT_1, "border": "none",
                    "borderBottom": f"1px solid {GRID}"},
        style_cell_conditional=[
            {"if": {"column_id": c}, "textAlign": "left"}
            for c in ("Monitor", "Parameter", f"Time ({TZ_LABEL})")
        ],
        style_header={"fontWeight": 600, "background": "#f6f6f4",
                      "color": TEXT_2, "borderBottom": f"1px solid {GRID}"},
        style_filter={"background": "#fbfbfa"},
    )
    if id:
        props["id"] = id
    return dash_table.DataTable(**props)


def monitor_options(names):
    return [{
        "label": html.Span([
            html.Span(className="swatch", style={"background": COLOR[m]}),
            names[m],
        ], className="check-label"),
        "value": PUBLIC_KEY[m],
    } for m in SITES]


def legend_row(monitors, names):
    return html.Div([
        html.Span([html.Span(className="swatch",
                             style={"background": COLOR[m]}), names[m]],
                  className="legend-item")
        for m in monitors
    ], className="legend-row")


# ============================================================
# 16. LAYOUT
# ============================================================

init_database()

app = Dash(__name__, title="Karachi Outdoor Air Quality")
server = app.server


def serve_layout():
    names = monitor_names()
    today = local_now().date()
    return html.Div([
        html.Header([
            html.Div([
                html.H1("Karachi Outdoor Air Quality Measurements"),
                html.P(f"{len(MONITOR_IDS)} AirGradient outdoor monitors"
                       + (" and the SEPA reference station"
                          if SEPA_ENABLED else "") + " · "
                       f"times in {TZ_LABEL} (UTC"
                       f"{UTC_OFFSET_HOURS:+.0f})", className="muted"),
            ]),
            html.Div(id="status", className="status"),
        ], className="page-header"),

        dcc.Interval(id="tick", interval=REFRESH_SECONDS * 1000),

        html.Div([
            html.Div([
                html.Label("Monitors"),
                dcc.Checklist(
                    id="monitors",
                    options=monitor_options(names),
                    value=[PUBLIC_KEY[m] for m in SITES],
                    inline=True,
                    className="checklist",
                ),
            ], className="control wide"),

            html.Div([
                html.Label("Time range"),
                dcc.RadioItems(
                    id="quick",
                    options=[{"label": l, "value": v} for l, v in [
                        ("24 h", "24h"), ("7 days", "7d"),
                        ("30 days", "30d"), ("90 days", "90d"),
                        ("1 year", "1y"), ("All", "all"),
                        ("Custom", "custom")]],
                    value="7d", inline=True, className="segmented",
                ),
                dcc.DatePickerRange(
                    id="dates",
                    display_format="DD MMM YYYY",
                    start_date=(today - timedelta(days=7)).isoformat(),
                    end_date=today.isoformat(),
                    max_date_allowed=today.isoformat(),
                    minimum_nights=0,
                    first_day_of_week=1,
                ),
                html.Div(id="coverage", className="muted small"),
            ], className="control wide"),

            html.Div([
                html.Label("Parameter"),
                dcc.Dropdown(
                    id="param",
                    options=[{"label": f"{v['label']} ({v['unit']})",
                              "value": k} for k, v in METRICS.items()],
                    value="pm25", clearable=False,
                ),
            ], className="control"),

            html.Div([
                html.Label("Detail"),
                dcc.RadioItems(
                    id="resolution",
                    options=[{"label": l, "value": v} for l, v in [
                        ("Auto", "auto"), ("5 min", "raw"),
                        ("Hourly", "hour"), ("Daily", "day")]],
                    value="auto", inline=True, className="segmented",
                ),
            ], className="control"),
        ], className="controls card"),

        html.Div(id="note", className="note"),

        html.H2("Latest readings"),
        html.Div(id="cards", className="cards"),

        html.H2("Compare monitors"),
        dcc.Loading(html.Div(id="charts"), type="dot", color=PALETTE[0]),

        html.H2("All parameters"),
        dcc.Loading(html.Div(id="small-multiples"), type="dot",
                    color=PALETTE[0]),

        html.H2("Summary"),
        dcc.Loading(html.Div(id="summary"), type="dot", color=PALETTE[0]),

        html.H2("Data"),
        html.Div([
            html.Button("Download CSV", id="dl-csv", className="btn"),
            html.Button("Download Excel", id="dl-xlsx", className="btn"),
            dcc.Download(id="download"),
        ], className="actions"),
        dcc.Loading(html.Div(id="data-table"), type="dot",
                    color=PALETTE[0]),

        html.Footer(
            "Data: AirGradient. PM values are AirGradient's corrected "
            "readings. Air-quality categories use US EPA PM2.5 "
            "breakpoints.", className="muted small footer"),
    ], className="page")


app.layout = serve_layout


# ============================================================
# 17. CALLBACKS
# ============================================================

@app.callback(
    Output("quick", "value"),
    Output("dates", "start_date"),
    Output("dates", "end_date"),
    Input("quick", "value"),
    Input("dates", "start_date"),
    Input("dates", "end_date"),
)
def sync_range(quick, start_date, end_date):
    """Quick ranges fill in the date picker; editing the dates = Custom."""
    if ctx.triggered_id == "dates":
        return "custom", no_update, no_update
    if quick == "custom":
        return no_update, no_update, no_update
    start, end = selected_range(quick, start_date, end_date)
    end = min(end, datetime.now(timezone.utc))
    return (no_update, (start + OFFSET).date().isoformat(),
            (end + OFFSET).date().isoformat())


@app.callback(
    Output("status", "children"),
    Output("coverage", "children"),
    Output("dates", "min_date_allowed"),
    Output("dates", "max_date_allowed"),
    Output("monitors", "options"),
    Input("tick", "n_intervals"),
)
def update_status(_):
    names = monitor_names()
    options = monitor_options(names)
    cov = coverage()
    progress = backfill_progress()
    status = read_status()
    parts = []
    if status is None or \
            datetime.now(timezone.utc) - status["heartbeat"] > COLLECTOR_STALE:
        parts.append(html.Span("Live updates stopped: collector not "
                               "running", className="pill offline"))
    elif status["last_error"]:
        parts.append(html.Span("Live updates paused: cannot reach "
                               "AirGradient", className="pill offline"))
    elif status["last_poll"]:
        stamp = (status["last_poll"] + OFFSET).strftime("%H:%M")
        parts.append(html.Span(f"Live · updated {stamp} {TZ_LABEL}",
                               className="pill live"))
    if progress < 1:
        parts.append(html.Span(f"Loading history… {progress:.0%}",
                               className="pill loading"))

    today = local_now().date().isoformat()
    if cov.empty:
        return parts, "No data stored yet.", None, today, options
    first = pd.to_datetime(cov["first"]).min()
    text = (f"Data available from {first:%d %b %Y}"
            + ("" if progress >= 1 else " (still loading older data)"))
    return parts, text, first.date().isoformat(), today, options


@app.callback(
    Output("note", "children"),
    Output("cards", "children"),
    Output("charts", "children"),
    Output("small-multiples", "children"),
    Output("summary", "children"),
    Output("data-table", "children"),
    Input("monitors", "value"),
    Input("quick", "value"),
    Input("dates", "start_date"),
    Input("dates", "end_date"),
    Input("param", "value"),
    Input("resolution", "value"),
    Input("tick", "n_intervals"),
)
def update_page(monitors, quick, start_date, end_date, col, res_choice, _):
    names = monitor_names()
    monitors = ids_from_keys(monitors)

    if not monitors:
        msg = html.P("Select at least one monitor.", className="muted")
        return None, msg, msg, None, None, None

    # A tick only matters when the range runs up to now.
    if ctx.triggered_id == "tick" and quick == "custom" and \
            end_date and end_date[:10] < local_now().date().isoformat():
        return (no_update,) * 6

    start, end = selected_range(quick, start_date, end_date)
    span = end - start
    resolution, note = choose_resolution(res_choice, span)
    info = METRICS[col]
    uirev = f"{col}-{quick}-{start_date}-{end_date}-{resolution}"

    latest = load_latest([m for m in monitors if m != SEPA_ID])
    cards = [sepa_card(*load_sepa_latest()) if m == SEPA_ID
             else monitor_card(m, names, latest) for m in monitors]

    series = load_series(monitors, start, end, resolution)
    hourly = series if resolution == "hour" else \
        load_series(monitors, start, end, "hour", cols=[col])

    period = "hour" if span <= timedelta(days=2) else \
        "day" if span <= timedelta(days=62) else "month"
    period_df = hourly if period == "hour" else \
        load_series(monitors, start, end, period, cols=[col])

    summary = load_summary(monitors, start, end)
    hour_of_day = load_hour_of_day(monitors, start, end, col)

    label = info["label"]
    charts = html.Div([
        card(f"{label} over time",
             dcc.Graph(figure=fig_over_time(series, col, monitors, names,
                                            resolution, uirev=uirev),
                       config={"displaylogo": False}),
             subtitle=f"{RES_LABEL[resolution].capitalize()} · drag on the "
                      f"chart or the slider below it to zoom in"),
        html.Div([
            card(f"Average {label}",
                 dcc.Graph(figure=fig_average_bars(summary, col, monitors,
                                                   names),
                           config={"displayModeBar": False}),
                 subtitle="Whole selected range · hover for lowest, "
                          "highest and reading count"),
            card(f"{label} by hour of day",
                 dcc.Graph(figure=fig_hour_of_day(hour_of_day, col,
                                                  monitors, names),
                           config={"displayModeBar": False}),
                 subtitle="Average for each hour across the range"),
        ], className="grid-2"),
        card(f"{RES_LABEL[period].capitalize().replace('averages', 'average')}"
             f" {label}",
             dcc.Graph(figure=fig_period_bars(period_df, col, monitors,
                                              names, period),
                       config={"displaylogo": False}),
             subtitle=f"Monitors side by side for each {period}"),
        card(f"How closely the monitors agree on {label}",
             dcc.Graph(figure=fig_correlation(hourly, col, monitors, names),
                       config={"displayModeBar": False}),
             subtitle="Correlation of hourly averages: 1 = rise and fall "
                      "together, 0 = unrelated"),
    ])

    small = html.Div([
        legend_row(monitors, names),
        html.Div([
            card(f"{v['label']} ({v['unit']})",
                 dcc.Graph(
                     figure=fig_over_time(series, c, monitors, names,
                                          resolution, height=240,
                                          legend=False, slider=False,
                                          uirev=uirev),
                     config={"displayModeBar": False}))
            for c, v in METRICS.items()
        ], className="grid-small"),
    ])

    stats = []
    for m in monitors:
        row = summary[summary["location_id"] == m]
        if row.empty:
            continue
        row = row.iloc[0]
        for c, v in METRICS.items():
            if not row[f"{c}_n"]:
                continue
            stats.append({
                "Monitor": names[m], "Parameter": v["label"],
                "Unit": v["unit"],
                "Average": round(row[f"{c}_avg"], v["dp"]),
                "Lowest": round(row[f"{c}_min"], v["dp"]),
                "Highest": round(row[f"{c}_max"], v["dp"]),
                "Readings": int(row[f"{c}_n"]),
            })
    summary_table = card(
        "Statistics for the selected range",
        table(pd.DataFrame(stats), page_size=14),
        subtitle="Sort or filter any column",
    )

    data = to_export_frame(series, names, resolution)
    shown = data.iloc[::-1].head(2000)
    data_card = card(
        "Readings",
        table(shown, page_size=20),
        subtitle=(f"{RES_LABEL[resolution].capitalize()}, newest first"
                  + (f" · showing the latest 2,000 of {len(data):,} rows; "
                     "download for all of them" if len(data) > 2000 else "")),
    )

    note_box = html.Div(note, className="note-box") if note else None
    return note_box, cards, charts, small, summary_table, data_card


def to_export_frame(series, names, resolution):
    if series.empty:
        return pd.DataFrame()
    out = series.copy()
    out.insert(0, "Monitor", out["location_id"].map(names))
    time_fmt = {"raw": "%Y-%m-%d %H:%M", "hour": "%Y-%m-%d %H:00",
                "day": "%Y-%m-%d", "month": "%Y-%m"}[resolution]
    out[f"Time ({TZ_LABEL})"] = out["t"].dt.strftime(time_fmt)
    out = out.drop(columns=["location_id", "t"])
    rename = {c: f"{v['label']} ({v['unit']})" for c, v in METRICS.items()}
    for c, v in METRICS.items():
        out[c] = out[c].round(v["dp"])
    if "readings" in out:
        out = out.rename(columns={"readings": "Readings averaged"})
    cols = ["Monitor", f"Time ({TZ_LABEL})", *COLS] + \
        (["Readings averaged"] if "Readings averaged" in out else [])
    return out[cols].rename(columns=rename)


@app.callback(
    Output("download", "data"),
    Input("dl-csv", "n_clicks"),
    Input("dl-xlsx", "n_clicks"),
    State("monitors", "value"),
    State("quick", "value"),
    State("dates", "start_date"),
    State("dates", "end_date"),
    State("resolution", "value"),
    prevent_initial_call=True,
)
def download(_csv, _xlsx, monitors, quick, start_date, end_date, res_choice):
    names = monitor_names()
    monitors = ids_from_keys(monitors)
    if not monitors:
        return no_update
    start, end = selected_range(quick, start_date, end_date)
    resolution, _ = choose_resolution(res_choice, end - start)
    data = to_export_frame(load_series(monitors, start, end, resolution),
                           names, resolution)
    if data.empty:
        return no_update
    stem = (f"air_quality_{(start + OFFSET):%Y%m%d}-"
            f"{(min(end, datetime.now(timezone.utc)) + OFFSET):%Y%m%d}")

    if ctx.triggered_id == "dl-csv":
        # utf-8-sig so Excel shows µ, ² and ₂ correctly.
        return dcc.send_bytes(
            lambda buffer: buffer.write(
                data.to_csv(index=False).encode("utf-8-sig")),
            f"{stem}.csv",
        )

    summary = load_summary(monitors, start, end)
    stats = []
    for row in summary.itertuples(index=False):
        row = row._asdict()
        for c, v in METRICS.items():
            stats.append({
                "Monitor": names[row["location_id"]],
                "Parameter": v["label"], "Unit": v["unit"],
                "Average": row[f"{c}_avg"], "Lowest": row[f"{c}_min"],
                "Highest": row[f"{c}_max"], "Readings": row[f"{c}_n"],
            })

    def write(buffer):
        with pd.ExcelWriter(buffer, engine="openpyxl") as writer:
            data.to_excel(writer, sheet_name="Readings", index=False)
            pd.DataFrame(stats).to_excel(writer, sheet_name="Summary",
                                         index=False)

    return dcc.send_bytes(write, f"{stem}.xlsx")




def import_sepa_history(paths):
    """Load SEPA websocket messages saved by the old collector script
    (raw_messages*.jsonl, one {"received_at": ..., "data": {...}} per line).

    Safe to run more than once: rows are keyed by site, pollutant and
    minute. Stored the same way the collector stores them (site
    SEPA_SITE_ID only, demo messages skipped, last value per minute kept).
    """
    init_database()
    for path in paths:
        written = skipped = bad = 0
        # One transaction for the whole file: committing every row is slow.
        with open(path, encoding="utf-8") as f,                 closing(connect()) as con, con:
            for line in f:
                try:
                    message = json.loads(line)
                    received = datetime.fromisoformat(message["received_at"])
                    if save_sepa_message(message["data"], received, con):
                        written += 1
                    else:
                        skipped += 1
                except (ValueError, KeyError, TypeError, AttributeError):
                    bad += 1
        print(f"{path}: {written:,} rows written, {skipped:,} skipped "
              f"(other site, demo, or no change), {bad:,} unreadable lines")


# ============================================================
# 18. START
# ============================================================

RUN_COLLECTOR = os.getenv("RUN_COLLECTOR", "1").strip() != "0"


def main(args):
    if args[:1] == ["--import-sepa"]:
        if len(args) < 2:
            raise SystemExit("usage: python app.py --import-sepa FILE [...]")
        import_sepa_history(args[1:])
    elif args[:1] == ["--collector-only"]:
        if not API_TOKEN:
            raise SystemExit("AIRGRADIENT_API_TOKEN is missing from .env")
        if not start_collector(block=True):
            raise SystemExit("Another collector is already running for "
                             "this database.")
    elif args:
        raise SystemExit(__doc__)
    else:
        # The website, with the collector in background threads of this
        # same process (one terminal for everything).
        if RUN_COLLECTOR:
            start_collector()
        app.run(host="127.0.0.1", port=int(os.getenv("PORT", "8050")),
                debug=False)


if __name__ == "__main__":
    main(sys.argv[1:])
elif RUN_COLLECTOR:
    # Imported by a web server such as gunicorn (app:server): collect in
    # this process too. The lock file lets only one process collect,
    # however many workers start.
    start_collector()
