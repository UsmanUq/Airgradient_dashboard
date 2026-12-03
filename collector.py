"""
AirGradient collector: the only part of the project that talks to the
AirGradient API and the SEPA websocket, and writes to the database.

Normally the website starts it inside its own process (one terminal:
`python app.py`). It can also run as a separate process, with the website
started with RUN_COLLECTOR=0:

    python collector.py

A lock file next to the database makes sure only one collector runs per
database, however many processes try.

It stores the latest reading of every monitor every REFRESH_SECONDS, and
in the background downloads each monitor's history (10 days per request,
newest first), filling in anything missed while it was not running.

It also listens to the SEPA station's live websocket. That feed has no
history: readings sent while the collector is not running are lost.
Run exactly one collector per database.
"""

import os
import json
import time
import logging
import threading
from contextlib import closing
from datetime import datetime, timezone, timedelta

import certifi
import requests
import websocket

from core import (
    MONITOR_IDS, REFRESH_SECONDS, HISTORY_START, METRICS, COLS,
    SEPA_ENABLED, SEPA_WS_URL, SEPA_SITE_ID, DB_PATH,
    connect, init_database, query, utc_str, parse_utc, save_rows,
    write_status,
)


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
# AIRGRADIENT API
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
# LIVE READINGS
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
# HISTORY BACKFILL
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
# SEPA STATION (live websocket)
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
# START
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
    and this returns at once. block=True (python collector.py): the live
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


def main():
    if not API_TOKEN:
        raise SystemExit("AIRGRADIENT_API_TOKEN is missing from .env")
    if not start_collector(block=True):
        raise SystemExit("Another collector is already running for this "
                         "database (the website may be running one).")


if __name__ == "__main__":
    main()
