# AirGradient Outdoor Air Quality Dashboard

A Dash website that shows live and historical readings from several
AirGradient outdoor monitors, and compares them side by side.

## Features

- Pick which monitors to show, and any date range that has data
  (quick ranges: 24 h, 7 days, 30 days, 90 days, 1 year, all).
- Latest reading per monitor, with its US EPA PM2.5 category and an
  online/offline badge, plus a card for the Sindh EPA (SEPA) reference
  station.
- Charts for PM2.5, PM10, CO₂, temperature, humidity, TVOC and NOx:
  - line chart over time, with a zoom slider
  - average per monitor (bar chart)
  - hourly / daily / monthly averages, monitors side by side (bar chart,
    with the WHO 24-hour guideline for PM2.5 and PM10)
  - average by hour of day
  - how closely the monitors agree (correlation heatmap)
- Summary statistics table, readings table, and CSV / Excel downloads.

## How the data flows

```
monitors ──► AirGradient cloud (REST API) ──┐
                                            ├─► collector ──► SQLite file ──► website
SEPA station ──► aqsindh.com (websocket) ───┘
```

**One terminal runs everything:** `python app.py` serves the website and
starts the collector in background threads of the same process.

- **`collector.py`** is the only code that talks to AirGradient and SEPA.
  The website starts it; it can also run as its own process (see
  [Running the collector separately](#running-the-collector-separately)).
  Every
  `REFRESH_SECONDS` it fetches the latest reading of every monitor. On
  start-up it downloads each monitor's history (10 days per request, newest
  first) and fills in anything missed while it was off. Progress is saved,
  so restarts continue where they stopped. It also scans the last 30 days for
  holes in the stored data at start-up, and the last 2 days every 6 hours,
  and fetches whatever AirGradient has for them.
- **Only one collector per database.** A lock file next to the database
  (`airgradient.sqlite.collector.lock`) lets just one process collect; any
  other process that tries (a second gunicorn worker, a stray
  `python collector.py`) logs that and serves the site only. The operating
  system frees the lock when that process exits, even after a crash.
- **`app.py`** is the website. Its pages only read the database. The
  header shows "collector not running" if collection has stopped.
- **`core.py`** holds what both share: settings, the parameter list
  (`METRICS`) and the database code.

Readings are stored in a local SQLite database (`data/airgradient.sqlite`,
table `measurements`, one row per monitor per reading).

### The SEPA station

The collector also keeps a connection open to SEPA's live websocket
(`SEPA_WS_URL`) and stores what it pushes in `sepa_readings` (one row per
pollutant per minute) and `sepa_aqi` (SEPA's own AQI, one row per minute).
Differences from the AirGradient monitors:

- **No history.** The websocket only sends live values, so anything sent
  while the collector is not running is lost. It cannot be backfilled.
- **Reconnects itself.** Pings every 30 s detect a dead link; a link that is
  open but silent for 5 minutes is dropped; reconnects back off from 5 s up
  to 5 minutes so SEPA's server is not hammered.
- **Demo messages** (`demo_mode: true`) are ignored.
- **Units are inferred.** The feed labels every value `conc_ppb`. The card
  shows PM in µg/m³, NO₂ / SO₂ / O₃ in ppb, CO in ppm, temperature in °C,
  humidity in %, wind in m/s and degrees, based on the values and SEPA's
  AQI sub-indices. Confirm with SEPA before publishing numbers.
- **Two AQI figures.** The card's coloured category is the US EPA category
  of the current PM2.5 value, like the other cards. "SEPA's own AQI" is
  what SEPA publishes, which appears to use averaged values, so the two
  can differ.
- The website refreshes every `REFRESH_SECONDS`, so the card is at most
  that old even though SEPA pushes every few seconds.
- **In the charts** the station is one more monitor ("SEPA station" in the
  monitor list), shown as 5-minute averages to match the monitors'
  5-minute readings. It appears in PM2.5, PM10, temperature and humidity;
  it has no CO₂, TVOC or NOx index. Only site `SEPA_SITE_ID` is used.
- **Loading older SEPA data.** Messages saved by the old collector script
  (`raw_messages*.jsonl`) can be loaded once; running it again is harmless:

  ```bash
  python import_sepa_history.py ../scripts/raw_messages.jsonl ../scripts/raw_messages_collector.jsonl
  ```

| File | What to edit there |
|---|---|
| `app.py` | page layout, cards (`reading_card`, `monitor_card`, `sepa_card`), charts, callbacks |
| `assets/style.css` | colours, spacing, card styling |
| `core.py` | parameters shown (`METRICS`), SEPA settings, database schema |
| `collector.py` | how data is fetched from AirGradient and SEPA |
| `import_sepa_history.py` | one-off: load old SEPA message logs |

## Setup

Requires Python 3.10+.

```bash
pip install -r requirements.txt
cp .env.example .env        # Windows PowerShell: Copy-Item .env.example .env
```

Edit `.env` and set your own `AIRGRADIENT_API_TOKEN` and `MONITOR_IDS`
(the location IDs of your monitors). Then run, in one terminal:

```bash
python app.py
```

and open http://localhost:8050. Keep it running: while it is stopped no
data is collected, and SEPA readings from that time are lost for good.

### Running the collector separately

If you are allowed two processes, the website can be restarted without
interrupting collection:

```bash
python collector.py                 # terminal 1: collects
RUN_COLLECTOR=0 python app.py       # terminal 2: site only
```

(PowerShell: `$env:RUN_COLLECTOR="0"; python app.py`.)

## How the API key is protected

- **Server-side only.** The AirGradient token is read from the server's
  environment (`AIRGRADIENT_API_TOKEN`) and used only by `collector.py`,
  on the server. The browser never talks to
  AirGradient: it calls this app's own Dash callback endpoint
  (`/_dash-update-component`), which reads from the local database.
- **Nothing secret is sent to the browser.** The page, its layout and all
  callback responses contain neither the token nor the monitors' location
  IDs. The browser refers to monitors by neutral keys (`m1`, `m2`, …) that
  the server maps back to IDs.
- **Not in logs.** AirGradient only accepts the token as a `?token=` URL
  parameter, so error messages are reduced to the error type / HTTP status
  and the HTTP library's URL logging is switched off.
- **Not in git.** `.env` and `data/` are in `.gitignore`. Only
  `.env.example`, with placeholder values, is committed. Never put the real
  token in code, the README or any `NEXT_PUBLIC_*` / `VITE_*`-style public
  variable.
- **If the token leaks** (screenshot, chat, commit): create a new one in the
  AirGradient dashboard and update `.env` / your host's settings. Deleting a
  committed file does not remove it from git history.

## Deploying to a host

Do not upload `.env`. Set the same variables in the host's
environment-variable settings instead (e.g. Render → *Environment*,
Railway → *Variables*, Azure App Service → *Configuration*):

| Variable | Needed by | Secret? |
|---|---|---|
| `AIRGRADIENT_API_TOKEN` | collector | **yes** |
| `RUN_COLLECTOR` (`0` = site only) | website | no |
| `MONITOR_IDS` | both | yes (keep private) |
| `DATABASE_PATH`, `REFRESH_SECONDS`, `HISTORY_START` | both | no |
| `DISPLAY_UTC_OFFSET_HOURS`, `DISPLAY_TZ_LABEL` | website | no |
| `SEPA_WS_URL` | collector (website: on/off) | no |
| `SEPA_SITE_ID`, `SEPA_SITE_NAME` | website | no |

One service runs everything. On Linux:

```bash
gunicorn app:server --workers 2 --threads 4 --bind 0.0.0.0:$PORT
```

or on Windows, or anywhere for a quick start, `python app.py` (set
`PORT`; it listens on 127.0.0.1, so put a reverse proxy in front).

- Several gunicorn workers are fine: the lock file lets only one of them
  collect. Do not use gunicorn's `--preload`: threads started in the
  master process do not survive into the workers.
- If two services are allowed, run `python collector.py` as one and the
  website with `RUN_COLLECTOR=0` as the other, both pointing at the same
  `DATABASE_PATH`.
- Point `DATABASE_PATH` at a **persistent local disk** (for example
  `/var/data/airgradient.sqlite`), never a network share. Many hosts wipe
  the normal file system on every deploy, which would make the collector
  re-download all history.
