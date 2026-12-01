"""
One-off: load SEPA websocket messages saved by the old collector script
(raw_messages*.jsonl, one {"received_at": ..., "data": {...}} per line)
into the dashboard database, so the SEPA station has history from before
collector.py started listening.

    python import_sepa_history.py path/to/raw_messages.jsonl [more.jsonl ...]

Safe to run more than once: rows are keyed by site, pollutant and minute,
so importing the same file again changes nothing. Messages are stored the
same way the collector stores them (site SEPA_SITE_ID only, demo messages
skipped, last value per minute kept).
"""

import sys
import json
from contextlib import closing
from datetime import datetime

from core import init_database, connect
from collector import save_sepa_message


def import_file(path):
    written = skipped = bad = 0
    # One transaction for the whole file: committing every row is slow.
    with open(path, encoding="utf-8") as f, closing(connect()) as con, con:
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


def main():
    if len(sys.argv) < 2:
        raise SystemExit(__doc__)
    init_database()
    for path in sys.argv[1:]:
        import_file(path)


if __name__ == "__main__":
    main()
