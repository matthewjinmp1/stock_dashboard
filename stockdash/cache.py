"""The last payload for each stock, one row per ticker in a small SQLite file."""
import json
import sqlite3
from contextlib import closing
from datetime import datetime

from . import config

TABLE = """
CREATE TABLE IF NOT EXISTS ticker_cache (
    ticker TEXT PRIMARY KEY,
    data_date TEXT NOT NULL,
    pulled_at TEXT,
    payload_version INTEGER,
    payload_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
)
"""


def _connect():
    connection = sqlite3.connect(config.CACHE_DB, timeout=10)
    connection.execute(TABLE)
    return connection


def load(ticker):
    """The saved payload for a ticker, or None."""
    try:
        with closing(_connect()) as connection:
            row = connection.execute("SELECT payload_json FROM ticker_cache WHERE ticker = ?", (ticker,)).fetchone()
        payload = json.loads(row[0]) if row else None
        return payload if isinstance(payload, dict) else None
    except (sqlite3.Error, ValueError) as error:
        print(f"Could not read the saved copy of {ticker}: {error}")
        return None


def save(payload):
    try:
        with closing(_connect()) as connection, connection:
            connection.execute("INSERT OR REPLACE INTO ticker_cache VALUES (?, ?, ?, ?, ?, ?)", (
                payload["ticker"], payload["dataDate"], payload["pulledAt"], payload["payloadVersion"],
                json.dumps(payload), datetime.now().isoformat(),
            ))
    except sqlite3.Error as error:
        print(f"Could not save {payload['ticker']}: {error}")
