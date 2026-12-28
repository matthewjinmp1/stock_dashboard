"""Paths and settings. Every one can be overridden with an environment variable."""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PUBLIC_DIR = ROOT / "public"

HOST = "127.0.0.1"
PORT = int(os.environ.get("PORT", "3000"))
CACHE_DB = Path(os.environ.get("CACHE_DB_FILE", ROOT / "cache.db"))
# The AI Stock Scorer refreshes its company list every weekday; the copy here (August 2026) is the fallback.
_SCORER_LIST = ROOT.parent / "ai_stock_scorer" / "companies.db"
COMPANIES_DB = Path(os.environ.get("COMPANIES_DB_FILE", _SCORER_LIST if _SCORER_LIST.exists() else ROOT / "companies.db"))
UI_PREFS = Path(os.environ.get("UI_PREFS_FILE", ROOT / "ui_prefs.json"))

# Dataroma's superinvestor card is off unless asked for: it is one more site to contact per stock.
ENABLE_DATAROMA = os.environ.get("ENABLE_DATAROMA_FETCHES", "0") == "1"

# Saved copies from an older version are fetched again. Raise it when the payload changes shape.
PAYLOAD_VERSION = 46
# A saved copy is good for the day. One with parts missing is only reused this long.
INCOMPLETE_TTL_SECONDS = 900
# The Refresh button contacts Yahoo at most this often for one stock.
REFRESH_COOLDOWN_SECONDS = 60

BROWSER_USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)
