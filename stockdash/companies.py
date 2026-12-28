"""Company names and logos from the AI Stock Scorer's company list. No web requests."""
import sqlite3
from functools import lru_cache
from urllib.parse import urlparse

from . import config, yahoo

LOGO_HOST = "companiesmarketcap.com"
# Share classes the list has under their other ticker.
SAME_COMPANY = {"GOOGL": "GOOG"}
_list_version = None


def _query(sql, values=()):
    try:
        with sqlite3.connect(f"file:{config.COMPANIES_DB}?mode=ro", uri=True) as connection:
            return connection.execute(sql, values).fetchall()
    except sqlite3.Error:
        return []


def _trusted_logo(url):
    parsed = urlparse(str(url or "").strip())
    host = (parsed.hostname or "").lower()
    trusted = parsed.scheme == "https" and (host == LOGO_HOST or host.endswith("." + LOGO_HOST))
    return parsed.geturl() if trusted else ""


def _notice_new_list():
    """Forget what was read once the list has been refreshed, so new companies appear without a restart."""
    global _list_version
    try:
        version = (str(config.COMPANIES_DB), config.COMPANIES_DB.stat().st_mtime)
    except OSError:
        version = None
    if version != _list_version:
        _list_version = version
        _all_companies.cache_clear()
        _logo_url.cache_clear()


def _other_stock(ticker):
    """A stock or fund the list lacks but the daily numbers have: {"ticker", "name", "logo"} or None."""
    try:
        name = yahoo.stockdata.quotes([ticker], ["name"])[ticker]["name"]
    except (AttributeError, KeyError, sqlite3.Error):
        return None
    return {"ticker": ticker, "name": name or "", "logo": _logo_url(ticker)}


def logo_url(ticker):
    _notice_new_list()
    return _logo_url(ticker)


@lru_cache(maxsize=4096)
def _logo_url(ticker):
    ticker = str(ticker or "").upper().strip()
    dashed = ticker.replace(".", "-")
    for symbol in (ticker, dashed, SAME_COMPANY.get(ticker)):
        for (logo,) in _query("SELECT logo FROM companies WHERE ticker = ?", (symbol,)) if symbol else ():
            if _trusted_logo(logo):
                return _trusted_logo(logo)
    return ""


@lru_cache(maxsize=1)
def _all_companies():
    rows = _query("SELECT ticker, name, logo FROM companies ORDER BY rank")
    return [{"ticker": t, "name": n, "logo": _trusted_logo(logo)} for t, n, logo in rows]


def search(text, limit=8):
    """Companies whose ticker or name starts with the text, best match first, then by size."""
    text = str(text or "").strip().lower()
    if not text:
        return []
    _notice_new_list()

    def score(company):
        ticker, name = company["ticker"].lower(), company["name"].lower()
        if ticker == text:
            return 0
        if name.startswith(text):
            return 1
        if ticker.startswith(text):
            return 2
        return 3 if f" {text}" in name.replace("(", " ") else None

    scored = [(score(company), company) for company in _all_companies()]
    found = [company for rank, company in sorted((s for s in scored if s[0] is not None), key=lambda s: s[0])[:limit]]
    if not found or found[0]["ticker"].lower() != text:
        # The exact ticker always comes first: Enter opens it.
        exact = _other_stock(text.upper())
        found = ([exact] if exact else []) + found
    return found[:limit]


def named(tickers):
    """The same details for a list of tickers, for the starred and recent lists."""
    _notice_new_list()
    known = {company["ticker"]: company for company in _all_companies()}
    result = []
    for ticker in tickers:
        found = known.get(ticker) or known.get(SAME_COMPANY.get(ticker)) or _other_stock(ticker) or {"name": "", "logo": ""}
        result.append({**found, "ticker": ticker})
    return result
