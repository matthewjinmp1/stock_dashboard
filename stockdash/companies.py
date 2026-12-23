"""Company names and logos from the local companies.db. No web requests."""
import sqlite3
from functools import lru_cache
from urllib.parse import urlparse

from . import config

LOGO_HOST = "companiesmarketcap.com"
# Share classes the list has under their other ticker.
SAME_COMPANY = {"GOOGL": "GOOG"}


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


@lru_cache(maxsize=4096)
def logo_url(ticker):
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
    return [company for rank, company in sorted((s for s in scored if s[0] is not None), key=lambda s: s[0])[:limit]]


def named(tickers):
    """The same details for a list of tickers, for the starred and recent lists."""
    known = {company["ticker"]: company for company in _all_companies()}
    result = []
    for ticker in tickers:
        found = known.get(ticker) or known.get(SAME_COMPANY.get(ticker)) or {"name": "", "logo": ""}
        result.append({**found, "ticker": ticker})
    return result
