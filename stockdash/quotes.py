"""Bid and ask from Nasdaq's public quote, used for the estimated cost of one trade."""
import json
import threading
import urllib.request

from .config import BROWSER_USER_AGENT

try:
    from curl_cffi import requests as curl_requests
except ImportError:
    curl_requests = None

SESSION = curl_requests.Session(impersonate="chrome") if curl_requests else None
SESSION_LOCK = threading.Lock()
TIMEOUT_SECONDS = 4


def is_plain_symbol(symbol):
    """Letters, digits, dots and dashes only, so a ticker is safe to put in a web address."""
    return bool(symbol) and all(char.isalnum() or char in ".-" for char in symbol)


def parse_price(value):
    try:
        return float(str(value or 0).replace("$", "").replace(",", "").strip())
    except ValueError:
        return 0.0


def trading_cost(bid, ask):
    """{"bid", "ask", "spread", "cost"} where cost is half the spread over the midpoint, or None."""
    bid, ask = parse_price(bid), parse_price(ask)
    if bid <= 0 or ask <= bid:
        return None
    return {"bid": bid, "ask": ask, "spread": ask - bid, "cost": (ask - bid) / 2 / ((bid + ask) / 2)}


def convert(quote, fx):
    if not quote:
        return None
    return {**{key: quote[key] * fx for key in ("bid", "ask", "spread")}, "cost": quote["cost"]}


def _read_json(url, headers):
    if SESSION:
        try:
            with SESSION_LOCK:
                response = SESSION.get(url, headers=headers, timeout=TIMEOUT_SECONDS)
            response.raise_for_status()
            return response.json()
        except Exception:
            pass  # fall through to a plain request
    with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=TIMEOUT_SECONDS) as response:
        return json.loads(response.read().decode("utf-8", "replace"))


def nasdaq_quote(ticker):
    """The current bid and ask, or None. Never raises: the page works without it."""
    if not is_plain_symbol(ticker):
        return None
    try:
        payload = _read_json(f"https://api.nasdaq.com/api/quote/{ticker}/info?assetclass=stocks", {
            "User-Agent": BROWSER_USER_AGENT,
            "Accept": "application/json, text/plain, */*",
            "Origin": "https://www.nasdaq.com",
            "Referer": f"https://www.nasdaq.com/market-activity/stocks/{ticker.lower()}",
        })
        quote = (payload.get("data") or {}).get("primaryData") or {}
        return trading_cost(quote.get("bidPrice"), quote.get("askPrice"))
    except Exception:
        return None
