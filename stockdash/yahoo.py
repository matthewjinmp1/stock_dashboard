"""Everything asked of Yahoo Finance for one stock, with timings. It goes through the Stock Data app's
shared store (../stock_data), so a statement another app fetched today isn't asked for again."""
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field

import pandas as pd

from . import config, quotes
from .statements import restore_dropped_lines

sys.path.append(str(config.ROOT.parent / "stock_data"))
try:
    import stockdata
except ImportError:
    stockdata = None

WORKERS = 7
# Statements and estimates are good for the day; the price is not. A profile this old is fine.
PROFILE_SECONDS = 15 * 60

# What to read from the store: name here, name there, name on the page.
FRAMES = [
    ("annual_income", "financials", "Annual income statement"),
    ("ttm_income", "ttm_income_stmt", "Trailing income statement"),
    ("quarterly_income", "quarterly_financials", "Quarterly income statement"),
    ("annual_balance", "balance_sheet", "Annual balance sheet"),
    ("quarterly_balance", "quarterly_balance_sheet", "Quarterly balance sheet"),
    ("annual_cash_flow", "cashflow", "Annual cash flow"),
    ("ttm_cash_flow", "ttm_cash_flow", "Trailing cash flow"),
    ("quarterly_cash_flow", "quarterly_cashflow", "Quarterly cash flow"),
]
ESTIMATES = [
    ("earnings", "earnings_estimate", "Earnings estimates"),
    ("revenue", "revenue_estimate", "Revenue estimates"),
    ("recommendations", "recommendations", "Analyst recommendations"),
]

CURRENCY_BY_SUFFIX = {
    ".HK": "HKD", ".SS": "CNY", ".SZ": "CNY", ".L": "GBP", ".TO": "CAD", ".V": "CAD",
    ".DE": "EUR", ".AS": "EUR", ".PA": "EUR", ".BR": "EUR",
}


class YahooError(Exception):
    """Yahoo did not answer properly. The message is shown on the page."""


class UnknownTicker(YahooError):
    """Yahoo has no such stock."""


@dataclass
class StockData:
    """What Yahoo and Nasdaq sent, before anything is worked out from it."""
    ticker: str
    info: dict
    frames: dict = field(default_factory=dict)
    earnings: object = None
    revenue: object = None
    recommendations: object = None
    quote: dict = None  # bid and ask in the stock's own currency
    financial_currency: str = "USD"
    quote_currency: str = "USD"
    fx_rates: dict = field(default_factory=lambda: {"USD": 1.0})
    requests: int = 0
    timing: dict = field(default_factory=dict)

    @property
    def financial_fx(self):
        return self.fx_rates.get(self.financial_currency, 1.0)

    @property
    def quote_fx(self):
        return self.fx_rates.get(self.quote_currency, 1.0)


def currency_for(ticker, currency):
    """Yahoo sometimes says USD, or nothing, for foreign listings; the ticker's suffix knows better."""
    currency = (currency or "").upper()
    if currency in ("", "USD"):
        for suffix, local in CURRENCY_BY_SUFFIX.items():
            if ticker.upper().endswith(suffix):
                return local
    return currency or "USD"


def is_real_stock(info):
    if not isinstance(info, dict) or str(info.get("quoteType") or "").upper() == "NONE":
        return False
    return any(info.get(key) for key in (
        "longName", "shortName", "marketCap", "currentPrice", "regularMarketPrice",
        "financialCurrency", "currency", "quoteType",
    ))


def estimate_currencies(earnings):
    """Currencies the earnings estimates are in, which can differ from the stock's own."""
    if earnings is None or earnings.empty or "currency" not in earnings.columns:
        return set()
    return {str(value).upper() for value in earnings["currency"].dropna()}


class _Timer:
    def __init__(self):
        self.started = time.perf_counter()
        self.stages = []

    def run(self, label, work):
        """work(), noting how long it took. A failure is recorded and gives None."""
        started, status, result = time.perf_counter(), "ok", None
        try:
            result = work()
        except Exception as error:
            status = "error"
            print(f"{label} failed: {error}")
        self.stages.append({"label": label, "seconds": round(time.perf_counter() - started, 3), "status": status})
        return result

    def summary(self):
        return {
            "source": "fresh",
            "totalSeconds": round(time.perf_counter() - self.started, 3),
            "stages": sorted(self.stages, key=lambda stage: -stage["seconds"]),
        }


def fetch(ticker, refresh=False):
    """Ask Yahoo for one stock: about a dozen requests, seven at a time, less what the shared store
    already has from today. `refresh` asks for all of it again."""
    if stockdata is None:
        raise YahooError("The Stock Data app's folder is missing.")
    timer = _Timer()
    # One shared Ticker reuses the same session and cookies; a dozen fresh handshakes at once
    # make Yahoo throttle and return blanks. The profile has its own so it is never held up.
    now = time.time()
    stock = stockdata.Ticker(ticker, now if refresh else None)
    price_stock = stockdata.Ticker(ticker, now if refresh else now - PROFILE_SECONDS)
    rate_stocks = []

    def fx_rate(currency):
        rate_stocks.append(stockdata.Ticker(f"{currency}USD=X"))
        return float(rate_stocks[-1].fast_info.last_price)

    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        quote = pool.submit(timer.run, "Nasdaq bid and ask", lambda: quotes.nasdaq_quote(ticker))
        profile = pool.submit(timer.run, "Price and profile", lambda: price_stock.info)
        reading = {
            name: pool.submit(timer.run, label, lambda attribute=attribute: getattr(stock, attribute))
            for name, attribute, label in FRAMES + ESTIMATES
        }
        requests = len(reading) + 2

        info = profile.result()
        if not is_real_stock(info):
            for future in reading.values():
                future.cancel()
            if info is None:
                raise YahooError(f"Yahoo did not answer for {ticker}. Try again in a minute.")
            raise UnknownTicker(f"Yahoo has no stock called {ticker}.")

        data = StockData(
            ticker=ticker,
            info=info,
            frames={name: restore_dropped_lines(_frame(reading[name].result())) if name.endswith("income")
                    else _frame(reading[name].result()) for name, _, _ in FRAMES},
            earnings=_frame(reading["earnings"].result()),
            revenue=_frame(reading["revenue"].result()),
            recommendations=_frame(reading["recommendations"].result()),
            quote=quote.result(),
            financial_currency=currency_for(ticker, info.get("financialCurrency") or info.get("currency")),
            quote_currency=currency_for(ticker, info.get("currency")),
        )
        currencies = {data.financial_currency, data.quote_currency} | estimate_currencies(data.earnings)
        rates = {currency: pool.submit(timer.run, f"{currency} to USD", lambda currency=currency: fx_rate(currency))
                 for currency in currencies - {"USD"}}
        for currency, future in rates.items():
            rate = future.result()
            if not rate:
                raise YahooError(f"Yahoo did not give a {currency} exchange rate, so {ticker} can't be shown in dollars.")
            data.fx_rates[currency] = rate
        data.requests = requests + len(rates) - sum(asked.reused for asked in (stock, price_stock, *rate_stocks))
    data.timing = timer.summary()
    return data


def _frame(value):
    return value if isinstance(value, pd.DataFrame) else None
