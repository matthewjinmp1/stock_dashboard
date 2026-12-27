"""One stock's payload: today's saved copy if there is one, otherwise fresh from Yahoo."""
import threading
from collections import defaultdict
from datetime import date, datetime

from . import cache, companies, config, dataroma, fixture, metrics, statements, yahoo

_locks = defaultdict(threading.Lock)


def build_payload(data, superinvestors=None):
    """Everything the page shows for one stock, from what Yahoo sent."""
    income, balance, cash_flow = metrics.build_statements(data)
    numbers, basis, label = metrics.build_metrics(data, balance)
    info = data.info
    return {
        "ticker": data.ticker,
        "payloadVersion": config.PAYLOAD_VERSION,
        "companyName": info.get("longName") or info.get("shortName") or data.ticker,
        "companyDescription": str(info.get("longBusinessSummary") or "").strip(),
        "sector": info.get("sector") or "",
        "industry": info.get("industry") or "",
        "website": info.get("website") or "",
        "financialCurrency": data.financial_currency,
        "usdFxRate": data.financial_fx,
        "valuationBasis": basis,
        "valuationLabel": label,
        "recommendations": metrics.recommendations(data.recommendations),
        "recommendationMean": metrics.number(info.get("recommendationMean")),
        "metrics": numbers,
        "incomeStatement": {span: statements.present(income[span]) for span in income},
        "balanceStatement": {span: statements.present(balance[span]) for span in balance},
        "cashFlowStatement": {span: statements.present(cash_flow[span]) for span in cash_flow},
        "dataroma": superinvestors,
        "dataDate": date.today().isoformat(),
        "pulledAt": datetime.now().isoformat(timespec="seconds"),
        "fetchCount": data.requests,
        "fetchTiming": data.timing,
    }


def is_complete(payload):
    """Whether Yahoo sent every part. It sometimes leaves a statement or the profile blank."""
    return bool(
        not metrics.is_missing(payload["metrics"].get("marketCap"))
        and all(payload[name]["annual"]["rows"] for name in ("incomeStatement", "balanceStatement", "cashFlowStatement"))
    )


def age_seconds(payload):
    return (datetime.now() - datetime.fromisoformat(payload["pulledAt"])).total_seconds()


def is_reusable(payload):
    if not payload or payload.get("payloadVersion") != config.PAYLOAD_VERSION:
        return False
    if payload.get("dataDate") != date.today().isoformat():
        return False
    return is_complete(payload) or age_seconds(payload) < config.INCOMPLETE_TTL_SECONDS


def _saved_copy(payload, error=None):
    copy = {**payload, "companyLogo": companies.logo_url(payload["ticker"]), "fetchCount": 0,
            "fetchTiming": {"source": "saved", "totalSeconds": 0, "stages": []}}
    if error:
        copy["refreshError"] = str(error)
    return copy


def _keep_last_quote(payload, previous):
    """Nasdaq has no bid and ask outside trading hours, so the last ones seen stay."""
    before = (previous or {}).get("metrics", {})
    if metrics.is_missing(payload["metrics"]["transactionCost"]) and not metrics.is_missing(before.get("transactionCost")):
        payload["metrics"].update({name: before[name] for name in metrics.QUOTE_METRICS if name in before})


def get_stock(ticker, refresh=False):
    """The payload for a ticker. Raises yahoo.YahooError when there is nothing to show."""
    if ticker == fixture.TICKER:
        return build_payload(fixture.stock_data())
    with _locks[ticker]:  # two tabs opening the same stock share one fetch
        saved = cache.load(ticker)
        if is_reusable(saved) and (not refresh or age_seconds(saved) < config.REFRESH_COOLDOWN_SECONDS):
            return _saved_copy(saved)
        try:
            data = yahoo.fetch(ticker, refresh=True) if refresh else yahoo.fetch(ticker)
        except yahoo.YahooError as error:
            if saved and saved.get("payloadVersion") == config.PAYLOAD_VERSION:
                return _saved_copy(saved, error)
            raise
        payload = build_payload(data, dataroma.fetch(ticker) if config.ENABLE_DATAROMA else None)
        _keep_last_quote(payload, saved)
        cache.save(payload)
        return {**payload, "companyLogo": companies.logo_url(ticker)}
