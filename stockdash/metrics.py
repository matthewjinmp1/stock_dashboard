"""The headline numbers, worked out from Yahoo's data. All money is in US dollars.

The page works out the after-tax and forward multiples itself, because they depend on the
assumptions edited there. This gives it everything those need.
"""
import statistics

import pandas as pd

from . import lines, quotes, statements
from .formatters import MISSING, format_kind

# Every metric: name used by the page (and by Sandbox formulas) -> kind of number.
KINDS = {
    "income": "money", "margin": "percent", "grossMargin": "percent", "adj_income": "money",
    "afterTaxAdjIncome": "money", "capex": "money", "da": "money", "ev": "money",
    "cy_growth": "percent", "ny_growth": "percent", "cyRevenueBase": "money",
    "gp_3y_growth": "percent", "gp_3y_start": "money", "gp_3y_end": "money",
    "medianTaxRate": "percent", "rndAdjIncome": "percent", "cy_adj_inc": "money", "ny_adj_inc": "money",
    "marketCap": "money", "cash": "money", "totalDebt": "money", "netCash": "money", "derivedEnterpriseValue": "money", "revenue": "money",
    "operating_margin": "percent", "da_minus_capex": "money", "cy_revenue": "money", "ny_revenue": "money",
    "grossPpe": "money", "adjEbitGrossPpe": "percent", "capexAdjIncome": "percent",
    "investmentCapex": "money", "roc": "percent", "netWorkingCapital": "money", "netFixedAssets": "money",
    "receivables": "money", "inventory": "money", "accountsPayable": "money", "shortFloat": "percent",
    "currentPrice": "price", "dividendYield": "percent", "beta": "number", "transactionCost": "basisPoints",
    "bidPrice": "price", "askPrice": "price", "bidAskSpread": "price", "targetMeanPrice": "price",
    "targetLowPrice": "price", "targetHighPrice": "price", "targetMove": "percent",
    "currentYearEps": "number", "nextYearEps": "number", "yearAgoEps": "number", "shares": "shares",
    "currentYearEpsGrowth": "percent", "nextYearEpsGrowth": "percent",
    "lastYearEstimatedNetMargin": "percent", "currentYearEstimatedNetMargin": "percent",
    "nextYearEstimatedNetMargin": "percent", "priceCurrentEps": "ratio", "priceCyEps": "ratio",
    "priceNyEps": "ratio",
}
QUOTE_METRICS = ("transactionCost", "bidPrice", "askPrice", "bidAskSpread")


def ratio(top, bottom):
    return top / bottom if top is not None and bottom else None


def growth(new, old):
    return new / abs(old) - 1 if new and old else None


def number(value):
    """A float, or None for anything that isn't a real number."""
    try:
        value = float(value)
    except (TypeError, ValueError):
        return None
    return value if value == value and abs(value) != float("inf") else None


def median_tax_rate(annual_income):
    """The middle of the yearly tax rates, leaving out loss years, or None without a usable one."""
    if statements.is_empty(annual_income):
        return None

    def yearly(label):
        if label not in annual_income.index:
            return []
        return [number(annual_income.loc[label, c]) for c in statements.history_columns(annual_income)]

    rates = [rate / 100 if rate > 1 else rate for rate in yearly("Tax Rate For Calcs") if rate is not None]
    rates = [rate for rate in rates if 0 <= rate <= 1]
    if not rates:
        years = zip(yearly("Tax Provision"), yearly("Pretax Income"))
        rates = [tax / pretax for tax, pretax in years if tax is not None and pretax and pretax > 0]
        rates = [rate for rate in rates if 0 <= rate <= 1]
    return statements.sane_tax_rate(statistics.median(rates)) if rates else None


def three_year_growth(annual_income):
    """(yearly growth, first value, last value) of gross profit over three years, or of revenue
    for companies without gross profit."""
    if not statements.is_empty(annual_income):
        columns = statements.history_columns(annual_income)
        for label in ("Gross Profit", "Total Revenue"):
            if label not in annual_income.index:
                continue
            points = [(c, float(annual_income.loc[label, c])) for c in columns if pd.notna(annual_income.loc[label, c])]
            if len(points) < 2:
                continue
            (end, last), (start, first) = points[0], points[min(3, len(points) - 1)]
            years = max((end - start).days / 365.25, 1)
            if first and last / abs(first) > 0:
                return (last / abs(first)) ** (1 / years) - 1, first, last
    return None, None, None


def dividend_yield(info):
    rate = number(info.get("dividendRate")) or number(info.get("trailingAnnualDividendRate"))
    price = number(info.get("currentPrice")) or number(info.get("regularMarketPrice"))
    if rate and price:
        return rate / price
    given = number(info.get("dividendYield"))
    if given is None:
        given = number(info.get("trailingAnnualDividendYield"))
    # Yahoo gives 0.87% as either 0.0087 or 0.87.
    return given / 100 if given is not None and given > 0.25 else given


def short_interest(info):
    """Shares sold short as a share of all shares."""
    given = number(info.get("sharesPercentSharesOut"))
    if given and given > 0:
        return given / 100 if given > 1 else given
    short = number(info.get("sharesShort"))
    outstanding = number(info.get("sharesOutstanding")) or number(info.get("impliedSharesOutstanding"))
    return short / outstanding if short and outstanding else None


def market_cap(info):
    given = number(info.get("marketCap"))
    if given:
        return given
    price = number(info.get("currentPrice")) or number(info.get("regularMarketPrice"))
    shares = number(info.get("impliedSharesOutstanding")) or number(info.get("sharesOutstanding"))
    return price * shares if price and shares else 0


def choose_valuation(derived, reported, cap):
    """(value, basis, label): our own enterprise value, else Yahoo's, else the market cap."""
    if derived:
        return derived, "derivedEV", "Derived Enterprise Value"
    if reported:
        return reported, "enterpriseValue", "Current Enterprise Value"
    return cap, "marketCap", "Current Market Cap"


def _estimate(frame, period, column):
    if statements.is_empty(frame) or period not in frame.index or column not in frame.columns:
        return None
    return number(frame.loc[period, column])


def _estimate_fx(data, period):
    """Dollars per unit of the currency this year's earnings estimate is in."""
    frame = data.earnings
    if not statements.is_empty(frame) and period in frame.index and "currency" in frame.columns:
        currency = frame.loc[period, "currency"]
        if pd.notna(currency):
            return data.fx_rates.get(str(currency).upper(), 1.0)
    return data.quote_fx


def traded_shares(info):
    """Shares behind the market cap, in the units the price is quoted for."""
    return number(info.get("impliedSharesOutstanding")) or number(info.get("sharesOutstanding"))


def shares_per_traded(data, balance):
    """How many ordinary shares one traded share stands for (5 for TSM), 1 for most companies.
    Only looked for where the accounts and the price are in different currencies."""
    if data.financial_currency == data.quote_currency:
        return 1
    ordinary = statements.latest_value(balance, ["Ordinary Shares Number", "Shares Issued"])
    multiple = ratio(ordinary, traded_shares(data.info)) or 1
    nearest = round(multiple)
    return nearest if nearest > 1 and abs(multiple / nearest - 1) < 0.1 else 1


def build_statements(data):
    """(income, balance, cash flow), each {"annual", "quarterly"} with the worked-out lines added."""
    frames, fx = data.frames, data.financial_fx
    income = statements.with_ttm_column(frames.get("annual_income"), frames.get("ttm_income"))
    cash_flow = statements.with_ttm_column(frames.get("annual_cash_flow"), frames.get("ttm_cash_flow"))
    result = []
    for annual, quarterly, order, latest in (
        (income, frames.get("quarterly_income"), lines.INCOME, "TTM"),
        (frames.get("annual_balance"), frames.get("quarterly_balance"), lines.BALANCE, "MRQ"),
        (cash_flow, frames.get("quarterly_cash_flow"), lines.CASH_FLOW, "TTM"),
    ):
        result.append({
            "annual": statements.frame_to_statement(annual, order, latest, quarterly, fx=fx),
            "quarterly": statements.frame_to_statement(quarterly, order, limit=statements.QUARTERLY_PERIODS, fx=fx),
        })
    per_traded = shares_per_traded(data, result[1]["annual"])
    for span in ("annual", "quarterly"):
        statements.add_derived_lines(*(statement[span] for statement in result), per_traded)
    return result


def build_metrics(data, balance):
    """({name: {"raw", "display", "kind"}}, valuation basis, valuation label)."""
    info, fx, quote_fx = data.info, data.financial_fx, data.quote_fx
    income = statements.with_ttm_column(data.frames.get("annual_income"), data.frames.get("ttm_income"))
    cash_flow = statements.with_ttm_column(data.frames.get("annual_cash_flow"), data.frames.get("ttm_cash_flow"))

    def ttm(kind, *labels):
        frames = {"income": (data.frames.get("quarterly_income"), income),
                  "cash_flow": (data.frames.get("quarterly_cash_flow"), cash_flow)}
        return statements.ttm_value(*frames[kind], list(labels)) * fx

    def held(*labels):
        """The latest balance sheet value of the first of these lines."""
        return statements.latest_value(balance["annual"], list(labels)) or 0

    def from_info(key, rate):
        return (number(info.get(key)) or 0) * rate

    # The last twelve months
    revenue = ttm("income", "Total Revenue") or from_info("totalRevenue", fx)
    operating_income = ttm("income", "Total Operating Income As Reported", "Operating Income") or from_info("operatingIncome", fx)
    gross_profit = ttm("income", "Gross Profit") or from_info("grossProfits", fx)
    research = ttm("income", "Research And Development")
    capex = abs(ttm("cash_flow", "Capital Expenditure"))
    depreciation = abs(ttm("cash_flow", "Depreciation And Amortization", "Reconciled Depreciation")
                       or ttm("income", "Reconciled Depreciation"))
    spare_depreciation = max(depreciation - capex, 0)
    investment = max(capex - depreciation, 0)
    adjusted = operating_income + spare_depreciation
    margin = ratio(adjusted, revenue)

    # The latest balance sheet
    gross_ppe = held("Gross PP&E") or held("Net PP&E")
    fixed_assets = held("Net PP&E")
    receivables, inventory, payables = held("Accounts Receivable"), held("Inventory"), held("Accounts Payable")
    working_capital = receivables + inventory - payables
    cash = held(*statements.CASH_AND_INVESTMENTS) or held(*statements.CASH_ONLY) + held("Other Short Term Investments")
    debt = held("Total Debt") or held("Current Debt") + held("Long Term Debt")
    net_cash = cash - debt

    # Price
    cap = market_cap(info) * quote_fx
    price = from_info("currentPrice", quote_fx) or from_info("regularMarketPrice", quote_fx)
    reported_ev = max(from_info("enterpriseValue", quote_fx), 0)
    valuation, basis, label = choose_valuation(cap - net_cash if cap else 0, reported_ev, cap)
    target = {name: from_info(f"target{name}Price", quote_fx) or None for name in ("Mean", "Low", "High")}
    quote = data.quote or quotes.trading_cost(info.get("bid"), info.get("ask"))
    quote = quotes.convert(quote, quote_fx) or {}

    # Analysts' estimates: "0y" is the current fiscal year (CY), "+1y" the next one (NY)
    last_annual_revenue = statements.latest_annual(income, ["Total Revenue"]) * fx
    base_revenue = (_estimate(data.revenue, "0y", "yearAgoRevenue") or 0) * fx
    cy_revenue = (_estimate(data.revenue, "0y", "avg") or 0) * fx
    ny_revenue = (_estimate(data.revenue, "+1y", "avg") or 0) * fx
    cy_growth = _estimate(data.revenue, "0y", "growth")
    ny_growth = _estimate(data.revenue, "+1y", "growth")
    cy_growth = growth(cy_revenue, base_revenue or last_annual_revenue) if cy_growth is None else cy_growth
    ny_growth = growth(ny_revenue, cy_revenue) if ny_growth is None else ny_growth

    last_eps_native = _estimate(data.earnings, "0y", "yearAgoEps") or number(info.get("trailingEps")) or 0
    cy_eps_native = _estimate(data.earnings, "0y", "avg") or number(info.get("forwardEps")) or 0
    cy_eps_growth = _estimate(data.earnings, "0y", "growth")
    cy_eps_growth = growth(cy_eps_native, last_eps_native) if cy_eps_growth is None else cy_eps_growth
    last_eps = last_eps_native * _estimate_fx(data, "0y")
    cy_eps = cy_eps_native * _estimate_fx(data, "0y")
    ny_eps = (_estimate(data.earnings, "+1y", "avg") or 0) * _estimate_fx(data, "+1y")

    shares = traded_shares(info)

    def net_margin(eps, sales):
        return ratio(eps * shares, sales) if eps and shares and sales else None

    tax_rate = median_tax_rate(data.frames.get("annual_income"))
    after_tax = adjusted * (1 - tax_rate if tax_rate is not None else 1)
    growth_3y, first_3y, last_3y = three_year_growth(data.frames.get("annual_income"))

    raw = {
        "income": operating_income,
        "margin": margin or None,
        "grossMargin": ratio(gross_profit, revenue) if gross_profit and revenue else number(info.get("grossMargins")),
        "adj_income": adjusted,
        "afterTaxAdjIncome": after_tax or None,
        "capex": capex,
        "da": depreciation,
        "ev": valuation,
        "cy_growth": cy_growth,
        "ny_growth": ny_growth,
        "cyRevenueBase": base_revenue or None,
        "gp_3y_growth": growth_3y,
        "gp_3y_start": first_3y and first_3y * fx,
        "gp_3y_end": last_3y and last_3y * fx,
        "medianTaxRate": tax_rate,
        "rndAdjIncome": ratio(research, adjusted),
        "cy_adj_inc": cy_revenue * margin if cy_revenue and margin else None,
        "ny_adj_inc": ny_revenue * margin if ny_revenue and margin else None,
        "marketCap": cap or None,
        "cash": cash,
        "totalDebt": debt,
        "netCash": net_cash,
        "derivedEnterpriseValue": cap - net_cash if cap else None,
        "revenue": revenue,
        "operating_margin": (operating_income / revenue if revenue else number(info.get("operatingMargins"))) or None,
        "da_minus_capex": spare_depreciation,
        "cy_revenue": cy_revenue or None,
        "ny_revenue": ny_revenue or None,
        "grossPpe": gross_ppe,
        "adjEbitGrossPpe": ratio(after_tax, gross_ppe),
        "capexAdjIncome": ratio(investment, adjusted),
        "investmentCapex": investment,
        "roc": ratio(after_tax, working_capital + fixed_assets),
        "netWorkingCapital": working_capital,
        "netFixedAssets": fixed_assets,
        "receivables": receivables,
        "inventory": inventory,
        "accountsPayable": payables,
        "shortFloat": short_interest(info),
        "currentPrice": price or None,
        "dividendYield": dividend_yield(info),
        "beta": number(info.get("beta")),
        "transactionCost": quote.get("cost"),
        "bidPrice": quote.get("bid"),
        "askPrice": quote.get("ask"),
        "bidAskSpread": quote.get("spread"),
        "targetMeanPrice": target["Mean"],
        "targetLowPrice": target["Low"],
        "targetHighPrice": target["High"],
        "targetMove": growth(target["Mean"], price),
        "currentYearEps": cy_eps or None,
        "nextYearEps": ny_eps or None,
        "yearAgoEps": last_eps or None,
        "shares": shares,
        "currentYearEpsGrowth": cy_eps_growth,
        "nextYearEpsGrowth": _estimate(data.earnings, "+1y", "growth"),
        "lastYearEstimatedNetMargin": net_margin(last_eps, base_revenue or last_annual_revenue),
        "currentYearEstimatedNetMargin": net_margin(cy_eps, cy_revenue),
        "nextYearEstimatedNetMargin": net_margin(ny_eps, ny_revenue),
        "priceCurrentEps": ratio(price, last_eps) if price else None,
        "priceCyEps": ratio(price, cy_eps) if price else None,
        "priceNyEps": ratio(price, ny_eps) if price else None,
    }
    metrics = {name: {"raw": raw[name], "display": format_kind(raw[name], kind), "kind": kind}
               for name, kind in KINDS.items()}
    return metrics, basis, label


def recommendations(frame):
    """How many analysts say what, as of the latest month. The newest row comes first ("0m")."""
    if statements.is_empty(frame):
        return {}
    row = frame.iloc[0]
    return {key: int(number(row.get(key)) or 0) for key in ("strongBuy", "buy", "hold", "sell", "strongSell")}


def is_missing(metric):
    return not metric or metric.get("display") in (None, "", MISSING)
