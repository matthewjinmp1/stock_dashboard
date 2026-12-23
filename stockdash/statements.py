"""Yahoo's data frames turned into statements, plus the lines worked out from them.

A statement is {"periods": [...], "rows": [{"label", "kind", "values"}]}. Values are plain
numbers (None when missing) in US dollars until present() adds the text shown on the page, so
nothing is ever calculated from rounded figures. The first period is the latest one (TTM for
income and cash flow, MRQ for the balance sheet), then fiscal years or quarters, newest first.
"""
import re

import pandas as pd

from .formatters import format_kind

ANNUAL_PERIODS = 4
QUARTERLY_PERIODS = 5

REVENUE = ["Total Revenue"]
OPERATING_INCOME = ["Operating Income"]
SHARES = ["Diluted Average Shares", "Shares Outstanding"]
CASH_AND_INVESTMENTS = ["Cash, Equivalents & Short Term Investments"]
CASH_ONLY = ["Cash & Cash Equivalents"]


# ---- reading Yahoo's frames ----

def _key(label):
    return str(label).replace(" ", "").lower()


def line_kind(label):
    """What a line measures, which decides its format, and whether quarters add up to a year."""
    key = _key(label)
    if key.startswith("taxrate"):
        return "percent"
    if key.endswith("eps") or "pershare" in key:
        return "per_share"
    if key.endswith(("averageshares", "sharesnumber")) or key in ("shareissued", "sharesissued", "sharesoutstanding"):
        return "shares"
    return "money"


def is_ttm_column(column):
    return _key(column).replace("_", "") in {"ttm", "trailing", "trailingtwelvemonths"}


def is_empty(frame):
    return frame is None or frame.empty


def history_columns(frame):
    """The dated columns, newest first, leaving out TTM."""
    return sorted((c for c in frame.columns if not is_ttm_column(c)), reverse=True)


def _cell(frame, label, column):
    value = frame.loc[label, column]
    return float(value) if pd.notna(value) else None


def restore_dropped_lines(frame):
    """In Dec 2026 Yahoo stopped sending "Total Revenue" and "EBITDA". Work them out again from the
    lines it still sends: operating revenue (else gross profit plus cost of revenue), and EBIT plus
    depreciation. A line Yahoo does send is never replaced."""
    if is_empty(frame):
        return frame
    have = set(frame.index)
    restored = {}
    if "Total Revenue" not in have:
        total = frame.loc["Operating Revenue"] if "Operating Revenue" in have else None
        if {"Gross Profit", "Cost Of Revenue"} <= have:
            summed = frame.loc["Gross Profit"] + frame.loc["Cost Of Revenue"]
            total = summed if total is None else total.fillna(summed)
        if total is not None:
            restored["Total Revenue"] = total
    if "EBITDA" not in have and {"EBIT", "Reconciled Depreciation"} <= have:
        restored["EBITDA"] = frame.loc["EBIT"] + frame.loc["Reconciled Depreciation"]
    if not restored:
        return frame
    frame = frame.copy()
    for label, values in restored.items():
        frame.loc[label] = values
    return frame


def with_ttm_column(annual, ttm):
    """The yearly frame with Yahoo's own trailing-twelve-months column added."""
    if is_empty(ttm):
        return annual
    result = pd.DataFrame(index=ttm.index) if is_empty(annual) else annual.copy()
    result["TTM"] = ttm[max(ttm.columns)]
    return result


def official_ttm(annual, labels):
    if is_empty(annual):
        return None
    for label in labels:
        for column in annual.columns:
            if label in annual.index and is_ttm_column(column):
                value = _cell(annual, label, column)
                if value is not None:
                    return value
    return None


def latest_annual(frame, labels):
    """The newest fiscal year's value of the first label that has one."""
    if is_empty(frame):
        return 0.0
    columns = history_columns(frame)
    for label in labels:
        if columns and label in frame.index:
            value = _cell(frame, label, columns[0])
            if value is not None:
                return value
    return 0.0


def ttm_value(quarterly, annual, labels):
    """Trailing twelve months: Yahoo's figure, else the last four quarters, else the last year."""
    official = official_ttm(annual, labels)
    if official is not None:
        return official
    if not is_empty(quarterly):
        columns = history_columns(quarterly)[:4]
        for label in labels:
            if label in quarterly.index and line_kind(label) == "money":
                values = [_cell(quarterly, label, c) for c in columns]
                if len(values) == 4 and None not in values:
                    return sum(values)
    return latest_annual(annual, labels)


def _ordered_lines(frame, lines):
    """(Yahoo label, label shown) in the preferred order, then whatever else Yahoo sent."""
    by_key = {_key(label): label for label in frame.index}
    ordered = []
    for line in lines or []:
        name, shown = (line, line) if isinstance(line, str) else line
        label = by_key.pop(_key(name), None)
        if label is not None:
            ordered.append((label, shown))
    ordered.extend((label, _spaced(label)) for label in frame.index if _key(label) in by_key)
    return ordered


def _spaced(label):
    label = str(label)
    return label if " " in label else re.sub(r"(?<=[a-z])(?=[A-Z])", " ", label)


def frame_to_statement(frame, lines=None, latest=None, quarterly=None, limit=ANNUAL_PERIODS, fx=1.0):
    """One statement from a Yahoo frame. `latest` names the first column ("TTM" or "MRQ") and is
    left out for quarterly statements; `quarterly` fills that column in; `fx` converts to dollars."""
    if is_empty(frame):
        return {"periods": [], "rows": []}
    columns = [c for c in history_columns(frame) if frame[c].notna().any()][:limit]
    has_ttm = any(is_ttm_column(c) for c in frame.columns)
    if not columns and not (latest and has_ttm):
        return {"periods": [], "rows": []}

    rows = []
    for label, shown in _ordered_lines(frame, lines):
        values = [_cell(frame, label, c) for c in columns]
        if latest == "TTM":
            value = official_ttm(frame, [label])
            if value is None and quarterly is not None:
                value = ttm_value(quarterly, frame, [label])
            values.insert(0, value if value is not None else values[0] if values else None)
        elif latest:
            value = _latest_quarter(quarterly, label, columns)
            values.insert(0, value if value is not None else values[0] if values else None)
        if all(value is None for value in values):
            values = [0.0] * len(values)  # Yahoo lists the line but has nothing in it
        kind = line_kind(label)
        rate = 1.0 if kind in ("percent", "shares") else fx
        rows.append({"label": shown, "kind": kind,
                     "values": [None if value is None else value * rate for value in values]})
    periods = ([latest] if latest else []) + [_period_name(c) for c in columns]
    return _prefer_reported_operating_income({"periods": periods, "rows": rows})


def _latest_quarter(quarterly, label, annual_columns):
    """The newest quarter's balance sheet value, if that quarter is no older than the last year."""
    if is_empty(quarterly) or label not in quarterly.index:
        return None
    columns = [c for c in history_columns(quarterly) if quarterly[c].notna().any()]
    if not columns or (annual_columns and columns[0] < annual_columns[0]):
        return None
    return _cell(quarterly, label, columns[0])


def _period_name(column):
    return column.strftime("%Y-%m-%d") if hasattr(column, "strftime") else str(column)


def _prefer_reported_operating_income(statement):
    """Where Yahoo gives both, the operating income the company reported replaces Yahoo's own."""
    reported = find_row(statement, ["Total Operating Income As Reported"])
    if reported:
        operating = find_row(statement, OPERATING_INCOME)
        if operating:
            operating["values"] = reported["values"]
            statement["rows"].remove(reported)
        else:
            reported["label"] = "Operating Income"
    return statement


# ---- looking things up ----

def find_row(statement, labels):
    rows = (statement or {}).get("rows") or []
    for label in labels:
        for row in rows:
            if row["label"].lower() == label.lower():
                return row
    return None


def value_at(statement, row, period):
    periods = (statement or {}).get("periods") or []
    return row["values"][periods.index(period)] if row and period in periods else None


def latest_value(statement, labels):
    """The first period of the first of these lines that has a value there."""
    for label in labels:
        row = find_row(statement, [label])
        if row and row["values"] and row["values"][0] is not None:
            return row["values"][0]
    return None


# ---- lines worked out from the others ----

def _add_line(statement, after, label, kind, calculate):
    """Insert a line under `after` with calculate(period) for each period, unless it is there
    already or there is nothing to show."""
    if after is None or find_row(statement, [label]):
        return
    values = [calculate(period) for period in statement["periods"]]
    if all(value is None for value in values):
        return
    rows = statement["rows"]
    rows.insert(rows.index(after) + 1, {"label": label, "kind": kind, "values": values})


def add_net_debt(balance):
    """Net Debt = debt minus cash and short-term investments, negative when there is net cash."""
    total = find_row(balance, ["Total Debt"])
    pairs = [
        (find_row(balance, ["Current Debt"]), find_row(balance, ["Long Term Debt"])),
        (find_row(balance, ["Current Debt & Capital Lease Obligation"]),
         find_row(balance, ["Long Term Debt & Capital Lease Obligation"])),
    ]
    bucket = find_row(balance, CASH_AND_INVESTMENTS)
    cash = find_row(balance, CASH_ONLY)
    investments = find_row(balance, ["Other Short Term Investments"])
    if not (bucket or cash or investments) or not (total or any(all(pair) for pair in pairs)):
        return

    def net_debt(period):
        debt = None
        for current, long_term in pairs:
            parts = [value_at(balance, current, period), value_at(balance, long_term, period)]
            if debt is None and None not in parts:
                debt = sum(parts)
        if debt is None:
            debt = value_at(balance, total, period)
        if debt is None:
            return None
        held = value_at(balance, bucket, period)
        if held is None:
            held = (value_at(balance, cash, period) or 0) + (value_at(balance, investments, period) or 0)
        return debt - held

    # Yahoo's own Net Debt is sparse and leaves out short-term investments, so it is replaced.
    existing = find_row(balance, ["Net Debt"])
    if existing:
        existing["values"] = [net_debt(period) for period in balance["periods"]]
        return
    anchor = total or next(row for pair in pairs for row in reversed(pair) if all(pair))
    _add_line(balance, anchor, "Net Debt", "money", net_debt)


def add_shares_outstanding(income, balance, shares_per_traded=1):
    """Yahoo stopped sending diluted share counts in Dec 2026. Shares outstanding at the end of
    each period, from the balance sheet, stand in for them. For a foreign company whose traded
    share stands for several ordinary ones, they are counted in traded shares, to match the price."""
    shares = find_row(balance, ["Ordinary Shares Number", "Shares Issued"])
    if not shares or not income["rows"] or find_row(income, ["Diluted Average Shares"]):
        return

    def outstanding(period):
        count = value_at(balance, shares, "MRQ" if period == "TTM" else period)
        return None if count is None else count / shares_per_traded

    after = find_row(income, ["Net Income Common Stockholders", "Net Income"]) or income["rows"][-1]
    _add_line(income, after, "Shares Outstanding", "shares", outstanding)


def add_adjusted_operating_income(income, cash_flow):
    """Operating income, plus depreciation beyond what is spent on capex."""
    operating = find_row(income, OPERATING_INCOME)
    depreciation = find_row(cash_flow, ["Depreciation & Amortization", "Depreciation, Amortization & Depletion",
                                        "Reconciled Depreciation", "Depreciation"])
    capex = find_row(cash_flow, ["Capital Expenditures", "Purchase Of PP&E"])

    def adjusted(period):
        value = value_at(income, operating, period)
        if value is None:
            return None
        spare = (value_at(cash_flow, depreciation, period) or 0) - abs(value_at(cash_flow, capex, period) or 0)
        return value + max(spare, 0)

    _add_line(income, operating, "Adjusted Operating Income", "money", adjusted)


def sane_tax_rate(rate):
    """Rates outside 0 to 40% come from one-off items, so 20% is used instead."""
    return rate if rate is not None and 0 <= rate <= 0.40 else 0.20


def add_tax_rate(income):
    tax = find_row(income, ["Tax Provision"])
    pretax = find_row(income, ["Pretax Income"])
    if not tax or not pretax:
        return

    def rate(period):
        paid, earned = value_at(income, tax, period), value_at(income, pretax, period)
        return None if paid is None or not earned else paid / abs(earned)

    existing = find_row(income, ["Tax Rate"])
    if existing:
        existing["values"] = [rate(period) for period in income["periods"]]
    else:
        _add_line(income, tax, "Tax Rate", "percent", rate)


def add_adjusted_net_income(income):
    adjusted = find_row(income, ["Adjusted Operating Income"])
    tax_rate = find_row(income, ["Tax Rate"])

    def after_tax(period):
        value = value_at(income, adjusted, period)
        return None if value is None else value * (1 - sane_tax_rate(value_at(income, tax_rate, period)))

    _add_line(income, adjusted, "Adjusted Net Income", "money", after_tax)


def _per_share(amount, shares):
    return None if amount is None or not shares else amount / shares


def add_adjusted_eps(income):
    earnings, shares = find_row(income, ["Adjusted Net Income"]), find_row(income, SHARES)
    if shares:
        _add_line(income, earnings, "Adjusted EPS", "per_share", lambda period: _per_share(
            value_at(income, earnings, period), value_at(income, shares, period)))


def add_shareholder_return(cash_flow):
    """Buybacks plus dividends, as a positive number."""
    buybacks = find_row(cash_flow, ["Repurchase Of Capital Stock", "Common Stock Payments", "Net Common Stock Issuance"])
    dividends = find_row(cash_flow, ["Cash Dividends Paid", "Common Stock Dividend Paid"])

    def returned(period):
        parts = [value_at(cash_flow, row, period) for row in (buybacks, dividends)]
        return None if parts == [None, None] else sum(abs(part or 0) for part in parts)

    _add_line(cash_flow, dividends or buybacks, "Shareholder Return", "money", returned)


def add_dividend_per_share(cash_flow, income):
    dividends, shares = find_row(cash_flow, ["Cash Dividends Paid", "Common Stock Dividend Paid"]), find_row(income, SHARES)

    def per_share(period):
        paid = value_at(cash_flow, dividends, period)
        return _per_share(None if paid is None else abs(paid), value_at(income, shares, period))

    if shares:
        _add_line(cash_flow, dividends, "Dividend Per Share", "per_share", per_share)


def add_derived_lines(income, balance, cash_flow, shares_per_traded=1):
    """Every worked-out line, in the order they depend on each other."""
    add_net_debt(balance)
    add_shares_outstanding(income, balance, shares_per_traded)
    add_shareholder_return(cash_flow)
    add_dividend_per_share(cash_flow, income)
    add_adjusted_operating_income(income, cash_flow)
    add_tax_rate(income)
    add_adjusted_net_income(income)
    add_adjusted_eps(income)


def present(statement):
    """The statement as the page gets it: text to show, and the exact number behind it."""
    return {
        "periods": statement["periods"],
        "rows": [{
            "label": row["label"],
            "kind": row["kind"],
            "values": [format_kind(value, row["kind"]) for value in row["values"]],
            "raw": [None if value is None else float(f"{value:.10g}") for value in row["values"]],
        } for row in statement["rows"]],
    }
