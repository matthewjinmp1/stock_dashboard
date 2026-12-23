"""A made-up company, shown for the ticker TEST, for checking the page without contacting Yahoo.

It is written the way Yahoo sends things, so it goes through the same calculations as a real stock.
"""
import pandas as pd

from .quotes import trading_cost
from .yahoo import StockData

TICKER = "TEST"
B = 1e9
YEARS = ["2025-12-31", "2024-12-31", "2023-12-31", "2022-12-31"]
QUARTERS = ["2026-03-31", "2025-12-31", "2025-09-30", "2025-06-30", "2025-03-31"]

# name: (trailing twelve months, then years), then quarters. Billions unless it is a rate or share figure.
INCOME = {
    "Total Revenue": ([100, 92, 84, 76, 68], [27, 26, 24.5, 23, 22.5]),
    "Cost Of Revenue": ([40, 37, 35, 32, 24], [10.8, 10.4, 9.8, 9.2, 9]),
    "Gross Profit": ([60, 55, 49, 44, 44], [16.2, 15.6, 14.7, 13.8, 13.5]),
    "Research And Development": ([12, 11, 10, 8, 7], [3.2, 3.1, 2.9, 2.8, 2.7]),
    "Selling General And Administration": ([14, 13, 12, 11, 10], [3.7, 3.5, 3.4, 3.3, 3.2]),
    "Operating Income": ([30, 27.6, 25.2, 22.8, 20.4], [8.1, 7.8, 7.2, 6.8, 6.5]),
    "Interest Expense": ([1.2, 1.1, 1.0, 0.9, 0.8], [0.31, 0.3, 0.29, 0.28, 0.27]),
    "Pretax Income": ([29, 26.8, 24.5, 22, 19.5], [7.9, 7.6, 7, 6.6, 6.3]),
    "Tax Provision": ([5.8, 5.36, 4.9, 4.4, 3.9], [1.58, 1.52, 1.4, 1.32, 1.26]),
    "Net Income": ([23.2, 21.4, 19.6, 17.6, 15.6], [6.32, 6.08, 5.6, 5.28, 5.04]),
    "Diluted Average Shares": ([2.32, 2.35, 2.4, 2.45, 2.5], [2.31, 2.32, 2.33, 2.34, 2.35]),
    "Diluted EPS": ([10, 9.1, 8.17, 7.18, 6.24], [2.74, 2.62, 2.4, 2.26, 2.14]),
    "EBITDA": ([35, 32.6, 30.2, 27.8, 25.4], [9.4, 9.1, 8.5, 8, 7.7]),
    "Tax Rate For Calcs": ([0.2] * 5, [0.2] * 5),
}
# The balance sheet has no trailing figure: its latest column is the newest quarter.
BALANCE = {
    "Cash And Cash Equivalents": ([24, 21, 18, 15], [26, 25, 23, 21, 20]),
    "Other Short Term Investments": ([18, 16, 12, 10], [21, 20, 19, 17, 16]),
    "Cash Cash Equivalents And Short Term Investments": ([42, 37, 30, 25], [47, 45, 42, 38, 36]),
    "Accounts Receivable": ([14, 13, 12, 11], [16, 15, 14.5, 14, 13.5]),
    "Inventory": ([9, 8, 7, 6], [10.5, 10, 9.5, 9, 8.5]),
    "Accounts Payable": ([7.5, 7, 6.5, 6], [8.5, 8, 7.8, 7.5, 7.2]),
    "Current Debt": ([4, 4, 3, 3], [5.2, 5, 4.8, 4.5, 4.2]),
    "Long Term Debt": ([22, 24, 25, 26], [19, 20, 21, 22, 23]),
    "Total Debt": ([26, 28, 28, 29], [24.2, 25, 25.8, 26.5, 27.2]),
    "Gross PPE": ([76, 70, 65, 60], [82, 80, 78, 76, 74]),
    "Net PPE": ([48, 45, 42, 39], [51, 50, 49, 48, 47]),
    "Total Assets": ([170, 158, 145, 132], [185, 180, 175, 168, 162]),
    "Total Liabilities Net Minority Interest": ([68, 66, 62, 58], [71, 70, 69, 68, 67]),
    "Stockholders Equity": ([102, 92, 83, 74], [114, 110, 106, 100, 95]),
}
CASH_FLOW = {
    "Operating Cash Flow": ([34, 32, 29, 25, 22], [9.2, 8.8, 8.3, 7.8, 7.5]),
    "Capital Expenditure": ([-7, -6.5, -6, -5.5, -5], [-1.9, -1.8, -1.7, -1.6, -1.5]),
    "Depreciation And Amortization": ([5, 5, 4.8, 4.5, 4.2], [1.3, 1.28, 1.25, 1.22, 1.2]),
    "Free Cash Flow": ([27, 25.5, 23, 19.5, 17], [7.3, 7, 6.6, 6.2, 6]),
    "Repurchase Of Capital Stock": ([-8, -7, -6, -4, -3], [-2.2, -2, -1.8, -1.6, -1.5]),
    "Cash Dividends Paid": ([-3, -2.8, -2.5, -2.2, -2], [-0.8, -0.78, -0.75, -0.72, -0.7]),
}
PLAIN_NUMBERS = ("Diluted EPS", "Tax Rate For Calcs")


def _frame(lines, which, columns, skip=0, take=None):
    rows = {}
    for label, values in lines.items():
        scale = 1 if label in PLAIN_NUMBERS else B
        rows[label] = [value * scale for value in values[which][skip:take]]
    return pd.DataFrame.from_dict(rows, orient="index", columns=pd.to_datetime(columns))


def _estimates(rows):
    return pd.DataFrame.from_dict(rows, orient="index")


def stock_data():
    """The sample as yahoo.fetch() would return it."""
    return StockData(
        ticker=TICKER,
        info={
            "longName": "Test Fixture Corporation",
            "longBusinessSummary": "Test Fixture Corporation builds representative products for dashboard testing.",
            "sector": "Technology", "industry": "Software", "quoteType": "EQUITY",
            "marketCap": 500 * B, "currentPrice": 100, "impliedSharesOutstanding": 5 * B,
            "dividendRate": 1.2, "beta": 1.05, "sharesPercentSharesOut": 0.042,
            "targetMeanPrice": 125, "targetLowPrice": 90, "targetHighPrice": 160, "recommendationMean": 1.8,
        },
        frames={
            "annual_income": _frame(INCOME, 0, YEARS, skip=1),
            "ttm_income": _frame(INCOME, 0, QUARTERS[:1], take=1),
            "quarterly_income": _frame(INCOME, 1, QUARTERS),
            "annual_balance": _frame(BALANCE, 0, YEARS),
            "quarterly_balance": _frame(BALANCE, 1, QUARTERS),
            "annual_cash_flow": _frame(CASH_FLOW, 0, YEARS, skip=1),
            "ttm_cash_flow": _frame(CASH_FLOW, 0, QUARTERS[:1], take=1),
            "quarterly_cash_flow": _frame(CASH_FLOW, 1, QUARTERS),
        },
        earnings=_estimates({
            "0y": {"avg": 10, "yearAgoEps": 8, "growth": 0.25, "currency": "USD"},
            "+1y": {"avg": 12, "yearAgoEps": 10, "growth": 0.20, "currency": "USD"},
        }),
        revenue=_estimates({
            "0y": {"avg": 110 * B, "yearAgoRevenue": 100 * B, "growth": 0.10},
            "+1y": {"avg": 123.2 * B, "yearAgoRevenue": 110 * B, "growth": 0.12},
        }),
        recommendations=pd.DataFrame([
            {"period": "0m", "strongBuy": 5, "buy": 8, "hold": 3, "sell": 1, "strongSell": 0},
        ]),
        quote=trading_cost(99.95, 100.05),
        timing={"source": "test", "totalSeconds": 0, "stages": []},
    )
