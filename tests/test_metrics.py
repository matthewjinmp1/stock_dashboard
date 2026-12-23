import unittest

import pandas as pd

from stockdash import fixture, formatters, metrics, service, yahoo

YEARS = pd.to_datetime(["2025-12-31", "2024-12-31", "2023-12-31", "2022-12-31"])


def frame(**rows):
    return pd.DataFrame.from_dict(
        {k.replace("_", " "): v for k, v in rows.items()}, orient="index", columns=YEARS[:len(next(iter(rows.values())))])


class FormatterTests(unittest.TestCase):
    def test_money(self):
        for value, text in ((1.234e12, "1.23T"), (-5.6e9, "-5.6B"), (7e6, "7M"), (950, "950"), (0, "0"), (None, "--"), ("x", "--")):
            self.assertEqual(formatters.format_money(value), text)

    def test_three_figures(self):
        for value, text in ((123.4, "123"), (12.34, "12.3"), (1.234, "1.23"), (100, "100"), (1.5, "1.5")):
            self.assertEqual(formatters.format_3sig(value), text)

    def test_percent_and_basis_points(self):
        self.assertEqual(formatters.format_percent(0.1234), "12.3%")
        self.assertEqual([formatters.format_basis_points(v) for v in (0.0005, 0.00012, 0.00001, 0, None)],
                         ["5 bps", "1.2 bps", "0.1 bps", "0 bps", "--"])


class HelperTests(unittest.TestCase):
    def test_market_cap(self):
        self.assertEqual(metrics.market_cap({"marketCap": 10, "currentPrice": 9, "sharesOutstanding": 9}), 10)
        self.assertEqual(metrics.market_cap({"currentPrice": 2, "impliedSharesOutstanding": 7, "sharesOutstanding": 5}), 14)
        self.assertEqual(metrics.market_cap({}), 0)

    def test_valuation_choice(self):
        self.assertEqual(metrics.choose_valuation(3, 2, 1)[:2], (3, "derivedEV"))
        self.assertEqual(metrics.choose_valuation(0, 2, 1)[:2], (2, "enterpriseValue"))
        self.assertEqual(metrics.choose_valuation(0, 0, 1)[:2], (1, "marketCap"))

    def test_dividend_yield(self):
        self.assertAlmostEqual(metrics.dividend_yield({"dividendRate": 2, "currentPrice": 100, "dividendYield": 9}), 0.02)
        self.assertAlmostEqual(metrics.dividend_yield({"dividendYield": 0.87}), 0.0087)
        self.assertAlmostEqual(metrics.dividend_yield({"dividendYield": 0.0087}), 0.0087)
        self.assertIsNone(metrics.dividend_yield({}))

    def test_short_interest(self):
        self.assertAlmostEqual(metrics.short_interest({"sharesPercentSharesOut": 0.0113}), 0.0113)
        self.assertAlmostEqual(metrics.short_interest({"sharesShort": 5, "sharesOutstanding": 100}), 0.05)
        self.assertIsNone(metrics.short_interest({}))

    def test_median_tax_rate(self):
        rate = metrics.median_tax_rate
        self.assertAlmostEqual(rate(frame(Tax_Rate_For_Calcs=[0.1, 0.3, 0.2])), 0.2)
        self.assertAlmostEqual(rate(frame(Tax_Provision=[10, 5, 30], Pretax_Income=[100, -50, 100])), 0.2)
        self.assertAlmostEqual(rate(frame(Tax_Rate_For_Calcs=[0.6, 0.7])), 0.2)
        self.assertIsNone(rate(frame(Tax_Provision=[1], Pretax_Income=[-1])))
        self.assertIsNone(rate(None))

    def test_three_year_growth_prefers_gross_profit(self):
        built, first, last = metrics.three_year_growth(frame(Gross_Profit=[8, 4, 2, 1], Total_Revenue=[1, 1, 1, 1]))
        self.assertAlmostEqual(built, 1, places=2)
        self.assertEqual((first, last), (1, 8))
        self.assertIsNone(metrics.three_year_growth(frame(Gross_Profit=[8]))[0])

    def test_recommendations_use_the_latest_month(self):
        rows = pd.DataFrame([{"period": "0m", "strongBuy": 5, "buy": 1}, {"period": "-1m", "strongBuy": 9, "buy": 9}])
        self.assertEqual(metrics.recommendations(rows), {"strongBuy": 5, "buy": 1, "hold": 0, "sell": 0, "strongSell": 0})


class BuildMetricsTests(unittest.TestCase):
    def raw(self, change=lambda data: None):
        data = fixture.stock_data()
        change(data)
        return {name: metric["raw"] for name, metric in service.build_payload(data)["metrics"].items()}

    def test_sample_stock(self):
        raw = self.raw()
        for name, expected in {
            "margin": 0.30, "grossMargin": 0.60, "marketCap": 500e9, "netCash": 47e9 - 24.2e9,
            "derivedEnterpriseValue": 500e9 - 22.8e9, "revenue": 100e9, "adj_income": 30e9,
            "afterTaxAdjIncome": 24e9, "medianTaxRate": 0.2, "adjEbitGrossPpe": 24 / 82,
            "roc": 24 / (16 + 10.5 - 8.5 + 51), "investmentCapex": 2e9, "capexAdjIncome": 2 / 30,
            "rndAdjIncome": 0.4, "cy_growth": 0.10, "ny_growth": 0.12, "priceCurrentEps": 12.5,
            "priceCyEps": 10, "priceNyEps": 100 / 12, "transactionCost": 0.0005, "targetMove": 0.25,
            "lastYearEstimatedNetMargin": 0.4, "currentYearEstimatedNetMargin": 50 / 110,
        }.items():
            self.assertAlmostEqual(raw[name] / expected, 1, places=6, msg=name)

    def test_money_is_converted_once_and_ratios_are_untouched(self):
        def foreign(data):
            data.financial_currency, data.fx_rates = "CNY", {"USD": 1.0, "CNY": 0.5}
        before, after = self.raw(), self.raw(foreign)
        for name in ("revenue", "grossPpe", "adj_income", "netCash"):
            self.assertAlmostEqual(after[name], before[name] / 2, msg=name)
        for name in ("margin", "grossMargin", "rndAdjIncome", "adjEbitGrossPpe", "roc", "marketCap", "currentPrice"):
            self.assertAlmostEqual(after[name], before[name], msg=name)

    def test_estimates_can_be_in_their_own_currency(self):
        def change(data):
            data.earnings["currency"], data.fx_rates = "EUR", {"USD": 1.0, "EUR": 2.0}
        self.assertEqual(self.raw(change)["currentYearEps"], 20)

    def test_growth_is_worked_out_when_yahoo_leaves_it_blank(self):
        def change(data):
            data.earnings.loc["0y", "growth"] = float("nan")
            data.revenue.loc["0y", "growth"] = float("nan")
        raw = self.raw(change)
        self.assertAlmostEqual(raw["currentYearEpsGrowth"], 0.25)
        self.assertAlmostEqual(raw["cy_growth"], 0.10)

    def test_missing_estimates_leave_blanks(self):
        def change(data):
            data.earnings = data.revenue = data.recommendations = data.quote = None
        raw = self.raw(change)
        for name in ("cy_revenue", "ny_revenue", "cy_growth", "nextYearEps", "transactionCost", "nextYearEstimatedNetMargin"):
            self.assertIsNone(raw[name], name)

    def test_foreign_listing_ratio(self):
        def change(data):
            data.financial_currency, data.fx_rates = "TWD", {"USD": 1.0, "TWD": 1.0}
            data.info["impliedSharesOutstanding"] = 1e9
            shares = pd.DataFrame({YEARS[0]: [5e9]}, index=["Ordinary Shares Number"])
            data.frames["annual_balance"] = pd.concat([data.frames["annual_balance"], shares])
            data.frames["quarterly_balance"] = None
        data = fixture.stock_data()
        change(data)
        self.assertEqual(metrics.shares_per_traded(data, metrics.build_statements(data)[1]["annual"]), 5)


class CurrencyTests(unittest.TestCase):
    def test_suffix_only_overrides_missing_or_dollar(self):
        for ticker, given, expected in (("0700.HK", "", "HKD"), ("0700.HK", "USD", "HKD"), ("0700.HK", "CNY", "CNY"),
                                        ("AAPL", None, "USD"), ("MC.PA", "eur", "EUR")):
            self.assertEqual(yahoo.currency_for(ticker, given), expected)

    def test_real_stock_check(self):
        self.assertTrue(yahoo.is_real_stock({"longName": "Apple"}))
        for info in ({}, None, {"quoteType": "NONE", "longName": "x"}, {"trailingPegRatio": None}):
            self.assertFalse(yahoo.is_real_stock(info))


if __name__ == "__main__":
    unittest.main()
