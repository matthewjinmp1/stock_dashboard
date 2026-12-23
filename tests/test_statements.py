import unittest

import pandas as pd

from stockdash import lines, statements as st

YEARS = pd.to_datetime(["2025-12-31", "2024-12-31", "2023-12-31"])
QUARTERS = pd.to_datetime(["2026-03-31", "2025-12-31", "2025-09-30", "2025-06-30", "2025-03-31"])
nan = float("nan")


def frame(rows, columns=YEARS):
    return pd.DataFrame.from_dict(rows, orient="index", columns=columns[:len(next(iter(rows.values())))])


def statement(periods, **rows):
    """statement(["TTM"], Net_Income=[1]) with underscores standing for spaces."""
    return {"periods": periods, "rows": [
        {"label": label.replace("_", " "), "kind": "money", "values": values} for label, values in rows.items()]}


def row(built, label):
    found = st.find_row(built, [label])
    return found and found["values"]


class LineKindTests(unittest.TestCase):
    def test_kinds(self):
        for label, kind in {
            "Tax Rate For Calcs": "percent", "Diluted EPS": "per_share", "Dividend Per Share": "per_share",
            "Diluted Average Shares": "shares", "Ordinary Shares Number": "shares", "Share Issued": "shares",
            "Total Revenue": "money", "Net Income": "money",
            # These contain "rate" or "share" but are plain money.
            "Effect Of Exchange Rate Changes": "money", "Operating Expense": "money", "Shareholder Return": "money",
        }.items():
            self.assertEqual(st.line_kind(label), kind, label)


class RestoreDroppedLinesTests(unittest.TestCase):
    def test_revenue_from_operating_revenue(self):
        self.assertEqual(list(st.restore_dropped_lines(frame({"Operating Revenue": [5, 4]})).loc["Total Revenue"]), [5, 4])

    def test_revenue_from_gross_profit_and_cost(self):
        built = st.restore_dropped_lines(frame({"Gross Profit": [3, 2], "Cost Of Revenue": [2, 2]}))
        self.assertEqual(list(built.loc["Total Revenue"]), [5, 4])

    def test_gaps_in_operating_revenue_are_filled(self):
        built = st.restore_dropped_lines(frame({
            "Operating Revenue": [5, nan], "Gross Profit": [3, 2], "Cost Of Revenue": [2, 2]}))
        self.assertEqual(list(built.loc["Total Revenue"]), [5, 4])

    def test_ebitda_from_ebit_and_depreciation(self):
        built = st.restore_dropped_lines(frame({"EBIT": [10, 9], "Reconciled Depreciation": [2, 1]}))
        self.assertEqual(list(built.loc["EBITDA"]), [12, 10])

    def test_lines_yahoo_sends_are_kept(self):
        source = frame({"Total Revenue": [9, 8], "Operating Revenue": [5, 4]})
        self.assertIs(st.restore_dropped_lines(source), source)

    def test_nothing_to_work_from(self):
        self.assertIsNone(st.restore_dropped_lines(None))
        self.assertNotIn("Total Revenue", st.restore_dropped_lines(frame({"Net Income": [1, 1]})).index)


class TrailingTests(unittest.TestCase):
    def test_official_figure_wins_over_the_quarters(self):
        annual = st.with_ttm_column(frame({"Net Income": [10, 9]}), frame({"Net Income": [12]}, QUARTERS))
        self.assertEqual(st.ttm_value(frame({"Net Income": [1, 1, 1, 1]}, QUARTERS), annual, ["Net Income"]), 12)

    def test_four_quarters_are_added_up(self):
        quarterly = frame({"Net Income": [1, 2, 3, 4, 50]}, QUARTERS)
        self.assertEqual(st.ttm_value(quarterly, frame({"Net Income": [9]}), ["Net Income"]), 10)

    def test_last_year_when_a_quarter_is_missing(self):
        quarterly = frame({"Net Income": [1, nan, 3, 4]}, QUARTERS)
        self.assertEqual(st.ttm_value(quarterly, frame({"Net Income": [9]}), ["Net Income"]), 9)

    def test_share_counts_are_never_added_up(self):
        quarterly = frame({"Diluted Average Shares": [5, 5, 5, 5]}, QUARTERS)
        annual = frame({"Diluted Average Shares": [6]})
        self.assertEqual(st.ttm_value(quarterly, annual, ["Diluted Average Shares"]), 6)

    def test_ttm_column_is_not_history(self):
        annual = st.with_ttm_column(frame({"Net Income": [10, 9]}), frame({"Net Income": [12]}, QUARTERS))
        self.assertEqual(st.history_columns(annual), list(YEARS[:2]))


class FrameToStatementTests(unittest.TestCase):
    def test_order_and_names(self):
        built = st.frame_to_statement(frame({
            "Something New": [1], "SomethingElse": [1], "Net Interest Income": [1], "Gross Profit": [1],
            "Interest Income": [1], "Total Revenue": [1], "Cost Of Revenue": [1],
        }), lines.INCOME, "TTM")
        self.assertEqual([r["label"] for r in built["rows"]], [
            "Total Revenue", "Interest Income", "Net Interest Income", "Cost of Revenue", "Gross Profit",
            "Something New", "Something Else"])

    def test_currency_leaves_rates_and_share_counts_alone(self):
        built = st.frame_to_statement(frame({
            "Total Revenue": [100], "Tax Rate For Calcs": [0.2], "Diluted Average Shares": [7], "Diluted EPS": [10],
        }), lines.INCOME, "TTM", fx=0.5)
        self.assertEqual(row(built, "Total Revenue"), [50, 50])
        self.assertEqual(row(built, "Tax Rate"), [0.2, 0.2])
        self.assertEqual(row(built, "Diluted Average Shares"), [7, 7])
        self.assertEqual(row(built, "Diluted EPS"), [5, 5])

    def test_balance_sheet_leads_with_the_latest_quarter(self):
        annual, quarterly = frame({"Total Debt": [10, 9]}), frame({"Total Debt": [14, 10]}, QUARTERS)
        built = st.frame_to_statement(annual, lines.BALANCE, "MRQ", quarterly)
        self.assertEqual(built["periods"], ["MRQ", "2025-12-31", "2024-12-31"])
        self.assertEqual(row(built, "Total Debt"), [14, 10, 9])

    def test_latest_quarter_older_than_the_last_year_is_ignored(self):
        old = frame({"Total Debt": [14]}, pd.to_datetime(["2025-09-30"]))
        self.assertEqual(row(st.frame_to_statement(frame({"Total Debt": [10]}), None, "MRQ", old), "Total Debt"), [10, 10])

    def test_quarterly_keeps_lines_missing_only_the_latest_quarter(self):
        built = st.frame_to_statement(frame({"A Line": [nan, 2], "B Line": [1, 1]}, QUARTERS), limit=5)
        self.assertEqual(built["periods"], ["2026-03-31", "2025-12-31"])
        self.assertEqual(row(built, "A Line"), [None, 2])

    def test_blank_lines_show_as_zero_and_blank_periods_are_dropped(self):
        built = st.frame_to_statement(frame({"A Line": [nan, nan, nan], "B Line": [1, 1, nan]}), None, "TTM")
        self.assertEqual(built["periods"], ["TTM", "2025-12-31", "2024-12-31"])
        self.assertEqual(row(built, "A Line"), [0, 0, 0])

    def test_reported_operating_income_replaces_yahoos_own(self):
        built = st.frame_to_statement(frame({
            "Operating Income": [5], "Total Operating Income As Reported": [7]}), lines.INCOME, "TTM")
        self.assertEqual([(r["label"], r["values"]) for r in built["rows"]], [("Operating Income", [7, 7])])

    def test_empty(self):
        self.assertEqual(st.frame_to_statement(None), {"periods": [], "rows": []})


class NetDebtTests(unittest.TestCase):
    def net_debt(self, **rows):
        built = statement(["MRQ"], **{label: [value] for label, value in rows.items()})
        st.add_net_debt(built)
        return row(built, "Net Debt")

    def test_debt_parts_minus_cash_can_be_negative(self):
        self.assertEqual(self.net_debt(Current_Debt=5, Long_Term_Debt=20, Total_Debt=99, **{
            "Cash, Equivalents & Short Term Investments": 45}), [-20])

    def test_total_debt_when_a_part_is_missing(self):
        self.assertEqual(self.net_debt(Current_Debt=None, Long_Term_Debt=20, Total_Debt=30, **{
            "Cash & Cash Equivalents": 4, "Other Short Term Investments": 6}), [20])

    def test_replaces_yahoos_own_line(self):
        self.assertEqual(self.net_debt(Net_Debt=1, Total_Debt=30, **{"Cash & Cash Equivalents": 4}), [26])

    def test_needs_both_debt_and_cash(self):
        self.assertIsNone(self.net_debt(Total_Debt=30))
        self.assertIsNone(self.net_debt(**{"Cash & Cash Equivalents": 4}))


class DerivedLineTests(unittest.TestCase):
    def build(self):
        income = statement(["TTM", "2025-12-31"], Operating_Income=[100, 80], Pretax_Income=[50, -40],
                           Tax_Provision=[10, 4], Net_Income=[40, -44])
        balance = statement(["MRQ", "2025-12-31"], Ordinary_Shares_Number=[10, 20])
        cash_flow = statement(["TTM", "2025-12-31"], Depreciation=[30, 10], Capital_Expenditures=[-20, -50],
                              Repurchase_Of_Capital_Stock=[-5, None], Cash_Dividends_Paid=[-10, None])
        st.add_derived_lines(income, balance, cash_flow)
        return income, balance, cash_flow

    def test_adjusted_operating_income_adds_only_spare_depreciation(self):
        self.assertEqual(row(self.build()[0], "Adjusted Operating Income"), [110, 80])

    def test_tax_rate_and_the_twenty_percent_stand_in(self):
        income = self.build()[0]
        self.assertEqual(row(income, "Tax Rate"), [0.2, 0.1])
        self.assertEqual([st.sane_tax_rate(rate) for rate in (None, -0.1, 0.41, 0, 0.3)], [0.2, 0.2, 0.2, 0, 0.3])

    def test_adjusted_net_income_and_eps(self):
        income = self.build()[0]
        self.assertEqual(row(income, "Adjusted Net Income"), [88, 72])
        self.assertEqual(row(income, "Shares Outstanding"), [10, 20])
        self.assertEqual(row(income, "Adjusted EPS"), [8.8, 3.6])

    def test_shareholder_return_and_dividend_per_share(self):
        cash_flow = self.build()[2]
        self.assertEqual(row(cash_flow, "Shareholder Return"), [15, None])
        self.assertEqual(row(cash_flow, "Dividend Per Share"), [1, None])

    def test_running_twice_adds_nothing(self):
        built = self.build()
        before = [[r["label"] for r in s["rows"]] for s in built]
        st.add_derived_lines(*built)
        self.assertEqual([[r["label"] for r in s["rows"]] for s in built], before)

    def test_yahoos_diluted_shares_are_used_when_present(self):
        income = statement(["TTM"], Operating_Income=[100], Diluted_Average_Shares=[8])
        balance = statement(["MRQ"], Ordinary_Shares_Number=[10])
        st.add_derived_lines(income, balance, statement(["TTM"]))
        self.assertIsNone(row(income, "Shares Outstanding"))
        self.assertEqual(row(income, "Adjusted EPS"), [10])

    def test_foreign_shares_are_counted_in_traded_shares(self):
        income = statement(["TTM"], Net_Income=[100])
        st.add_shares_outstanding(income, statement(["MRQ"], Ordinary_Shares_Number=[25]), 5)
        self.assertEqual(row(income, "Shares Outstanding"), [5])

    def test_empty_statements(self):
        empty = [{"periods": [], "rows": []} for _ in range(3)]
        st.add_derived_lines(*empty)
        self.assertEqual(empty, [{"periods": [], "rows": []}] * 3)


class PresentTests(unittest.TestCase):
    def test_text_and_exact_numbers(self):
        built = {"periods": ["TTM", "2025-12-31"], "rows": [
            {"label": "Total Revenue", "kind": "money", "values": [123456789000.0, None]}]}
        self.assertEqual(st.present(built)["rows"], [
            {"label": "Total Revenue", "kind": "money", "values": ["123B", "--"], "raw": [123456789000.0, None]}])


if __name__ == "__main__":
    unittest.main()
