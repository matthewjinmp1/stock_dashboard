"""Fetching, saving and serving, with Yahoo and Nasdaq replaced by stand-ins. No web requests."""
import json
import os
import sqlite3
import tempfile
import threading
import types
import unittest
import urllib.error
import urllib.request
from datetime import datetime, timedelta
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest import mock

import server
from stockdash import cache, companies, config, dataroma, fixture, quotes, service, yahoo


class IsolatedTestCase(unittest.TestCase):
    """Points every saved file at a temporary folder, so tests never touch the real ones."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        for name, file in (("CACHE_DB", "cache.db"), ("COMPANIES_DB", "companies.db"), ("UI_PREFS", "prefs.json")):
            patch = mock.patch.object(config, name, self.folder / file)
            patch.start()
            self.addCleanup(patch.stop)
        with sqlite3.connect(self.folder / "companies.db") as connection:
            connection.execute("CREATE TABLE companies (ticker TEXT, rank INTEGER, name TEXT, logo TEXT)")
            logo = "https://companiesmarketcap.com/img/{}.png"
            connection.executemany("INSERT INTO companies VALUES (?, ?, ?, ?)", [
                ("GOOG", 1, "Alphabet (Google)", logo.format("GOOG")), ("AAPL", 2, "Apple", logo.format("AAPL")),
                ("BRK-B", 3, "Berkshire Hathaway", logo.format("BRK-B")), ("APP", 4, "AppLovin", "https://evil.example/a.png"),
                ("A", 5, "Agilent", ""),
            ])
        self.forget_companies()
        self.addCleanup(self.forget_companies)
        numbers = {"ANT": {"name": "Anthropic, PBC"}}
        store = types.SimpleNamespace(quotes=lambda symbols, columns: {s: numbers[s] for s in symbols if s in numbers})
        patch = mock.patch.object(yahoo, "stockdata", store)
        patch.start()
        self.addCleanup(patch.stop)

    @staticmethod
    def forget_companies():
        companies._all_companies.cache_clear()
        companies._logo_url.cache_clear()


def fake_stock(ticker="ACME", **info):
    data = fixture.stock_data()
    data.ticker = ticker
    data.requests = 13
    data.timing = {"source": "fresh", "totalSeconds": 1.5, "stages": []}
    data.info.update(info)
    return data


class GetStockTests(IsolatedTestCase):
    def setUp(self):
        super().setUp()
        patch = mock.patch.object(yahoo, "fetch", side_effect=fake_stock)
        self.fetch = patch.start()
        self.addCleanup(patch.stop)

    def change_saved(self, **changes):
        cache.save({**cache.load("ACME"), **changes})

    def minutes_ago(self, minutes):
        return (datetime.now() - timedelta(minutes=minutes)).isoformat(timespec="seconds")

    def test_second_request_uses_the_saved_copy(self):
        first, second = service.get_stock("ACME"), service.get_stock("ACME")
        self.assertEqual(self.fetch.call_count, 1)
        self.assertEqual((first["fetchCount"], second["fetchCount"]), (13, 0))
        self.assertEqual(second["fetchTiming"]["source"], "saved")
        self.assertEqual(first["metrics"], second["metrics"])

    def test_refresh_has_a_cooldown(self):
        service.get_stock("ACME")
        service.get_stock("ACME", refresh=True)
        self.assertEqual(self.fetch.call_count, 1)
        self.change_saved(pulledAt=self.minutes_ago(2))
        service.get_stock("ACME", refresh=True)
        self.assertEqual(self.fetch.call_count, 2)

    def test_yesterdays_copy_and_old_versions_are_fetched_again(self):
        service.get_stock("ACME")
        self.change_saved(dataDate="2020-01-01")
        service.get_stock("ACME")
        self.change_saved(payloadVersion=1)
        service.get_stock("ACME")
        self.assertEqual(self.fetch.call_count, 3)

    def test_incomplete_copy_is_only_reused_briefly(self):
        self.fetch.side_effect = lambda ticker: fake_stock(ticker, marketCap=None, currentPrice=None)
        service.get_stock("ACME")
        service.get_stock("ACME")
        self.assertEqual(self.fetch.call_count, 1)
        self.change_saved(pulledAt=self.minutes_ago(20))
        service.get_stock("ACME")
        self.assertEqual(self.fetch.call_count, 2)

    def test_failed_refresh_shows_the_saved_copy_and_says_so(self):
        service.get_stock("ACME")
        self.change_saved(dataDate="2020-01-01")
        self.fetch.side_effect = yahoo.YahooError("Yahoo did not answer.")
        payload = service.get_stock("ACME")
        self.assertEqual(payload["refreshError"], "Yahoo did not answer.")
        self.assertEqual(payload["dataDate"], "2020-01-01")
        self.assertNotIn("refreshError", cache.load("ACME"))

    def test_failure_without_a_saved_copy_is_raised(self):
        self.fetch.side_effect = yahoo.UnknownTicker("No such stock.")
        with self.assertRaises(yahoo.UnknownTicker):
            service.get_stock("NOPE")
        self.assertIsNone(cache.load("NOPE"))

    def test_last_quote_is_kept_when_the_market_is_closed(self):
        service.get_stock("ACME")
        self.change_saved(dataDate="2020-01-01")

        def closed(ticker):
            data = fake_stock(ticker)
            data.quote = None
            return data
        self.fetch.side_effect = closed
        self.assertEqual(service.get_stock("ACME")["metrics"]["transactionCost"]["display"], "5 bps")

    def test_sample_ticker_never_contacts_yahoo(self):
        payload = service.get_stock("TEST")
        self.assertEqual(payload["companyName"], "Test Fixture Corporation")
        self.assertFalse(self.fetch.called)
        self.assertIsNone(cache.load("TEST"))
        for name in ("incomeStatement", "balanceStatement", "cashFlowStatement"):
            for span in ("annual", "quarterly"):
                self.assertTrue(payload[name][span]["rows"])
        json.dumps(payload, allow_nan=False)


class FakeTicker:
    """stockdata.Ticker with the sample stock behind it."""
    fails = ()
    data = None
    reused = 0

    def __init__(self, symbol, since=None):
        self.symbol = symbol

    def __getattr__(self, name):
        if name in self.fails:
            raise RuntimeError("blocked")
        if name == "info":
            return {"trailingPegRatio": None} if self.symbol == "NOPE" else self.data.info
        if name == "fast_info":
            return types.SimpleNamespace(last_price=0.5)
        for key, attribute, _ in yahoo.FRAMES:
            if attribute == name:
                return self.data.frames[key]
        return {"earnings_estimate": self.data.earnings, "revenue_estimate": self.data.revenue,
                "recommendations": self.data.recommendations}[name]


class FetchTests(unittest.TestCase):
    def fetch(self, ticker="ACME", fails=(), **info):
        fake = type("Fake", (FakeTicker,), {"fails": fails, "data": fake_stock(**info)})
        with mock.patch.object(yahoo, "stockdata", types.SimpleNamespace(Ticker=fake)), \
             mock.patch.object(quotes, "nasdaq_quote", return_value=None), mock.patch("builtins.print"):
            return yahoo.fetch(ticker)

    def test_everything_arrives(self):
        data = self.fetch()
        self.assertEqual(data.requests, 13)
        self.assertEqual(len(data.timing["stages"]), 13)
        self.assertTrue(all(frame is not None for frame in data.frames.values()))

    def test_parts_from_the_shared_store_are_not_counted_as_requests(self):
        with mock.patch.object(FakeTicker, "reused", 4):
            self.assertEqual(self.fetch().requests, 13 - 8)  # the stock's and its profile's

    def test_foreign_accounts_add_an_exchange_rate(self):
        data = self.fetch(financialCurrency="CNY", currency="USD")
        self.assertEqual((data.financial_fx, data.quote_fx, data.requests), (0.5, 1.0, 14))

    def test_one_failed_part_leaves_the_rest(self):
        data = self.fetch(fails=("quarterly_cashflow",))
        self.assertIsNone(data.frames["quarterly_cash_flow"])
        self.assertIn("error", [stage["status"] for stage in data.timing["stages"]])
        self.assertTrue(service.build_payload(data)["cashFlowStatement"]["annual"]["rows"])

    def test_failures_that_leave_nothing_to_show(self):
        with self.assertRaises(yahoo.UnknownTicker):
            self.fetch("NOPE")
        for fails, info in ((("info",), {}), (("fast_info",), {"financialCurrency": "CNY"})):
            with self.assertRaises(yahoo.YahooError) as caught:
                self.fetch(fails=fails, **info)
            self.assertNotIsInstance(caught.exception, yahoo.UnknownTicker)


class QuoteTests(unittest.TestCase):
    PAYLOAD = {"data": {"primaryData": {"bidPrice": "$99.95", "askPrice": "$100.05"}}}

    def test_cost_is_half_the_spread(self):
        self.assertAlmostEqual(quotes.trading_cost("$1,000", "1,010")["cost"], 5 / 1005)
        for bid, ask in ((0, 1), (2, 1), (None, None), ("N/A", 5)):
            self.assertIsNone(quotes.trading_cost(bid, ask))

    def test_conversion_leaves_the_cost_alone(self):
        self.assertEqual(quotes.convert({"bid": 2, "ask": 4, "spread": 2, "cost": 0.1}, 0.5),
                         {"bid": 1, "ask": 2, "spread": 1, "cost": 0.1})

    def test_nasdaq(self):
        with mock.patch.object(quotes, "_read_json", return_value=self.PAYLOAD) as read:
            self.assertAlmostEqual(quotes.nasdaq_quote("AAPL")["cost"], 0.0005)
            self.assertIsNone(quotes.nasdaq_quote("../etc"))
            self.assertEqual(read.call_count, 1)
        for failure in ({"return_value": {"data": None}}, {"side_effect": OSError("down")}):
            with mock.patch.object(quotes, "_read_json", **failure):
                self.assertIsNone(quotes.nasdaq_quote("AAPL"))

    def test_plain_request_when_the_browser_session_fails(self):
        session = mock.Mock()
        session.get.side_effect = OSError("blocked")
        response = mock.MagicMock()
        response.__enter__.return_value.read.return_value = json.dumps(self.PAYLOAD).encode()
        with mock.patch.object(quotes, "SESSION", session), \
             mock.patch.object(quotes.urllib.request, "urlopen", return_value=response) as plain:
            self.assertIsNotNone(quotes.nasdaq_quote("AAPL"))
        self.assertTrue(plain.called)


class DataromaTests(unittest.TestCase):
    def test_page(self):
        built = dataroma.parse_stock_page("META", """<script>Ownership count: 1</script>
            <p>Ownership count: 31</p><p>Ownership rank: 4</p><p>% of all portfolios: 1.25%</p>
            <p>Hold Price * : $512.10</p><tr><td>Buys</td><td>3</td><td>$1,200</td></tr>""")
        self.assertEqual((built["ownershipCount"], built["ownershipRank"], built["portfolioPercent"], built["holdPrice"]),
                         ("31", "4", "1.25%", "$512.10"))
        self.assertEqual(built["insiderBuys"], {"transactions": "3", "total": "$1,200"})
        self.assertIsNone(dataroma.parse_stock_page("X", "<p>Nothing here</p>"))

    def test_failure_is_quiet(self):
        with mock.patch.object(dataroma.urllib.request, "urlopen", side_effect=OSError("down")), mock.patch("builtins.print"):
            self.assertIsNone(dataroma.fetch("META"))


class CompanyTests(IsolatedTestCase):
    def test_logos(self):
        self.assertTrue(companies.logo_url("GOOGL").endswith("GOOG.png"))
        self.assertTrue(companies.logo_url("BRK.B").endswith("BRK-B.png"))
        self.assertEqual(companies.logo_url("APP"), "")  # not from the site the list came from
        self.assertEqual(companies.logo_url("NOPE"), "")

    def test_search(self):
        found = lambda text: [company["ticker"] for company in companies.search(text)]
        self.assertEqual(found("app"), ["APP", "AAPL"])
        self.assertEqual(found("google"), ["GOOG"])
        self.assertEqual(found("hathaway"), ["BRK-B"])
        self.assertEqual(found("a")[0], "A")
        self.assertEqual(found(" "), [])

    def test_named_keeps_order_and_unknown_tickers(self):
        self.assertEqual([(c["ticker"], c["name"]) for c in companies.named(["ZZZ", "GOOGL"])],
                         [("ZZZ", ""), ("GOOGL", "Alphabet (Google)")])

    def test_exact_ticker_missing_from_the_list_comes_first(self):
        with sqlite3.connect(self.folder / "companies.db") as connection:
            connection.execute("INSERT INTO companies VALUES ('ANTO.L', 6, 'Antofagasta', '')")
        self.assertEqual([(c["ticker"], c["name"]) for c in companies.search("ant")],
                         [("ANT", "Anthropic, PBC"), ("ANTO.L", "Antofagasta")])
        self.assertEqual(companies.named(["ANT"])[0]["name"], "Anthropic, PBC")

    def test_refreshed_list_is_read_without_a_restart(self):
        self.assertEqual(companies.search("newco"), [])
        with sqlite3.connect(self.folder / "companies.db") as connection:
            connection.execute("INSERT INTO companies VALUES ('NEW', 6, 'Newco', '')")
        os.utime(self.folder / "companies.db", (1, 1))
        self.assertEqual(companies.search("newco")[0]["ticker"], "NEW")

    def test_missing_list(self):
        self.forget_companies()
        with mock.patch.object(config, "COMPANIES_DB", self.folder / "none.db"):
            self.assertEqual(companies.search("apple"), [])


class HttpTests(IsolatedTestCase):
    def setUp(self):
        super().setUp()
        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), server.Handler)
        threading.Thread(target=self.httpd.serve_forever, args=(0.01,), daemon=True).start()
        self.addCleanup(self.httpd.server_close)
        self.addCleanup(self.httpd.shutdown)

    def get(self, path, body=None):
        url = f"http://127.0.0.1:{self.httpd.server_address[1]}{path}"
        try:
            with urllib.request.urlopen(urllib.request.Request(url, data=body), timeout=5) as response:
                return response.status, response.headers, response.read()
        except urllib.error.HTTPError as error:
            with error:
                return error.code, error.headers, error.read()

    def test_page_and_files(self):
        status, headers, body = self.get("/?ticker=AAPL")
        self.assertEqual((status, headers["Content-Type"], headers["Cache-Control"]), (200, "text/html; charset=utf-8", "no-cache"))
        self.assertIn(b"<!doctype html>", body.lower())

    def test_nothing_outside_the_page_folder_is_served(self):
        for path in ("/../server.py", "/%2e%2e/server.py", "/..%2fcache.db", "/.env", "/vendor/README.md", "/vendor/", "/nope.js"):
            self.assertEqual(self.get(path)[0], 404, path)

    def test_stock(self):
        status, _, body = self.get("/api/stock/test")
        self.assertEqual((status, json.loads(body)["ticker"]), (200, "TEST"))
        self.assertEqual(self.get("/api/stock/a%2Fb")[0], 400)
        for error, code in ((yahoo.UnknownTicker("No such stock."), 404), (yahoo.YahooError("Busy."), 502), (ValueError("x"), 500)):
            with mock.patch.object(service, "get_stock", side_effect=error), mock.patch("builtins.print"):
                status, _, body = self.get("/api/stock/NOPE")
            self.assertEqual(status, code)
            self.assertTrue(json.loads(body)["error"])

    def test_companies(self):
        self.assertEqual(json.loads(self.get("/api/companies?q=apple")[2])[0]["ticker"], "AAPL")
        self.assertEqual(len(json.loads(self.get("/api/companies?tickers=AAPL,ZZZ")[2])), 2)

    def test_preferences_round_trip(self):
        self.assertEqual(self.get("/api/ui-prefs", b'{"set": {"theme": "dark"}}')[0], 200)
        self.assertEqual(json.loads(self.get("/api/ui-prefs")[2])["values"], {"theme": "dark"})
        self.assertEqual(self.get("/api/other", b"{}")[0], 404)


if __name__ == "__main__":
    unittest.main()
