#!/usr/bin/env python3
"""Stock Dashboard web server: the page, and a small JSON API behind it.

  GET /                              the page (everything in public/)
  GET /api/stock/<TICKER>            one stock; today's saved copy if there is one
  GET /api/stock/<TICKER>?refresh=1  the same, asking Yahoo again (at most once a minute)
  GET /api/companies?q=<text>        ticker and name suggestions from the local company list
  GET /api/companies?tickers=A,B     names and logos for a list of tickers
  GET /ui-prefs.js, /api/ui-prefs    settings shared between browsers (see ui_prefs.py)
"""
import json
import mimetypes
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse

import ui_prefs
from stockdash import companies, config, service, yahoo
from stockdash.quotes import is_plain_symbol

PAGE_FILES = {".html", ".js", ".css", ".svg", ".png", ".ico"}
MAX_TICKERS = 100


class Handler(BaseHTTPRequestHandler):
    server_version = "StockDashboard"
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        if ui_prefs.handle_get(self, config.UI_PREFS):
            return
        url = urlparse(self.path)
        query = {key: values[0] for key, values in parse_qs(url.query).items()}
        if url.path.startswith("/api/stock/"):
            self.send_stock(unquote(url.path[len("/api/stock/"):]).strip().upper(), query.get("refresh") == "1")
        elif url.path == "/api/companies":
            tickers = [t for t in query.get("tickers", "").upper().split(",") if is_plain_symbol(t)]
            self.send_json(companies.named(tickers[:MAX_TICKERS]) if tickers else companies.search(query.get("q")))
        elif url.path.startswith("/api/"):
            self.send_json({"error": "Not found"}, 404)
        else:
            self.send_page_file(unquote(url.path))

    do_HEAD = do_GET

    def do_POST(self):
        if not ui_prefs.handle_post(self, config.UI_PREFS):
            self.close_connection = True  # the body was not read
            self.send_json({"error": "Not found"}, 404)

    def send_stock(self, ticker, refresh):
        if not is_plain_symbol(ticker) or len(ticker) > 20:
            self.send_json({"error": "That is not a ticker."}, 400)
            return
        try:
            self.send_json(service.get_stock(ticker, refresh))
        except yahoo.UnknownTicker as error:
            self.send_json({"error": str(error)}, 404)
        except yahoo.YahooError as error:
            self.send_json({"error": str(error)}, 502)
        except Exception as error:
            print(f"{ticker} failed: {error!r}")
            self.send_json({"error": f"Something went wrong loading {ticker}."}, 500)

    def send_page_file(self, path):
        """Only page files inside public/, never dotfiles: the app is reachable from other devices."""
        path = "index.html" if path == "/" else path.lstrip("/")
        file = (config.PUBLIC_DIR / path).resolve()
        hidden = any(part.startswith(".") for part in path.split("/"))
        inside = config.PUBLIC_DIR.resolve() in file.parents
        if hidden or not inside or file.suffix not in PAGE_FILES or not file.is_file():
            self.send_json({"error": "Not found"}, 404)
            return
        kind = mimetypes.guess_type(file.name)[0] or "application/octet-stream"
        self.send_body(file.read_bytes(), f"{kind}; charset=utf-8" if kind.startswith("text/") else kind)

    def send_json(self, value, status=200):
        self.send_body(json.dumps(value).encode("utf-8"), "application/json; charset=utf-8", status)

    def send_body(self, body, content_type, status=200):
        try:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass  # the browser moved on to another stock

    def log_message(self, *args):
        pass


def main():
    server = ThreadingHTTPServer((config.HOST, config.PORT), Handler)
    print(f"Stock Dashboard on http://localhost:{config.PORT}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    server.server_close()


if __name__ == "__main__":
    main()
