# Stock Dashboard

Type a ticker or company name and see its valuation, growth, margins, returns and full financial statements.
Runs at http://localhost:3000.

## What it shows

- **Metrics**: multiples on trailing, current-year and next-year figures, yearly growth and margins, returns,
  analyst targets and ratings. Dotted numbers open their working. The four assumptions at the top (adjusted
  operating margin, revenue growth this year and next, tax rate) can be typed over per stock, and everything
  built on them follows. Sandbox is a board of your own boxes and formulas.
- **Financials**: income statement, balance sheet, cash flow and ratios, annual or quarterly, in US dollars.
  Star lines, show growth or margins under a line, search, copy for a spreadsheet, or download a CSV.
- **Info**: what the company does.

Choices, stars and assumptions are saved on the server, so they follow you between browsers.

## Where the data comes from

- Yahoo Finance (through `yfinance`) for everything except the bid and ask, which come from Nasdaq.
- About 13 requests per stock, only when it is opened for the first time that day or when Refresh is
  pressed (at most once a minute). Statements and estimates another app already fetched today come from the
  Stock Data app's shared store (`../stock_data`, which must stay put). Everything else, including search, uses saved data.
- Company names and logo addresses come from the AI Stock Scorer's company list (`../ai_stock_scorer/companies.db`, refreshed every weekday), and tickers it lacks from the Stock Data app. `companies.db` here is an old copy, used only if that list is missing. Logo pictures load from CompaniesMarketCap.
- Superinvestor and insider figures from Dataroma are off; start with `ENABLE_DATAROMA_FETCHES=1` to include them.

Good to know:

- **Adjusted** operating income leaves out one-off items; "Adjusted PE" is enterprise value over that income after
  tax. Forward figures are discounted at 10% a year.
- **MRQ** is the most recent quarter's balance sheet. **TTM** is the last twelve months.
- Yahoo stopped sending diluted share counts, EPS and EBITDA in December 2026. Shares outstanding stand in for
  diluted shares (within about 1.5%), and EBITDA is worked out from operating income plus depreciation.

## Running it

    ./start_server.sh     # restarts itself when the Python code changes
    ./run_tests.sh        # no internet needed

Needs Python 3.9 or later with `yfinance`. The ticker `TEST` shows a made-up company.

## How the code is laid out

- `server.py`: web addresses only. `stockdash/` does the work: `yahoo.py` fetches, `statements.py` builds the
  statements, `metrics.py` the headline numbers, `service.py` puts them together, `cache.py` saves them.
- `public/js/`: `statements.js`, `valuation.js`, `calc.js` and `formulas.js` are plain calculations;
  the `*-view.js` files, `panel.js`, `search.js` and `sandbox.js` draw the page; `app.js` ties them together.
- `tests/`: Python tests, and `tests/js/` for the page's calculations.
