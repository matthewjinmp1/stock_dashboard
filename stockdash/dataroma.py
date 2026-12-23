"""Superinvestor ownership and insider trades from Dataroma. Off by default (see config)."""
import html
import re
import urllib.request

from .config import BROWSER_USER_AGENT
from .quotes import is_plain_symbol


def page_text(markup):
    text = re.sub(r"(?is)<script.*?</script>|<style.*?</style>", " ", markup or "")
    text = re.sub(r"(?i)<br\s*/?>|</tr>|</p>|</div>|</li>|</h[1-6]>", "\n", text)
    text = html.unescape(re.sub(r"(?s)<[^>]+>", " ", text))
    return re.sub(r"\n\s*", "\n", re.sub(r"[ \t\r\f\v]+", " ", text)).strip()


def parse_stock_page(ticker, markup):
    text = page_text(markup)

    def find(pattern):
        match = re.search(pattern, text, flags=re.I)
        return match.group(1).strip() if match else None

    data = {
        "source": "Dataroma",
        "sourceUrl": f"https://www.dataroma.com/m/stock.php?sym={ticker}",
        "ownershipCount": find(r"Ownership count:\s*([\d,]+)"),
        "ownershipRank": find(r"Ownership rank:\s*([\d,]+)"),
        "portfolioPercent": find(r"% of all portfolios:\s*([\d.,]+%)"),
        "holdPrice": find(r"Hold Price\s*\*?\s*:\s*(\$?[\d.,]+)"),
    }
    found = any(data[key] for key in ("ownershipCount", "ownershipRank", "portfolioPercent", "holdPrice"))
    for key, word in (("insiderBuys", "Buys"), ("insiderSells", "Sells")):
        match = re.search(rf"\b{word}\s+([\d,]+)\s+(\$[\d,]+)", text, flags=re.I)
        if match:
            data[key] = {"transactions": match.group(1), "total": match.group(2)}
            found = True
    return data if found else None


def fetch(ticker):
    """Ownership numbers for one stock, or None. Never raises: the page works without them."""
    if not is_plain_symbol(ticker):
        return None
    request = urllib.request.Request(f"https://www.dataroma.com/m/stock.php?sym={ticker}", headers={
        "User-Agent": BROWSER_USER_AGENT,
        "Accept": "text/html,application/xhtml+xml",
        "Referer": "https://www.dataroma.com/",
    })
    try:
        with urllib.request.urlopen(request, timeout=4) as response:
            return parse_stock_page(ticker, response.read().decode("utf-8", "replace"))
    except Exception as error:
        print(f"Dataroma has nothing for {ticker}: {error}")
        return None
