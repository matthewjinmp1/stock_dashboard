// Opens stocks and pages. The address stays "/": each tab keeps its own stock in its history, and a
// new visit opens the last one looked at. Links with ?ticker=AAPL open that stock.
import { ago, esc, money, percent } from "./format.js";
import { PAGES, lastTicker, prefs, rememberTicker, save, toggleStarred } from "./prefs.js";
import { showFinancials } from "./financials-view.js";
import { showMetrics } from "./metrics-view.js";
import * as panel from "./panel.js";
import * as search from "./search.js";
import { $, ICONS, onClick, tabs } from "./ui.js";

const COOLDOWN_MS = 60000;
let ticker = "";    // the stock on screen, or being loaded
let stock = null;   // its data, once here
let loading = 0;    // counts loads, so a slow answer for an earlier stock is ignored
let timer = null;

// ---- header ----

function headerHtml() {
  const name = stock?.companyName || "";
  const price = stock?.metrics.currentPrice.raw, cap = stock?.metrics.marketCap.raw;
  const starred = prefs.starred.includes(ticker);
  const facts = stock ? [
    price ? `<b>$${price.toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}</b>` : "",
    cap ? `${money(cap)} market cap` : "",
    stock.financialCurrency !== "USD" ? `<span title="Accounts are kept in ${esc(stock.financialCurrency)}">1 ${esc(stock.financialCurrency)} = $${+stock.usdFxRate.toPrecision(3)}</span>` : "",
    `<button type="button" class="link" data-loading title="${esc(new Date(stock.pulledAt).toLocaleString())}">Refreshed ${ago(stock.pulledAt)}</button>`,
  ] : ['<span id="waiting">Loading…</span>'];
  return `${stock?.companyLogo ? `<img src="${esc(stock.companyLogo)}" alt="" onerror="this.remove()">` : ""}
    <div class="name"><h1>${esc(ticker)} <span>${esc(name)}</span></h1><p>${facts.filter(Boolean).join("")}</p></div>
    <div class="actions">
      <button type="button" data-star class="star-button" aria-pressed="${starred}"${stock || starred ? "" : " disabled"}>${ICONS.star}${starred ? "Starred" : "Star"}</button>
      <button type="button" data-refresh>Refresh</button>
    </div>`;
}

function drawHeader() {
  $("stock-header").innerHTML = headerHtml();
  search.drawQuick(ticker);
  drawCooldown();
}

function drawCooldown() {
  const button = document.querySelector("[data-refresh]");
  if (!button) return;
  const left = stock ? COOLDOWN_MS - (Date.now() - new Date(stock.pulledAt)) : 0;
  button.disabled = !stock || left > 0;
  button.title = left > 0 ? "Just refreshed. Available again in a minute." : "Ask Yahoo for the latest figures";
}

function notice(text, bad = false) {
  $("notice").textContent = text;
  $("notice").classList.toggle("bad", bad);
  $("notice").hidden = !text;
}

// ---- pages ----

function infoHtml() {
  const website = /^https?:\/\//.test(stock.website) ? stock.website : "";
  const facts = [["Sector", esc(stock.sector)], ["Industry", esc(stock.industry)],
    ["Website", website && `<a href="${esc(website)}" target="_blank" rel="noopener">${esc(website.replace(/^https?:\/\/(www\.)?|\/$/g, ""))}</a>`],
    ["Accounts kept in", esc(stock.financialCurrency)], ["Dividend yield", percent(stock.metrics.dividendYield.raw)]].filter(([, value]) => value && value !== "--");
  return `<section class="card info"><p>${esc(stock.companyDescription) || "Yahoo has no description of this company."}</p>
    <dl class="facts">${facts.map(([label, value]) => `<div><dt>${label}</dt><dd>${value}</dd></div>`).join("")}</dl></section>`;
}

function drawPage() {
  $("pages").innerHTML = tabs("page", PAGES.map(name => [name, name[0].toUpperCase() + name.slice(1)]), prefs.page);
  const page = document.createElement("div"); // a new one each time, so old click handlers go with the old page
  $("page").replaceChildren(page);
  if (prefs.page === "metrics") showMetrics(page, stock, panel.open);
  else if (prefs.page === "financials") showFinancials(page, stock);
  else page.innerHTML = infoHtml();
}

// ---- loading ----

async function load(next, refresh = false) {
  const request = ++loading, started = performance.now();
  panel.close();
  ticker = next;
  if (!refresh) stock = null;
  document.title = `${ticker} · Stock Dashboard`;
  $("welcome").hidden = true;
  $("stock").hidden = false;
  $("stock-body").hidden = !stock;
  $("stock").classList.toggle("busy", Boolean(stock));
  notice(stock ? "Asking Yahoo for the latest figures…" : "");
  drawHeader();
  clearInterval(timer);
  timer = setInterval(() => {
    const seconds = (performance.now() - started) / 1000;
    if ($("waiting") && seconds > 0.5) $("waiting").textContent = `Asking Yahoo… ${seconds.toFixed(0)}s`;
  }, 250);

  let data = null, error = "";
  try {
    const response = await fetch(`/api/stock/${encodeURIComponent(ticker)}${refresh ? "?refresh=1" : ""}`);
    const answer = await response.json();
    if (response.ok) data = answer;
    else error = answer.error;
  } catch {
    error = "The app's server did not answer. Is it running?";
  }
  if (request !== loading) return;
  clearInterval(timer);
  $("stock").classList.remove("busy");
  if (data) {
    stock = data;
    if (!refresh) rememberTicker(ticker);
    notice(data.refreshError ? `${data.refreshError} Showing the figures from ${ago(data.pulledAt)}.` : "", true);
  } else {
    notice(error, true);
  }
  drawHeader();
  if ($("waiting")) $("waiting").textContent = "Not loaded";
  $("stock-body").hidden = !stock;
  if (data) drawPage();
}

/** Open a stock because the user asked for it. */
function openStock(next) {
  if (next !== ticker) history.pushState({ ticker: next }, "", "/");
  window.scrollTo(0, 0);
  load(next);
}

// ---- theme: light or dark, starting from the Mac's setting ----

const isDark = () => (document.documentElement.dataset.theme || (matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light")) === "dark";
function drawTheme() {
  $("theme").innerHTML = isDark() ? ICONS.sun : ICONS.moon;
  $("theme").title = isDark() ? "Switch to light mode" : "Switch to dark mode";
}

function start() {
  drawTheme();
  $("theme").addEventListener("click", () => {
    const theme = isDark() ? "light" : "dark";
    document.documentElement.dataset.theme = theme;
    localStorage.setItem("stock_theme", theme);
    drawTheme();
  });
  panel.setup();
  search.setup(openStock, () => ticker);
  onClick($("stock-header"), "[data-star]", () => { toggleStarred(ticker); drawHeader(); });
  onClick($("stock-header"), "[data-refresh]", () => load(ticker, true));
  onClick($("stock-header"), "[data-loading]", () => panel.open(() => stock && panel.loadingDetails(stock)));
  onClick($("pages"), "[data-page]", button => { panel.close(); save("page", button.dataset.page); drawPage(); });
  window.addEventListener("popstate", event => { if (event.state?.ticker) load(event.state.ticker); });
  setInterval(() => { // keep "Refreshed 5 minutes ago" and the Refresh button true
    const link = document.querySelector("[data-loading]");
    if (link && stock) link.textContent = `Refreshed ${ago(stock.pulledAt)}`;
    if (stock && !$("stock").classList.contains("busy")) drawCooldown();
  }, 15000);

  const linked = new URLSearchParams(location.search).get("ticker")?.trim().toUpperCase();
  const first = linked || history.state?.ticker || lastTicker() || prefs.recent[0];
  search.drawQuick(first);
  if (first) {
    history.replaceState({ ticker: first }, "", "/");
    load(first);
  } else {
    $("welcome").hidden = false;
    $("search-input").focus();
  }
}

start();
