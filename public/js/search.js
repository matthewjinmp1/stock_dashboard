// The search box and the row of starred and recent stocks. Suggestions come from the app's own list.
import { esc } from "./format.js";
import { prefs, save } from "./prefs.js";
import { $, onClick } from "./ui.js";

const RECENT_SHOWN = 6;
let choose = () => {};
let results = [];
let active = -1;
let requested = 0;

async function companies(query) {
  try {
    const response = await fetch(`/api/companies?${new URLSearchParams(query)}`);
    return response.ok ? await response.json() : [];
  } catch {
    return [];
  }
}

const logo = company => (company.logo ? `<img src="${esc(company.logo)}" alt="" loading="lazy" onerror="this.remove()">` : "");

function draw(heading = "") {
  $("search-results").innerHTML = (heading ? `<p>${heading}</p>` : "") + results.map((company, index) =>
    `<button type="button" role="option" id="result-${index}" data-ticker="${esc(company.ticker)}" aria-selected="${index === active}">
      <span class="mark">${logo(company)}</span><b>${esc(company.ticker)}</b><span>${esc(company.name)}</span></button>`).join("");
  const show = results.length > 0;
  $("search-results").hidden = !show;
  $("search-input").setAttribute("aria-expanded", show);
  $("search-input").setAttribute("aria-activedescendant", active >= 0 ? `result-${active}` : "");
}

function hide() {
  requested += 1; // ignore any answer still on its way
  results = [];
  active = -1;
  draw();
}

async function suggest(text) {
  const request = ++requested;
  const known = [...new Set([...prefs.starred, ...prefs.recent])].slice(0, 8);
  const found = text ? await companies({ q: text }) : known.length ? await companies({ tickers: known }) : [];
  if (request !== requested) return;
  results = found;
  active = -1;
  draw(text ? "" : "Starred and recent");
}

/** What pressing Enter means: a ticker typed exactly, a company whose name was typed, or the text itself. */
export function pickTicker(text, found) {
  const typed = text.trim().toUpperCase();
  if (found.some(company => company.ticker === typed)) return typed;
  const named = found.find(company => company.name.toUpperCase().startsWith(typed));
  if (named) return named.ticker;
  return /\s/.test(typed) && found[0] ? found[0].ticker : typed;
}

function go(ticker) {
  if (!ticker) return;
  $("search-input").value = "";
  $("search-input").blur();
  hide();
  choose(ticker);
}

/** The row under the header: starred stocks (drag to reorder), then recent ones. */
export function drawQuick(current) {
  const recent = prefs.recent.filter(ticker => !prefs.starred.includes(ticker)).slice(0, RECENT_SHOWN);
  const chip = (ticker, starred) => `<button type="button" data-ticker="${esc(ticker)}"${starred ? ' draggable="true" class="starred"' : ""}${ticker === current ? ' aria-current="true"' : ""}>${esc(ticker)}</button>`;
  $("quick").innerHTML = prefs.starred.map(ticker => chip(ticker, true)).join("")
    + (prefs.starred.length && recent.length ? "<i></i>" : "") + recent.map(ticker => chip(ticker, false)).join("");
  $("quick").hidden = !prefs.starred.length && !recent.length;
}

function setupDragging(row, currentTicker) {
  let dragged = null;
  row.addEventListener("dragstart", event => {
    dragged = event.target.closest(".starred");
    if (dragged) event.dataTransfer.effectAllowed = "move";
  });
  row.addEventListener("dragover", event => {
    const over = event.target.closest(".starred");
    if (!dragged || !over) return;
    event.preventDefault();
    const box = over.getBoundingClientRect();
    if (over !== dragged) over[event.clientX < box.left + box.width / 2 ? "before" : "after"](dragged);
  });
  row.addEventListener("drop", event => event.preventDefault());
  row.addEventListener("dragend", () => {
    if (!dragged) return;
    dragged = null;
    save("starred", [...row.querySelectorAll(".starred")].map(chip => chip.dataset.ticker));
    drawQuick(currentTicker());
  });
}

export function setup(onChoose, currentTicker) {
  choose = onChoose;
  const input = $("search-input");
  let timer;
  input.addEventListener("focus", () => suggest(input.value.trim()));
  input.addEventListener("input", () => {
    clearTimeout(timer);
    timer = setTimeout(() => suggest(input.value.trim()), 80);
  });
  input.addEventListener("keydown", event => {
    if (event.key === "Escape") { hide(); input.blur(); }
    if ((event.key === "ArrowDown" || event.key === "ArrowUp") && results.length) {
      event.preventDefault();
      active = (active + (event.key === "ArrowDown" ? 1 : active < 0 ? 0 : -1) + results.length) % results.length;
      draw(input.value.trim() ? "" : "Starred and recent");
    }
  });
  $("search").addEventListener("submit", async event => {
    event.preventDefault();
    clearTimeout(timer);
    const text = input.value.trim();
    if (active >= 0) go(results[active].ticker);
    else if (text) go(pickTicker(text, await companies({ q: text })));
  });
  onClick($("search-results"), "[data-ticker]", button => go(button.dataset.ticker));
  document.addEventListener("pointerdown", event => { if (!event.target.closest("#search")) hide(); });
  document.addEventListener("keydown", event => {
    if (event.key === "/" && !event.target.closest("input, textarea, select")) { event.preventDefault(); input.focus(); }
  });
  onClick($("quick"), "[data-ticker]", button => choose(button.dataset.ticker));
  setupDragging($("quick"), currentTicker);
}
