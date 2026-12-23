// The Financials page: the statements as tables, with growth and margin lines on request.
import { esc, isNumber, money, percent1, periodLabel, short, signed } from "./format.js";
import { STATEMENTS, copyText, csvText, growth, isLatest, latestQuarter, margins, matchesSearch, statementFor } from "./statements.js";
import { lineKey, prefs, save, toggle } from "./prefs.js";
import { $, ICONS, copy, download, flash, onClick, segments, tabs } from "./ui.js";

const TITLES = Object.fromEntries(STATEMENTS.map(([key, title]) => [key, title]));
const NONE = '<span class="none">--</span>';

let stock = null;
let search = "";
let searchedTicker = "";

const starredOnly = () => prefs.statementTab.startsWith("starred-");
const activeTab = () => prefs.statementTab.replace("starred-", "");

/** What is on screen: [{key, title, statement}] after the starred and search filters. */
function visibleSections() {
  const keys = activeTab() === "all" ? STATEMENTS.map(([key]) => key) : [activeTab()];
  return keys.map(key => {
    const statement = statementFor(stock, key, prefs.span);
    const rows = statement.rows.filter(row =>
      (!starredOnly() || prefs.starredLines[lineKey(key, row.label)]) && matchesSearch(row.label, search));
    return { key, title: TITLES[key], statement: { periods: statement.periods, rows } };
  });
}

function toolButton(kind, key, label, on, hint) {
  return `<button type="button" class="tool ${kind}" data-line="${kind}" data-key="${esc(key)}" data-label="${esc(label)}" aria-pressed="${on}" title="${hint}">${ICONS[kind]}</button>`;
}

function subRow(label, cells) {
  return `<tr class="sub"><th scope="row"><span>${label}</span></th>${cells.map(cell => `<td>${cell}</td>`).join("")}</tr>`;
}

function rowHtml(key, row, periods) {
  const starred = Boolean(prefs.starredLines[lineKey(key, row.label)]);
  const showGrowth = Boolean(prefs.extraLines[lineKey(key, row.label, "growth")]);
  const canMargin = key !== "ratios";
  const showMargin = canMargin && Boolean(prefs.extraLines[lineKey(key, row.label, "margin")]);
  let html = `<tr><th scope="row"><div class="line"><span class="tools">
      ${toolButton("star", key, row.label, starred, starred ? "Remove star" : "Star this line")}
      ${toolButton("growth", key, row.label, showGrowth, "Show growth")}
      ${canMargin ? toolButton("margin", key, row.label, showMargin, key === "balance" ? "Show share of total assets" : "Show share of revenue") : ""}
    </span><span>${esc(row.label)}</span></div></th>
    ${row.values.map((text, index) => `<td${row.raw[index] < 0 ? ' class="minus"' : ""}>${text === "--" ? NONE : text}</td>`).join("")}</tr>`;
  if (showGrowth) {
    const label = prefs.span === "annual" ? "Growth a year" : prefs.growthMode === "qoq" ? "Growth on last quarter" : "Growth on last year";
    const format = row.kind === "percent" ? null : row.kind === "per_share" ? short : money;
    html += subRow(label, growth(row.raw, periods, { span: prefs.span, mode: prefs.growthMode, latest: latestQuarter(stock, key) }).map(cell =>
      (cell ? `<span class="${cell.rate < 0 && row.kind !== "shares" ? "neg" : ""}">${percent1(cell.rate)}</span>${format ? ` <small>${signed(cell.change, format)}</small>` : ""}` : NONE)));
  }
  if (showMargin) {
    html += subRow(key === "balance" ? "Of total assets" : "Of revenue",
      margins(stock, key, row, periods, prefs.span).map(value => (isNumber(value) ? percent1(value) : NONE)));
  }
  return html;
}

function tableHtml({ key, title, statement: { periods, rows } }, withTitle) {
  const heading = period => {
    const hint = isLatest(period) ? `${period === "TTM" ? "Twelve months" : "Latest quarter,"} to ${latestQuarter(stock, key)}` : period;
    return `<th title="${hint}">${periodLabel(period)}</th>`;
  };
  return `${withTitle ? `<h2>${title}</h2>` : ""}<div class="scroll"><table class="grid statement">
    <thead><tr><th>${key === "ratios" ? "" : "US dollars"}</th>${periods.map(heading).join("")}</tr></thead>
    <tbody>${rows.map(row => rowHtml(key, row, periods)).join("")}</tbody></table></div>`;
}

function renderTable() {
  const sections = visibleSections().filter(section => section.statement.rows.length);
  const empty = search ? "No lines match."
    : starredOnly() ? "No starred lines here. Turn off Starred only and click the star next to a line."
    : "Yahoo has no figures for this statement.";
  const scrolled = document.querySelector("#statement-body .scroll")?.scrollLeft; // keep the place when redrawing
  $("statement-body").innerHTML = sections.length
    ? sections.map(section => tableHtml(section, activeTab() === "all")).join("") : `<p class="empty">${empty}</p>`;
  // Where the columns don't fit, start at the newest.
  document.querySelectorAll("#statement-body .scroll").forEach(box => { box.scrollLeft = scrolled ?? box.scrollWidth; });
}

function renderControls() {
  $("statement-tabs").innerHTML = tabs("statement", [...STATEMENTS.map(([key, title]) => [key, title]), ["all", "All"]], activeTab());
  $("statement-options").innerHTML = `
    <button type="button" data-starred aria-pressed="${starredOnly()}">Starred only</button>
    ${segments("span", [["annual", "Annual"], ["quarterly", "Quarterly"]], prefs.span, "Periods")}
    ${prefs.span === "quarterly" ? segments("mode", [["yoy", "YoY"], ["qoq", "QoQ"]], prefs.growthMode, "Growth compared with") : ""}`;
}

function render() {
  renderControls();
  renderTable();
}

export function showFinancials(root, data) {
  if (data.ticker !== searchedTicker) search = "";
  stock = data;
  searchedTicker = data.ticker;
  root.innerHTML = `<div class="toolbar">
      <nav id="statement-tabs" class="chips" role="tablist" aria-label="Statements"></nav>
      <div id="statement-options" class="options"></div>
      <input id="statement-search" type="search" placeholder="Find a line" aria-label="Find a line" value="${esc(search)}" title="Separate several with commas">
      <button type="button" id="statement-copy" title="Copy for a spreadsheet, in billions">Copy</button>
      <button type="button" id="statement-csv" title="Download exact figures">CSV</button>
    </div>
    <div id="statement-body" class="card statements"></div>`;
  onClick(root, "[data-statement]", button => {
    save("statementTab", (starredOnly() ? "starred-" : "") + button.dataset.statement);
    render();
  });
  onClick(root, "[data-starred]", () => {
    save("statementTab", starredOnly() ? activeTab() : `starred-${activeTab()}`);
    render();
  });
  onClick(root, "[data-span]", button => { save("span", button.dataset.span); render(); });
  onClick(root, "[data-mode]", button => { save("growthMode", button.dataset.mode); render(); });
  onClick(root, "[data-line]", ({ dataset: { line, key, label } }) => {
    if (line === "star") toggle("starredLines", lineKey(key, label));
    else toggle("extraLines", lineKey(key, label, line));
    renderTable();
    // Redrawing dropped the focus; give it back to the same button for keyboard use.
    root.querySelector(`[data-line="${line}"][data-key="${key}"][data-label="${CSS.escape(label)}"]`)?.focus({ preventScroll: true });
  });
  $("statement-search").addEventListener("input", event => { search = event.target.value; renderTable(); });
  $("statement-copy").addEventListener("click", async event => {
    const button = event.currentTarget;
    try {
      await copy(copyText(visibleSections()));
      flash(button, "Copied");
    } catch {
      flash(button, "Failed");
    }
  });
  $("statement-csv").addEventListener("click", () =>
    download(`${stock.ticker}-${prefs.statementTab}-${prefs.span}.csv`, csvText(visibleSections())));
  render();
}
