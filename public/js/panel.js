// The side panel: how a number was worked out, or what loading the stock took. One at a time.
import { esc, longDate, parseDate } from "./format.js";
import { $, ICONS, onClick } from "./ui.js";

let current = null; // builds the content, so it can be drawn again when an assumption changes

const steps = rows => (rows.length ? `<dl class="facts">${rows.map(([label, value]) =>
  `<div><dt>${esc(label)}</dt><dd>${esc(value)}</dd></div>`).join("")}</dl>` : "");

function workingHtml({ title, top, bottom, result, formula, minus, steps: rows }) {
  return `<h2>${esc(title)}</h2>
    <p class="answer">${esc(result[1])}</p>
    <div class="sum">
      <div><small>${esc(top[0])}</small><b>${esc(top[1])}</b></div>
      <span>${minus ? "−" : "÷"}</span>
      <div><small>${esc(bottom[0])}</small><b>${esc(bottom[1])}</b></div>
    </div>
    <p class="hint">${esc(formula)}</p>${steps(rows)}`;
}

/** What the last load did. */
export function loadingDetails(stock) {
  const { source, totalSeconds, stages } = stock.fetchTiming;
  const how = { fresh: `${stock.fetchCount} requests to Yahoo and Nasdaq took ${totalSeconds.toFixed(1)} seconds, several at a time.`,
    saved: "This came from the copy saved earlier today, without contacting Yahoo.", test: "This is a made-up company. Nothing was contacted." }[source];
  return `<h2>Where this came from</h2><p>${how}</p>${steps(stages.map(stage =>
    [stage.label, stage.status === "ok" ? `${stage.seconds.toFixed(2)}s` : "failed"]))}
    <p class="hint">Figures are fetched once a day per stock, or when you press Refresh. Saved ${longDate(parseDate(stock.pulledAt))}.</p>`;
}

function draw() {
  const content = current?.();
  if (!content) return close();
  $("panel").innerHTML = `<button type="button" class="icon-button close" title="Close (Esc)">${ICONS.close}</button>${
    typeof content === "string" ? content : workingHtml(content)}`;
}

export function close() {
  current = null;
  $("panel").hidden = true;
}

/** Open with a function that returns HTML or an explanation. */
export function open(build) {
  current = build;
  $("panel").hidden = false;
  draw();
}
open.refresh = () => { if (current) draw(); };

export function setup() {
  onClick($("panel"), ".close", close);
  document.addEventListener("keydown", event => { if (event.key === "Escape") close(); });
  document.addEventListener("pointerdown", event => {
    // Clicking another number swaps the content, and editing an assumption updates it.
    if (current && !event.target.closest("#panel, [data-explain], [data-loading], .assumptions")) close();
  });
}
