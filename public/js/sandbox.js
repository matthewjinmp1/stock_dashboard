// Sandbox: boxes of chosen metrics and formulas that can be dragged and resized.
import { esc } from "./format.js";
import { FORMATS, catalogFor, evaluateFormulas, formatResult, labelFor, variableName } from "./formulas.js";
import { ICONS, loadScript, onClick } from "./ui.js";

const STORAGE_KEY = "stock_sandbox_layout_v1";
const VERSION = 3;
const COLUMNS = 1200;

const newId = () => crypto.randomUUID?.() || `${Date.now()}-${Math.random().toString(16).slice(2)}`;
const between = (value, fallback, low, high) => Math.min(high, Math.max(low, Number.isFinite(+value) && value !== null ? +value : fallback));

const cleanFormula = formula => ({
  id: String(formula?.id || newId()),
  name: String(formula?.name || "Custom metric").slice(0, 80),
  expression: String(formula?.expression || "").slice(0, 500),
  format: FORMATS.includes(formula?.format) ? formula.format : "number",
});

const cleanBox = (box, index) => ({
  id: String(box?.id || newId()),
  title: String(box?.title || `Box ${index + 1}`).slice(0, 80),
  x: between(box?.x, (index * 400) % COLUMNS, 0, COLUMNS - 1),
  y: between(box?.y, 0, 0, 400000),
  w: between(box?.w, 400, 100, COLUMNS),
  h: between(box?.h, 296, 80, 40000),
  metrics: Array.isArray(box?.metrics) ? [...new Set(box.metrics.map(String))].slice(0, 30) : [],
  formulas: Array.isArray(box?.formulas) ? box.formulas.slice(0, 20).map(cleanFormula) : [],
});

export function cleanLayout(layout) {
  return { version: VERSION, widgets: (Array.isArray(layout?.widgets) ? layout.widgets : []).slice(0, 30).map(cleanBox) };
}

function savedLayout() {
  try {
    return cleanLayout(JSON.parse(localStorage.getItem(STORAGE_KEY)));
  } catch {
    return cleanLayout(null);
  }
}

/** The grid and formula libraries are large, so they load the first time Sandbox is opened. */
function loadLibraries() {
  const style = Object.assign(document.createElement("link"), { rel: "stylesheet", href: "vendor/gridstack.min.css" });
  document.head.prepend(style);
  return Promise.all([loadScript("vendor/gridstack-all.js"), loadScript("vendor/math.js")]);
}

export function createSandbox() {
  const layout = savedLayout();
  let root = null, metrics = null, grid = null;

  const persist = () => localStorage.setItem(STORAGE_KEY, JSON.stringify(layout));
  const find = id => layout.widgets.find(box => box.id === id);

  function destroy() {
    grid?.destroy(false);
    grid = null;
  }

  function boxHtml(box, catalog, results) {
    const values = [
      ...box.metrics.map(key => catalog.find(item => item.key === key)).filter(Boolean).map(item => [item.label, item.display]),
      ...box.formulas.map(formula => {
        const { raw, error } = results.get(formula.id);
        return [formula.name, error ? "--" : formatResult(raw, formula.format), error];
      }),
    ];
    return `<div class="grid-stack-item" gs-id="${esc(box.id)}" gs-x="${box.x}" gs-y="${box.y}" gs-w="${box.w}" gs-h="${box.h}">
      <section class="grid-stack-item-content card box">
        <header><h2>${esc(box.title)}</h2>
          <button type="button" class="quiet" data-edit="${esc(box.id)}">Edit</button>
          <button type="button" class="quiet" data-delete="${esc(box.id)}">Delete</button></header>
        ${values.length ? `<dl class="facts">${values.map(([label, value, error]) =>
          `<div><dt>${esc(label)}${error ? `<small class="neg">${esc(error)}</small>` : ""}</dt><dd>${esc(value)}</dd></div>`).join("")}</dl>`
          : '<p class="empty">Edit this box to add metrics or formulas.</p>'}
      </section></div>`;
  }

  function render(target, currentMetrics) {
    destroy();
    root = target;
    metrics = currentMetrics;
    const catalog = catalogFor(metrics);
    const results = evaluateFormulas(window.math, catalog, layout.widgets.flatMap(box => box.formulas));
    root.innerHTML = `<div class="sandbox">
      <div class="toolbar"><p>${layout.widgets.length ? "Drag a box by its title. Drag an edge to resize it."
        : "Build your own board: add a box, choose metrics, and combine them with formulas."}</p>
        <button type="button" data-add>Add box</button></div>
      <div class="grid-stack">${layout.widgets.map(box => boxHtml(box, catalog, results)).join("")}</div>
      <dialog aria-label="Edit box"></dialog></div>`;
    const view = root.firstElementChild;
    onClick(view, "[data-add]", addBox);
    onClick(view, "[data-edit]", button => edit(button.dataset.edit));
    onClick(view, "[data-delete]", button => {
      layout.widgets = layout.widgets.filter(box => box.id !== button.dataset.delete);
      persist();
      render(root, metrics);
    });
    grid = window.GridStack.init({
      column: COLUMNS, cellHeight: 1, float: true, margin: 6, minRow: 220, handle: ".box > header",
      resizable: { handles: "e,se,s,sw,w" }, columnOpts: { columnMax: COLUMNS, breakpoints: [{ w: 720, c: 1 }] },
    }, view.querySelector(".grid-stack"));
    grid.on("change", (_event, items) => {
      if (grid.getColumn() !== COLUMNS) return; // the narrow one-column arrangement is not the saved one
      for (const item of items || []) {
        const box = find(item.id || item.el?.getAttribute("gs-id"));
        if (box) for (const side of ["x", "y", "w", "h"]) if (Number.isFinite(item[side])) box[side] = item[side];
      }
      persist();
    });
  }

  function addBox() {
    const below = Math.max(0, ...layout.widgets.map(box => box.y + box.h));
    const box = cleanBox({ x: 0, y: below }, layout.widgets.length);
    layout.widgets.push(box);
    persist();
    render(root, metrics);
    edit(box.id);
  }

  function edit(id) {
    const dialog = root.querySelector("dialog");
    const catalog = catalogFor(metrics);
    const draft = structuredClone(find(id));

    const formulaHtml = formula => `<div class="formula" data-formula="${esc(formula.id)}">
      <label>Name<input name="name" maxlength="80" value="${esc(formula.name)}"></label>
      <label class="wide">Formula<input name="expression" maxlength="500" spellcheck="false" value="${esc(formula.expression)}" placeholder="market_cap / revenue"></label>
      <label>Shown as<select name="format">${FORMATS.map(format => `<option value="${format}"${format === formula.format ? " selected" : ""}>${labelFor(format)}</option>`).join("")}</select></label>
      <label>Insert a value<select data-insert><option value="">Choose…</option>${[...catalog,
        ...draft.formulas.filter(other => other !== formula).map(other => ({ variable: variableName(other.name), label: other.name }))]
        .map(item => `<option value="${esc(item.variable)}">${esc(item.label)}</option>`).join("")}</select></label>
      <button type="button" class="quiet" data-remove>Remove</button></div>`;

    function draw() {
      dialog.innerHTML = `<form method="dialog">
        <header><h2>Edit box</h2><button type="button" class="icon-button" data-cancel title="Close">${ICONS.close}</button></header>
        <label>Box name<input name="title" maxlength="80" required value="${esc(draft.title)}"></label>
        <h3>Metrics</h3>
        <input type="search" data-filter placeholder="Find a metric" aria-label="Find a metric">
        <div class="choices">${catalog.map(item => `<label data-text="${esc(`${item.label} ${item.variable}`.toLowerCase())}">
          <input type="checkbox" value="${esc(item.key)}"${draft.metrics.includes(item.key) ? " checked" : ""}>${esc(item.label)}<small>${esc(item.display)}</small></label>`).join("")}</div>
        <h3>Formulas <button type="button" data-new>Add formula</button></h3>
        <p class="hint">Use names such as <code>market_cap</code>. Percentages are fractions: 5% is 0.05.</p>
        ${draft.formulas.map(formulaHtml).join("")}
        <footer><button type="button" data-cancel>Cancel</button><button type="submit" class="primary">Save</button></footer></form>`;
    }
    const readDraft = () => {
      draft.title = dialog.querySelector('[name="title"]').value;
      dialog.querySelectorAll("[data-formula]").forEach(row => Object.assign(draft.formulas.find(formula => formula.id === row.dataset.formula),
        Object.fromEntries(["name", "expression", "format"].map(name => [name, row.querySelector(`[name="${name}"]`).value]))));
    };
    const redraw = change => { readDraft(); change(); draw(); };

    draw();
    dialog.oninput = event => {
      if (event.target.matches("[data-filter]")) {
        const text = event.target.value.trim().toLowerCase();
        dialog.querySelectorAll(".choices label").forEach(label => { label.hidden = !label.dataset.text.includes(text); });
      }
    };
    dialog.onchange = event => {
      if (event.target.type === "checkbox") {
        draft.metrics = event.target.checked ? [...draft.metrics, event.target.value] : draft.metrics.filter(key => key !== event.target.value);
      } else if (event.target.matches("[data-insert]") && event.target.value) {
        const input = event.target.closest("[data-formula]").querySelector('[name="expression"]');
        input.setRangeText(event.target.value, input.selectionStart, input.selectionEnd, "end");
        event.target.value = "";
        input.focus();
      }
    };
    dialog.onclick = event => {
      const button = event.target.closest("button");
      if (button?.matches("[data-cancel]")) dialog.close();
      if (button?.matches("[data-new]")) redraw(() => draft.formulas.push(cleanFormula({ name: `Formula ${draft.formulas.length + 1}` })));
      if (button?.matches("[data-remove]")) {
        const gone = button.closest("[data-formula]").dataset.formula;
        redraw(() => { draft.formulas = draft.formulas.filter(formula => formula.id !== gone); });
      }
    };
    dialog.onsubmit = event => {
      event.preventDefault();
      readDraft();
      const { id: _id, x, y, w, h, ...content } = cleanBox(draft, 0);
      Object.assign(find(id), content); // it may have been moved meanwhile, so its place stays
      persist();
      dialog.close();
      render(root, metrics);
    };
    dialog.showModal();
  }

  return { ready: loadLibraries(), render, destroy };
}
