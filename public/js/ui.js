// Small helpers for building the page.
export const $ = id => document.getElementById(id);

const icon = (path, size = 16) => `<svg viewBox="0 0 24 24" width="${size}" height="${size}" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${path}</svg>`;
export const ICONS = {
  star: icon('<path d="M12 3l2.8 5.7 6.2.9-4.5 4.4 1.1 6.2-5.6-2.9-5.6 2.9 1.1-6.2L3 9.6l6.2-.9z"/>'),
  growth: icon('<path d="M4 17l6-6 4 4 6-7M15 8h5v5"/>'),
  margin: icon('<path d="M19 5L5 19"/><circle cx="7.5" cy="7.5" r="2.5"/><circle cx="16.5" cy="16.5" r="2.5"/>'),
  close: icon('<path d="M6 6l12 12M18 6L6 18"/>'),
  sun: icon('<circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.93 4.93l1.41 1.41M17.66 17.66l1.41 1.41M2 12h2M20 12h2M4.93 19.07l1.41-1.41M17.66 6.34l1.41-1.41"/>'),
  moon: icon('<path d="M21 12.79A9 9 0 1 1 11.21 3 7 7 0 0 0 21 12.79z"/>'),
};

/** Buttons where one of several is on. options is [[value, label], ...]. */
export function segments(name, options, active, label) {
  return `<div class="segments" role="group" aria-label="${label}">${options.map(([value, text]) =>
    `<button type="button" data-${name}="${value}" aria-pressed="${value === active}">${text}</button>`).join("")}</div>`;
}

export function tabs(name, options, active) {
  return options.map(([value, text]) =>
    `<button type="button" role="tab" data-${name}="${value}" aria-selected="${value === active}">${text}</button>`).join("");
}

/** Run handler(element, event) for clicks on anything inside root that matches the selector. */
export function onClick(root, selector, handler) {
  root.addEventListener("click", event => {
    const target = event.target.closest(selector);
    if (target && root.contains(target)) handler(target, event);
  });
}

/** Change a button's text for a moment, to confirm what it did. */
export function flash(button, text) {
  const before = button.dataset.label || button.textContent;
  button.dataset.label = before;
  button.textContent = text;
  clearTimeout(button.timer);
  button.timer = setTimeout(() => { button.textContent = before; }, 1200);
}

export function download(name, text, type = "text/csv") {
  const link = document.createElement("a");
  link.href = URL.createObjectURL(new Blob([text], { type }));
  link.download = name;
  link.click();
  setTimeout(() => URL.revokeObjectURL(link.href), 1000);
}

/** Copy text. Browsers only offer the clipboard on localhost and https, so other addresses use a text box. */
export async function copy(text) {
  if (navigator.clipboard?.writeText) return navigator.clipboard.writeText(text);
  const box = document.createElement("textarea");
  box.value = text;
  box.style.cssText = "position:fixed;left:-9999px";
  document.body.append(box);
  box.select();
  const copied = document.execCommand("copy");
  box.remove();
  if (!copied) throw new Error("Copying is not available.");
}

/** Load a plain script once. */
export function loadScript(src) {
  return new Promise((resolve, reject) => {
    const script = document.createElement("script");
    script.src = src;
    script.onload = resolve;
    script.onerror = () => { script.remove(); reject(new Error(`Could not load ${src}`)); };
    document.head.append(script);
  });
}
