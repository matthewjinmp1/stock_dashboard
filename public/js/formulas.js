// Sandbox formulas: the values they can use, checking them, and working them out in order.
import { isNumber, money, percent, short } from "./format.js";

export const FORMATS = ["number", "percent", "money", "multiple"];
const FUNCTIONS = new Set(["abs", "ceil", "floor", "max", "min", "pow", "round", "sqrt"]);
const OPERATORS = new Set(["add", "subtract", "multiply", "divide", "pow", "mod", "unaryMinus", "unaryPlus"]);
const NODES = new Set(["ConstantNode", "SymbolNode", "OperatorNode", "ParenthesisNode", "FunctionNode"]);
const LABELS = {
  margin: "Adjusted Operating Margin", cy_growth: "CY Revenue Growth", ny_growth: "NY Revenue Growth",
  derivedEnterpriseValue: "Our Enterprise Value", ev: "Enterprise Value Used", income: "Operating Income",
  adj_income: "Adjusted Operating Income", afterTaxAdjIncome: "Adjusted Net Income", medianTaxRate: "Tax Rate",
  shortFloat: "Short % Shares Outstanding", ev_adj_ebit: "Adjusted PE", ev_cy_ebit: "CY Adjusted PE", ev_ny_ebit: "NY Adjusted PE",
  netDebtAdjIncome: "Net Debt / Adjusted Net Income", capexAdjIncome: "Investment Rate", rndAdjIncome: "R&D / Adjusted Operating Income",
  roc: "ROC", adjEbitGrossPpe: "ROGPPE", da: "Depreciation & Amortization", grossPpe: "Gross PP&E",
};

/** The name a value has in a formula: "marketCap" and "Market Cap" are both market_cap. */
export function variableName(text) {
  const name = String(text || "").replace(/([a-z0-9])([A-Z])/g, "$1_$2").replace(/[^A-Za-z0-9]+/g, "_").replace(/^_+|_+$/g, "").toLowerCase();
  return !name ? "value" : /^\d/.test(name) ? `value_${name}` : name;
}

export const labelFor = key => LABELS[key] || key.replace(/([a-z0-9])([A-Z])/g, "$1 $2").replace(/[_-]+/g, " ")
  .replace(/\b\w/g, letter => letter.toUpperCase()).replace(/\b(Cy|Ny|Gp|Eps)\b/g, word => word.toUpperCase());

/** Every metric a box can show or a formula can use, by name. */
export function catalogFor(metrics) {
  return Object.entries(metrics).map(([key, { raw, display }]) =>
    ({ key, label: labelFor(key), variable: variableName(key), raw: isNumber(raw) ? raw : null, display }))
    .sort((a, b) => a.label.localeCompare(b.label));
}

/** Parse one formula, allowing only plain arithmetic on known names. {node, uses, error} */
export function checkFormula(math, expression, known) {
  if (!String(expression || "").trim()) return { error: "Add a formula." };
  try {
    const node = math.parse(expression), uses = new Set();
    node.traverse(child => {
      if (!NODES.has(child.type)) throw new Error(`${child.type.replace("Node", "")} expressions are not allowed.`);
      if (child.type === "ConstantNode" && typeof child.value !== "number") throw new Error("Only numbers and names can be used.");
      if (child.type === "OperatorNode" && !OPERATORS.has(child.fn)) throw new Error("That operator is not allowed.");
      if (child.type === "FunctionNode" && !FUNCTIONS.has(child.fn?.name)) throw new Error(`Function "${child.fn?.name || ""}" is not allowed.`);
      if (child.type !== "SymbolNode" || FUNCTIONS.has(child.name) || child.name === "pi" || child.name === "e") return;
      if (!known.has(child.name)) throw new Error(`Unknown value "${child.name}".`);
      uses.add(child.name);
    });
    return { node, uses: [...uses], error: "" };
  } catch (error) {
    return { error: error.message || "This formula can't be read." };
  }
}

/** Work out every formula, including those that use each other's results: Map(id -> {raw, error}). */
export function evaluateFormulas(math, catalog, formulas) {
  const scope = new Map([["pi", Math.PI], ["e", Math.E], ...catalog.filter(item => item.raw !== null).map(item => [item.variable, item.raw])]);
  const values = new Set(catalog.map(item => item.variable));
  const named = formulas.map(formula => ({ ...formula, alias: variableName(formula.name) }));
  const aliases = new Set(named.map(formula => formula.alias));
  const known = new Set([...values, ...aliases]);
  const results = new Map();
  const fail = (formula, error) => results.set(formula.id, { raw: null, error });

  let waiting = [];
  for (const formula of named) {
    if (values.has(formula.alias)) fail(formula, `"${formula.name}" is already the name of a value.`);
    else if (named.filter(other => other.alias === formula.alias).length > 1) fail(formula, `Two formulas are called "${formula.name}".`);
    else {
      const checked = checkFormula(math, formula.expression, known);
      const missing = checked.uses?.find(name => !aliases.has(name) && !scope.has(name));
      if (checked.error) fail(formula, checked.error);
      else if (missing) fail(formula, `${missing} is not available for this stock.`);
      else waiting.push({ ...formula, ...checked });
    }
  }
  while (waiting.length) {
    const ready = waiting.filter(formula => formula.uses.every(name => scope.has(name)));
    if (!ready.length) break;
    for (const formula of ready) {
      try {
        const raw = Number(formula.node.compile().evaluate(scope));
        if (!Number.isFinite(raw)) throw new Error("The result is not a number.");
        scope.set(formula.alias, raw);
        results.set(formula.id, { raw, error: "" });
      } catch (error) {
        fail(formula, error.message || "This could not be worked out.");
      }
    }
    waiting = waiting.filter(formula => !ready.includes(formula));
  }
  waiting.forEach(formula => fail(formula, formula.uses.some(name => waiting.some(other => other.alias === name))
    ? "These formulas depend on each other." : "It uses a formula that has a problem."));
  return results;
}

export function formatResult(value, format) {
  if (!isNumber(value)) return "--";
  return { percent, money, multiple: number => `${short(number)}x` }[format]?.(value) ?? short(value);
}
