// How each clickable number was worked out: {title, top, bottom, result, formula, steps}.
import { longDate, money, parseDate, percent, short, signed } from "./format.js";
import { DISCOUNT_RATE, discountFor } from "./valuation.js";
import { latestQuarter } from "./statements.js";

const NET_INCOME_FORMULA = "Adj operating income × (1 − tax rate)";

/** The explanation for one metric, or null if it has none. */
export function explain(data, metrics, name) {
  const show = key => metrics[key]?.display ?? "--";
  const raw = key => metrics[key]?.raw ?? null;
  const step = (label, key) => [label, show(key)];
  const ttm = `12 months to ${longDate(parseDate(latestQuarter(data)))}`;

  /** A multiple of price or value: top ÷ bottom. */
  const multiple = (title, top, bottom, key, steps, formula) => ({
    title, top, bottom, result: [title, show(key)], formula: formula || `${top[0]} ÷ ${bottom[0]}`, steps,
  });
  const cap = step("Market cap", "marketCap"), value = step(data.valuationLabel, "ev"), price = step("Price", "currentPrice");
  const tax = step("Tax rate", "medianTaxRate");
  const cyRevenue = [step("Last year's revenue", "lastYearRevenue"), step("CY growth", "cy_growth"), step("CY revenue", "cy_revenue")];
  const nyRevenue = [step("CY revenue", "cy_revenue"), step("NY growth", "ny_growth"), step("NY revenue", "ny_revenue")];
  const adjustedNet = step("Adjusted net income", "afterTaxAdjIncome");

  const forwardPe = (label, yearsAhead, key, revenueSteps, incomeKey, netKey) => {
    const { date, years, factor } = discountFor(data, yearsAhead);
    const net = raw(netKey);
    return multiple(`${label} adjusted PE`, value, [`${label} adjusted net income, discounted`, money(net === null ? null : net / factor)], key, [
      ...revenueSteps,
      step("Adj operating margin", "margin"),
      step(`${label} adj operating income`, incomeKey),
      tax,
      step(`${label} adjusted net income`, netKey),
      [`${label} ends`, longDate(date)],
      [`Discount at ${percent(DISCOUNT_RATE)} a year`, `${short(years)} years, ÷ ${factor.toFixed(2)}`],
    ], `${value[0]} ÷ (${label} revenue × margin × (1 − tax rate) ÷ discount)`);
  };
  const earnings = (title, label, epsKey, key) => multiple(title, price, step(label, epsKey), key, []);
  const netMargin = (label, epsKey, revenueLabel, revenueKey, key) => {
    const net = raw(epsKey) && raw("shares") ? raw(epsKey) * raw("shares") : null;
    return multiple(`${label} net margin`, [`${label} net income`, money(net)], step(revenueLabel, revenueKey), key,
      [step(`${label} EPS`, epsKey), step("Shares", "shares"), [`${label} net income`, money(net)]], `${label} EPS × shares ÷ ${revenueLabel.toLowerCase()}`);
  };
  const target = (label, key) => {
    const move = raw(key) && raw("currentPrice") ? raw(key) / raw("currentPrice") - 1 : null;
    return { title: `${label} price target`, top: step("Target", key), bottom: price,
      result: ["Move from today", signed(move, percent)], formula: "Target ÷ price − 1", steps: [] };
  };
  const returnOn = (title, key, bottom, extra) => multiple(title, adjustedNet, bottom, key,
    [step("Adj operating income", "adj_income"), tax, adjustedNet, ...extra], `${NET_INCOME_FORMULA} ÷ ${bottom[0].toLowerCase()}`);

  const makers = {
    ev_adj_ebit: () => multiple("Adjusted PE", value, adjustedNet, "ev_adj_ebit", [
      ["Period", ttm], step("Revenue", "revenue"), step("Adj operating margin", "margin"),
      step("Adj operating income", "adj_income"), tax, adjustedNet,
    ], `${value[0]} ÷ (adj operating income × (1 − tax rate))`),
    ev_cy_ebit: () => forwardPe("CY", 1, "ev_cy_ebit", cyRevenue, "cy_adj_inc", "cyAfterTaxAdjIncome"),
    ev_ny_ebit: () => forwardPe("NY", 2, "ev_ny_ebit", nyRevenue, "ny_adj_inc", "nyAfterTaxAdjIncome"),
    priceCurrentEps: () => earnings("P/E, last fiscal year", "Last year's EPS", "yearAgoEps", "priceCurrentEps"),
    priceCyEps: () => earnings("CY P/E", "CY EPS estimate", "currentYearEps", "priceCyEps"),
    priceNyEps: () => earnings("NY P/E", "NY EPS estimate", "nextYearEps", "priceNyEps"),
    priceSales: () => multiple("Price / sales", cap, step("TTM revenue", "revenue"), "priceSales", [["Period", ttm]]),
    priceCySales: () => multiple("CY price / sales", cap, step("CY revenue", "cy_revenue"), "priceCySales", cyRevenue),
    priceNySales: () => multiple("NY price / sales", cap, step("NY revenue", "ny_revenue"), "priceNySales", nyRevenue),
    priceGrossProfit: () => multiple("Price / gross profit", cap, step("TTM gross profit", "grossProfit"), "priceGrossProfit", [["Period", ttm]]),
    priceCyGrossProfit: () => multiple("CY price / gross profit", cap, step("CY gross profit", "cyGrossProfit"), "priceCyGrossProfit",
      [...cyRevenue, step("TTM gross margin", "grossMargin"), step("CY gross profit", "cyGrossProfit")], "Market cap ÷ (CY revenue × TTM gross margin)"),
    priceNyGrossProfit: () => multiple("NY price / gross profit", cap, step("NY gross profit", "nyGrossProfit"), "priceNyGrossProfit",
      [...nyRevenue, step("TTM gross margin", "grossMargin"), step("NY gross profit", "nyGrossProfit")], "Market cap ÷ (NY revenue × TTM gross margin)"),
    cy_growth: () => ({ title: "CY revenue growth", top: cyRevenue[2], bottom: cyRevenue[0], result: ["CY growth", show("cy_growth")],
      formula: "CY revenue ÷ last year's revenue − 1", steps: [] }),
    ny_growth: () => ({ title: "NY revenue growth", top: nyRevenue[2], bottom: nyRevenue[0], result: ["NY growth", show("ny_growth")],
      formula: "NY revenue ÷ CY revenue − 1", steps: [cyRevenue[0], cyRevenue[1]] }),
    margin: () => multiple("Adj operating margin", step("Adj operating income", "adj_income"), step("Revenue", "revenue"), "margin", [
      ["Period", ttm], step("Operating income", "income"), step("Depreciation", "da"), step("Capex", "capex"),
      step("Depreciation beyond capex, added back", "da_minus_capex"), step("Adj operating income", "adj_income"),
    ]),
    lastYearEstimatedNetMargin: () => netMargin("LY", "yearAgoEps", "Last year's revenue", "lastYearRevenue", "lastYearEstimatedNetMargin"),
    currentYearEstimatedNetMargin: () => netMargin("CY", "currentYearEps", "CY revenue", "cy_revenue", "currentYearEstimatedNetMargin"),
    nextYearEstimatedNetMargin: () => netMargin("NY", "nextYearEps", "NY revenue", "ny_revenue", "nextYearEstimatedNetMargin"),
    adjEbitGrossPpe: () => returnOn("ROGPPE", "adjEbitGrossPpe", step("Gross PP&E", "grossPpe"), []),
    roc: () => returnOn("ROC", "roc", ["Working capital + fixed assets", money((raw("netWorkingCapital") || 0) + (raw("netFixedAssets") || 0))], [
      step("Receivables", "receivables"), step("Inventory", "inventory"), step("Accounts payable", "accountsPayable"),
      step("Net working capital", "netWorkingCapital"), step("Net fixed assets", "netFixedAssets")]),
    capexAdjIncome: () => multiple("Investment rate", step("Capex beyond depreciation", "investmentCapex"), step("Adj operating income", "adj_income"),
      "capexAdjIncome", [step("Capex", "capex"), step("Depreciation", "da")]),
    netCash: () => {
      const debtFirst = (raw("netCash") ?? 0) < 0;
      const cash = step("Cash & short-term investments", "cash"), debt = step("Total debt", "totalDebt");
      const [first, second] = debtFirst ? [debt, cash] : [cash, debt];
      const title = debtFirst ? "Net debt" : "Net cash";
      return { title, top: first, bottom: second, minus: true, result: [title, money(raw("netCash") === null ? null : Math.abs(raw("netCash")))],
        formula: `${first[0]} − ${second[0].toLowerCase()}`, steps: [] };
    },
    derivedEnterpriseValue: () => ({ title: "Our EV", top: cap, bottom: step("Net cash", "netCash"), minus: true,
      result: ["Our EV", show("derivedEnterpriseValue")], formula: "Market cap − net cash", steps: [] }),
    netDebtAdjIncome: () => multiple("Net debt / adjusted net income", step("Net debt", "netDebt"), adjustedNet, "netDebtAdjIncome",
      [step("Net cash", "netCash"), step("Adj operating income", "adj_income"), tax, adjustedNet]),
    transactionCost: () => {
      const half = raw("bidAskSpread") === null ? null : raw("bidAskSpread") / 2;
      const middle = raw("bidPrice") && raw("askPrice") ? (raw("bidPrice") + raw("askPrice")) / 2 : null;
      const cents = number => (number === null ? "--" : number.toFixed(number < 1 ? 3 : 2));
      return multiple("Cost of one trade", ["Half the bid-ask spread", cents(half)], ["Midpoint", cents(middle)], "transactionCost",
        [["Bid", cents(raw("bidPrice"))], ["Ask", cents(raw("askPrice"))], ["Spread", cents(raw("bidAskSpread"))]]);
    },
    targetLowPrice: () => target("Low", "targetLowPrice"),
    targetMeanPrice: () => target("Average", "targetMeanPrice"),
    targetHighPrice: () => target("High", "targetHighPrice"),
  };
  return makers[name]?.() ?? null;
}

