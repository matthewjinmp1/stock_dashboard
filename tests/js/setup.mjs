// What the page's modules expect from a browser, and one small made-up company.
const store = new Map();
globalThis.localStorage = {
  getItem: key => store.get(key) ?? null, setItem: (key, value) => store.set(key, String(value)), removeItem: key => store.delete(key),
};
export { store };

const rows = lines => Object.entries(lines).map(([label, [kind, ...raw]]) => ({ label, kind, raw, values: raw.map(String) }));
const B = 1e9;

export function company() {
  const metric = (raw, kind = "money") => ({ raw, display: String(raw), kind });
  return {
    ticker: "ACME", pulledAt: "2026-06-30T12:00:00", financialCurrency: "USD",
    incomeStatement: {
      annual: {
        periods: ["TTM", "2025-12-31", "2024-12-31", "2023-12-31"],
        rows: rows({
          "Total Revenue": ["money", 150 * B, 144 * B, 120 * B, 100 * B],
          "Gross Profit": ["money", 90 * B, 72 * B, 60 * B, 40 * B],
          "Operating Income": ["money", 45 * B, 40 * B, 30 * B, null],
          "Tax Rate": ["percent", 0.25, 0.25, 0.2, 0.2],
          "Adjusted Net Income": ["money", 33 * B, 30 * B, 24 * B, 20 * B],
          "Net Income": ["money", 30 * B, 28 * B, 24 * B, -5 * B],
          "Adjusted EPS": ["per_share", 3.3, 3, 2.4, 2],
        }),
      },
      quarterly: { periods: ["2026-06-30", "2026-03-31"], rows: [] },
    },
    balanceStatement: {
      annual: {
        periods: ["MRQ", "2025-12-31", "2024-12-31"],
        rows: rows({
          "Total Assets": ["money", 300 * B, 280 * B, 240 * B], "Stockholders Equity": ["money", 100 * B, 100 * B, 80 * B],
          "Total Debt": ["money", 50 * B, 40 * B, 40 * B], "Cash & Cash Equivalents": ["money", 30 * B, 20 * B, 20 * B],
        }),
      },
      quarterly: { periods: ["2026-06-30"], rows: [] },
    },
    cashFlowStatement: { annual: { periods: [], rows: [] }, quarterly: { periods: [], rows: [] } },
    metrics: {
      margin: metric(0.3, "percent"), cy_growth: metric(0.1, "percent"), ny_growth: metric(0.05, "percent"), medianTaxRate: metric(0.25, "percent"),
      revenue: metric(150 * B), cyRevenueBase: metric(144 * B), cy_revenue: metric(160 * B), ny_revenue: metric(170 * B), adj_income: metric(45 * B),
      marketCap: metric(900 * B), ev: metric(920 * B), netCash: metric(-20 * B), grossPpe: metric(100 * B), netWorkingCapital: metric(10 * B),
      netFixedAssets: metric(40 * B), investmentCapex: metric(9 * B), rndAdjIncome: metric(0.2, "percent"),
    },
  };
}
