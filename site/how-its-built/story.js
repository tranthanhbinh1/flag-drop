import { el, load, table, trackChapters } from "../shared/story.mjs";
import {
  fieldFlags,
  formatBillions,
  formatShare,
  removedShareByYear,
  serviceTotals,
  services,
  tripFlags,
} from "./metrics.mjs";

const colors = { yellow: "#cc8500", green: "#00856e", fhvhv: "#644bc4", fhv: "#506074" };
const ids = Object.keys(services);
const count = (n) => n.toLocaleString("en-US");

function summary(rows) {
  const totals = ids.map((id) => serviceTotals(rows, id));
  const records = totals.reduce((sum, t) => sum + t.rows, 0);
  const removed = totals.reduce((sum, t) => sum + t.removed, 0);
  el("total-records").textContent = formatBillions(records).replace(" billion", "B");
  el("total-files").textContent = count(rows.length);
  el("quality-finding").textContent =
    `Of ${formatBillions(records)} records, ${formatShare(removed / records)} were removed: ` +
    totals.map((t) => `${services[t.service].toLowerCase()} ${formatShare(t.removed / t.rows)}`).join(", ") +
    ".";
  const share = (t, flag) => (t[flag] == null ? "n/a" : formatShare(t[flag] / t.rows));
  const reasons = { ...tripFlags, ...fieldFlags };
  el("quality-table").innerHTML = table(
    ["", ...totals.map((t) => services[t.service])],
    [
      ["Records", ...totals.map((t) => count(t.rows))],
      ["Removed", ...totals.map((t) => formatShare(t.removed / t.rows))],
      ...Object.entries(reasons).map(([flag, label]) => [label, ...totals.map((t) => share(t, flag))]),
    ],
  );
}

function charts(rows) {
  const series = ids.map((id) => ({ id, points: removedShareByYear(rows, id) }));
  const max = d3.max(series, (s) => d3.max(s.points, (p) => p.share));
  const container = el("quality-charts");
  container.replaceChildren();
  for (const { id, points } of series) {
    const panel = document.createElement("div");
    const title = document.createElement("h3");
    title.textContent = services[id];
    panel.append(title);
    container.append(panel);
    panel.append(
      Plot.plot({
        width: panel.clientWidth,
        height: 150,
        marginLeft: 44,
        style: { background: "transparent", fontSize: "12px" },
        x: { domain: [2009, 2026], tickFormat: "d", ticks: [2010, 2015, 2020, 2025], label: null },
        y: { domain: [0, max], tickFormat: formatShare, ticks: 3, grid: true, label: null },
        marks: [
          Plot.ruleY([0]),
          Plot.line(points, { x: "year", y: "share", stroke: colors[id], strokeWidth: 2 }),
          Plot.dot(points, Plot.pointerX({ x: "year", y: "share", fill: colors[id] })),
          Plot.tip(points, Plot.pointerX({ x: "year", y: "share", title: (p) => `${p.year}: ${formatShare(p.share)}` })),
        ],
      }),
    );
  }
}

function redrawOnResize(rows) {
  let pending;
  let lastWidth = el("quality-charts").clientWidth;
  new ResizeObserver(([entry]) => {
    const width = Math.round(entry.contentRect.width);
    if (width === lastWidth) return;
    lastWidth = width;
    clearTimeout(pending);
    pending = setTimeout(() => charts(rows), 120);
  }).observe(el("quality-charts"));
}

trackChapters();
try {
  const { rows } = await load("data_quality_monthly.json");
  summary(rows);
  charts(rows);
  redrawOnResize(rows);
} catch (error) {
  el("quality-status").textContent = "Couldn’t load the data-quality figures. The rest of the page doesn’t need them.";
  console.error(error);
}
