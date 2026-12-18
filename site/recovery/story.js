import {
  boroughs,
  breakAnchoredGeographies,
  breakMonth,
  claimPoint,
  formatIndex,
  formatShareOf2019,
  geographies,
  indexSeries,
  isPublished,
  parity,
  services,
  standing,
  trough,
} from "./metrics.mjs";

const el = (id) => document.getElementById(id);
const colors = { yellow: "#cc8500", green: "#00856e", ride_hail: "#644bc4" };
const ids = Object.keys(services);
const date = (month) => new Date(month + "-01T00:00Z");
const monthName = (month) => d3.utcFormat("%B %Y")(date(month));
const shortMonth = (month) => d3.utcFormat("%b %Y")(date(month));
const swatch = (id) => '<i style="background:' + colors[id] + '"></i>' + services[id];
const chartStyle = { background: "transparent", fontSize: "12px" };

async function load(file) {
  const response = await fetch("../extracts/" + file);
  if (!response.ok) throw Error(file);
  return response.json();
}

function table(headers, rows) {
  return (
    "<table><thead><tr><th></th>" +
    headers.map((h) => "<th>" + h + "</th>").join("") +
    "</tr></thead><tbody>" +
    rows
      .map(
        ([name, ...cells]) =>
          '<tr><th scope="row">' + name + "</th>" + cells.map((c) => "<td>" + c + "</td>").join("") + "</tr>",
      )
      .join("") +
    "</tbody></table>"
  );
}

function prepare(extract) {
  const breakAt = breakMonth(extract.rows);
  const series = {};
  for (const geography of geographies) {
    for (const id of ids) series[id + "|" + geography] = indexSeries(extract.rows, id, geography);
  }
  const get = (id, geography) => series[id + "|" + geography];
  const claim = (id, geography) => claimPoint(get(id, geography), { service: id, geography, breakAt });
  const boroughMax = d3.max(extract.rows.filter((r) => r.geography !== "citywide"), (r) => r.index);
  return { breakAt, get, claim, boroughMax, lastMonth: extract.last_month, firstMonth: extract.first_month };
}

function points(data, geography) {
  return ids
    .filter((id) => isPublished(data.get(id, geography)))
    .flatMap((id) => data.get(id, geography).map((p) => ({ ...p, service: id, line: id + p.segment })));
}

function indexChart(data, geography, { width, height, yMax, label, endLabels }) {
  const marks = points(data, geography);
  const last = ids
    .map((id) => ({ id, point: data.get(id, geography).findLast((p) => p.index != null) }))
    .filter(({ point }) => point)
    .map(({ id, point }) => ({ ...point, id }));
  return Plot.plot({
    width,
    height,
    marginLeft: 40,
    marginRight: endLabels ? 118 : 16,
    marginTop: label ? 26 : 16,
    style: chartStyle,
    x: { type: "utc", label: null, ticks: width < 420 ? 3 : 6 },
    y: { domain: [0, yMax], nice: true, grid: true, label: null },
    marks: [
      Plot.ruleY([parity], { stroke: "#182536", strokeDasharray: "4,3" }),
      data.breakAt ? Plot.ruleX([date(data.breakAt)], { stroke: "#8a929c", strokeDasharray: "2,3" }) : null,
      Plot.line(marks, {
        x: (p) => date(p.month),
        y: "index",
        z: "line",
        stroke: (p) => colors[p.service],
        strokeWidth: 2,
      }),
      endLabels
        ? Plot.text(last, {
            x: (p) => date(p.month),
            y: "index",
            text: (p) => services[p.id] + " " + formatIndex(p.index),
            textAnchor: "start",
            dx: 6,
            fontWeight: 600,
          })
        : null,
      label ? Plot.text([label], { frameAnchor: "top-left", dy: -20, fontWeight: 650, text: (d) => d }) : null,
      Plot.tip(
        marks,
        Plot.pointer({
          x: (p) => date(p.month),
          y: "index",
          title: (p) => `${services[p.service]} · ${monthName(p.month)}\n${formatShareOf2019(p.index)}`,
        }),
      ),
    ],
  });
}

function describe(id, point) {
  const name = "<strong>" + services[id] + "</strong>";
  const state = standing(point.index);
  if (state === "below") return `${name} is still below 2019 levels as of ${monthName(point.month)} (${formatIndex(point.index)}).`;
  if (state === "above") return `${name} is above 2019 levels in ${monthName(point.month)} (${formatIndex(point.index)}).`;
  return `${name} is back to 2019 levels in ${monthName(point.month)}.`;
}

function list(items) {
  return items.length < 2 ? items.join("") : items.slice(0, -1).join(", ") + " and " + items.at(-1);
}

function text(data) {
  const yellowLow = trough(data.get("yellow", "citywide"));
  const atLow = (id) => data.get(id, "citywide").find((p) => p.month === yellowLow.month);
  const latest = Object.fromEntries(ids.map((id) => [id, data.claim(id, "citywide")]));

  el("lede").textContent =
    `In ${monthName(yellowLow.month)}, yellow taxis carried ${Math.round(yellowLow.index)}% of their 2019 daily ` +
    `trips and ride-hail ${Math.round(atLow("ride_hail").index)}%. By ${monthName(latest.ride_hail.month)}, ` +
    `ride-hail was at ${formatShareOf2019(latest.ride_hail.index)}, yellow taxis at ` +
    `${formatShareOf2019(latest.yellow.index)} and green taxis at ${formatShareOf2019(latest.green.index)}.`;
  el("totals").innerHTML = ids
    .map((id) => `<div>${swatch(id)}<strong>${formatIndex(latest[id].index)}</strong></div>`)
    .join("");
  el("totals-note").textContent = `Daily trips as a share of the same month in 2019 (100 = equal) · ${monthName(data.lastMonth)}`;
  el("citywide-finding").innerHTML = ids.map((id) => describe(id, latest[id])).join("<br>");

  const legend = ids.map((id) => "<span>" + swatch(id) + "</span>").join("") + '<span class="parity">2019 level</span>';
  el("legend").innerHTML = el("borough-legend").innerHTML = legend;
  el("break-caption").textContent = data.breakAt
    ? `The yellow line breaks at ${monthName(data.breakAt)}: from then on, one vendor reports far fewer metered trips outside Manhattan.`
    : "";

  const sentences = ids.map((id) => {
    const placed = { above: [], below: [] };
    for (const borough of boroughs) {
      const point = data.claim(id, borough);
      const state = point && standing(point.index);
      if (state === "above" || state === "level") placed.above.push(borough);
      if (state === "below") placed.below.push(borough);
    }
    const parts = [];
    if (placed.above.length) parts.push(`at or above 2019 levels in ${list(placed.above)}`);
    if (placed.below.length) parts.push(`${parts.length ? "still below them" : "still below 2019 levels"} in ${list(placed.below)}`);
    return `<strong>${services[id]}</strong>: ${parts.join("; ")}.`;
  });
  el("standing-text").innerHTML = sentences.join("<br>");
}

function tables(data) {
  const months = data.get("yellow", "citywide").map((p) => p.month);
  el("citywide-table").innerHTML = table(
    ids.map((id) => services[id]),
    months.map((month) => [
      shortMonth(month),
      ...ids.map((id) => formatIndex(data.get(id, "citywide").find((p) => p.month === month)?.index)),
    ]),
  );
  const isAnchored = (id, geography) =>
    Boolean(data.breakAt) && id === "yellow" && breakAnchoredGeographies.includes(geography);
  const anchoredMonths = new Set();
  el("standing-table").innerHTML = table(
    ids.map((id) => services[id]),
    geographies.map((geography) => [
      geography === "citywide" ? "Citywide" : geography,
      ...ids.map((id) => {
        const point = data.claim(id, geography);
        if (!point) return "too few trips";
        if (!isAnchored(id, geography)) return formatIndex(point.index);
        anchoredMonths.add(point.month);
        return formatIndex(point.index) + "†";
      }),
    ]),
  );
  el("standing-note").textContent =
    `Latest month with data, ${monthName(data.lastMonth)}, unless marked.` +
    [...anchoredMonths].map((month) => ` † ${monthName(month)}, the last month before the yellow taxi data break.`).join("");
}

function render(data) {
  const width = el("citywide-chart").clientWidth;
  const citywideMax = d3.max(ids.flatMap((id) => data.get(id, "citywide").map((p) => p.index)));
  el("citywide-chart").replaceChildren(
    indexChart(data, "citywide", { width, height: 320, yMax: Math.max(citywideMax, parity), endLabels: width > 480 }),
  );
  const container = el("borough-charts");
  container.replaceChildren();
  for (const borough of boroughs) {
    const cell = document.createElement("div");
    container.append(cell);
    cell.append(indexChart(data, borough, { width: cell.clientWidth, height: 210, yMax: data.boroughMax, label: borough }));
  }
}

function trackChapters() {
  const chapters = [...document.querySelectorAll(".chapters a")];
  let current;
  function update() {
    const atEnd = window.scrollY + window.innerHeight >= document.documentElement.scrollHeight - 1;
    const active = atEnd
      ? chapters.at(-1)
      : chapters.findLast((link) => document.querySelector(link.hash).getBoundingClientRect().top <= 100);
    if (active === current) return;
    current?.removeAttribute("aria-current");
    active?.setAttribute("aria-current", "location");
    current = active;
  }
  window.addEventListener("scroll", update, { passive: true });
  update();
  if (chapters.some((link) => link.hash === location.hash)) {
    document.querySelector(location.hash).scrollIntoView();
  }
}

async function init() {
  const extract = await load("recovery_monthly.json");
  const data = prepare(extract);
  text(data);
  tables(data);
  el("coverage").textContent =
    `Monthly data from ${monthName(data.firstMonth)} through ${monthName(data.lastMonth)}, each month compared ` +
    `with the same month in 2019.`;
  document.querySelector("article").hidden = false;
  let width;
  function resize() {
    const current = el("citywide-chart").clientWidth;
    if (!current || current === width) return;
    width = current;
    render(data);
  }
  resize();
  new ResizeObserver(resize).observe(document.querySelector("main"));
  el("status").hidden = true;
  trackChapters();
}

init().catch((error) => {
  document.querySelector("article").hidden = true;
  el("status").textContent = "Couldn’t load the trip data or charts. Please reload, or return to Flag Drop.";
  console.error(error);
});
