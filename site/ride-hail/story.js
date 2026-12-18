import {
  bandPoints,
  boroughs,
  covidBreakYear,
  era,
  formatChange,
  formatShare,
  lastCompleteYear,
  lastPreCovidYear,
  latestUsable,
  linePoints,
  shareDirection,
  shareSeries,
  upToYear,
  yellowChangePct,
  yellowSeries,
} from "./metrics.mjs";

const el = (id) => document.getElementById(id);
const colors = { yellow: "#cc8500", rideHail: "#644bc4" };
const firstYear = 2011;
const count = (n) => (n == null ? "—" : n.toLocaleString("en-US"));
const date = (p) => new Date(p.month + "-01T00:00Z");
const monthName = (p) => d3.utcFormat("%B %Y")(date(p));
const chartStyle = { background: "transparent", fontSize: "12px" };

async function load(file) {
  const response = await fetch("../extracts/" + file);
  if (!response.ok) throw Error(file);
  return response.json();
}

function yellowLine(series, { width, height, label }) {
  return Plot.plot({
    width,
    height,
    marginLeft: 46,
    marginRight: 16,
    marginTop: label ? 26 : 16,
    style: chartStyle,
    x: { label: null, tickFormat: "d", ticks: width < 400 ? 3 : 6 },
    y: { grid: true, label: null, zero: true, tickFormat: "~s" },
    marks: [
      Plot.ruleX([covidBreakYear - 0.5], { strokeDasharray: "4,4", stroke: "#8a929c" }),
      Plot.line(series, {
        x: "year",
        y: "trips",
        z: (p) => era(p.year),
        stroke: colors.yellow,
        strokeWidth: 2,
      }),
      Plot.dot(series, { x: "year", y: "trips", r: 2.5, fill: colors.yellow }),
      label ? Plot.text([label], { frameAnchor: "top-left", dy: -20, fontWeight: 650, text: (d) => d }) : null,
      Plot.tip(
        series,
        Plot.pointerX({ x: "year", y: "trips", title: (p) => p.year + "\n" + count(p.trips) + " trips" }),
      ),
    ],
  });
}

function shareChart(series, { width, height, label }) {
  const band = bandPoints(series);
  const line = linePoints(series);
  return Plot.plot({
    width,
    height,
    marginLeft: 40,
    marginRight: 16,
    marginTop: label ? 26 : 16,
    style: chartStyle,
    x: { type: "utc", label: null, ticks: width < 400 ? 3 : 6 },
    y: { domain: [0, 100], grid: true, label: null, tickFormat: (v) => v + "%" },
    marks: [
      Plot.areaY(band, { x: date, y1: "low", y2: "high", fill: colors.rideHail, fillOpacity: 0.25 }),
      Plot.line(line, { x: date, y: "low", stroke: colors.rideHail, strokeWidth: 2 }),
      label ? Plot.text([label], { frameAnchor: "top-left", dy: -20, fontWeight: 650, text: (d) => d }) : null,
      Plot.tip(
        series,
        Plot.pointerX({ x: date, y: "high", title: (p) => monthName(p) + "\n" + formatShare(p) }),
      ),
    ],
  });
}

function multiples(target, panels, draw) {
  const container = el(target);
  container.replaceChildren();
  for (const panel of panels) {
    const cell = document.createElement("div");
    container.append(cell);
    cell.append(draw(panel, { width: cell.clientWidth, height: 190, label: panel.label }));
  }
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

function prepare(annual, share) {
  const citywideAll = yellowSeries(annual.rows, "citywide");
  const lastYear = lastCompleteYear(citywideAll);
  const yellow = (geography) => upToYear(yellowSeries(annual.rows, geography), lastYear);
  return {
    lastYear,
    citywide: yellow("citywide"),
    boroughYellow: boroughs.map((name) => ({ name, series: yellow(name) })),
    citywideShare: shareSeries(share.rows, "citywide"),
    boroughShare: boroughs.map((name) => ({ name, series: shareSeries(share.rows, name) })),
  };
}

function text(data) {
  const { citywide, lastYear, citywideShare, boroughShare } = data;
  const trips = (year) => citywide.find((p) => p.year === year)?.trips;
  const declined = yellowChangePct(citywide, firstYear, lastPreCovidYear);
  const since = yellowChangePct(citywide, lastPreCovidYear, lastYear);
  const first = citywideShare[0];
  const latest = latestUsable(citywideShare);
  const direction = shareDirection(first, latest);

  el("lede").textContent =
    `Yellow taxi trips ${declined < 0 ? "fell" : "rose"} ${Math.abs(declined).toFixed(0)}% from ${firstYear} ` +
    `to ${lastPreCovidYear}. Apps carried ${formatShare(first)} of the city’s taxi and ride-hail trips in ` +
    `${monthName(first)} and ${formatShare(latest)} in ${monthName(latest)}.`;
  el("totals").innerHTML =
    `<div>Yellow taxi, ${firstYear}→${lastPreCovidYear}<strong>${formatChange(declined)}</strong></div>` +
    `<div>Ride-hail share, ${monthName(latest)}<strong>${formatShare(latest)}</strong></div>`;

  el("yellow-text").textContent =
    `Yellow taxis made ${count(trips(firstYear))} trips in ${firstYear} and ${count(trips(lastPreCovidYear))} ` +
    `in ${lastPreCovidYear}. In ${lastYear} they made ${count(trips(lastYear))}, ${formatChange(since)} ` +
    `from ${lastPreCovidYear}.`;
  el("yellow-finding").innerHTML =
    `<strong>${firstYear}→${lastPreCovidYear}: ${formatChange(declined)}.</strong> ` +
    `Change after ${lastPreCovidYear} mixes in the pandemic, so we report it as counts only.`;

  const shareClaim = {
    rise: `<strong>The share rose.</strong> Even the lowest estimate for ${monthName(latest)} is above the highest for ${monthName(first)}.`,
    fall: `<strong>The share fell.</strong> Even the highest estimate for ${monthName(latest)} is below the lowest for ${monthName(first)}.`,
  };
  el("share-finding").innerHTML =
    `${monthName(first)}: ${formatShare(first)} · ${monthName(latest)}: ${formatShare(latest)}<br>` +
    (shareClaim[direction] ?? "The ranges overlap, so the records can’t say which way the share moved.");

  const peak = d3.greatest(citywideShare, (p) => p.high);
  if (peak.month.startsWith(String(covidBreakYear))) {
    el("share-peak").textContent =
      `The share peaked at ${formatShare(peak)} in ${monthName(peak)}. That wasn’t app growth: yellow taxi ` +
      `trips fell even faster than app trips when the pandemic began.`;
    el("share-peak").hidden = false;
  }

  const latestByBorough = boroughShare
    .map(({ name, series }) => ({ name, point: latestUsable(series) }))
    .filter((b) => b.point);
  const lowest = d3.least(latestByBorough, (b) => b.point.low);
  el("borough-share-finding").innerHTML = lowest
    ? `<strong>${lowest.name} has the lowest ride-hail share</strong>, ${formatShare(lowest.point)} in ` +
      `${monthName(lowest.point)}.`
    : "";
}

function yellowTable(data) {
  const columns = [{ name: "Citywide", series: data.citywide }, ...data.boroughYellow];
  const rows = data.citywide.map(({ year }) => [
    year,
    ...columns.map(({ series }) => count(series.find((p) => p.year === year)?.trips)),
  ]);
  el("yellow-table").innerHTML = table(
    columns.map((c) => c.name),
    rows,
  );
}

function shareTable(share) {
  const citywide = share.rows.filter((r) => r.geography === "citywide");
  const latest = citywide.at(-1);
  const selected = citywide.filter((r) => r.month.endsWith("-01") || r === latest);
  const trips = (r) =>
    r.ride_hail_low === r.ride_hail_high
      ? count(r.ride_hail_low)
      : count(r.ride_hail_low) + "–" + count(r.ride_hail_high);
  el("share-table").innerHTML = table(
    ["Ride-hail share", "Ride-hail trips"],
    selected.map((r) => [
      monthName(r),
      formatShare({ low: r.usable ? r.share_low_pct : null, high: r.share_high_pct }),
      trips(r),
    ]),
  );
}

function render(data) {
  el("yellow-chart").replaceChildren(
    yellowLine(data.citywide, { width: el("yellow-chart").clientWidth, height: 300 }),
  );
  multiples(
    "borough-yellow",
    data.boroughYellow.map(({ name, series }) => ({
      series,
      label: `${name} · ${formatChange(yellowChangePct(series, firstYear, lastPreCovidYear))}`,
    })),
    (panel, size) => yellowLine(panel.series, size),
  );
  el("share-chart").replaceChildren(
    shareChart(data.citywideShare, { width: el("share-chart").clientWidth, height: 300 }),
  );
  multiples(
    "borough-share",
    data.boroughShare.map(({ name, series }) => ({ series: linePoints(series), label: name })),
    (panel, size) => shareChart(panel.series, size),
  );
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
  const [annual, share] = await Promise.all(
    ["ride_hail_yellow_annual.json", "ride_hail_share_monthly.json"].map(load),
  );
  const data = prepare(annual, share);
  text(data);
  yellowTable(data);
  shareTable(share);
  el("coverage").textContent =
    `Yellow taxi data from ${firstYear} through ${data.lastYear}, the last complete year. ` +
    `Ride-hail shares from ${monthName({ month: share.first_month })} through ` +
    `${monthName({ month: share.last_month })}.`;
  document.querySelector("article").hidden = false;
  let width;
  function resize() {
    const current = el("yellow-chart").clientWidth;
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
