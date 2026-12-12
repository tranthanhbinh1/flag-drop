import { annual, pickups, profile, ratio, services, sum, years } from "./metrics.mjs";

const el = (id) => document.getElementById(id);
const colors = { yellow: "#cc8500", fhvhv: "#644bc4" };
const ids = Object.keys(services);
const label = (id) => '<i style="background:' + colors[id] + '"></i>' + services[id];
const count = (n) => (n == null ? "—" : n.toLocaleString("en-US"));
const change = (a, b) => (a > 0 && b != null ? d3.format("+.1%")(b / a - 1) : "—");
const date = (d) => new Date(d.month + "-01T00:00Z");
const start = new Date("2025-01-05T00:00Z");

async function load(file) {
  const response = await fetch("../extracts/" + file);
  if (!response.ok) throw Error(file);
  return response.json();
}

function inset(geo) {
  const projection = d3.geoMercator().center([-73.989, 40.739]).scale(204000).translate([215, 215]);
  const svg = d3.create("svg").attr("viewBox", "0 0 430 430").style("background", "#bedbe5");
  const fill = { inside: "#ffc327", boundary: "#ffe6a0", outside: "#edece5" };
  svg
    .selectAll("path")
    .data(geo.features)
    .join("path")
    .attr("d", d3.geoPath(projection))
    .attr("fill", (f) => fill[f.properties.crz_area])
    .attr("stroke", "#fff")
    .attr("stroke-width", 1.3);
  for (const [name, x, y, angle] of [
    ["MANHATTAN", 210, 195, -61],
    ["BROOKLYN", 304, 365, 0],
    ["QUEENS", 359, 195, 0],
    ["Hudson River", 87, 172, -65],
    ["East River", 287, 251, -71],
  ]) {
    svg
      .append("text")
      .attr("transform", `translate(${x},${y}) rotate(${angle})`)
      .attr("text-anchor", "middle")
      .attr("fill", "#223547")
      .attr("letter-spacing", 1.4)
      .style("font", name.includes("River") ? "italic 14px Georgia" : "bold 12px system-ui")
      .text(name);
  }
  el("inset").replaceChildren(svg.node());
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

function summary(rows, last) {
  const cutoff = last.slice(5);
  const changes = [],
    pace = [];
  const inbound = (id, year, group = rows) => annual(group, id, year).inbound;
  const partial = rows.filter((r) => r.month.slice(5) <= cutoff);
  const lastYear = +last.slice(0, 4);
  for (const id of ids) {
    const [a, b] = years.map((year) => annual(rows, id, year));
    el("totals").insertAdjacentHTML(
      "beforeend",
      `<div>${label(id)}<strong>${change(a.inbound, b.inbound)}</strong>${count(a.inbound)} → ${count(b.inbound)}</div>`,
    );
    const averages = (key) => [a, b].map((r) => (r[key] == null ? "—" : "$" + r[key].toFixed(2)));
    const fees = (r) =>
      r.charged === 0 ? "$0" : r.fees == null ? "—" : "$" + (r.fees / 1e6).toFixed(2) + "M";
    const values = [
      ["Base fare", ...averages("fare")],
      ...(id === "fhvhv" ? [["Driver pay", ...averages("pay")]] : []),
      ["Charged trips", count(a.charged), count(b.charged)],
      ["CBD fees", fees(a), fees(b)],
    ];
    el("money").insertAdjacentHTML("beforeend", "<div>" + label(id) + table(years, values) + "</div>");
    changes.push([
      label(id),
      ...years.map((year) => change(inbound(id, year - 1), inbound(id, year))),
      change(inbound(id, lastYear - 1, partial), inbound(id, lastYear, partial)),
    ]);
    const rates = years.map((y) => {
      const group = rows.filter((r) => r.service === id && r.month.startsWith(y) && r.flow === "within");
      return ratio(sum(group, "trip_minutes"), sum(group, "trip_miles"))?.toFixed(2) ?? "—";
    });
    pace.push([label(id), ...rates]);
  }
  const period = "Jan–" + d3.utcFormat("%b %Y")(date({ month: last }));
  const yellowChange = change(inbound("yellow", lastYear - 1, partial), inbound("yellow", lastYear, partial));
  el("latest").innerHTML =
    `<strong>${period} · ${yellowChange}</strong><br>Yellow taxi trips compared with the same months a year earlier.`;
  el("recent").innerHTML =
    "<h3>Change from the same period a year earlier</h3>" + table([...years, period], changes);
  el("speed").innerHTML = "<h3>Annual minutes per mile</h3>" + table(years, pace);
  el("coverage").textContent =
    "Monthly data through " +
    d3.utcFormat("%B %Y")(date({ month: last })) +
    ". Ride-hail covers high-volume for-hire services. The comparison excludes green taxis and other car services.";
}

function trend(rows, target, flow, value, format) {
  const data = rows.filter((r) => r.flow === flow);
  const width = el(target).clientWidth;
  el(target).replaceChildren(
    Plot.plot({
      width,
      height: 300,
      marginLeft: 46,
      marginRight: 22,
      marginTop: 30,
      style: { background: "transparent", fontSize: "12px" },
      x: { type: "utc", ticks: width < 560 ? 4 : 9, label: null },
      y: {
        grid: true,
        label: null,
        zero: target === "volume",
        tickFormat: target === "volume" ? "~s" : ".1f",
      },
      color: { domain: ids, range: Object.values(colors) },
      marks: [
        Plot.ruleX([start], { strokeDasharray: "4,4" }),
        Plot.text([start], { x: (d) => d, frameAnchor: "top", text: () => "Toll begins", dy: -14 }),
        Plot.line(data, { x: date, y: value, stroke: "service", strokeWidth: 2.6 }),
        Plot.tip(
          data,
          Plot.pointerX({
            x: date,
            y: value,
            title: (r) => services[r.service] + " · " + r.month + "\n" + format(value(r)),
          }),
        ),
      ],
    }),
  );
}

function hours(rows) {
  el("hours").replaceChildren();
  const series = ids.map((id) => profile(rows, id, el("day").value));
  const max = d3.max(series.flat(), (r) => r.share);
  ids.forEach((id, i) => {
    const panel = document.createElement("div");
    el("hours").append(panel);
    const peak = years.map(
      (y) =>
        d3.greatest(
          series[i].filter((r) => r.year === y),
          (r) => r.share,
        ).hour,
    );
    panel.innerHTML = label(id);
    panel.append(
      Plot.plot({
        width: panel.clientWidth,
        height: 225,
        marginRight: 26,
        style: { background: "transparent", fontSize: "12px" },
        x: { ticks: [0, 6, 12, 18, 23], tickFormat: (h) => h + ":00", label: null },
        y: { domain: [0, max], nice: true, grid: true, tickFormat: ".0%", label: null },
        marks: years.map((y) =>
          Plot.line(
            series[i].filter((r) => r.year === y),
            {
              x: "hour",
              y: "share",
              stroke: colors[id],
              strokeWidth: 2.5,
              strokeDasharray: y === 2024 ? "5,4" : null,
              title: (r) => y + " · " + r.hour + ":00 · " + d3.format(".2%")(r.share),
            },
          ),
        ),
      }),
    );
    panel.insertAdjacentHTML(
      "beforeend",
      "<small>" +
        (peak[0] === peak[1]
          ? "Peak at " + peak[0] + ":00 in both years"
          : "Peak in 2024 at " + peak[0] + ":00 · 2025 at " + peak[1] + ":00") +
        "</small>",
    );
  });
}

function setupMap(geo, rows) {
  const zone = el("zone");
  for (const z of pickups(geo.features, rows, "yellow").sort((a, b) => a.name.localeCompare(b.name))) {
    zone.add(new Option(z.name, z.id));
  }
  zone.value = "230";
  const color = d3.scaleLinear([-100000, 0, 100000], ["#b5403a", "#f1efe5", "#00856e"]).clamp(true);
  function draw() {
    const data = pickups(geo.features, rows, el("service").value);
    const selected = data.find((z) => z.id === +zone.value);
    const width = el("map").clientWidth;
    const plot = Plot.plot({
      width,
      height: width * 0.9,
      margin: 4,
      style: { background: "transparent" },
      projection: { type: "mercator", domain: geo },
      marks: [
        Plot.geo(data, {
          geometry: (z) => z.feature,
          fill: (z) => (z.change == null ? "#939ba5" : color(z.change)),
          stroke: "#fff",
          strokeWidth: 0.65,
          title: (z) => z.name,
        }),
        Plot.geo([selected.feature], {
          stroke: "#172131",
          strokeWidth: 2.5,
          fill: "none",
          pointerEvents: "none",
        }),
      ],
    });
    const paths = plot.querySelector("g[aria-label='geo']").querySelectorAll("path");
    if (paths.length === data.length) {
      paths.forEach((path, i) => {
        path.onclick = () => {
          zone.value = data[i].id;
          draw();
        };
      });
    } else {
      console.warn(`map drew ${paths.length} zones for ${data.length} rows; use the zone list to select`);
    }
    el("map").replaceChildren(plot);
    el("detail").replaceChildren(selected.name);
    el("detail").insertAdjacentHTML(
      "beforeend",
      table(
        ["Pickups"],
        [
          ["2024", count(selected.before)],
          ["2025", count(selected.after)],
          ["Change", selected.change == null ? "No data" : d3.format("+,")(selected.change)],
        ],
      ),
    );
  }
  zone.onchange = el("service").onchange = draw;
  return draw;
}

async function init() {
  const [monthly, hourly, zones, geo] = await Promise.all(
    ["congestion_monthly.json", "congestion_hourly.json", "congestion_zones.json", "taxi_zones.geojson"].map(
      load,
    ),
  );
  const rows = monthly.rows.filter((r) => ids.includes(r.service));
  inset(geo);
  summary(rows, monthly.last_month);
  document
    .querySelectorAll(".legend")
    .forEach((l) => (l.innerHTML = ids.map((id) => "<span>" + label(id) + "</span>").join("")));
  const map = setupMap(geo, zones.rows);
  el("day").onchange = () => hours(hourly.rows);
  document.querySelector("article").hidden = false;
  let width;
  function render() {
    if (!el("volume").clientWidth || width === el("volume").clientWidth) return;
    width = el("volume").clientWidth;
    trend(
      rows,
      "volume",
      "into",
      (r) => r.trips,
      (n) => count(n) + " trips",
    );
    trend(
      rows,
      "pace",
      "within",
      (r) => ratio(r.trip_minutes, r.trip_miles),
      (n) => n?.toFixed(2) + " min/mi",
    );
    hours(hourly.rows);
    map();
  }
  render();
  new ResizeObserver(render).observe(document.querySelector("main"));
  el("status").hidden = true;
  const chapters = [...document.querySelectorAll(".chapters a")];
  let current;
  function trackChapter() {
    // The final section can be shorter than the viewport.
    const atEnd = window.scrollY + window.innerHeight >= document.documentElement.scrollHeight - 1;
    const active = atEnd
      ? chapters.at(-1)
      : chapters.findLast((link) => document.querySelector(link.hash).getBoundingClientRect().top <= 100);
    if (active === current) return;
    current?.removeAttribute("aria-current");
    active?.setAttribute("aria-current", "location");
    current = active;
  }
  window.addEventListener("scroll", trackChapter, { passive: true });
  trackChapter();
  if (chapters.some((link) => link.hash === location.hash)) {
    document.querySelector(location.hash).scrollIntoView();
  }
}

init().catch((error) => {
  document.querySelector("article").hidden = true;
  el("status").textContent = "Couldn’t load the trip data or charts. Please reload, or return to Flag Drop.";
  console.error(error);
});
