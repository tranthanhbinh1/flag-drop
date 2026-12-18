export const services = { yellow: "Yellow taxi", green: "Green taxi", ride_hail: "Ride-hail" };
export const boroughs = ["Bronx", "Brooklyn", "Manhattan", "Queens", "Staten Island"];
export const geographies = ["citywide", ...boroughs];
export const breakAnchoredGeographies = ["Bronx", "Brooklyn"];
export const parity = 100;

export function indexSeries(rows, service, geography) {
  let segment = 0;
  return rows
    .filter((r) => r.service === service && r.geography === geography)
    .map((r) => {
      if (r.series_break) segment += 1;
      return { month: r.month, index: r.usable ? r.index : null, trips: r.trips, segment };
    });
}

export function breakMonth(rows) {
  return rows.find((r) => r.series_break)?.month ?? null;
}

export function isPublished(series) {
  return series.some((p) => p.index != null);
}

export function claimPoint(series, { service, geography, breakAt }) {
  const anchored = service === "yellow" && breakAt && breakAnchoredGeographies.includes(geography);
  return series.findLast((p) => p.index != null && (!anchored || p.month < breakAt)) ?? null;
}

export function standing(index) {
  if (index == null) return null;
  return index < parity ? "below" : index > parity ? "above" : "level";
}

export function trough(series) {
  return series.reduce((low, p) => (p.index != null && (low == null || p.index < low.index) ? p : low), null);
}

export function formatIndex(index) {
  if (index == null) return "—";
  return Math.abs(index - parity) < 0.5 && index !== parity ? index.toFixed(1) : Math.round(index).toString();
}

export function formatShareOf2019(index) {
  return index == null ? "not published" : `${formatIndex(index)}% of 2019`;
}
