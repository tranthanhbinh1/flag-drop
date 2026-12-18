export const boroughs = ["Bronx", "Brooklyn", "Manhattan", "Queens", "Staten Island"];
export const geographies = ["citywide", ...boroughs];
export const covidBreakYear = 2020;
export const lastPreCovidYear = covidBreakYear - 1;
export const handoverMonth = "2019-02";
export const yellowFirstYear = 2011;

export function era(year) {
  return year < covidBreakYear ? "before" : "after";
}

export function lastCompleteYear(series) {
  return series.findLast((p) => p.trips != null)?.year ?? null;
}

export function upToYear(series, year) {
  return series.filter((p) => p.year <= year);
}

export function bandPoints(series) {
  return series.filter((p) => p.month <= handoverMonth);
}

export function linePoints(series) {
  return series.filter((p) => p.month >= handoverMonth);
}

export function yellowSeries(rows, geography) {
  return rows
    .filter((r) => r.geography === geography)
    .map((r) => ({ year: r.year, trips: r.usable ? r.trips : null }));
}

export function shareSeries(rows, geography) {
  return rows
    .filter((r) => r.geography === geography)
    .map((r) => ({
      month: r.month,
      low: r.usable ? r.share_low_pct : null,
      high: r.usable ? r.share_high_pct : null,
    }));
}

export function isRange(point) {
  return point.low !== point.high;
}

export function changeCrossesCovidBreak(fromYear, toYear) {
  return fromYear < lastPreCovidYear && toYear >= covidBreakYear;
}

export function yellowChangePct(series, fromYear, toYear) {
  if (changeCrossesCovidBreak(fromYear, toYear)) {
    throw new RangeError(
      `${fromYear}→${toYear} mixes the ride-hail decline with the COVID collapse; split at ${lastPreCovidYear}`,
    );
  }
  const trips = (year) => series.find((p) => p.year === year)?.trips ?? null;
  const from = trips(fromYear);
  const to = trips(toYear);
  return from > 0 && Number.isFinite(to) ? (100 * (to - from)) / from : null;
}

export function shareDirection(earlier, later) {
  if (earlier.low == null || later.low == null) return null;
  if (later.low > earlier.high) return "rise";
  if (later.high < earlier.low) return "fall";
  return null;
}

export function latestUsable(series) {
  return series.findLast((p) => p.low != null) ?? null;
}

export function formatShare(point) {
  if (point.low == null) return "not published";
  const pct = (v) => v.toFixed(1) + "%";
  return isRange(point) ? `${pct(point.low)}–${pct(point.high)}` : pct(point.low);
}

export function formatChange(pct) {
  if (pct == null) return "n/a";
  return (pct > 0 ? "+" : pct < 0 ? "−" : "") + Math.abs(pct).toFixed(0) + "%";
}
