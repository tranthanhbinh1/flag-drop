import {
  bandPoints,
  formatChange as formatWholeChange,
  formatShare,
  lastPreCovidYear,
  linePoints,
  yellowChangePct,
  yellowFirstYear,
} from "./ride-hail/metrics.mjs";
import { breakMonth, formatIndex, parity } from "./recovery/metrics.mjs";

export { formatIndex, formatShare, formatWholeChange, parity };

export function change(before, after) {
  return before > 0 && Number.isFinite(after) ? after / before - 1 : null;
}

export function formatChange(fraction) {
  if (fraction == null) return "—";
  return (fraction < 0 ? "−" : "+") + (Math.abs(fraction) * 100).toFixed(1) + "%";
}

export function monthName(month) {
  return new Date(month + "-01T00:00Z").toLocaleString("en-US", { month: "long", year: "numeric", timeZone: "UTC" });
}

export function inboundChanges(card) {
  return Object.fromEntries(
    Object.entries(card.inbound).map(([service, { before, after }]) => [service, change(before, after)]),
  );
}

export function shareThumbnail(card) {
  return { band: bandPoints(card.thumbnail), line: linePoints(card.thumbnail) };
}

export function recoveryThumbnail(card) {
  const breakAt = breakMonth(card.thumbnail);
  const segments = {};
  const points = card.thumbnail.map((p) => {
    if (p.series_break) segments[p.service] = (segments[p.service] ?? 0) + 1;
    return { ...p, line: p.service + "|" + (segments[p.service] ?? 0) };
  });
  return { points, breakAt };
}

const FINDINGS = {
  congestion(card) {
    const { yellow, fhvhv } = inboundChanges(card);
    return (
      `Trips into the zone, ${card.before_year} to ${card.after_year}: ` +
      `yellow taxis\u00a0${formatChange(yellow)}, ride\u2011hail\u00a0${formatChange(fhvhv)}.`
    );
  },
  ride_hail(card) {
    const { first, latest } = card;
    return (
      `Apps carried ${formatShare(first)} of taxi and ride\u2011hail trips in ${monthName(first.month)} ` +
      `and ${formatShare(latest)} in ${monthName(latest.month)}.`
    );
  },
  recovery(card) {
    const { low, latest } = card;
    return (
      `Yellow taxis fell to ${Math.round(low.index)}% of 2019 in ${monthName(low.month)}. ` +
      `By ${monthName(latest.ride_hail.month)}: ride\u2011hail\u00a0${formatIndex(latest.ride_hail.index)}%, ` +
      `yellow\u00a0${formatIndex(latest.yellow.index)}%.`
    );
  },
};

export function finding(card) {
  return FINDINGS[card.story]?.(card) ?? "";
}

export function yearlyTrips(rows, series) {
  const years = new Map();
  for (const r of rows) {
    if (r.series !== series) continue;
    const year = +r.month.slice(0, 4);
    const sofar = years.get(year) ?? { trips: 0, months: 0 };
    years.set(year, { trips: sofar.trips + r.trips, months: sofar.months + 1 });
  }
  return [...years]
    .sort(([a], [b]) => a - b)
    .map(([year, { trips, months }]) => ({ year, trips: months === 12 ? trips : null }));
}

export function yellowDecline(rows) {
  const pct = yellowChangePct(yearlyTrips(rows, "yellow"), yellowFirstYear, lastPreCovidYear);
  return { from: yellowFirstYear, to: lastPreCovidYear, pct };
}

export function appMultiple(rows) {
  const yellow = yearlyTrips(rows, "yellow");
  const year = yellow.findLast((p) => p.trips != null)?.year;
  const apps = yearlyTrips(rows, "ride_hail").find((p) => p.year === year)?.trips;
  const taxis = yellow.find((p) => p.year === year)?.trips;
  return apps != null && taxis > 0 ? { year, multiple: apps / taxis } : null;
}
