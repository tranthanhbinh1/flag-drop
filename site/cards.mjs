import { bandPoints, formatShare, linePoints } from "./ride-hail/metrics.mjs";
import { breakMonth, formatIndex, parity } from "./recovery/metrics.mjs";

export { formatIndex, formatShare, parity };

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
