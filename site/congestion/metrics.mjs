export const services = { yellow: "Yellow taxi", fhvhv: "Ride-hail" };
export const years = [2024, 2025];

export function sum(rows, key) {
  if (!rows.length || rows.some((r) => !Number.isFinite(r[key]))) return null;
  return rows.reduce((total, r) => total + r[key], 0);
}

export function ratio(n, d) {
  return Number.isFinite(n) && d > 0 ? n / d : null;
}

export function annual(rows, service, year) {
  const group = rows.filter((r) => r.service === service && +r.month.slice(0, 4) === year);
  const fares = sum(group, "trips_with_fare");
  return {
    inbound: sum(
      group.filter((r) => r.flow === "into"),
      "trips",
    ),
    fees: sum(group, "cbd_fee"),
    charged: sum(group, "cbd_charged_trips"),
    fare: ratio(sum(group, "fare"), fares),
    pay: ratio(sum(group, "driver_pay"), fares),
  };
}

export function profile(rows, service, day) {
  return years.flatMap((year) => {
    const group = rows.filter(
      (r) => r.service === service && r.flow === "into" && r.day_type === day && r.year === year,
    );
    const total = sum(group, "trips");
    return group.map((r) => ({ year, hour: r.hour, share: ratio(r.trips, total) }));
  });
}

export function pickups(features, rows, service) {
  const counts = new Map(rows.filter((r) => r.service === service).map((r) => [r.location_id, r]));
  return features.map((feature) => {
    const { location_id, zone, borough } = feature.properties;
    const { trips_before: before, trips_after: after } = counts.get(location_id) ?? {};
    const change = before == null || after == null ? null : after - before;
    return { feature, id: location_id, name: zone + " · " + borough, before, after, change };
  });
}
