export const services = {
  yellow: "Yellow taxi",
  green: "Green taxi",
  fhvhv: "Ride-hail apps",
  fhv: "Other for-hire bases",
};
export const tripFlags = {
  non_positive_duration: "Zero or negative duration",
  non_positive_fare: "Zero or negative fare",
  out_of_period: "Pickup outside the file’s month",
};
export const fieldFlags = {
  passenger_count_missing: "Passenger count missing",
  passenger_count_out_of_range: "Passenger count outside 1–6",
  fare_unrecorded: "Fare not recorded (Flex Fare)",
  distance_invalid: "Distance zero, missing or implausible",
  dropoff_unrecorded: "Dropoff time not recorded",
};

export function removed(row) {
  return row.rows - row.valid_trips;
}

export function removedShareByYear(rows, service) {
  const years = new Map();
  for (const r of rows) {
    if (r.service !== service) continue;
    const year = +r.month.slice(0, 4);
    const sofar = years.get(year) ?? { rows: 0, removed: 0 };
    years.set(year, { rows: sofar.rows + r.rows, removed: sofar.removed + removed(r) });
  }
  return [...years]
    .sort(([a], [b]) => a - b)
    .filter(([, totals]) => totals.rows > 0)
    .map(([year, totals]) => ({ year, share: totals.removed / totals.rows }));
}

export function serviceTotals(rows, service) {
  const own = rows.filter((r) => r.service === service);
  const total = (key) => (own.some((r) => r[key] != null) ? own.reduce((sum, r) => sum + (r[key] ?? 0), 0) : null);
  const flags = Object.keys({ ...tripFlags, ...fieldFlags });
  return {
    service,
    rows: total("rows"),
    removed: own.reduce((sum, r) => sum + removed(r), 0),
    firstMonth: own[0]?.month ?? null,
    lastMonth: own.at(-1)?.month ?? null,
    ...Object.fromEntries(flags.map((flag) => [flag, total(flag)])),
  };
}

export function formatShare(share) {
  if (share == null) return "n/a";
  if (share === 0) return "0%";
  if (share < 0.0001) return "<0.01%";
  return (share * 100).toFixed(share < 0.01 ? 2 : 1) + "%";
}

export function formatBillions(n) {
  return (n / 1e9).toFixed(2) + " billion";
}
