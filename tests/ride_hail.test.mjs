import { test } from "node:test";
import assert from "node:assert/strict";
import {
  bandPoints,
  era,
  lastCompleteYear,
  linePoints,
  upToYear,
  formatChange,
  formatShare,
  latestUsable,
  shareDirection,
  shareSeries,
  yellowChangePct,
  yellowSeries,
} from "../site/ride-hail/metrics.mjs";

const annualRow = (year, geography, trips, usable = true) => ({ year, geography, trips, usable });
const shareRow = (month, geography, low, high, usable = true) => ({
  month,
  geography,
  ride_hail_low: low * 1000,
  ride_hail_high: high * 1000,
  share_low_pct: low,
  share_high_pct: high,
  usable,
});

test("gated rows become gaps, not zeros or dropped points", () => {
  const rows = [
    shareRow("2019-02", "Bronx", 96, 96),
    shareRow("2019-03", "Bronx", 95, 95, false),
    shareRow("2019-03", "citywide", 72, 72),
  ];
  assert.deepEqual(shareSeries(rows, "Bronx"), [
    { month: "2019-02", low: 96, high: 96 },
    { month: "2019-03", low: null, high: null },
  ]);
  assert.deepEqual(yellowSeries([annualRow(2013, "Bronx", 96516, false)], "Bronx"), [
    { year: 2013, trips: null },
  ]);
});

test("yellow change is allowed within each side of the 2020 break", () => {
  const series = yellowSeries(
    [annualRow(2011, "citywide", 200), annualRow(2019, "citywide", 100), annualRow(2025, "citywide", 50)],
    "citywide",
  );
  assert.equal(yellowChangePct(series, 2011, 2019), -50);
  assert.equal(yellowChangePct(series, 2019, 2025), -50);
});

test("yellow change refuses to span the 2020 break from before 2019", () => {
  const series = yellowSeries([annualRow(2011, "citywide", 200), annualRow(2025, "citywide", 50)], "citywide");
  assert.throws(() => yellowChangePct(series, 2011, 2025), RangeError);
  assert.throws(() => yellowChangePct(series, 2018, 2020), RangeError);
});

test("yellow change is null when either year is gated, missing or zero", () => {
  const series = yellowSeries(
    [annualRow(2011, "Bronx", 0), annualRow(2013, "Bronx", 9, false), annualRow(2019, "Bronx", 5)],
    "Bronx",
  );
  assert.equal(yellowChangePct(series, 2011, 2019), null);
  assert.equal(yellowChangePct(series, 2013, 2019), null);
  assert.equal(yellowChangePct(series, 2012, 2019), null);
});

test("a rise is claimed only when the later lower bound clears the earlier upper bound", () => {
  const jan2015 = { low: 10.3, high: 16.1 };
  assert.equal(shareDirection(jan2015, { low: 49.2, high: 55.9 }), "rise");
  assert.equal(shareDirection(jan2015, { low: 14, high: 20 }), null);
  assert.equal(shareDirection(jan2015, { low: 16.1, high: 22 }), null);
});

test("a fall mirrors the rise rule", () => {
  assert.equal(shareDirection({ low: 49.2, high: 55.9 }, { low: 10.3, high: 16.1 }), "fall");
  assert.equal(shareDirection({ low: 14, high: 20 }, { low: 10.3, high: 16.1 }), null);
});

test("single values compare directly and equal values give no direction", () => {
  assert.equal(shareDirection({ low: 72.4, high: 72.4 }, { low: 84.5, high: 84.5 }), "rise");
  assert.equal(shareDirection({ low: 72.4, high: 72.4 }, { low: 72.4, high: 72.4 }), null);
  assert.equal(shareDirection({ low: 71.7, high: 73.5 }, { low: 72.4, high: 72.4 }), null);
});

test("no direction when either point is gated", () => {
  const gated = { low: null, high: null };
  assert.equal(shareDirection(gated, { low: 80, high: 80 }), null);
  assert.equal(shareDirection({ low: 10, high: 10 }, gated), null);
});

test("latest usable point skips trailing gaps", () => {
  const series = [
    { month: "2026-08", low: 84, high: 84 },
    { month: "2026-09", low: null, high: null },
  ];
  assert.equal(latestUsable(series).month, "2026-08");
  assert.equal(latestUsable([{ month: "2026-09", low: null, high: null }]), null);
});

test("shares format as a range before the handover and a single value after", () => {
  assert.equal(formatShare({ low: 10.279, high: 16.06 }), "10.3%–16.1%");
  assert.equal(formatShare({ low: 72.42, high: 72.42 }), "72.4%");
  assert.equal(formatShare({ low: null, high: null }), "not published");
  assert.equal(formatChange(-73.2), "−73%");
  assert.equal(formatChange(null), "n/a");
});

test("the yellow window ends at the last year with all twelve months", () => {
  const series = yellowSeries(
    [annualRow(2024, "citywide", 9), annualRow(2025, "citywide", 8), annualRow(2026, "citywide", 5, false)],
    "citywide",
  );
  assert.equal(lastCompleteYear(series), 2025);
  assert.deepEqual(
    upToYear(series, 2025).map((p) => p.year),
    [2024, 2025],
  );
  assert.equal(lastCompleteYear([]), null);
});

test("2020 starts the second era", () => {
  assert.equal(era(2019), "before");
  assert.equal(era(2020), "after");
});

test("the band and the line share the handover month so they meet on the chart", () => {
  const series = ["2019-01", "2019-02", "2019-03"].map((month) => ({ month, low: 1, high: 1 }));
  assert.deepEqual(
    bandPoints(series).map((p) => p.month),
    ["2019-01", "2019-02"],
  );
  assert.deepEqual(
    linePoints(series).map((p) => p.month),
    ["2019-02", "2019-03"],
  );
});
