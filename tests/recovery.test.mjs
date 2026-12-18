import { test } from "node:test";
import assert from "node:assert/strict";
import {
  breakMonth,
  claimPoint,
  formatIndex,
  formatShareOf2019,
  indexSeries,
  isPublished,
  standing,
  trough,
} from "../site/recovery/metrics.mjs";

const row = (month, service, geography, index, extra = {}) => ({
  month,
  service,
  geography,
  trips: 1000,
  index,
  usable: true,
  series_break: false,
  ...extra,
});

test("unusable rows become gaps and the series break starts a new segment", () => {
  const rows = [
    row("2026-04", "yellow", "Bronx", 240),
    row("2026-05", "yellow", "Bronx", 248, { usable: false, index: null }),
    row("2026-06", "yellow", "Bronx", 104, { series_break: true }),
    row("2026-07", "yellow", "Bronx", 110),
    row("2026-06", "green", "Bronx", 5),
  ];
  assert.deepEqual(
    indexSeries(rows, "yellow", "Bronx").map((p) => [p.month, p.index, p.segment]),
    [
      ["2026-04", 240, 0],
      ["2026-05", null, 0],
      ["2026-06", 104, 1],
      ["2026-07", 110, 1],
    ],
  );
  assert.equal(breakMonth(rows), "2026-06");
  assert.equal(breakMonth([row("2026-06", "green", "Bronx", 5)]), null);
});

test("Bronx and Brooklyn yellow claims anchor on the last month before the break", () => {
  const series = indexSeries(
    [
      row("2026-05", "yellow", "Bronx", 248),
      row("2026-06", "yellow", "Bronx", 104, { series_break: true }),
      row("2026-09", "yellow", "Bronx", 171),
    ],
    "yellow",
    "Bronx",
  );
  assert.equal(claimPoint(series, { service: "yellow", geography: "Bronx", breakAt: "2026-06" }).month, "2026-05");
  assert.equal(claimPoint(series, { service: "yellow", geography: "Queens", breakAt: "2026-06" }).month, "2026-09");
  assert.equal(claimPoint(series, { service: "ride_hail", geography: "Bronx", breakAt: "2026-06" }).month, "2026-09");
  assert.equal(claimPoint(series, { service: "yellow", geography: "Bronx", breakAt: null }).month, "2026-09");
});

test("claims skip trailing gaps and a series with no published month has no claim", () => {
  const series = [
    { month: "2026-08", index: 90 },
    { month: "2026-09", index: null },
  ];
  assert.equal(claimPoint(series, { service: "green", geography: "Queens", breakAt: null }).month, "2026-08");
  const unpublished = [{ month: "2026-09", index: null }];
  assert.equal(claimPoint(unpublished, { service: "green", geography: "Staten Island", breakAt: null }), null);
  assert.equal(isPublished(unpublished), false);
});

test("standing compares with 2019 and never guesses for a missing index", () => {
  assert.equal(standing(99.3), "below");
  assert.equal(standing(100), "level");
  assert.equal(standing(104.8), "above");
  assert.equal(standing(0), "below");
  assert.equal(standing(null), null);
});

test("the trough is the lowest published month, including a measured zero", () => {
  const series = [
    { month: "2020-03", index: 40 },
    { month: "2020-04", index: 3.2 },
    { month: "2020-05", index: null },
  ];
  assert.equal(trough(series).month, "2020-04");
  assert.equal(trough([{ month: "2020-04", index: 0 }, { month: "2020-05", index: 5 }]).index, 0);
  assert.equal(trough([{ month: "2020-04", index: null }]), null);
});

test("formatting rounds the index and says when nothing is published", () => {
  assert.equal(formatIndex(58.3), "58");
  assert.equal(formatIndex(null), "—");
  assert.equal(formatIndex(99.6), "99.6");
  assert.equal(formatIndex(100.4), "100.4");
  assert.equal(formatIndex(100), "100");
  assert.equal(formatShareOf2019(104.8), "105% of 2019");
  assert.equal(formatShareOf2019(null), "not published");
});
