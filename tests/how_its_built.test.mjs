import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { formatBillions, formatShare, removed, removedShareByYear, serviceTotals } from "../site/how-its-built/metrics.mjs";

const row = (month, service, rows, valid, flags = {}) => ({ month, service, rows, valid_trips: valid, ...flags });

test("removed counts every record that isn't a valid trip", () => {
  assert.equal(removed(row("2025-01", "yellow", 100, 93)), 7);
});

test("removedShareByYear pools a year's files before dividing", () => {
  const rows = [
    row("2024-01", "yellow", 100, 90),
    row("2024-02", "yellow", 300, 300),
    row("2025-01", "yellow", 50, 49),
    row("2024-01", "green", 10, 0),
  ];
  assert.deepEqual(removedShareByYear(rows, "yellow"), [
    { year: 2024, share: 0.025 },
    { year: 2025, share: 0.02 },
  ]);
});

test("serviceTotals keeps a flag the service never records as null", () => {
  const rows = [
    row("2019-01", "fhv", 40, 39, { non_positive_duration: 1, non_positive_fare: null }),
    row("2019-02", "fhv", 60, 60, { non_positive_duration: 0, non_positive_fare: null }),
  ];
  const totals = serviceTotals(rows, "fhv");
  assert.equal(totals.rows, 100);
  assert.equal(totals.removed, 1);
  assert.equal(totals.non_positive_duration, 1);
  assert.equal(totals.non_positive_fare, null);
  assert.deepEqual([totals.firstMonth, totals.lastMonth], ["2019-01", "2019-02"]);
});

test("formatShare keeps small rates readable", () => {
  assert.equal(formatShare(0), "0%");
  assert.equal(formatShare(0.00001), "<0.01%");
  assert.equal(formatShare(0.0042), "0.42%");
  assert.equal(formatShare(0.183), "18.3%");
  assert.equal(formatShare(null), "n/a");
});

test("the committed extract covers 4.43 billion records in 598 files", () => {
  const { rows } = JSON.parse(readFileSync("site/extracts/data_quality_monthly.json", "utf8"));
  const total = rows.reduce((sum, r) => sum + r.rows, 0);
  assert.equal(rows.length, 598);
  assert.equal(formatBillions(total), "4.43 billion");
  for (const r of rows) assert.ok(r.valid_trips <= r.rows, `${r.month} ${r.service}`);
});
