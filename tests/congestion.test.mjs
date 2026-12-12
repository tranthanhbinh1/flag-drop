import { test } from "node:test";
import assert from "node:assert/strict";
import { annual, pickups, profile, ratio } from "../site/congestion/metrics.mjs";

test("average fare uses total fare and excludes trips without fares", () => {
  const row = { month: "2025-01", service: "yellow", driver_pay: null, cbd_fee: null };
  const result = annual(
    [
      { ...row, flow: "into", trips: 3, trips_with_fare: 1, fare: 10 },
      { ...row, flow: "within", trips: 4, trips_with_fare: 4, fare: 90 },
    ],
    "yellow",
    2025,
  );
  assert.equal(result.inbound, 3);
  assert.equal(result.fare, 20);
  assert.equal(result.pay, null);
  assert.equal(result.fees, null);
  assert.equal(ratio(1, 0), null);
  assert.equal(ratio(null, 1), null);
});

test("hour shares use separate totals for each year and day type", () => {
  const row = { year: 2024, service: "fhvhv", flow: "into", day_type: "weekday", hour: 0, trips: 2 };
  const rows = [row, { ...row, hour: 1, trips: 6 }, { ...row, year: 2025 }, { ...row, day_type: "weekend" }];
  assert.deepEqual(
    profile(rows, "fhvhv", "weekday").map((r) => r.share),
    [0.25, 0.75, 1],
  );
});

test("a missing zone or year differs from zero pickups", () => {
  const features = [1, 2, 3].map((location_id) => ({ properties: { location_id } }));
  const rows = [0, null].map((trips_after, i) => ({
    service: "yellow",
    location_id: i + 1,
    trips_before: 10,
    trips_after,
  }));
  assert.deepEqual(
    pickups(features, rows, "yellow").map((z) => z.change),
    [-10, null, null],
  );
});
