import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import {
  change,
  finding,
  formatChange,
  inboundChanges,
  monthName,
  recoveryThumbnail,
  shareThumbnail,
} from "../site/cards.mjs";

const committed = JSON.parse(readFileSync("site/extracts/story_cards.json", "utf8")).rows;
const card = (story) => committed.find((c) => c.story === story);

test("change needs a positive base", () => {
  assert.equal(change(100, 125), 0.25);
  assert.equal(change(0, 120), null);
  assert.equal(change(100, null), null);
});

test("formatChange signs like d3's +.1% with a true minus", () => {
  assert.equal(formatChange(0.16812), "+16.8%");
  assert.equal(formatChange(-0.0383), "−3.8%");
  assert.equal(formatChange(0), "+0.0%");
  assert.equal(formatChange(null), "—");
});

test("monthName reads the month in UTC", () => {
  assert.equal(monthName("2026-09"), "September 2026");
  assert.equal(monthName("2015-01"), "January 2015");
});

test("the committed congestion card reads as the story does", () => {
  const { yellow, fhvhv } = inboundChanges(card("congestion"));
  assert.equal(formatChange(yellow), "+16.8%");
  assert.equal(formatChange(fhvhv), "−3.8%");
});

test("the share thumbnail is a band up to the handover and a line from it", () => {
  const { band, line } = shareThumbnail({
    thumbnail: [
      { month: "2015-01", low: 10, high: 16 },
      { month: "2019-02", low: 60, high: 60 },
      { month: "2019-03", low: 61, high: 61 },
    ],
  });
  assert.deepEqual(band.map((p) => p.month), ["2015-01", "2019-02"]);
  assert.deepEqual(line.map((p) => p.month), ["2019-02", "2019-03"]);
});

test("the recovery thumbnail starts a new yellow line at the series break", () => {
  const { points, breakAt } = recoveryThumbnail({
    thumbnail: [
      { month: "2026-05", service: "yellow", index: 60, series_break: false },
      { month: "2026-05", service: "ride_hail", index: 110, series_break: false },
      { month: "2026-06", service: "yellow", index: 55, series_break: true },
      { month: "2026-06", service: "ride_hail", index: 111, series_break: false },
    ],
  });
  assert.equal(breakAt, "2026-06");
  assert.deepEqual(
    points.map((p) => p.line),
    ["yellow|0", "ride_hail|0", "yellow|1", "ride_hail|0"],
  );
});

test("the committed recovery card breaks yellow at 2026-06 only", () => {
  const { points, breakAt } = recoveryThumbnail(card("recovery"));
  assert.equal(breakAt, "2026-06");
  assert.deepEqual([...new Set(points.map((p) => p.line))].sort(), ["ride_hail|0", "yellow|0", "yellow|1"]);
});

test("the committed cards read as their stories' ledes", () => {
  assert.equal(
    finding(card("congestion")),
    "Trips into the zone, 2024 to 2025: yellow taxis\u00a0+16.8%, ride\u2011hail\u00a0−3.8%.",
  );
  assert.equal(
    finding(card("ride_hail")),
    "Apps carried 10.3%–16.1% of taxi and ride\u2011hail trips in January 2015 and 84.5% in September 2026.",
  );
  assert.match(finding(card("recovery")), /^Yellow taxis fell to \d+% of 2019 in \w+ 2020\. By September 2026: ride\u2011hail\u00a0105%, yellow\u00a058%\.$/);
});

test("an unknown story gets no finding rather than an error", () => {
  assert.equal(finding({ story: "explorer" }), "");
});
