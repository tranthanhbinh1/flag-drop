import { readFileSync } from "node:fs";

const EXTRACTS = [
  "site/extracts/monthly_trips.json",
  "site/extracts/ride_hail_yellow_annual.json",
  "site/extracts/ride_hail_share_monthly.json",
  "site/extracts/recovery_monthly.json",
  "site/extracts/congestion_monthly.json",
  "site/extracts/congestion_hourly.json",
  "site/extracts/congestion_zones.json",
  "site/extracts/story_cards.json",
];
const ZONES = "site/extracts/taxi_zones.geojson";

let failed = false;
for (const path of EXTRACTS) {
  try {
    const data = JSON.parse(readFileSync(path, "utf8"));
    if (!Array.isArray(data.rows) || data.rows.length === 0) throw new Error("no rows");
    console.log(`ok  ${path}: ${data.rows.length} rows, ${data.first_month}..${data.last_month}`);
  } catch (err) {
    console.error(`ERR ${path}: ${err.message}. Run \`make site-extracts\` and commit the result.`);
    failed = true;
  }
}
try {
  const zones = JSON.parse(readFileSync(ZONES, "utf8"));
  if (!Array.isArray(zones.features) || zones.features.length === 0) throw new Error("no features");
  console.log(`ok  ${ZONES}: ${zones.features.length} zones`);
} catch (err) {
  console.error(`ERR ${ZONES}: ${err.message}. Run \`make site-zones\` and commit the result.`);
  failed = true;
}
process.exit(failed ? 1 : 0);
