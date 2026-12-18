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
  "site/extracts/data_quality_monthly.json",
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
const DBT_DOCS = "site/dbt/index.html";
try {
  const html = readFileSync(DBT_DOCS, "utf8");
  if (!html.includes("<html")) throw new Error("not an HTML page");
  console.log(`ok  ${DBT_DOCS}: ${(html.length / 1e6).toFixed(1)} MB`);
} catch (err) {
  console.error(`ERR ${DBT_DOCS}: ${err.message}. Run \`make site-dbt-docs\` and commit the result.`);
  failed = true;
}
process.exit(failed ? 1 : 0);
