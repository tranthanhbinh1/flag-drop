// Workers Builds build command (production and Preview builds): `node tools/check_site_extracts.mjs`.
// The site is static, so there's nothing to compile; this only refuses to ship a page without its data
// (site/extracts/ is written by `make site-extracts` and committed, since builds can't reach MinIO).
import { readFileSync } from "node:fs";

// Every file flag_drop.site_data.EXTRACTS writes (a test keeps the two lists in step).
const EXTRACTS = [
  "site/extracts/monthly_trips.json",
  "site/extracts/congestion_monthly.json",
  "site/extracts/congestion_hourly.json",
  "site/extracts/congestion_zones.json",
];
// Written by `make site-zones`, rarely.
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
