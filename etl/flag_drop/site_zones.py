"""Taxi zone outlines for the site's maps: `make site-zones` writes site/extracts/taxi_zones.geojson.

Source: TLC's zone shapefile (263 polygons, NY State Plane Long Island, US feet). DuckDB spatial simplifies each
zone (SIMPLIFY_FEET, sub-pixel on a city-wide map), reprojects to WGS84 lon/lat and rounds to ~1 m. 98k points
become ~8k and the file ~210 KB. Each zone keeps its congestion-relief-zone area from the dbt seed, so a page can
draw the zone without a second file. Rerun only if TLC redraws the zones; commit the result.

GeoJSON, not TopoJSON: it needs no Node tool here and no client library on the page (Plot's geo mark reads it).
"""

import io
import json
import zipfile
from collections.abc import Iterator
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import httpx
import polars as pl

from flag_drop.site_data import SITE_EXTRACTS_DIR

ZONES_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zones.zip"
SEEDS_DIR = Path(__file__).resolve().parents[1] / "dbt" / "seeds"
SIMPLIFY_FEET = 100
PRECISION_DEG = 0.00001  # ~1 m

Ring = list[list[float]]


def _signed_area(ring: Ring) -> float:
    """Shoelace sum, x = lon, y = lat: positive when the ring runs counter-clockwise."""
    return sum(x0 * y1 - x1 * y0 for (x0, y0), (x1, y1) in zip(ring, ring[1:], strict=False)) / 2


def rewind(geometry: dict) -> dict:
    """Exterior rings clockwise, holes counter-clockwise: d3-geo's convention (the reverse of RFC 7946).

    With the RFC's winding d3 reads each polygon as the whole globe minus the zone.
    """
    polygons = geometry["coordinates"] if geometry["type"] == "MultiPolygon" else [geometry["coordinates"]]
    for polygon in polygons:
        for i, ring in enumerate(polygon):
            exterior = i == 0
            if (_signed_area(ring) > 0) == exterior:  # counter-clockwise exterior, or clockwise hole
                ring.reverse()
    return geometry


def crz_areas() -> dict[int, str]:
    """location_id -> crz_area, as stg_taxi_zones derives it from the seed (zones not in the seed are outside)."""
    seed = pl.read_csv(SEEDS_DIR / "congestion_relief_zone.csv")
    return dict(zip(seed["location_id"], seed["crz_area"], strict=True))


def zone_features(shapefile: Path, areas: dict[int, str]) -> Iterator[dict]:
    con = duckdb.connect()
    con.install_extension("spatial")
    con.load_extension("spatial")
    con.execute("set geometry_always_xy = true")  # lon, lat order on output, like GeoJSON
    rows = con.execute(
        """
        select
            "LocationID", zone, borough,
            st_asgeojson(st_reduceprecision(
                st_transform(st_simplifypreservetopology(geom, $feet), 'EPSG:2263', 'EPSG:4326'), $precision
            ))
        from st_read($path)
        order by "LocationID"
        """,
        {"feet": SIMPLIFY_FEET, "precision": PRECISION_DEG, "path": str(shapefile)},
    ).fetchall()
    for location_id, zone, borough, geometry in rows:
        yield {
            "type": "Feature",
            "properties": {
                "location_id": location_id,
                "zone": zone,
                "borough": borough,
                "crz_area": areas.get(location_id, "outside"),
            },
            "geometry": rewind(json.loads(geometry)),
        }


def write_geojson(features: list[dict], path: Path) -> None:
    # One feature per line: a redrawn zone shows up as one changed line.
    lines = ",\n".join(json.dumps(f, separators=(",", ":")) for f in features)
    path.write_text(f'{{"type":"FeatureCollection","features":[\n{lines}\n]}}\n')


def main() -> None:
    response = httpx.get(ZONES_URL, follow_redirects=True, timeout=60)
    response.raise_for_status()
    with TemporaryDirectory() as tmp, zipfile.ZipFile(io.BytesIO(response.content)) as archive:
        archive.extractall(tmp)
        [shapefile] = Path(tmp).rglob("*.shp")
        features = list(zone_features(shapefile, crz_areas()))
    path = SITE_EXTRACTS_DIR / "taxi_zones.geojson"
    write_geojson(features, path)
    print(f"Wrote {len(features)} zones ({path.stat().st_size / 1024:.0f} KB) to {path}")


if __name__ == "__main__":
    main()
