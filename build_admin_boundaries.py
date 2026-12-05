"""Build the Explorer's country files from local geoBoundaries gbOpen downloads."""

import argparse
import json
from pathlib import Path

from shapely import STRtree, make_valid, set_precision, union_all
from shapely.geometry import mapping, shape

COUNTRIES = {"AFG": 2, "BGD": 2, "BTN": 2, "IND": 2, "LKA": 2, "NPL": 3, "PAK": 2}
ROOT = Path(__file__).resolve().parent
SOURCE_FIELDS = (
    "boundaryID", "boundaryYearRepresented", "boundarySource", "boundarySourceURL",
    "boundaryLicense", "licenseSource", "simplifiedGeometryGeoJSON",
)


def polygons(geometry):
    if geometry.geom_type == "Polygon":
        yield geometry
    elif hasattr(geometry, "geoms"):
        for part in geometry.geoms:
            yield from polygons(part)


def load(directory, country, level):
    stem = f"{country}-ADM{level}"
    source = json.loads((directory / f"{stem}.metadata.json").read_text(encoding="utf-8"))
    data = json.loads((directory / f"{stem}.geojson").read_text(encoding="utf-8"))
    features = []
    for feature in data["features"]:
        properties = feature["properties"]
        geometry = union_all(list(polygons(make_valid(shape(feature["geometry"])))))
        if geometry.is_empty:
            raise ValueError(f"No polygon for {stem} {properties['shapeName']}")
        features.append((properties["shapeID"], properties["shapeName"], geometry))
    return features, {field: source[field] for field in SOURCE_FIELDS}


def region(identifier, name, geometry):
    simple = set_precision(geometry.simplify(0.00045, preserve_topology=True), 0.0001)
    if simple.is_empty:
        simple = geometry
    return {"id": identifier, "name": name, "bounds": simple.bounds, "geometry": mapping(simple)}


def export_country(directory, output, country, subdivision_level):
    regions, region_source = load(directory, country, 1)
    subdivisions, subdivision_source = load(directory, country, subdivision_level)
    results = [region(*item) | {"subdivisions": []} for item in regions]
    region_geometries = [item[2] for item in regions]
    index = STRtree(region_geometries)
    for identifier, name, geometry in subdivisions:
        candidates = index.query(geometry, predicate="intersects")
        if not len(candidates):
            raise ValueError(f"No region for {country} {name}")
        parent = max(candidates, key=lambda i: region_geometries[i].intersection(geometry).area)
        results[parent]["subdivisions"].append(region(identifier, name, geometry))
    payload = {"regions": results, "sources": [region_source, subdivision_source]}
    (output / f"{country}.json").write_text(
        json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n", encoding="utf-8"
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path, help="Directory with COUNTRY-ADM#.geojson and .metadata.json pairs")
    args = parser.parse_args()
    output = ROOT / "admin-boundaries"
    output.mkdir(exist_ok=True)
    for country, level in COUNTRIES.items():
        export_country(args.input, output, country, level)


if __name__ == "__main__":
    main()
