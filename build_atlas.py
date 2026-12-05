"""Generate the Explorer's static basemaps and river layers with Xatra."""

import argparse
import json
import tempfile
import urllib.request
from pathlib import Path

import xatra
from shapely.geometry import mapping, shape
from shapely.ops import linemerge, unary_union

ROOT = Path(__file__).resolve().parent
RIVER_DATA = (
    "https://raw.githubusercontent.com/nvkelso/natural-earth-vector/v5.1.2/"
    "geojson/ne_50m_rivers_lake_centerlines.geojson"
)
RIVERS = {
    "Indus": "Indus",
    "Sutlej": "Sutlej",
    "Chenab": "Chenab",
    "Ganges": "Ganga",
    "Yamuna": "Yamuna",
    "Brahmaputra": "Brahmaputra",
    "Narmada": "Narmada",
    "Mahäna Nadï": "Mahanadi",
    "Godävari": "Godavari",
    "Krishna": "Krishna",
    "Ayeyarwady": "Ayeyarwady",
}


def build(river_data, output):
    atlas = xatra.Map()
    atlas.BaseOption("Xatra.Atlas", name="Terrain", default=True)
    atlas.BaseOption("OpenStreetMap", name="Street map")
    atlas.BaseOption("Esri.WorldImagery", name="Satellite")
    atlas.focus(21.5, 79)
    atlas.zoom(5)

    for source_name, label in RIVERS.items():
        lines = [shape(feature["geometry"]) for feature in river_data["features"]
                 if feature["properties"].get("name") == source_name]
        geometry = unary_union(lines)
        if geometry.is_empty:
            raise ValueError(f"Natural Earth has no geometry for {source_name}.")
        if geometry.geom_type == "MultiLineString":
            geometry = linemerge(geometry)
        geometry = geometry.simplify(0.025, preserve_topology=True)
        atlas.River(label=label, value=mapping(geometry))
        longest = max(geometry.geoms, key=lambda line: line.length) if geometry.geom_type == "MultiLineString" else geometry
        anchor = longest.interpolate(0.5, normalized=True)
        atlas.Text(label=label, position=[round(anchor.y, 4), round(anchor.x, 4)])

    with tempfile.TemporaryDirectory() as directory:
        exported = Path(directory) / "atlas.json"
        atlas.show(out_json=str(exported), out_html=str(Path(directory) / "atlas.html"))
        data = json.loads(exported.read_text(encoding="utf-8"))
    fields = ("base_options", "initial_focus", "initial_zoom", "rivers", "texts", "geometry_registry")
    payload = {field: data[field] for field in fields}
    output.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rivers", type=Path, help="Use a local copy of Natural Earth river GeoJSON.")
    args = parser.parse_args()
    if args.rivers:
        with args.rivers.open(encoding="utf-8") as stream:
            data = json.load(stream)
    else:
        with urllib.request.urlopen(RIVER_DATA, timeout=35) as response:
            data = json.load(response)
    build(data, ROOT / "atlas.json")


if __name__ == "__main__":
    main()
