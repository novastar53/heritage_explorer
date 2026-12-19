"""Address fields and geographic labels for the Explorer's static search index."""

from collections import defaultdict
from functools import cache
import json
from math import floor
import re

ADDRESS_FIELDS = (
    "address", "street", "neighbourhood", "suburb", "hamlet", "village", "locality",
    "town", "city", "municipality", "district", "county", "state", "region",
    "postcode", "postal_code", "pincode", "country",
)
COUNTRIES = {
    "AFG": "Afghanistan", "BGD": "Bangladesh", "BTN": "Bhutan", "IND": "India",
    "LKA": "Sri Lanka", "NPL": "Nepal", "PAK": "Pakistan",
}
OSM_ADDRESS_TAGS = (
    "addr:neighbourhood", "addr:suburb", "addr:hamlet", "addr:village", "addr:place",
    "addr:town", "addr:city", "addr:municipality", "addr:district", "addr:county",
    "addr:state", "addr:province", "addr:postcode", "addr:country",
)


def address_text(parts):
    unique = {}
    for part in parts:
        if isinstance(part, int) and not isinstance(part, bool):
            part = str(part)
        if isinstance(part, str):
            for piece in part.split(","):
                clean = " ".join(piece.split())
                if clean:
                    unique.setdefault(clean.casefold(), clean)
    return ", ".join(unique.values())


def osm_address(tags):
    if tags.get("addr:full"):
        return address_text([tags["addr:full"], *(tags.get(tag) for tag in OSM_ADDRESS_TAGS)])
    street = " ".join(tags[tag] for tag in ("addr:housenumber", "addr:street") if tags.get(tag))
    return address_text([street, *(tags.get(tag) for tag in OSM_ADDRESS_TAGS)])


def recorded_address(site):
    tags = dict(re.findall(r"(?:^|;\s*)(addr:[\w:]+)=([^;]+)", site.get("tags") or ""))
    return address_text([*(site.get(field) for field in ADDRESS_FIELDS), osm_address(tags)])


def index_ring(ring):
    # A horizontal ray only meets edges that cross the point's latitude.
    bands = defaultdict(list)
    for (ax, ay), (bx, by) in zip(ring, ring[1:]):
        if ay == by:
            continue
        low, high = sorted((ay, by))
        edge = (ax, ay, low, high, (bx - ax) / (by - ay))
        for band in range(floor(low * 8), floor(high * 8) + 1):
            bands[band].append(edge)
    return bands


def in_ring(ring, x, y, band):
    inside = False
    for ax, ay, low, high, slope in ring.get(band, ()):
        if low <= y < high and x < (y - ay) * slope + ax:
            inside = not inside
    return inside


class BoundaryIndex:
    def __init__(self):
        self.tiles = defaultdict(list)

    def add(self, feature, names):
        left, bottom, right, top = feature["bounds"]
        geometry = feature["geometry"]
        polygons = [geometry["coordinates"]] if geometry["type"] == "Polygon" else geometry["coordinates"]
        indexed = [(index_ring(outer), [index_ring(hole) for hole in holes])
                   for outer, *holes in polygons]
        record = (feature["bounds"], indexed, names)
        for x in range(floor(left * 2), floor(right * 2) + 1):
            for y in range(floor(bottom * 2), floor(top * 2) + 1):
                self.tiles[x, y].append(record)

    def find(self, x, y):
        band = floor(y * 8)
        for (left, bottom, right, top), polygons, names in self.tiles.get((floor(x * 2), floor(y * 2)), ()):
            if left <= x <= right and bottom <= y <= top and any(
                in_ring(outer, x, y, band) and not any(in_ring(hole, x, y, band) for hole in holes)
                for outer, holes in polygons
            ):
                return names
        return ""


@cache
def boundary_indexes(directory):
    districts, regions = BoundaryIndex(), BoundaryIndex()
    for code, country in COUNTRIES.items():
        path = directory / f"{code}.json"
        if not path.is_file():
            continue
        data = json.loads(path.read_text(encoding="utf-8"))
        for region in data["regions"]:
            regions.add(region, address_text([region["name"], country]))
            for district in region["subdivisions"]:
                districts.add(district, address_text([district["name"], region["name"], country]))
    return districts, regions
