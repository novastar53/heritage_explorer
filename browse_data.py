"""Build the static browsing assets used by the map, search, and Site Viewer."""

from collections import defaultdict
import gzip
import hashlib
import json
import math
from pathlib import Path
import re
from urllib.parse import unquote

from browse_addresses import boundary_indexes, recorded_address

BOUNDARIES = Path(__file__).resolve().parent / "admin-boundaries"


def json_bytes(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def write_if_changed(path, content):
    if not path.exists() or path.read_bytes() != content:
        temporary = path.with_suffix(path.suffix + ".tmp")
        temporary.write_bytes(content)
        temporary.replace(path)


def list_label(name):
    label = name.removeprefix("osm ")
    if name.startswith("osm "):
        label += " · OpenStreetMap"
    return re.sub(r"\b(?:asi|tn|hrce|unesco)\b", lambda m: m[0].upper(), label[0].upper() + label[1:], flags=re.I)


def mapped(site):
    return all(isinstance(site.get(axis), (int, float)) and math.isfinite(site[axis])
               for axis in ("lat", "lng"))


def search_names(site):
    names = site.get("aliases") or []
    names = [names] if isinstance(names, str) else names
    tags = site.get("tags") or ""
    names = [*names, *re.findall(r"(?:^|;\s*)(?:hrce_name|alt_name|official_name|name:[^=;]+)=([^;]+)", tags)]
    if url := site.get("source_url"):
        if "wikipedia.org/wiki/" in url:
            names.append(unquote(url.split("/wiki/", 1)[1].split("#", 1)[0]).replace("_", " "))
    return list(dict.fromkeys(name for name in names if name and name != site.get("name")))


def build_browse_data(processed, sites, curated, eras):
    processed = Path(processed)
    folder = processed / "browse"
    folder.mkdir(parents=True, exist_ok=True)
    counts = defaultdict(lambda: [0, 0])
    categories = set(curated)
    for site in sites:
        categories.update(site["categories"])
        for name in site["categories"] or [""]:
            counts[name][0] += 1
            counts[name][1] += mapped(site)
    names = sorted(categories)
    list_ids = {name: index for index, name in enumerate([*names, ""])}
    packs = defaultdict(list)
    list_packs = defaultdict(set)
    search = []
    districts, regions = boundary_indexes(BOUNDARIES)
    areas = {}
    cells = defaultdict(list)
    for index, site in enumerate(sites):
        memberships = site["categories"] or [""]
        # Prefer small curated collections so loading them never pulls in a
        # bulk source solely because a place belongs to both.
        primary = min(memberships, key=lambda name: (name not in curated, counts[name][0], name))
        pack = list_ids[primary]
        packs[pack].append({**site, "_id": index, "_pack": pack})
        for name in memberships:
            list_packs[name].add(pack)
        lat, lng = site["lat"], site["lng"]
        identity = site.get("pid") or site.get("ext_id") or (
            f"{lat:.4f},{lng:.4f}" if mapped(site) else site.get("google_place_id", ""))
        category_ids = [list_ids[name] for name in site["categories"]]
        projection = [index, pack, site.get("name"), lat, lng, identity, category_ids]
        area = ""
        if mapped(site):
            point = (lng, lat)
            if point not in areas:
                areas[point] = districts.find(*point) or regions.find(*point)
            area = areas[point]
            cells[f"{math.floor(lat / 2)},{math.floor(lng / 2)}"].append(projection)
        search.append([*projection, site.get("eras", []), (site.get("note") or "")[:200],
                       search_names(site), site.get("ext_id") if site.get("ext_id") != identity else None,
                       recorded_address(site), area])

    active = set()

    def asset(stem, data):
        raw = json_bytes(data)
        digest = hashlib.sha256(raw).hexdigest()[:16]
        filename = f"{stem}-{digest}.json.gz"
        active.add(filename)
        path = folder / filename
        if not path.exists():
            write_if_changed(path, gzip.compress(raw, compresslevel=6, mtime=0))
        return filename

    lists = [
        {"key": name, "label": list_label(name) if name else "Unlisted sites",
         "group": "Curated collections" if name in curated else "Public datasets",
         "count": counts[name][0], "mapped": counts[name][1],
         "default": bool(name) and not name.startswith("osm ") and (name in curated or counts[name][0] < 5000),
         "packs": sorted(list_packs[name])}
        for name in [*names, ""]
    ]
    total_mapped = sum(mapped(site) for site in sites)
    manifest = {
        "lists": lists, "eras": eras,
        "packs": {key: asset(f"pack-{key}", value) for key, value in sorted(packs.items())},
        "search": asset("search", search),
        "cells": {key: asset(f"cell-{key}", value) for key, value in sorted(cells.items())},
    }
    manifest["revision"] = hashlib.sha256(json_bytes(manifest)).hexdigest()[:16]
    write_if_changed(folder / "manifest.json", json_bytes(manifest))
    write_if_changed(folder / "summary.json", json_bytes({"mapped": total_mapped}))
    for path in folder.glob("*.json.gz"):
        if path.name not in active:
            path.unlink()


if __name__ == "__main__":
    root = Path(__file__).resolve().parent / "processed"

    def read(name):
        return json.loads((root / name).read_text(encoding="utf-8"))

    build_browse_data(root, read("all.json"), set(read("lists.json")), read("eras.json"))
