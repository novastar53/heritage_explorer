"""Compile Xatra's political atlas of India (600 BCE–1947 CE) for the Explorer timeline."""

import argparse
import base64
import gzip
import json
from pathlib import Path
import re
from urllib.request import Request, urlopen

from browse_data import json_bytes, write_if_changed

ROOT = Path(__file__).resolve().parent
SOURCE_URL = "https://xatra.indike.org/india"
OUTPUT = ROOT / "processed" / "xatra-timeline.json.gz"
PAYLOAD_RE = re.compile(r'unpack\("data:application/octet-stream;base64,([A-Za-z0-9+/=]+)"\)')
COORD_RE = re.compile(r"(-?\d+),(-?\d+)")
FIELDS = ("start", "end", "year", "chapters", "regions", "shapes", "colors", "names",
          "capitals", "rulers", "events")


def simplify_shapes(shapes):
    """Quantize SVG paths to ~1.1 km, tagging tiny shapes that keep millidegree precision."""
    simplified = []
    for area, position, path in shapes:
        if area < 0.05:
            simplified.append([area, position, path, 1000])
            continue
        path = COORD_RE.sub(
            lambda m: ",".join(
                str(int(v) // 10 if int(v) >= 0 else -((-int(v) + 5) // 10))
                for v in m.groups()
            ),
            path,
        )
        simplified.append([area, position, path])
    return simplified


def unpack_atlas(html):
    match = PAYLOAD_RE.search(html)
    if not match:
        raise ValueError("Could not find the embedded Xatra atlas payload in the page.")
    atlas = json.loads(gzip.decompress(base64.b64decode(match.group(1))))
    missing = [field for field in FIELDS if field not in atlas]
    if missing:
        raise ValueError(f"Xatra atlas is missing fields: {', '.join(missing)}")
    bundle = {field: atlas[field] for field in FIELDS}
    bundle["shapes"] = simplify_shapes(atlas["shapes"])
    bundle["source"] = SOURCE_URL
    return bundle


def build(html, output=OUTPUT):
    bundle = unpack_atlas(html)
    write_if_changed(Path(output), gzip.compress(json_bytes(bundle), compresslevel=9, mtime=0))
    return bundle


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, help="Local copy of the Xatra /india HTML page.")
    parser.add_argument("--output", type=Path, default=OUTPUT)
    args = parser.parse_args()
    if args.input:
        html = args.input.read_text(encoding="utf-8")
    else:
        request = Request(SOURCE_URL, headers={"User-Agent": "HeritageExplorer/1.0"})
        with urlopen(request, timeout=60) as response:
            html = response.read().decode("utf-8")
    bundle = build(html, args.output)
    print(f"Wrote {args.output}: {len(bundle['regions'])} dated regions, "
          f"{len(bundle['shapes'])} shapes ({args.output.stat().st_size:,} bytes gzipped)")


if __name__ == "__main__":
    main()
