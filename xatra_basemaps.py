"""Read geometry from the two public Xatra map previews used by the Explorer."""

import json
from functools import lru_cache
from urllib.request import Request, urlopen

PREVIEWS = {
    "nations_indic": "3715300cce36e859d1796b1f8c3c54929dd90ae1189b6846f659e7255b967ff8",
    "admin_india_2": "c7887998418ff5b12cde7d053a4a6157bef3f26d2a762f4863a29a3e3db925a5",
}
MAX_PREVIEW_BYTES = 20 * 1024 * 1024


def read_layers(html):
    # The standalone preview embeds its data as JSON. Do not execute its code.
    _, marker, body = html.partition("const payload = ")
    if not marker:
        raise ValueError("The Xatra map export has no payload.")
    payload, _ = json.JSONDecoder().raw_decode(body)
    return {key: payload[key] for key in ("flags", "admins", "rivers", "geometry_registry")}


@lru_cache(maxsize=len(PREVIEWS))
def load_basemap(name):
    url = f"https://xatra.indike.org/static-render/map/{name}/alpha/{PREVIEWS[name]}.html"
    with urlopen(Request(url, headers={"User-Agent": "HeritageExplorer/1.0"}), timeout=20) as response:
        preview = response.read(MAX_PREVIEW_BYTES + 1)
    if len(preview) > MAX_PREVIEW_BYTES:
        raise ValueError("The Xatra map export exceeds the size limit.")
    return read_layers(preview.decode("utf-8"))
