"""Look up site photos and addresses through Google Places API (New)."""

import json
import logging
import math
import re
import unicodedata
import urllib.error
import urllib.parse
import urllib.request

from convert import haversine_m

API_BASE = "https://places.googleapis.com/v1/"
PLACE_ID = re.compile(r"[A-Za-z0-9_-]{12,512}")
HEX_FEATURE = re.compile(r"0x[0-9a-f]+:0x([0-9a-f]+)", re.IGNORECASE)
PHOTO_NAME = re.compile(r"places/[A-Za-z0-9_-]{12,512}/photos/[A-Za-z0-9_-]{1,2048}")
NEARBY_PHOTO_RADIUS_M = 10


def title_key(name):
    return " ".join(re.findall(r"[^\W_]+", unicodedata.normalize("NFC", name.casefold())))


def coordinates(lat, lng):
    try:
        point = float(lat), float(lng)
    except (TypeError, ValueError):
        return None
    if not all(math.isfinite(x) and abs(x) <= limit for x, limit in zip(point, (90, 180))):
        return None
    return point


def feature_cid(value):
    match = HEX_FEATURE.search(urllib.parse.unquote(value or ""))
    return str(int(match.group(1), 16)) if match else None


def maps_cid(place):
    uri = place.get("googleMapsUri") or ""
    return urllib.parse.parse_qs(urllib.parse.urlsplit(uri).query).get("cid", [None])[0] or feature_cid(uri)


def large_site(place):
    viewport = place.get("viewport") or {}
    low = viewport.get("low") or {}
    high = viewport.get("high") or {}
    lower = coordinates(low.get("latitude"), low.get("longitude"))
    upper = coordinates(high.get("latitude"), high.get("longitude"))
    return bool(lower and upper and haversine_m(*lower, *upper) >= 900)


def match_place(places, pid, name, center):
    """Prefer a saved Maps feature ID, then require a clear local name match."""
    eligible = [p for p in places if PLACE_ID.fullmatch(p.get("id") or "")]
    cid = feature_cid(pid)
    if cid:
        exact = next((p for p in eligible if maps_cid(p) == cid), None)
        if exact:
            return exact

    names = [title_key(name), title_key(re.split(r"[,|–—]", name, maxsplit=1)[0])]
    ranked = []
    for place in eligible:
        match_name = title_key((place.get("displayName") or {}).get("text") or "")
        loc = place.get("location") or {}
        point = coordinates(loc.get("latitude"), loc.get("longitude"))
        if not point or not match_name:
            continue
        distance = haversine_m(*center, *point)
        # A listed point and Google's pin can fall at different ends of a large complex.
        if match_name == names[0] and (distance <= 275 or (distance <= 850 and large_site(place))):
            ranked.append((0, distance, place))
        elif match_name == names[1] and len(match_name) >= 6 and distance <= 150:
            ranked.append((1, distance, place))

    ranked.sort(key=lambda entry: entry[:2])
    if not ranked:
        return None
    rank, distance, place = ranked[0]
    if len(ranked) > 1 and ranked[1][0] == rank and ranked[1][1] - distance < 50:
        return None
    return place


def photo_entries(place):
    return [
        {"ref": photo["name"], "authors": photo.get("authorAttributions", [])}
        for photo in place.get("photos", [])[:10]
        if PHOTO_NAME.fullmatch(photo.get("name") or "")
    ]


class GooglePhotos:
    def __init__(self, api_key):
        self.api_key = api_key
        self.place_ids = {}

    def _request(self, path, *, fields="", body=None, params=None):
        query = "?" + urllib.parse.urlencode(params) if params else ""
        headers = {"Accept": "application/json"}
        if fields:
            headers["X-Goog-FieldMask"] = fields
        if body is not None:
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(API_BASE + path + query, data=None if body is None else json.dumps(body).encode(),
                                         headers=headers)
        request.add_unredirected_header("X-Goog-Api-Key", self.api_key)
        with urllib.request.urlopen(request, timeout=10) as response:
            return json.load(response)

    def _place(self, pid, name, center, include_address):
        key = (pid, name, center)
        detail_fields = "id,photos" + (",formattedAddress" if include_address else "")
        search_fields = "places.id,places.displayName,places.location,places.googleMapsUri,places.viewport,places.photos"
        if include_address:
            search_fields += ",places.formattedAddress"
        place_id = pid if PLACE_ID.fullmatch(pid) else self.place_ids.get(key)
        if place_id:
            try:
                return self._request(f"places/{place_id}", fields=detail_fields)
            except urllib.error.HTTPError as error:
                if error.code != 404 or not center:
                    raise
                self.place_ids.pop(key, None)

        if not center or not any(char.isalpha() for char in name):
            return {}
        lat, lng = center
        response = self._request(
            "places:searchText",
            fields=search_fields,
            body={
                "textQuery": name, "pageSize": 5,
                "locationBias": {"circle": {"center": {"latitude": lat, "longitude": lng}, "radius": 600}},
            },
        )
        place = match_place(response.get("places", []), pid, name, center)
        if place:
            # Place IDs can be retained. Photo resource names and attribution are fetched fresh.
            if len(self.place_ids) >= 2000:
                self.place_ids.pop(next(iter(self.place_ids)), None)
            self.place_ids[key] = place["id"]
        return place or {}

    def _nearby_photos(self, center, matched_id):
        lat, lng = center
        response = self._request(
            "places:searchNearby",
            fields="places.id,places.displayName,places.location,places.googleMapsUri,places.photos",
            body={
                "maxResultCount": 20,
                "rankPreference": "DISTANCE",
                "locationRestriction": {
                    "circle": {"center": {"latitude": lat, "longitude": lng}, "radius": NEARBY_PHOTO_RADIUS_M},
                },
            },
        )
        nearby = []
        for place in response.get("places", []):
            place_id = place.get("id")
            if not PLACE_ID.fullmatch(place_id or "") or place_id == matched_id:
                continue
            loc = place.get("location") or {}
            point = coordinates(loc.get("latitude"), loc.get("longitude"))
            if not point:
                continue
            distance = haversine_m(*center, *point)
            if distance > NEARBY_PHOTO_RADIUS_M:
                continue
            photos = photo_entries(place)
            if photos:
                nearby.append((distance, place, photos))
        if not nearby:
            return {}
        distance, place, photos = min(nearby, key=lambda candidate: candidate[0])
        return {
            "photos": photos,
            "nearby": {
                "name": (place.get("displayName") or {}).get("text") or "Nearby Google Maps marker",
                "distance_m": round(distance, 1),
                "source_url": place.get("googleMapsUri") or "",
            },
        }

    def place_info(self, pid, name, center, *, include_address=False, include_nearby=False):
        place = self._place(pid, name, center, include_address)
        photos = photo_entries(place)
        address = (place.get("formattedAddress") or "").strip() if include_address else ""
        result = {"photos": photos, "address": address}
        if include_nearby and not photos and center:
            try:
                result.update(self._nearby_photos(center, place.get("id")))
            except (OSError, ValueError) as error:
                # A failed optional search should preserve the site's address and other photos.
                logging.warning("Google Places nearby photo lookup failed: %s", error)
        return result

    def media_url(self, ref, width):
        if not PHOTO_NAME.fullmatch(ref) or not 1 <= width <= 4800:
            raise ValueError("Invalid Google photo request.")
        response = self._request(f"{ref}/media", params={"maxWidthPx": width, "skipHttpRedirect": "true"})
        url = response.get("photoUri") or ""
        if any(char.isspace() or ord(char) < 32 for char in url):
            raise ValueError("Google returned an invalid photo URL.")
        if url.startswith("//"):
            url = "https:" + url
        parsed = urllib.parse.urlsplit(url)
        host = parsed.hostname or ""
        if parsed.scheme != "https" or not any(host.endswith("." + domain) or host == domain
                                                for domain in ("googleusercontent.com", "ggpht.com")):
            raise ValueError("Google returned an invalid photo URL.")
        return url
