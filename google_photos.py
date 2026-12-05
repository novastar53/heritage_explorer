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
MAPS_RESOLUTION_BASE = "https://mapstools.googleapis.com/v1"
PLACE_ID = re.compile(r"[A-Za-z0-9_-]{12,512}")
HEX_FEATURE = re.compile(r"0x[0-9a-f]+:0x([0-9a-f]+)", re.IGNORECASE)
PHOTO_NAME = re.compile(r"places/[A-Za-z0-9_-]{12,512}/photos/[A-Za-z0-9_-]{1,2048}")
NEARBY_PHOTO_RADIUS_M = 10
MAP_HOSTS = {
    "google.com", "google.co.in", "google.co.uk", "google.ca", "google.com.au", "google.de",
    "google.fr", "google.co.jp", "google.com.sg", "google.ae",
}
MAP_SHORT_HOSTS = {"maps.app.goo.gl", "goo.gl", "g.co"}
PLACE_LOOKUP_FIELDS = (
    "id,displayName,location,googleMapsUri,types,primaryType,primaryTypeDisplayName,addressComponents,"
    "formattedAddress,websiteUri,internationalPhoneNumber,regularOpeningHours,rating,userRatingCount,editorialSummary,photos"
)


def maps_url(url):
    if not isinstance(url, str) or not 0 < len(url) <= 2048 or any(
        ch.isspace() or ord(ch) < 32 or ch == "\\" for ch in url
    ):
        raise ValueError("Paste a Google Maps link to a specific site.")
    parsed = urllib.parse.urlsplit(url)
    host = parsed.hostname or ""
    domain = re.sub(r"^(?:www|maps)\.", "", host)
    if parsed.scheme != "https" or parsed.netloc.lower() != host or not (
        host == "maps.app.goo.gl" or host == "goo.gl" and parsed.path.startswith("/maps/")
        or host == "g.co" and parsed.path.startswith("/kgs/")
        or domain in MAP_HOSTS and (
            parsed.path == "/maps" or parsed.path.startswith("/maps/") or host.startswith("maps.")
        )
    ):
        raise ValueError("Paste a Google Maps link to a specific site.")
    return parsed


class NoMapsRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def expand_maps_link(url):
    parsed = maps_url(url)
    if parsed.hostname not in MAP_SHORT_HOSTS:
        return parsed
    opener = urllib.request.build_opener(NoMapsRedirect())
    for _ in range(4):
        request = urllib.request.Request(parsed.geturl())
        try:
            with opener.open(request, timeout=6):
                break
        except urllib.error.HTTPError as error:
            with error:
                if error.code not in (301, 302, 303, 307, 308) or not error.headers.get("Location"):
                    break
                target = urllib.parse.urljoin(parsed.geturl(), error.headers["Location"])
            parsed = maps_url(target)
            if parsed.hostname not in MAP_SHORT_HOSTS:
                return parsed
        except OSError:
            break
    raise ValueError("This short link could not be expanded. Open it in Google Maps and paste the full URL.")


def place_link_target(parsed):
    path = urllib.parse.unquote(parsed.path)
    values = urllib.parse.parse_qs(parsed.query)
    place_id = next((values[k][0] for k in ("query_place_id", "place_id") if k in values), "")
    query = next((values[k][0] for k in ("query", "q") if k in values), "")
    route = re.search(r"/maps/(?:place|search)/([^/@]+)", path)
    query = query or (route[1].replace("+", " ") if route else "")
    if query.startswith("place_id:"):
        place_id, query = query.removeprefix("place_id:"), ""
    if place_id:
        if not PLACE_ID.fullmatch(place_id):
            raise ValueError("This Google Maps link contains an invalid Place ID.")
        return place_id, "", None, ""
    match = HEX_FEATURE.search(path + " " + values.get("ftid", [""])[0])
    cid = next((values[k][0] for k in ("cid", "ludocid") if k in values), "") or (
        str(int(match[1], 16)) if match else ""
    )
    fields = query.split(",")
    point = coordinates(*fields) if len(fields) == 2 else None
    if point:
        return "", "", point, cid
    if query:
        pin = re.search(r"!3d(-?\d+(?:\.\d+)?)!4d(-?\d+(?:\.\d+)?)", path) or re.search(
            r"@(-?\d+(?:\.\d+)?),(-?\d+(?:\.\d+)?)", path
        )
        return "", query, coordinates(*pin.groups()) if pin else None, cid
    return "", "", None, cid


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

    def _request(self, path, *, fields="", body=None, params=None, base=API_BASE):
        query = "?" + urllib.parse.urlencode(params) if params else ""
        headers = {"Accept": "application/json"}
        if fields:
            headers["X-Goog-FieldMask"] = fields
        if body is not None:
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(base + path + query, data=None if body is None else json.dumps(body).encode(),
                                         headers=headers)
        request.add_unredirected_header("X-Goog-Api-Key", self.api_key)
        with urllib.request.urlopen(request, timeout=10) as response:
            return json.load(response)

    def search_sites(self, query, page_token=""):
        body = {"textQuery": query, "languageCode": "en", "pageSize": 20}
        if page_token:
            body["pageToken"] = page_token
        response = self._request(
            "places:searchText", body=body,
            fields="nextPageToken,places.id,places.displayName,places.location,"
                   "places.types,places.primaryType,places.addressComponents,places.googleMapsUri",
        )
        return response.get("places", []), response.get("nextPageToken", "")

    def nearby_sites(self, point, radius):
        fields = ",".join(f"places.{field}" for field in PLACE_LOOKUP_FIELDS.split(","))
        lat, lng = point
        response = self._request("places:searchNearby", fields=fields, body={
            "includedTypes": [
                "historical_place", "historical_landmark", "cultural_landmark", "castle", "monument",
                "museum", "hindu_temple", "buddhist_temple", "shinto_shrine", "mosque", "church",
                "synagogue", "tourist_attraction",
            ],
            "maxResultCount": 20, "rankPreference": "DISTANCE", "languageCode": "en",
            "locationRestriction": {"circle": {
                "center": {"latitude": lat, "longitude": lng}, "radius": radius,
            }},
        })
        return response.get("places", [])

    def place_from_link(self, url, saved_places=()):
        parsed = maps_url(url)
        if parsed.hostname in MAP_SHORT_HOSTS:
            try:
                resource = self._resolve_maps_url(url)
            except (OSError, ValueError):
                resource = ""
            if resource:
                return self._request(resource, fields=PLACE_LOOKUP_FIELDS)
            parsed = expand_maps_link(url)
        place_id, name, point, cid = place_link_target(parsed)
        if cid and not name:
            saved = next((site for site in saved_places if feature_cid(site.get("pid")) == cid), None)
            if saved:
                place_id = saved.get("google_place_id") or ""
                name = saved.get("name") or ""
                point = coordinates(saved.get("lat"), saved.get("lng"))
        if not PLACE_ID.fullmatch(place_id):
            place_id = self._match_link(name, point, cid)
        return self._request(f"places/{place_id}", fields=PLACE_LOOKUP_FIELDS)

    def _resolve_maps_url(self, url):
        response = self._request(":resolveMapsUrls", base=MAPS_RESOLUTION_BASE, body={"urls": [url]})
        if "0" in response.get("failedRequests", {}):
            return ""
        entities = response.get("entities", [])
        resource = entities[0].get("place", "") if entities else ""
        place, separator, place_id = resource.partition("/")
        return resource if place == "places" and separator and PLACE_ID.fullmatch(place_id) else ""

    def _match_link(self, name, point, cid):
        fields = "places.id,places.displayName,places.location,places.googleMapsUri,places.viewport"
        if name and len(name) <= 250:
            body = {"textQuery": name, "pageSize": 10, "languageCode": "en"}
            if point:
                lat, lng = point
                body["locationBias"] = {"circle": {"center": {"latitude": lat, "longitude": lng}, "radius": 1000}}
            response = self._request("places:searchText", body=body, fields=fields)
            places = [p for p in response.get("places", []) if PLACE_ID.fullmatch(p.get("id") or "")]
            if cid:
                for place in places:
                    if maps_cid(place) == cid:
                        return place["id"]
                if any(maps_cid(place) for place in places):
                    raise ValueError("Google returned a different place. Paste its Share link to try again.")
            if point and (match := match_place(places, "", name, point)):
                return match["id"]
            exact = [p["id"] for p in places if title_key((p.get("displayName") or {}).get("text") or "") == title_key(name)]
            if not point and len(exact) == 1:
                return exact[0]
        elif point:
            lat, lng = point
            response = self._request("places:searchNearby", fields=fields, body={
                "maxResultCount": 10, "rankPreference": "DISTANCE",
                "locationRestriction": {"circle": {
                    "center": {"latitude": lat, "longitude": lng}, "radius": NEARBY_PHOTO_RADIUS_M,
                }},
            })
            matches = []
            for place in response.get("places", []):
                loc = place.get("location") or {}
                pin = coordinates(loc.get("latitude"), loc.get("longitude"))
                if pin and PLACE_ID.fullmatch(place.get("id") or "") and haversine_m(*point, *pin) <= NEARBY_PHOTO_RADIUS_M:
                    matches.append(place["id"])
            if len(matches) == 1:
                return matches[0]
        raise ValueError("Could not identify one place from this link. Open the place in Google Maps and copy its Share link.")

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
