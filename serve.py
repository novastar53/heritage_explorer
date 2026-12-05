"""Serve the heritage explorer locally, with an optional Google Places photo proxy.

The server holds the API key and returns photo links with contributor credits.
Without a key, the viewer and explorer use Wikipedia/Wikimedia Commons photos.

Usage:
    python serve.py            # serve on http://localhost:8000 and open the browser
    python serve.py 8080       # custom port

Setup (optional, for Google photos):
    1. Google Cloud Console → enable "Places API (New)" → create an API key
    2. Put the key in api_key.txt (gitignored) or set GOOGLE_API_KEY
    3. Restart serve.py
"""

import json
import logging
import os
import re
import sys
import urllib.parse
import urllib.error
import webbrowser
from http.server import ThreadingHTTPServer, SimpleHTTPRequestHandler
from pathlib import Path

from convert import (LOCATIONS_FILE, PROCESSED_DIR, atomic_write_json, available_categories,
                     curated_categories, load_json, membership_keys, membership_override)
from discovery import Discovery, STATE_DIR, valid_point
from google_photos import GooglePhotos, PLACE_ID, coordinates
from xatra_basemaps import PREVIEWS, load_basemap

KEY_FILE = "api_key.txt"

API_KEY = os.environ.get("GOOGLE_API_KEY", "").strip()
if not API_KEY and os.path.exists(KEY_FILE):
    with open(KEY_FILE) as f:
        API_KEY = f.read().strip()

google_photos = GooglePhotos(API_KEY)


class Handler(SimpleHTTPRequestHandler):
    review = Discovery(google_photos)

    def log_request(self, code="-", size="-"):
        path = urllib.parse.urlsplit(self.path).path
        if path in ("/api/place-photos", "/api/photo"):
            self.log_message('"%s %s %s" %s %s', self.command, path, self.request_version, str(code), str(size))
        else:
            super().log_request(code, size)

    def send_head(self):
        path = Path(self.translate_path(self.path)).resolve()
        private = STATE_DIR.resolve()
        if path == private or private in path.parents or path.name in (KEY_FILE, "places_cache.json"):
            self.send_error(404)
            return None
        return super().send_head()

    def end_headers(self):
        # Data files must never be served from browser cache without revalidation
        # (heuristic caching on Last-Modified otherwise serves stale all.json).
        if self.path.startswith(("/api/place-photos", "/api/photo", "/api/discovery", "/api/geolocate")):
            self.send_header("Cache-Control", "no-store")
        elif self.path.endswith(".json") or self.path.startswith("/api/site-lists"):
            self.send_header("Cache-Control", "no-cache")
        super().end_headers()

    def do_GET(self):
        url = urllib.parse.urlsplit(self.path)
        if url.path.startswith("/api/xatra/"):
            name = url.path.removeprefix("/api/xatra/")
            if name not in PREVIEWS:
                return self._json({"error": "Unknown Xatra basemap."}, 404)
            try:
                return self._json(load_basemap(name))
            except (OSError, ValueError, KeyError) as error:
                logging.warning("Xatra map %s: %s", name, error)
                return self._json({"error": "Could not load the Xatra map."}, 502)
        if url.path == "/api/discovery":
            query = urllib.parse.parse_qs(url.query)
            category = query.get("category", [""])[0]
            try:
                page = max(1, int(query.get("page", ["1"])[0]))
            except ValueError:
                return self._json({"error": "Invalid page."}, 400)
            include_possible = query.get("possible", ["0"])[0] == "1"
            google_only = query.get("source", [""])[0] == "google"
            return self._json(self.review.snapshot(category, page, include_possible, google_only))
        if url.path == "/api/site-lists":
            return self._json({"lists": available_categories()})
        if url.path == "/api/geolocate":
            return self._geolocate_page(url.query)
        if url.path == "/api/place-photos":
            self._place_photos()
        elif url.path == "/api/photo":
            self._photo()
        else:
            super().do_GET()

    def do_POST(self):
        path = urllib.parse.urlsplit(self.path).path
        if path not in ("/api/discovery/scan", "/api/discovery/decision", "/api/discovery/source",
                        "/api/discovery/lookup", "/api/discovery/coordinates", "/api/discovery/manual",
                        "/api/site-lists", "/api/geolocate"):
            return self._json({"error": "Unknown action."}, 404)
        port = self.server.server_port
        origins = {f"http://{host}" + (f":{port}" if port != 80 else "")
                   for host in ("localhost", "127.0.0.1")}
        if self.headers.get("Origin") not in origins or self.headers.get_content_type() != "application/json":
            return self._json({"error": "Open this page from the local server."}, 403)
        try:
            length = int(self.headers.get("Content-Length", "0"))
            max_length = 16384 if path.endswith("/manual") else 4096
            if not 0 < length <= max_length:
                raise ValueError
            data = json.loads(self.rfile.read(length))
            if not isinstance(data, dict):
                raise ValueError
        except (ValueError, UnicodeError):
            return self._json({"error": "Invalid request."}, 400)

        if path == "/api/site-lists":
            return self._edit_site_lists(data)
        if path == "/api/geolocate":
            return self._save_geolocation(data)

        if path.endswith(("/coordinates", "/manual")):
            value = data.get("point")
            fields = re.split(r"\s*,\s*|\s+", value.strip()) if isinstance(value, str) and len(value) <= 80 else []
            point = coordinates(*fields) if len(fields) == 2 else None
            if point is None:
                return self._json({"error": "Enter latitude and longitude in decimal degrees, such as 27.17953, 78.02111."}, 400)
            if path.endswith("/coordinates"):
                return self._json(self.review.lookup_coordinates(point))
            try:
                result = self.review.add_manual_site(point, data.get("name"), data.get("note", ""),
                                                     data.get("url", ""), data.get("categories"))
            except ValueError as error:
                return self._json({"error": str(error)}, 400)
            except OSError:
                logging.exception("Could not save or publish a manual site")
                return self._json({"error": "Could not save the site. Please retry."}, 500)
            return self._json(result)

        if path.endswith("/lookup"):
            if not API_KEY:
                return self._json({"error": "Set a Google Places API key on the local server to look up a link."}, 501)
            url = data.get("url")
            if not isinstance(url, str):
                return self._json({"error": "Paste a Google Maps link to a specific site."}, 400)
            try:
                return self._json(self.review.lookup_link(url.strip()))
            except ValueError as error:
                return self._json({"error": str(error)}, 400)
            except urllib.error.HTTPError as error:
                if error.code == 404:
                    return self._json({"error": "Google Maps could not find this site."}, 404)
                return self._json({"error": "Google Maps lookup is unavailable. Try again shortly."}, 502)
            except OSError:
                return self._json({"error": "Google Maps lookup is unavailable. Try again shortly."}, 502)

        if path.endswith("/source"):
            key = data.get("id")
            if not isinstance(key, str):
                return self._json({"error": "Invalid candidate."}, 400)
            try:
                return self._json({"source": self.review.find_source(key)})
            except KeyError:
                return self._json({"error": "This candidate is no longer pending. Refresh the list."}, 404)
            except (OSError, ValueError):
                return self._json({"error": "OpenStreetMap lookup is unavailable. Try again or enter the source details."}, 502)

        if path.endswith("/scan"):
            online = data.get("online", False)
            maps = data.get("maps", False)
            category = data.get("category", "")
            region = data.get("region", "")
            query = data.get("query", "")
            if (not isinstance(online, bool) or not isinstance(maps, bool) or (online and maps)
                    or category not in ["", *curated_categories()]
                    or not isinstance(region, str) or len(region) > 100
                    or not isinstance(query, str) or len(query) > 200 or (query and not maps)):
                return self._json({"error": "Invalid scan settings."}, 400)
            if maps and not API_KEY:
                return self._json({"error": "Set a Google Places API key on the local server to search Google Maps."}, 501)
            started = self.review.start(online, category, region.strip(), maps, query.strip())
            return self._json({"started": started}, 202)

        key, approve = data.get("id"), data.get("approve")
        known = data.get("known", False)
        categories = data.get("categories")
        save_link, label = data.get("save_link", False), data.get("label", "")
        if (not isinstance(key, str) or not isinstance(approve, bool) or not isinstance(known, bool) or (approve and known)
                or not isinstance(save_link, bool) or (save_link and not approve)
                or not isinstance(label, str) or len(label) > 250):
            return self._json({"error": "Invalid review decision."}, 400)
        if categories is not None and (
            not approve or not isinstance(categories, list) or not categories
            or not all(isinstance(category, str) for category in categories)
        ):
            return self._json({"error": "Choose at least one of your existing lists."}, 400)
        try:
            if not self.review.decide(key, approve, known, categories, data.get("verified"), save_link, label):
                return self._json({"error": "This site has already been approved."}, 409)
        except KeyError:
            return self._json({"error": "This candidate is no longer pending. Refresh the list."}, 404)
        except ValueError as error:
            return self._json({"error": str(error)}, 400)
        except Exception:
            logging.exception("Could not save or publish the decision")
            return self._json({"error": "Could not finish saving the decision. Please retry."}, 500)
        return self._json({"saved": True})

    def _edit_site_lists(self, data):
        place, add, remove = data.get("site"), data.get("add"), data.get("remove")
        if (
            not isinstance(place, dict)
            or set(place) - {"pid", "ext_id", "lat", "lng", "google_place_id"}
            or any(place.get(field) is not None and not isinstance(place[field], str)
                   for field in ("pid", "ext_id", "google_place_id"))
            or (place.get("google_place_id") and not PLACE_ID.fullmatch(place["google_place_id"]))
            or (not (place.get("pid") or place.get("ext_id") or place.get("google_place_id")) and not valid_point(place))
            or not all(isinstance(categories, list) and all(isinstance(c, str) for c in categories)
                       for categories in (add, remove))
            or set(add) & set(remove)
        ):
            return self._json({"error": "Invalid list change."}, 400)
        try:
            result = self.review.edit_memberships(membership_keys(place)[0], set(add), set(remove))
        except KeyError:
            return self._json({"error": "This site could not be found. Refresh the viewer."}, 404)
        except ValueError as error:
            return self._json({"error": str(error)}, 400)
        except Exception:
            logging.exception("Could not save or publish the list changes")
            return self._json({"error": "Could not finish saving the lists. Please retry."}, 500)
        return self._json(result)

    _places_cache = (0.0, [])

    def _places(self):
        path = os.path.join(PROCESSED_DIR, "all.json")
        mtime = os.path.getmtime(path)
        if Handler._places_cache[0] != mtime:
            Handler._places_cache = (mtime, load_json(path, []))
        return Handler._places_cache[1]

    def _geolocate_page(self, query):
        q = urllib.parse.parse_qs(query)
        category = q.get("list", [""])[0]
        pending_only = q.get("pending", ["1"])[0] == "1"
        try:
            offset = max(0, int(q.get("offset", ["0"])[0]))
            limit = min(100, max(1, int(q.get("limit", ["25"])[0])))
        except ValueError:
            return self._json({"error": "Invalid paging."}, 400)
        overrides = load_json(LOCATIONS_FILE, {})
        matched = []
        for rec in self._places():
            if category and category not in rec.get("categories", []):
                continue
            fixed = bool(membership_override(rec, overrides))
            approx = "approx" in (rec.get("tags") or "")
            if pending_only and (fixed or not approx):
                continue
            key = next(iter(membership_keys(rec)), None)
            if key is None:
                continue
            matched.append({
                "key": key, "name": rec.get("name"), "lat": rec.get("lat"), "lng": rec.get("lng"),
                "note": rec.get("note", ""), "tags": rec.get("tags", ""),
                "url": rec.get("url", ""), "source_url": rec.get("source_url", ""),
                "source_label": rec.get("source_label", ""), "categories": rec.get("categories", []),
                "fixed": fixed, "approx": approx,
            })
        return self._json({"total": len(matched), "offset": offset,
                           "items": matched[offset:offset + limit]})

    def _save_geolocation(self, data):
        key, name = data.get("key"), data.get("name")
        point = coordinates(data.get("lat"), data.get("lng"))
        if not isinstance(key, str) or not 0 < len(key) <= 300 or point is None:
            return self._json({"error": "Invalid location update."}, 400)
        try:
            overrides = load_json(LOCATIONS_FILE, {})
            overrides[key] = {"lat": point[0], "lng": point[1]}
            atomic_write_json(LOCATIONS_FILE, overrides)
            # patch the merged data in place so the explorer reflects the fix
            # without a full re-merge; convert.py re-applies it on every merge
            path = os.path.join(PROCESSED_DIR, "all.json")
            places = self._places()
            for rec in places:
                if key in membership_keys(rec):
                    rec["lat"], rec["lng"] = point
                    if (rec.get("url") or "").startswith("https://www.google.com/maps?q="):
                        rec["url"] = f"https://www.google.com/maps?q={point[0]},{point[1]}"
                    break
            atomic_write_json(path, places, compact=True)
        except OSError:
            logging.exception("Could not save the location override")
            return self._json({"error": "Could not save the location. Please retry."}, 500)
        return self._json({"saved": True, "name": name})

    def _json(self, payload, status=200):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _google_photos_allowed(self):
        if self.headers.get("Sec-Fetch-Site") == "cross-site":
            self._json({"error": "Use the local viewer."}, 403)
            return False
        if not API_KEY:
            self._json({"error": "no-key"}, 501)
            return False
        return True

    def _place_photos(self):
        if not self._google_photos_allowed():
            return
        query = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
        pid = query.get("pid", [""])[0]
        name = query.get("name", [""])[0].strip()[:180]
        point = coordinates(query.get("lat", [None])[0], query.get("lng", [None])[0])
        if len(pid) > 512:
            return self._json({"error": "Invalid place identifier."}, 400)
        try:
            include_address = query.get("address", ["0"])[0] == "1"
            include_nearby = query.get("nearby", ["0"])[0] == "1"
            result = google_photos.place_info(pid, name, point, include_address=include_address,
                                              include_nearby=include_nearby)
        except (OSError, ValueError) as error:
            if isinstance(error, urllib.error.HTTPError) and error.code == 404:
                return self._json({"photos": [], "address": ""})
            logging.warning("Google Places photo lookup failed: %s", error)
            return self._json({"error": "Google Places photo lookup failed."}, 502)
        return self._json(result)

    def _photo(self):
        if not self._google_photos_allowed():
            return
        query = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
        ref = query.get("ref", [""])[0]
        try:
            width = int(query.get("w", ["800"])[0])
            url = google_photos.media_url(ref, width)
        except ValueError:
            return self._json({"error": "Invalid Google photo request."}, 400)
        except OSError as error:
            logging.warning("Google Places image request failed: %s", error)
            return self._json({"error": "Google Places image request failed."}, 502)
        self.send_response(302)
        self.send_header("Location", url)
        self.send_header("Content-Length", "0")
        self.end_headers()


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8000
    Handler.review.publish()
    url = f"http://localhost:{port}/index.html"
    if API_KEY:
        print(f"Google Places photos enabled (key from {KEY_FILE if os.path.exists(KEY_FILE) else 'GOOGLE_API_KEY'})")
    else:
        print("No Google API key found — photos will come from Wikipedia/Wikimedia Commons.")
        print(f"To enable Google photos, put a key in {KEY_FILE} (see header of serve.py).")
    with ThreadingHTTPServer(("localhost", port), Handler) as server:
        print(f"Serving on {url}  (Ctrl-C to stop)")
        Handler.review.start(False, "", "")
        webbrowser.open(url)
        server.serve_forever()
