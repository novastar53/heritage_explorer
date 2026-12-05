import io
import unittest
import urllib.error
from unittest.mock import patch

from google_photos import GooglePhotos, MAPS_RESOLUTION_BASE, PLACE_LOOKUP_FIELDS, expand_maps_link, match_place


class GooglePhotoTests(unittest.TestCase):
    base = (27.17953, 78.02111)
    place_id = "ChIJ_FixturePlace123"

    def test_search_sites_requests_the_next_page_without_prefetching_photos(self):
        service = GooglePhotos("fixture")
        with patch.object(service, "_request", return_value={"places": [], "nextPageToken": "later"}) as request:
            self.assertEqual(service.search_sites("historic stepwells in Gujarat", "next"), ([], "later"))
        args = request.call_args
        self.assertEqual(args.args, ("places:searchText",))
        self.assertEqual(args.kwargs["body"]["pageToken"], "next")
        self.assertIn("places.types", args.kwargs["fields"].split(","))
        self.assertNotIn("places.photos", args.kwargs["fields"].split(","))

    def place(self, pid, name="Agra Fort", lat=None, uri=""):
        return {"id": pid, "displayName": {"text": name}, "googleMapsUri": uri,
                "location": {"latitude": lat or self.base[0], "longitude": self.base[1]}}

    def test_lookup_place_id_link_uses_details_directly(self):
        service = GooglePhotos("fixture")
        place = self.place(self.place_id)
        with patch.object(service, "_request", return_value=place) as request:
            link = f"https://www.google.com/maps/search/?api=1&query=Agra+Fort&query_place_id={self.place_id}"
            self.assertEqual(service.place_from_link(link), place)
        request.assert_called_once_with(f"places/{self.place_id}", fields=PLACE_LOOKUP_FIELDS)

    def test_lookup_long_link_prefers_its_feature_id_over_same_name(self):
        service = GooglePhotos("fixture")
        link = "https://www.google.com/maps/place/Agra+Fort/@27.17,78.02/data=!4m2!1s0x1:0x7b!3d27.17953!4d78.02111"
        exact = self.place(self.place_id, uri="https://maps.google.com/?cid=123")
        wrong = self.place("ChIJ_SameName456", uri="https://maps.google.com/?cid=456")
        with patch.object(service, "_request", side_effect=[{"places": [wrong, exact]}, exact]) as request:
            self.assertEqual(service.place_from_link(link), exact)
        self.assertEqual(request.call_args_list[0].kwargs["body"]["locationBias"]["circle"]["center"],
                         {"latitude": 27.17953, "longitude": 78.02111})
        self.assertEqual(request.call_args.args, (f"places/{self.place_id}",))

    def test_short_link_redirect_only_accepts_google_maps_destinations(self):
        short = "https://maps.app.goo.gl/Fixture"
        target = "https://www.google.com/maps/place/Agra+Fort"
        with patch("google_photos.urllib.request.build_opener") as builder:
            opener = builder.return_value
            opener.open.side_effect = urllib.error.HTTPError(short, 302, "", {"Location": target}, io.BytesIO())
            self.assertEqual(expand_maps_link(short).geturl(), target)
            opener.open.side_effect = urllib.error.HTTPError(short, 302, "", {"Location": "https://localhost/maps"}, io.BytesIO())
            with self.assertRaisesRegex(ValueError, "Google Maps link"):
                expand_maps_link(short)
            self.assertEqual(opener.open.call_count, 2)

    def test_short_link_uses_google_resolution_without_opening_the_redirect(self):
        service = GooglePhotos("fixture")
        short = "https://maps.app.goo.gl/Fixture"
        resource = f"places/{self.place_id}"
        place = self.place(self.place_id)
        with (patch.object(service, "_request", side_effect=[{"entities": [{"place": resource}]}, place]) as request,
              patch("google_photos.expand_maps_link") as expand):
            self.assertEqual(service.place_from_link(short), place)
        expand.assert_not_called()
        self.assertEqual(request.call_args_list[0].args, (":resolveMapsUrls",))
        self.assertEqual(request.call_args_list[0].kwargs, {"base": MAPS_RESOLUTION_BASE, "body": {"urls": [short]}})
        self.assertEqual(request.call_args.args, (resource,))

    def test_short_link_falls_back_to_a_maps_redirect_when_resolution_is_unavailable(self):
        service = GooglePhotos("fixture")
        short = "https://maps.app.goo.gl/Fixture"
        target = f"https://www.google.com/maps/search/?query_place_id={self.place_id}"
        place = self.place(self.place_id)
        denied = urllib.error.HTTPError(MAPS_RESOLUTION_BASE, 403, "Forbidden", {}, None)
        with (patch.object(service, "_request", side_effect=[denied, place]) as request,
              patch("google_photos.urllib.request.build_opener") as builder):
            builder.return_value.open.side_effect = urllib.error.HTTPError(
                short, 302, "", {"Location": target}, io.BytesIO(),
            )
            self.assertEqual(service.place_from_link(short), place)
        self.assertEqual(request.call_args.args, (f"places/{self.place_id}",))

    def test_matches_the_saved_feature_over_a_nearby_namesake(self):
        namesake = self.place("ChIJ_FixtureWrong456", uri="https://maps.google.com/?cid=456")
        exact = self.place(self.place_id, name="Agra Qila", uri="https://maps.google.com/?cid=123")
        self.assertIs(match_place([namesake, exact], "0x1:0x7b", "Agra Fort", self.base), exact)

    def test_rejects_ambiguous_or_distant_text_matches(self):
        close = self.place(self.place_id)
        namesake = self.place("ChIJ_FixtureWrong456", lat=self.base[0] + 0.0001)
        distant = self.place("ChIJ_FixtureWrong789", lat=self.base[0] + 0.02)
        self.assertIsNone(match_place([close, namesake], "", "Agra Fort", self.base))
        self.assertIsNone(match_place([distant], "", "Agra Fort", self.base))
        self.assertIs(match_place([distant, close], "", "Agra Fort — Agra", self.base), close)

    def test_large_site_can_match_with_a_more_distant_pin(self):
        center = (20.55341667, 75.70047222)
        site = {"id": self.place_id, "displayName": {"text": "Ajanta Caves"},
                "location": {"latitude": 20.5513286, "longitude": 75.7069356},
                "viewport": {"low": {"latitude": 20.5513286, "longitude": 75.7039233},
                             "high": {"latitude": 20.5658612, "longitude": 75.7231087}}}
        self.assertIs(match_place([site], "", "Ajanta Caves", center), site)
        self.assertIsNone(match_place([site], "", "Ajanta Caves — India", center))
        narrow = {**site, "viewport": {"low": site["location"], "high": site["location"]}}
        self.assertIsNone(match_place([narrow], "", "Ajanta Caves", center))

    def test_resolves_place_id_but_fetches_fresh_photo_names(self):
        service = GooglePhotos("fixture")
        name = f"places/{self.place_id}/photos/first"
        newer_name = f"places/{self.place_id}/photos/second"
        contributor = {"displayName": "Example Author", "uri": "//maps.google.com/maps/contrib/12345"}
        address = "Agra Fort, Agra, Uttar Pradesh, India"
        first = {"places": [{**self.place(self.place_id), "formattedAddress": address,
                             "photos": [{"name": name, "authorAttributions": [contributor]}]}]}
        second = {"id": self.place_id, "formattedAddress": address, "photos": [{"name": newer_name}]}
        with patch.object(service, "_request", side_effect=[first, second]) as request:
            self.assertEqual(service.place_info("", "Agra Fort", self.base, include_address=True, include_nearby=True),
                             {"photos": [{"ref": name, "authors": [contributor]}], "address": address})
            self.assertEqual(service.place_info("", "Agra Fort", self.base, include_address=True),
                             {"photos": [{"ref": newer_name, "authors": []}], "address": address})
        self.assertEqual(request.call_args_list[1].args, (f"places/{self.place_id}",))
        self.assertIn("places.formattedAddress", request.call_args_list[0].kwargs["fields"].split(","))
        self.assertEqual(request.call_args_list[1].kwargs["fields"], "id,photos,formattedAddress")
        self.assertEqual(set(service.place_ids.values()), {self.place_id})

    def test_photo_only_lookup_omits_address(self):
        service = GooglePhotos("fixture")
        with patch.object(service, "_request", return_value={"id": self.place_id}) as request:
            self.assertEqual(service.place_info(self.place_id, "Agra Fort", self.base),
                             {"photos": [], "address": ""})
        request.assert_called_once_with(f"places/{self.place_id}", fields="id,photos")

    def nearby_place(self, key, meters, *, has_photo=True, place_id=None):
        pid = place_id or "ChIJ_Near_Fixture_" + key
        name = f"Marker {key}"
        place = self.place(pid, name=name, lat=self.base[0] + meters / 111194.9,
                           uri="https://maps.google.com/?cid=123")
        if has_photo:
            place["photos"] = [{"name": f"places/{pid}/photos/photo"}]
        return place

    def test_uses_the_closest_photographed_marker_within_ten_meters(self):
        service = GooglePhotos("fixture")
        matched = {"id": self.place_id, "formattedAddress": "Site's own address"}
        closest = self.nearby_place("five", 5)
        candidates = [
            self.nearby_place("outside", 10.4),
            self.nearby_place("eight", 8),
            self.nearby_place("two", 2, has_photo=False),
            closest,
            self.nearby_place("same", 0, place_id=self.place_id),
        ]
        with patch.object(service, "_request", side_effect=[matched, {"places": candidates}]) as request:
            result = service.place_info(self.place_id, "Agra Fort", self.base,
                                        include_address=True, include_nearby=True)
        self.assertEqual(result["address"], "Site's own address")
        self.assertEqual(result["photos"], [{"ref": closest["photos"][0]["name"], "authors": []}])
        self.assertEqual(result["nearby"], {"name": "Marker five", "distance_m": 5.0,
                                           "source_url": "https://maps.google.com/?cid=123"})
        lookup = request.call_args_list[1]
        self.assertEqual(lookup.args, ("places:searchNearby",))
        self.assertEqual(lookup.kwargs["body"]["locationRestriction"]["circle"]["radius"], 10)
        self.assertEqual(lookup.kwargs["body"]["rankPreference"], "DISTANCE")

    def test_skips_results_outside_radius_without_a_direct_match(self):
        service = GooglePhotos("fixture")
        outside = self.nearby_place("outside", 10.4)
        unnamed_location = {"id": self.place_id, "photos": [{"name": f"places/{self.place_id}/photos/photo"}]}
        with patch.object(service, "_request", side_effect=[{}, {"places": [outside, unnamed_location]}]):
            result = service.place_info("", "Unmatched site", self.base, include_nearby=True)
        self.assertEqual(result, {"photos": [], "address": ""})

    def test_nearby_search_failure_keeps_the_direct_address(self):
        service = GooglePhotos("fixture")
        with patch.object(service, "_request", side_effect=[{"formattedAddress": "Site address"}, OSError]):
            with self.assertLogs(level="WARNING"):
                result = service.place_info(self.place_id, "Agra Fort", self.base,
                                            include_address=True, include_nearby=True)
        self.assertEqual(result, {"photos": [], "address": "Site address"})

    def test_only_redirects_to_a_valid_google_image_host(self):
        service = GooglePhotos("fixture")
        name = f"places/{self.place_id}/photos/camera"
        with patch.object(service, "_request", return_value={"photoUri": "https://lh3.googleusercontent.com/image"}) as request:
            self.assertEqual(service.media_url(name, 650), "https://lh3.googleusercontent.com/image")
            request.assert_called_once_with(f"{name}/media", params={"maxWidthPx": 650, "skipHttpRedirect": "true"})
        with patch.object(service, "_request", return_value={"photoUri": "https://example.org/image"}):
            with self.assertRaises(ValueError):
                service.media_url(name, 650)
        with self.assertRaises(ValueError):
            service.media_url("../../other", 650)


if __name__ == "__main__":
    unittest.main()
