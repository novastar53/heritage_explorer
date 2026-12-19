import base64
import gzip
import json
import unittest

from build_xatra_timeline import unpack_atlas


class XatraTimelineTests(unittest.TestCase):
    def test_unpack_extracts_fields_and_quantizes_large_shapes(self):
        atlas = {
            "start": -600, "end": 1947, "year": -600,
            "chapters": [], "regions": [], "colors": {}, "names": {},
            "capitals": [], "rulers": [], "events": [],
            "shapes": [[1.2, [25.0, 85.0], "M86499,-24985 86529,-24863Z"]],
        }
        payload = base64.b64encode(gzip.compress(json.dumps(atlas).encode())).decode()
        html = f'<script>unpack("data:application/octet-stream;base64,{payload}")</script>'
        bundle = unpack_atlas(html)
        self.assertEqual(bundle["shapes"][0], [1.2, [25.0, 85.0], "M8649,-2499 8652,-2486Z"])
        self.assertNotIn("source_html", bundle)

    def test_unpack_keeps_tiny_shapes_at_full_precision(self):
        atlas = {
            "start": -600, "end": 1947, "year": -600,
            "chapters": [], "regions": [], "colors": {}, "names": {},
            "capitals": [], "rulers": [], "events": [],
            "shapes": [[0.01, [15.0, 73.0], "M73845,-15234Z"]],
        }
        payload = base64.b64encode(gzip.compress(json.dumps(atlas).encode())).decode()
        bundle = unpack_atlas(f'unpack("data:application/octet-stream;base64,{payload}")')
        self.assertEqual(bundle["shapes"][0], [0.01, [15.0, 73.0], "M73845,-15234Z", 1000])

    def test_unpack_rejects_missing_payload(self):
        with self.assertRaises(ValueError):
            unpack_atlas("<html></html>")


if __name__ == "__main__":
    unittest.main()
